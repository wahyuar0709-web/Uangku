import { hybridStorage } from '../storage/idb';
import {
  hitungNilaiAset as _hitungNilaiAsetPure,
  hitungTotalAset as _hitungTotalAsetPure,
  calcNetWorthPure,
  isRealExpense as _isRealExpensePure,
  isRealIncome as _isRealIncomePure,
  calcS as _calcSPure,
  netOf as _netOfPure,
  hitungSelisihRekonPure,
  CycleTxCache,
} from '../lib/finance';
import {
  FS_COLS as _FS_COLS_IMPORT,
  toEpochMs as _toEpochMs,
  mergeDocLWW as _mergeDocLWW,
  shouldAllowInitialPush as _shouldAllowInitialPush,
  shouldKeepDeletedTombstone as _shouldKeepDeletedTombstone,
  dedupeRecordsById as _dedupeRecordsById,
  shouldKeepLocalOnRemoteDelete as _shouldKeepLocalOnRemoteDelete,
  mergeDocWithDirtyState as _mergeDocWithDirtyState,
  reconcileCollectionAgainstServer as _reconcileCollectionAgainstServer,
} from '../sync/syncEngine';
import {
  isStandaloneMode as _isStandaloneMode,
  triggerInstall as _triggerInstallPwa,
} from '../lib/pwaUi';

const _cycleTxCache = new CycleTxCache();


// ═══════════════════════════════════════════════════════════════
// ── UANGKU PRO v42 — CLOUD SYNC ENGINE (Firebase Realtime DB) ──
// Perbaikan menyeluruh: koneksi handal, offline queue, health check
// ═══════════════════════════════════════════════════════════════

// ── KONSTANTA VERSI ──
const APP_VERSION = 'v102';
// ─── [v37 FIX-01+03] PBKDF2 crypto — replaces static APP_SALT + SHA-256 ───
const PBKDF2_ITERATIONS = 100000;
const PBKDF2_HASH = 'SHA-256';
const SALT_BYTES = 16;
function generateSalt(){const a=crypto.getRandomValues(new Uint8Array(SALT_BYTES));return Array.from(a).map(b=>b.toString(16).padStart(2,'0')).join('');}
async function pbkdf2Hash(input,saltHex){const salt=new Uint8Array(saltHex.match(/.{2}/g).map(b=>parseInt(b,16)));const km=await crypto.subtle.importKey('raw',new TextEncoder().encode(input),'PBKDF2',false,['deriveBits']);const bits=await crypto.subtle.deriveBits({name:'PBKDF2',salt,iterations:PBKDF2_ITERATIONS,hash:PBKDF2_HASH},km,256);return Array.from(new Uint8Array(bits)).map(b=>b.toString(16).padStart(2,'0')).join('');}
// backward-compat (keep for confirmReset sha256 reference, will also be upgraded)


let FB = null; // Firebase app instance
let DB = null; // Database reference
let ROOM_ID = ''; // Shared room ID
let syncUnsubscribers = [];
let isSyncing = false; // unified sync flag (v42: deduplicated — was split into isSyncing + _isSyncActive)
let lastSyncAt = 0;
let syncEnabled = false;
let autoLockTimer = null;
const AUTO_LOCK_MS = 5 * 60 * 1000;

// ── SYNC STATE v42 ─────────────────────────────────────
// v42 FIX: _isSyncActive unified with isSyncing (was duplicated)
Object.defineProperty(window, '_isSyncActive', {
  get(){ return isSyncing; },
  set(v){ isSyncing = v; }
});
let _syncDestroyed = false;
let _pushDebounceTimer = null;
let _cloudReconnectTimer = null;
let _cloudReconnectDelay = 4000;
let _cloudReconnectCount = 0;   // jumlah retry berturut-turut
const _MAX_RECONNECT = 12;      // stop auto-retry setelah ini
let _heartbeatTimer = null;
let _healthCheckTimer = null;
let _isOnline = navigator.onLine !== false;
let _syncRetryQueue = false;    // ada antrian push yang belum terkirim saat offline
let _listenerActive = false;    // listener realtime sudah terpasang

// ── NETWORK DETECTION ──────────────────────────────────
window.addEventListener('online', ()=>{
  _isOnline = true;
  console.log('[Sync v44] Internet ONLINE');
  if(syncEnabled && DB && ROOM_ID && !_syncDestroyed){
    setSyncStatus('syncing');
    if(_syncRetryQueue){ _syncRetryQueue=false; _doPush('back-online'); }
    if(!_listenerActive){ _cloudReconnectDelay=1500; _cloudReconnectCount=0; cloudListen(); }
  }
});
window.addEventListener('offline', ()=>{
  _isOnline = false;
  _listenerActive = false;
  console.log('[Sync v44] Internet OFFLINE');
  setSyncStatus('err','📡 Tidak ada koneksi internet');
});

// ── HASH FUNCTION (SHA-256 via Web Crypto) ──
async function sha256(str){
  const buf = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(str));
  return Array.from(new Uint8Array(buf)).map(b=>b.toString(16).padStart(2,'0')).join('');
}

// ── SECURE STORAGE: Wrap LS with encrypted PIN storage ──
hybridStorage.setInvalidateHook((k)=>{
  if(k==='txs'||k==='akun'||k==='cfg'){
    if(typeof _clearSaldoCache==='function')_clearSaldoCache();
    _cycleTxCache.invalidate();
  }
});
const LS = {
  g(k){return hybridStorage.g(k);},
  saveFoto(txId, b64){hybridStorage.saveFoto(txId, b64);},
  loadFoto(txId){return hybridStorage.loadFoto(txId);},
  delFoto(txId){hybridStorage.delFoto(txId);},
  clearFotos(){return hybridStorage.clearAllFotos();},
  s(k,v){
    try{
      hybridStorage.s(k,v);
    }catch(e){
      console.warn('LS write fail',e);
      if(e&&(e.name==='QuotaExceededError'||e.code===22||e.name==='NS_ERROR_DOM_QUOTA_REACHED')){
        if(typeof toast==='function') toast('⚠️ Penyimpanan HP hampir penuh! Data mungkin tidak tersimpan.',4500);
      }
    }
    if(k==='txs'||k==='akun'){
      if(typeof _clearSaldoCache==='function') _clearSaldoCache();
      _cycleTxCache.invalidate();
    }
  },
  d(k,v){hybridStorage.d(k,v);}
};
// [v37 FIX-05] DB versioning
const APP_DB_VERSION=2;
function runMigrations(){const v=parseInt(LS.g('db_version')||'1');if(v<2){/* pw/pin migration is lazy on login */}LS.s('db_version',APP_DB_VERSION);}

// ════════════════════════════════════════════════════════
// ☁️  CLOUD SYNC ENGINE v41 — Bulletproof Firebase Sync
// ════════════════════════════════════════════════════════

const SYNC_KEYS = ['txs','akun','kat','budget','budgetHistory','tabungan','anggota','hutang','belanja','tagihan','aset','aksiCepatAktif']; // v73: tambah aksiCepatAktif agar quick actions sinkron antar HP


// ── STATUS UI ─────────────────────────────────────────
let _statusTimer=null;
let _lastSyncTime=0; // untuk tampilkan "X detik lalu"
let _syncAgeTimer=null;

// ── SYNC SUCCESS BADGE (kanan atas) ──
let _syncBadgeTimer=null;
function showSyncSuccessBadge(msg){
  const badge=document.getElementById('syncSuccessBadge');
  const txt=document.getElementById('syncSuccessTxt');
  if(!badge||!txt)return;
  // v43 FIX: sembunyikan inputGuardToast supaya tidak bertabrakan
  const guardEl=document.getElementById('inputGuardToast');
  if(guardEl){ clearTimeout(guardEl._hideTimer); guardEl.style.transform='translateX(-50%) translateY(-120px)'; }
  clearTimeout(_syncBadgeTimer);
  txt.textContent=msg||'✓ Berhasil di Sync';
  badge.classList.add('show');
  _syncBadgeTimer=setTimeout(()=>{badge.classList.remove('show');},3500);
}

function _syncAgeText(){
  if(!_lastSyncTime)return'';
  const secs=Math.floor((Date.now()-_lastSyncTime)/1000);
  if(secs<10)return' · baru saja';
  if(secs<60)return' · '+secs+'d lalu';
  const mins=Math.floor(secs/60);
  if(mins<60)return' · '+mins+'m lalu';
  return' · '+Math.floor(mins/60)+'j lalu';
}

// v42: track last remote editor info
let _lastRemoteEditor = '';
let _lastRemoteDevice = '';

function setSyncStatus(status,txt,opts){
  const bar=document.getElementById('syncBar'),dot=document.getElementById('cloudDot'),
        label=document.getElementById('cloudTxt'),badge=document.getElementById('cloudBadge'),
        btn=document.getElementById('cloudRefreshBtn');
  if(!bar||!dot||!label||!badge)return;
  clearTimeout(_statusTimer);
  clearInterval(_syncAgeTimer);
  bar.className='sync-bar'; dot.className='cloud-dot'; badge.className='cloud-badge show';
  if(btn)btn.style.display='none';
  if(status==='syncing'){
    bar.classList.add('syncing'); dot.classList.add('sync'); label.textContent='⏳ Menyinkron...';
  }else if(status==='ok'){
    _lastSyncTime=Date.now();
    bar.classList.add('ok'); dot.classList.add('on');
    const jam=new Date().toLocaleTimeString('id-ID',{hour:'2-digit',minute:'2-digit'});
    // v42: tampilkan info device terakhir edit jika beda dari diri sendiri
    let deviceInfo='';
    if(opts&&opts.updatedBy&&opts.updatedBy!==S.config.deviceId){
      const shortId=opts.updatedBy.replace(/^dev_\d+_/,'').slice(0,6);
      deviceInfo=` · dari perangkat lain (${shortId})`;
      _lastRemoteEditor=shortId;
    }
    const base=txt||('✓ Tersinkron '+jam+deviceInfo);
    label.textContent=base;
    // Tampilkan badge
    showSyncSuccessBadge('✓ Berhasil di Sync');
    _syncAgeTimer=setInterval(()=>{
      const el=document.getElementById('cloudTxt');
      if(el)el.textContent=base+_syncAgeText();
    },15000);
    _statusTimer=setTimeout(()=>{ bar.className='sync-bar'; badge.className='cloud-badge'; clearInterval(_syncAgeTimer); },8000);
  }else if(status==='err'){
    bar.classList.add('err'); dot.classList.add('err');
    label.textContent=txt||'❌ Gagal sync';
    if(btn)btn.style.display='inline';
  }else{
    badge.className='cloud-badge';
  }
}

// ════════════════════════════════════════════════════════
// ☁️  CLOUD SYNC v85 — Firestore + Firebase Auth (email/password)
//  Data: rooms/{roomId}/{txs|akun|kat|...|fotos}/{id}  · 1 dokumen per item
//  Offline: Firestore persistence = antrean tulis. Konflik: per dokumen (server menang terakhir).
// ════════════════════════════════════════════════════════
let _fs=null,_auth=null,_fsReady=false,_fsUnsubs=[],_snapMap={},_fotoSync={},_fotoBusy={},_delMap={},_dirtyMap={},_syncedIds={},_bhMeta={},_aksiMeta={dirty:false,updatedAt:0},_pushPending=false,_pushInFlight=null,_pushQueued=false,_listenGen=0,_renderT=null,_persistTried=false,_syncPermDenied=false,_permRecoverTried=false;
try{_fotoSync=JSON.parse(localStorage.getItem('ukp_fotoSync')||'{}')||{};}catch(e){}
try{_delMap=JSON.parse(localStorage.getItem('ukp_tombstones')||'{}')||{};}catch(e){}
try{_dirtyMap=JSON.parse(localStorage.getItem('ukp_dirtyMap')||'{}')||{};}catch(e){}
try{_bhMeta=JSON.parse(localStorage.getItem('ukp_bhMeta')||'{}')||{};}catch(e){}
try{_aksiMeta=Object.assign({dirty:false,updatedAt:0},JSON.parse(localStorage.getItem('ukp_aksiMeta')||'{}')||{});}catch(e){}
const FS_COLS=[..._FS_COLS_IMPORT];
const _TS=()=>firebase.firestore.FieldValue.serverTimestamp();
function _saveFotoSync(){try{localStorage.setItem('ukp_fotoSync',JSON.stringify(_fotoSync));}catch(e){}}
function _saveDelMap(){try{localStorage.setItem('ukp_tombstones',JSON.stringify(_delMap));}catch(e){}}
function _saveDirtyMap(){try{localStorage.setItem('ukp_dirtyMap',JSON.stringify(_dirtyMap));}catch(e){}}
function _saveBhMeta(){try{localStorage.setItem('ukp_bhMeta',JSON.stringify(_bhMeta));}catch(e){}}
function _saveAksiMeta(){try{localStorage.setItem('ukp_aksiMeta',JSON.stringify(_aksiMeta));}catch(e){}}
function _loadSyncedIds(rid){
  if(!rid)return {};
  try{return JSON.parse(localStorage.getItem('ukp_syncedIds_'+rid)||'{}')||{};}catch(e){return {};}
}
function _saveSyncedIds(rid){
  if(!rid)return;
  try{localStorage.setItem('ukp_syncedIds_'+rid,JSON.stringify(_syncedIds||{}));}catch(e){}
}
function _dedupeCol(k){
  if(!Array.isArray(S[k]))return false;
  const res=_dedupeRecordsById(S[k]);
  if(res.changed)S[k]=res.items;
  return res.changed;
}
function _cfgOk(){return !!(window.FIREBASE_CONFIG&&window.FIREBASE_CONFIG.apiKey);}
function _rc(){return _fs.collection('rooms').doc(ROOM_ID);}
function _devId(){return (S.config&&S.config.deviceId)||getOrCreateDeviceId();}
function _clean(o){return JSON.parse(JSON.stringify(o,(k,v)=>v===undefined?null:v));}
function _cj(o){return JSON.stringify(o,(k,v)=>v&&typeof v==='object'&&!Array.isArray(v)?Object.keys(v).sort().reduce((a,x)=>(a[x]=v[x],a),{}):v);}
function _strip(t){const {fotoUrl,foto,_u,_by,...r}=t;return r;}
function _rand(n,al){const a=new Uint32Array(n);crypto.getRandomValues(a);return Array.from(a,x=>al[x%al.length]).join('');}
function _ensureIds(k){if(!Array.isArray(S[k]))return;let ch=_dedupeCol(k);S[k].forEach(it=>{if(it&&typeof it==='object'){const rawId=it.id===undefined||it.id===null?'':String(it.id);if(!rawId||rawId.length>128||/[\/\\]/.test(rawId)){it.id='i'+Date.now().toString(36)+_rand(5,'abcdefghijklmnopqrstuvwxyz0123456789');ch=true;}}});if(ch)_origLSs(k,S[k]);}
let _lastRemoteToastAt=0,_pendingSyncCols=new Set();
function _scheduleRender(sourceCol){
  if(sourceCol)_pendingSyncCols.add(sourceCol);
  clearTimeout(_renderT);
  _renderT=setTimeout(()=>{
    const cols=Array.from(_pendingSyncCols);
    _pendingSyncCols.clear();
    try{if(typeof _clearSaldoCache==='function')_clearSaldoCache();_cycleTxCache.invalidate();renderAll();}catch(e){console.warn(e);}
    const now=Date.now();
    if(now-_lastRemoteToastAt>=5000){
      _lastRemoteToastAt=now;
      const hasTx=cols.includes('txs');
      toast(hasTx?'🔄 Transaksi diperbarui dari perangkat lain':'🔄 Data diperbarui dari perangkat lain');
    }
  },220);
}
function _errMsg(e){const c=(e&&e.code)||'';
  if(c.includes('permission-denied'))return '⛔ Akses ditolak — login ulang / gabung room';
  if(c.includes('unavailable')||c.includes('network'))return '📡 Offline — perubahan diantre';
  if(c.includes('resource-exhausted'))return '📦 Kuota Firestore habis';
  return '❌ '+((e&&e.message)||'Gagal sync');}

function _waitFirebaseReady(ms=10000){
  if(typeof window._loadLib==='function'&&!window.__fbSdkFailed){try{window._loadLib('firebase');}catch(e){}}
  return new Promise(res=>{
  const ok=()=>typeof firebase!=='undefined'&&firebase.auth&&firebase.firestore&&!window.__fbSdkFailed;
  if(ok())return res(true);const t0=Date.now();
  const p=setInterval(()=>{if(ok()){clearInterval(p);res(true);}else if(Date.now()-t0>=ms){clearInterval(p);res(false);}},150);});}

async function initFirebase(){
  if(!_cfgOk())throw new Error('firebase-config.js belum diisi');
  if(!_fs){
    if(!firebase.apps.length)firebase.initializeApp(window.FIREBASE_CONFIG);
    _auth=firebase.auth();_fs=firebase.firestore();
    if(!_persistTried){
      _persistTried=true;
      try{
        await Promise.race([
          _fs.enablePersistence({synchronizeTabs:true}),
          new Promise(r=>setTimeout(r,1500))
        ]);
      }catch(e){console.warn('[Sync] persistence nonaktif:',e.code);}
    }
  }
  DB=_fs;
  await new Promise(res=>{const t=setTimeout(res,3000);const u=_auth.onAuthStateChanged(()=>{clearTimeout(t);u();res();});});
  return _auth.currentUser;
}

// ── PUSH (diff lokal → Firestore) ─────────────────────
function schedulePush(reason){
  if(!syncEnabled||!_fs||!ROOM_ID||_syncDestroyed)return;
  clearTimeout(_pushDebounceTimer);
  _pushDebounceTimer=setTimeout(()=>_doPush(reason).catch(()=>{}),400);
}
function _shrink(src){return new Promise(res=>{
  const MAX=700000;if(src.length<=MAX)return res(src);
  const im=new Image();im.onload=()=>{let sc=Math.min(1,1280/Math.max(im.width,im.height)),q=.7,out=src;const c=document.createElement('canvas');
    for(let i=0;i<5;i++){c.width=Math.round(im.width*sc);c.height=Math.round(im.height*sc);c.getContext('2d').drawImage(im,0,0,c.width,c.height);out=c.toDataURL('image/jpeg',q);if(out.length<=MAX)break;sc*=.8;q=Math.max(.4,q-.1);}
    res(out.length<=MAX?out:null);};
  im.onerror=()=>res(null);im.src=src;});}

async function _doPush(reason){
  if(!syncEnabled||!_fs||!ROOM_ID||_syncDestroyed)return;
  if(!_fsReady){_pushPending=true;return;}
  if(_pushInFlight){_pushQueued=true;return _pushInFlight;}
  clearTimeout(_pushDebounceTimer);
  const run=(async()=>{
    const pushRoomId=ROOM_ID;
    const ops=[];
    FS_COLS.forEach(k=>{
      const m=_snapMap[k]||(_snapMap[k]={}),seen={};
      if(k==='budgetHistory'){
        const bh=(S.budgetHistory&&typeof S.budgetHistory==='object'&&!Array.isArray(S.budgetHistory))?S.budgetHistory:{};
        Object.keys(bh).forEach(ym=>{
          if(!ym||!Array.isArray(bh[ym]))return;
          const id=String(ym);seen[id]=1;
          const payload=_clean({id,items:bh[ym]});
          const j=_cj(payload);
          if(m[id]!==j){
            const updAt=_bhMeta[id]||Date.now();
            _bhMeta[id]=updAt;
            ops.push({k,id,j,ref:_rc().collection(k).doc(id),data:Object.assign({},payload,{updatedAt:updAt,_u:_TS(),_by:_devId()})});
          }
        });
        Object.keys(m).forEach(id=>{if(!seen[id])ops.push({k,id,del:true,ref:_rc().collection(k).doc(id)});});
        return;
      }
      _ensureIds(k);
      (S[k]||[]).forEach(it=>{
        if(!it||typeof it!=='object')return;
        const id=String(it.id);seen[id]=1;
        const d=_clean(_strip(it)),j=_cj(d);
        if(m[id]!==j)ops.push({k,id,j,ref:_rc().collection(k).doc(id),data:Object.assign({},d,{_u:_TS(),_by:_devId()})});
      });
      Object.keys(m).forEach(id=>{if(!seen[id]){
        ops.push({k,id,del:true,ref:_rc().collection(k).doc(id)});
        if(k==='txs'&&_fotoSync[id]){ops.push({k:'_f',id,del:true,ref:_rc().collection('fotos').doc(id)});delete _fotoSync[id];_saveFotoSync();}
      }});
    });
    const aj=_cj(S.aksiCepatAktif||[]);
    const shouldPushAksi=_snapMap._aksi!==aj&&(_aksiMeta.dirty||!_snapMap._aksiHasServerDoc);
    if(shouldPushAksi){
      const aksiUpdAt=_aksiMeta.updatedAt||Date.now();
      _aksiMeta.updatedAt=aksiUpdAt;
      ops.push({k:'_aksi',j:aj,ref:_rc().collection('settings').doc('aksiCepat'),data:{list:_clean(S.aksiCepatAktif||[]),updatedAt:aksiUpdAt,_u:_TS(),_by:_devId()}});
    }

    // foto: upload yang baru/berubah (async, tidak memblokir)
    (S.txs||[]).forEach(t=>{
      const id=String(t.id),f=t.fotoUrl||LS.loadFoto(t.id);
      if(!f||!f.startsWith('data:'))return;
      const sig=f.length+':'+f.slice(-24);
      if(_fotoSync[id]===sig||_fotoBusy[id]===sig)return;
      _fotoBusy[id]=sig;
      (async()=>{try{
        const data=await _shrink(f);if(!data){toast('⚠️ Foto terlalu besar untuk disinkronkan');return;}
        await _rc().collection('fotos').doc(id).set({data,_u:_TS(),_by:_devId()});
        _fotoSync[id]=sig;_saveFotoSync();
      }catch(e){console.warn('[Sync] foto gagal',id,e.message);}finally{delete _fotoBusy[id];}})();
    });

    if(!ops.length){return;}
    const jobs=[];
    for(let i=0;i<ops.length;i+=450){
      const ch=ops.slice(i,i+450),b=_fs.batch();
      ch.forEach(o=>o.del?b.delete(o.ref):b.set(o.ref,o.data));
      ch.forEach(o=>{ // optimistik untuk diff berikutnya; tombstone/dirtyMap dibersihkan hanya setelah server commit!
        if(o.k==='_aksi'){_snapMap._aksi=o.j;_snapMap._aksiHasServerDoc=true;}
        else if(o.k==='_f')return;
        else if(o.del){delete _snapMap[o.k][o.id];}
        else _snapMap[o.k][o.id]=o.j;
      });
      jobs.push(b.commit().then(()=>{
        if(ROOM_ID!==pushRoomId)return;
        const committedAt=Date.now();
        let dirtyChanged=false,delChanged=false,syncedChanged=false,aksiChanged=false;
        ch.forEach(o=>{
          if(o.k==='_aksi'){
            _aksiMeta.dirty=false;aksiChanged=true;
            return;
          }
          if(o.k==='_f')return;
          if(o.del){
            if(_delMap[o.k]&&_delMap[o.k][o.id]){delete _delMap[o.k][o.id];delChanged=true;}
            if(_dirtyMap[o.k]&&_dirtyMap[o.k][o.id]){delete _dirtyMap[o.k][o.id];dirtyChanged=true;}
            if(_syncedIds[o.k]&&_syncedIds[o.k][o.id]){delete _syncedIds[o.k][o.id];syncedChanged=true;}
          }else{
            if(_dirtyMap[o.k]&&_dirtyMap[o.k][o.id]){delete _dirtyMap[o.k][o.id];dirtyChanged=true;}
            (_syncedIds[o.k]||(_syncedIds[o.k]={}))[o.id]=committedAt;syncedChanged=true;
          }
        });
        if(delChanged)_saveDelMap();
        if(dirtyChanged)_saveDirtyMap();
        if(syncedChanged)_saveSyncedIds(pushRoomId);
        if(aksiChanged)_saveAksiMeta();
      }).catch(e=>{
        ch.forEach(o=>{if(o.k==='_aksi')_snapMap._aksi=null;else if(o.k==='_f')return;else if(o.del)_snapMap[o.k][o.id]='?';else delete _snapMap[o.k][o.id];});
        throw e;}));
    }
    _saveBhMeta();
    setSyncStatus('syncing');
    try{
      const r=await Promise.race([Promise.all(jobs),new Promise(res=>setTimeout(()=>res('queued'),8000))]);
      const now=Date.now();lastSyncAt=now;_lastLocalChange=now;
      try{localStorage.setItem('ukp_lastSync',String(now));}catch(e){}
      const jam=new Date(now).toLocaleTimeString('id-ID',{hour:'2-digit',minute:'2-digit'});
      if(r==='queued'){setSyncStatus('ok','⏳ Diantre (offline) '+jam);}
      else{setSyncStatus('ok','✓ Tersinkron '+jam);showSyncSuccessBadge('✓ Berhasil di Sync');}
      console.log('[Sync v85] push',reason,ops.length,'op');
    }catch(e){
      console.error('[Sync v85] push gagal:',e.code,e.message);
      if((e.code||'').includes('permission')){
        _syncPermDenied=true;
        if(typeof renderMore==='function'&&document.getElementById('pMore')?.classList.contains('active'))renderMore();
      }
      setSyncStatus('err',_errMsg(e));
      if(!(e.code||'').includes('permission'))setTimeout(()=>{if(syncEnabled&&_fsReady)_doPush('retry').catch(()=>{});},10000);
      throw e;
    }
  })();
  _pushInFlight=run;
  try{
    return await run;
  }finally{
    if(_pushInFlight===run)_pushInFlight=null;
    if(_pushQueued&&syncEnabled&&_fsReady&&!_syncDestroyed){
      _pushQueued=false;
      setTimeout(()=>{if(syncEnabled&&_fsReady&&!_syncDestroyed)_doPush('queued-followup').catch(()=>{});},50);
    }else{
      _pushQueued=false;
    }
  }
}
function cloudPush(reason){return _doPush(reason);}

// ── LISTEN (Firestore → lokal) ────────────────────────
function _listenErr(e){
  const code=(e&&e.code)||'';
  if(code.includes('permission-denied')){
    console.warn('[Sync v85] listener permission-denied:',e.message);
    _syncPermDenied=true;
    setSyncStatus('err',_errMsg(e));
    return;
  }
  console.error('[Sync v85] listener:',code,e&&e.message);
  setSyncStatus('err',_errMsg(e));
}
function _applyCol(k,snap){
  const m=_snapMap[k]||(_snapMap[k]={});
  const isFromCache=!!(snap.metadata&&snap.metadata.fromCache);
  let ch=false,dirtyChanged=false,syncedChanged=false,delChanged=false;
  if(!isFromCache&&Array.isArray(snap.docs)){
    const fresh={};
    snap.docs.forEach(d=>{
      if(!d.metadata.hasPendingWrites){
        const raw=d.data()||{};
        if(k==='budgetHistory'){
          const items=Array.isArray(raw.items)?_clean(raw.items):[];
          fresh[d.id]=_cj(_clean({id:d.id,items}));
        }else{
          const item=_clean(_strip(raw));
          if(item.id===undefined||item.id===null||item.id===''){
            item.id=/^\d+$/.test(d.id)&&Number.isSafeInteger(Number(d.id))?Number(d.id):d.id;
          }
          fresh[d.id]=_cj(item);
        }
      }else if(m[d.id]){
        fresh[d.id]=m[d.id];
      }
    });
    _snapMap[k]=fresh;
  }
  const snapMapRef=_snapMap[k];
  if(k==='budgetHistory'){
    if(!S.budgetHistory||typeof S.budgetHistory!=='object'||Array.isArray(S.budgetHistory))S.budgetHistory={};
    let bhKeepLocal=false;
    snap.docChanges().forEach(c=>{
      const d=c.doc;if(d.metadata.hasPendingWrites)return;
      const id=d.id;
      if(c.type==='removed'){
        if(S.budgetHistory[id]!==undefined&&!_shouldKeepLocalOnRemoteDelete({dirtyAt:_dirtyMap.budgetHistory?.[id],syncedAt:_syncedIds.budgetHistory?.[id]})){
          delete S.budgetHistory[id];delete _bhMeta[id];
          if(_syncedIds.budgetHistory&&_syncedIds.budgetHistory[id]){delete _syncedIds.budgetHistory[id];syncedChanged=true;}
          ch=true;
        }
        delete snapMapRef[id];return;
      }
      const raw=d.data()||{};
      const merged=_mergeDocWithDirtyState({
        localItem:S.budgetHistory[id]!==undefined?{updatedAt:_bhMeta[id]||0}:null,
        remoteItem:{updatedAt:raw.updatedAt||0},
        remoteServerTs:raw._u,
        isLocallyDirty:!!(_dirtyMap.budgetHistory&&_dirtyMap.budgetHistory[id]),
        wasPreviouslySynced:!!(_syncedIds.budgetHistory&&_syncedIds.budgetHistory[id])
      });
      if(merged.action==='keep_local'){bhKeepLocal=true;return;}
      const items=Array.isArray(raw.items)?_clean(raw.items):[];
      const payload=_clean({id,items});
      const j=_cj(payload);snapMapRef[id]=j;
      const remoteTs=Math.max(_toEpochMs(raw.updatedAt),_toEpochMs(raw._u),1);
      _bhMeta[id]=remoteTs;
      (_syncedIds.budgetHistory||(_syncedIds.budgetHistory={}))[id]=remoteTs;syncedChanged=true;
      if(_dirtyMap.budgetHistory&&_dirtyMap.budgetHistory[id]){delete _dirtyMap.budgetHistory[id];dirtyChanged=true;}
      const cur=Array.isArray(S.budgetHistory[id])?_clean(S.budgetHistory[id]):null;
      if(!cur||_cj({id,items:cur})!==j){S.budgetHistory[id]=items;ch=true;}
    });
    if(syncedChanged)_saveSyncedIds(ROOM_ID);
    if(dirtyChanged)_saveDirtyMap();
    if(ch){
      lastSyncAt=Date.now();
      try{localStorage.setItem('ukp_lastSync',String(lastSyncAt));}catch(e){}
      _saveBhMeta();_origLSs('budgetHistory',S.budgetHistory);
      if(_fsReady)_scheduleRender('budgetHistory');
    }
    if(bhKeepLocal&&_fsReady)schedulePush(k);
    return;
  }
  if(!Array.isArray(S[k]))S[k]=[];
  if(_dedupeCol(k))ch=true;
  let keepLocalPushNeeded=false;
  snap.docChanges().forEach(c=>{
    const d=c.doc;if(d.metadata.hasPendingWrites)return;
    const id=d.id;
    const i=S[k].findIndex(x=>x&&String(x.id)===id);
    if(c.type==='removed'){
      if(i>=0){
        if(_shouldKeepLocalOnRemoteDelete({dirtyAt:_dirtyMap[k]?.[id],syncedAt:_syncedIds[k]?.[id]})){
          keepLocalPushNeeded=true;return;
        }
        S[k].splice(i,1);ch=true;
        if(k==='txs')LS.delFoto(id);
      }
      if(_syncedIds[k]&&_syncedIds[k][id]){delete _syncedIds[k][id];syncedChanged=true;}
      delete snapMapRef[id];return;
    }
    const raw=d.data()||{};
    const item=_clean(_strip(raw));
    if(item.id===undefined||item.id===null||item.id===''){
      item.id=/^\d+$/.test(id)&&Number.isSafeInteger(Number(id))?Number(id):id;
    }
    const j=_cj(item);snapMapRef[id]=j;
    const syncStamp=Math.max(_toEpochMs(raw.updatedAt),_toEpochMs(raw._u),Date.now());
    if(i>=0){
      const old=S[k][i];
      const merged=_mergeDocWithDirtyState({
        localItem:old,
        remoteItem:item,
        remoteServerTs:raw._u,
        isLocallyDirty:!!(_dirtyMap[k]&&_dirtyMap[k][id]),
        wasPreviouslySynced:!!(_syncedIds[k]&&_syncedIds[k][id])
      });
      if(merged.action==='keep_local'){keepLocalPushNeeded=true;return;}
      (_syncedIds[k]||(_syncedIds[k]={}))[id]=syncStamp;syncedChanged=true;
      if(_dirtyMap[k]&&_dirtyMap[k][id]){delete _dirtyMap[k][id];dirtyChanged=true;}
      if(_cj(_clean(_strip(old)))!==j){S[k][i]=(k==='txs'&&old.fotoUrl)?Object.assign({},item,{fotoUrl:old.fotoUrl}):item;ch=true;}
    }else{
      const delTs=_delMap[k]?.[id];
      if(_shouldKeepDeletedTombstone(delTs,raw.updatedAt,raw._u)){
        keepLocalPushNeeded=true;
        return;
      }
      if(_delMap[k]&&_delMap[k][id]){delete _delMap[k][id];delChanged=true;}
      (_syncedIds[k]||(_syncedIds[k]={}))[id]=syncStamp;syncedChanged=true;
      if(_dirtyMap[k]&&_dirtyMap[k][id]){delete _dirtyMap[k][id];dirtyChanged=true;}
      S[k].push(item);ch=true;
      if(_fsReady&&k==='txs'&&raw._by&&raw._by!==_devId()&&typeof window._onPartnerTxSynced==='function'){
        const txEpoch=Math.max(_toEpochMs(raw.createdAt),_toEpochMs(raw._u));
        if(!txEpoch||(Date.now()-txEpoch)<5*60*1000){
          const actor=(item.anggotaId&&S.anggota.find(a=>_sameId(a.id,item.anggotaId))?.nama)||'Pasangan';
          const jenis=item.tipe==='pemasukan'?'masuk':'keluar';
          const jumlahNum=Math.max(0,Math.round(Number(item.jumlah)||0));
          const formattedRp='Rp '+new Intl.NumberFormat('id-ID').format(jumlahNum);
          const deskTxt=String(item.desk||'').replace(/[\r\n]+/g,' ').trim().slice(0,80);
          window._onPartnerTxSynced({
            notification:{
              title:`${actor} mencatat ${jenis==='masuk'?'pemasukan':'pengeluaran'}`,
              body:deskTxt?`${deskTxt} · ${formattedRp}`:formattedRp,
            },
            data:{
              senderDevice:String(raw._by),
              source:'firestore_rt',
            },
          });
        }
      }
    }
  });
  if(delChanged)_saveDelMap();
  if(dirtyChanged)_saveDirtyMap();
  if(syncedChanged)_saveSyncedIds(ROOM_ID);
  if(ch){
    if(k==='txs')S.txs.forEach(t=>{if(!t.fotoUrl){const f=LS.loadFoto(t.id);if(f)t.fotoUrl=f;}});
    lastSyncAt=Date.now();
    try{localStorage.setItem('ukp_lastSync',String(lastSyncAt));}catch(e){}
    _origLSs(k,S[k]);
    if(_fsReady)_scheduleRender(k);
  }
  if(keepLocalPushNeeded&&_fsReady)schedulePush(k);
}
function _reconcileRoomAfterServerSnapshot(roomId){
  if(!roomId||roomId!==ROOM_ID)return false;
  const hasRemoteRoomData=FS_COLS.some(k=>Object.keys(_snapMap[k]||{}).length>0)||!!_snapMap._aksiHasServerDoc;
  let anyChanged=false,syncedChanged=false;
  FS_COLS.forEach(k=>{
    const m=_snapMap[k]||{};
    if(k==='budgetHistory'){
      if(!S.budgetHistory||typeof S.budgetHistory!=='object'||Array.isArray(S.budgetHistory))return;
      let bhChanged=false;
      Object.keys(S.budgetHistory).forEach(ym=>{
        if(m[ym]!==undefined)return;
        const syncedAt=_syncedIds.budgetHistory&&_syncedIds.budgetHistory[ym];
        const dirtyAt=_dirtyMap.budgetHistory&&_dirtyMap.budgetHistory[ym];
        if(syncedAt&&!_shouldKeepLocalOnRemoteDelete({dirtyAt,syncedAt})){
          delete S.budgetHistory[ym];delete _bhMeta[ym];
          delete _syncedIds.budgetHistory[ym];
          bhChanged=true;syncedChanged=true;anyChanged=true;
        }
      });
      if(bhChanged){_saveBhMeta();_origLSs('budgetHistory',S.budgetHistory);}
      return;
    }
    const remoteIds=new Set(Object.keys(m));
    const rec=_reconcileCollectionAgainstServer({
      col:k,
      localItems:Array.isArray(S[k])?S[k]:[],
      remoteIds,
      syncedIds:_syncedIds[k]||{},
      dirtyIds:_dirtyMap[k]||{},
      hasRemoteRoomData
    });
    if(rec.changed){
      S[k]=rec.items;
      rec.removedIds.forEach(rid=>{
        if(_syncedIds[k]&&_syncedIds[k][rid]){delete _syncedIds[k][rid];syncedChanged=true;}
        if(k==='txs')LS.delFoto(rid);
      });
      _origLSs(k,S[k]);
      anyChanged=true;
    }
  });
  if(syncedChanged)_saveSyncedIds(roomId);
  if(anyChanged){
    try{if(typeof _clearSaldoCache==='function')_clearSaldoCache();_cycleTxCache.invalidate();}catch(e){}
  }
  return anyChanged;
}
function _applyFotos(snap){
  let ch=false;
  snap.docChanges().forEach(c=>{
    const d=c.doc;if(d.metadata.hasPendingWrites)return;const id=d.id;
    const t=(S.txs||[]).find(x=>String(x.id)===id);
    if(c.type==='removed'){LS.delFoto(id);delete _fotoSync[id];if(t&&t.fotoUrl){delete t.fotoUrl;ch=true;}return;}
    const f=(d.data()||{}).data;if(!f)return;
    LS.saveFoto(id,f);_fotoSync[id]=f.length+':'+f.slice(-24);
    if(t&&t.fotoUrl!==f){t.fotoUrl=f;ch=true;}
  });
  _saveFotoSync();if(ch&&_fsReady)_scheduleRender('fotos');
}
function cloudListen(){
  _listenGen++;
  const gen=_listenGen;
  const listenRoomId=ROOM_ID;
  _fsUnsubs.forEach(u=>{try{u();}catch(e){}});_fsUnsubs=[];_fsReady=false;_listenerActive=false;_syncPermDenied=false;
  const firsts=[];
  let fatalPermErr=null;
  const handleErr=(e,onResolveFirst)=>{
    if(gen!==_listenGen)return;
    const code=(e&&e.code)||'';
    if(code.includes('permission-denied')){
      if(!fatalPermErr){
        fatalPermErr=e;
        _syncPermDenied=true;
        _listenErr(e);
        _fsUnsubs.forEach(u=>{try{u();}catch(_){}});
        _fsUnsubs=[];
        _fsReady=false;_listenerActive=false;syncEnabled=false;
      }
    }else{
      _listenErr(e);
    }
    if(onResolveFirst)onResolveFirst();
  };
  const watch=(ref,fn)=>firsts.push(new Promise(res=>{let first=true;
    const done=()=>{if(first){first=false;res();}};
    _fsUnsubs.push(ref.onSnapshot({includeMetadataChanges:true},s=>{
      if(gen!==_listenGen)return;
      fn(s);
      if(!s.metadata||!s.metadata.fromCache)done();
    },e=>handleErr(e,done)));}));
  FS_COLS.forEach(k=>watch(_rc().collection(k),s=>_applyCol(k,s)));
  watch(_rc().collection('settings').doc('aksiCepat'),d=>{
    if(d.metadata&&d.metadata.hasPendingWrites)return;
    if(!d.metadata||!d.metadata.fromCache)_snapMap._aksiHasServerDoc=d.exists;
    if(!d.exists)return;
    const raw=d.data()||{};
    const l=raw.list||[],j=_cj(l);_snapMap._aksi=j;
    const remoteTs=Math.max(_toEpochMs(raw.updatedAt),_toEpochMs(raw._u),1);
    const localTs=_aksiMeta.updatedAt||0;
    if(_aksiMeta.dirty&&localTs>remoteTs)return;
    _aksiMeta.dirty=false;_aksiMeta.updatedAt=remoteTs;_saveAksiMeta();
    if(j!==_cj(S.aksiCepatAktif||[])){S.aksiCepatAktif=l;_origLSs('aksiCepatAktif',l);if(_fsReady)_scheduleRender('aksiCepat');}});
  _fsUnsubs.push(_rc().collection('fotos').onSnapshot(_applyFotos,e=>handleErr(e)));
  let timedOut=false;
  let initialSnapshotsComplete=false;
  const allFirstsPromise=Promise.all(firsts).then(()=>{initialSnapshotsComplete=true;});
  const handleFatalPerm=async()=>{
    if(gen!==_listenGen)return;
    const u=_auth&&_auth.currentUser;
    if(u&&ROOM_ID&&!_permRecoverTried){
      _permRecoverTried=true;
      try{await u.getIdToken(true);}catch(_){}
      const access=await _verifyRoomAccessDetailed(u,ROOM_ID);
      if(gen!==_listenGen)return;
      if(access.status==='ok'){
        syncEnabled=true;_syncDestroyed=false;_syncPermDenied=false;
        return cloudListen();
      }
      if(access.status==='denied'){
        _stopSync();
        _origLSs('cloudCfg',null);
        _syncPermDenied=true;
        setSyncStatus('err','⛔ Akses room ditolak server — buka Sinkronisasi untuk gabung ulang');
        if(typeof renderMore==='function'&&document.getElementById('pMore')?.classList.contains('active'))renderMore();
        return;
      }
    }
    _fsReady=false;_listenerActive=false;syncEnabled=false;_syncPermDenied=true;
    setSyncStatus('err',_errMsg(fatalPermErr));
    if(typeof renderMore==='function'&&document.getElementById('pMore')?.classList.contains('active'))renderMore();
  };
  const waitMs=(navigator.onLine===false)?1500:12000;
  return Promise.race([
    allFirstsPromise.then(()=>'ready'),
    new Promise(r=>setTimeout(()=>{timedOut=true;r('timeout');},waitMs))
  ]).then(async(res)=>{
    if(gen!==_listenGen||_syncDestroyed||ROOM_ID!==listenRoomId)return;
    if(fatalPermErr){
      return handleFatalPerm();
    }
    if(res==='timeout'){
      _fsReady=true;_listenerActive=true;
      try{if(typeof _clearSaldoCache==='function')_clearSaldoCache();_cycleTxCache.invalidate();renderAll();}catch(e){}
      setSyncStatus('err',_isOnline?'⚠️ Koneksi lambat — menunggu sinkronisasi server...':'📡 Offline — perubahan diantre');
      allServerCatchup();
      return;
    }
    _reconcileRoomAfterServerSnapshot(listenRoomId);
    _permRecoverTried=false;_syncPermDenied=false;
    _fsReady=true;_listenerActive=true;
    try{if(typeof _clearSaldoCache==='function')_clearSaldoCache();_cycleTxCache.invalidate();renderAll();}catch(e){}
    const jam=new Date().toLocaleTimeString('id-ID',{hour:'2-digit',minute:'2-digit'});
    setSyncStatus('ok','✓ Tersinkron '+jam);
    if(_shouldAllowInitialPush({initialSnapshotsComplete,timedOut})){
      return _doPush('listen-ready').catch(()=>{});
    }
  });
  function allServerCatchup(){
    allFirstsPromise.then(()=>{
      if(gen!==_listenGen||_syncDestroyed||ROOM_ID!==listenRoomId||fatalPermErr)return;
      timedOut=false;
      _reconcileRoomAfterServerSnapshot(listenRoomId);
      _permRecoverTried=false;_syncPermDenied=false;
      _fsReady=true;_listenerActive=true;
      try{if(typeof _clearSaldoCache==='function')_clearSaldoCache();_cycleTxCache.invalidate();renderAll();}catch(e){}
      const jam=new Date().toLocaleTimeString('id-ID',{hour:'2-digit',minute:'2-digit'});
      setSyncStatus('ok','✓ Tersinkron '+jam);
      if(_shouldAllowInitialPush({initialSnapshotsComplete:true,timedOut:false})){
        _doPush('server-catchup').catch(()=>{});
      }
    }).catch(()=>{});
  }
}

// ── BOOT / START / STOP ───────────────────────────────
function _startSync(roomId){
  ROOM_ID=roomId;_syncDestroyed=false;syncEnabled=true;_snapMap={};_syncedIds=_loadSyncedIds(roomId);_syncPermDenied=false;_permRecoverTried=false;
  return cloudListen();
}
function _stopSync(){
  _listenGen++;
  _syncDestroyed=true;syncEnabled=false;_fsReady=false;_listenerActive=false;_syncPermDenied=false;_permRecoverTried=false;
  clearTimeout(_pushDebounceTimer);
  _fsUnsubs.forEach(u=>{try{u();}catch(e){}});_fsUnsubs=[];
  ROOM_ID='';lastSyncAt=0;_snapMap={};_syncedIds={};
}
function _getLocalUserRooms(uid){
  if(!uid)return [];
  try{
    const m=JSON.parse(localStorage.getItem('ukp_userRooms')||'{}')||{};
    return Array.isArray(m[uid])?m[uid].filter(Boolean):[];
  }catch(e){return [];}
}
function _addLocalUserRoom(uid,roomId){
  if(!uid||!roomId)return;
  try{
    const m=JSON.parse(localStorage.getItem('ukp_userRooms')||'{}')||{};
    const arr=(Array.isArray(m[uid])?m[uid]:[]).filter(x=>x&&x!==roomId);
    arr.unshift(roomId);
    m[uid]=arr.slice(0,10);
    localStorage.setItem('ukp_userRooms',JSON.stringify(m));
  }catch(e){}
}
async function _verifyRoomAccessDetailed(u,rid){
  if(!u||!_fs||!rid||/[\/\\]/.test(rid))return {status:'denied'};
  const getServerOrDefault=async(ref)=>{
    try{return await ref.get({source:'server'});}
    catch(e){
      const code=(e&&e.code)||'';
      if(code.includes('permission-denied')||code.includes('unauthenticated')){
        try{await u.getIdToken(true);return await ref.get({source:'server'});}
        catch(e2){throw e2;}
      }
      if(code.includes('unavailable')||code.includes('network')||code.includes('deadline-exceeded')||navigator.onLine===false){
        throw e;
      }
      throw e;
    }
  };
  let lastErr=null;
  try{
    const memSnap=await getServerOrDefault(_fs.collection('rooms').doc(rid).collection('members').doc(u.uid));
    if(memSnap.exists){
      const d=memSnap.data()||{};
      return {status:'ok',id:rid,role:d.role||'member'};
    }
  }catch(e){lastErr=e;}
  try{
    const roomSnap=await getServerOrDefault(_fs.collection('rooms').doc(rid));
    if(roomSnap.exists&&roomSnap.data()&&roomSnap.data().ownerUid===u.uid){
      try{
        await _fs.collection('rooms').doc(rid).collection('members').doc(u.uid)
          .set({role:'owner',uid:u.uid,email:u.email||'',joinedAt:_TS()});
      }catch(_){}
      return {status:'ok',id:rid,role:'owner'};
    }
  }catch(e){lastErr=e;}
  const code=(lastErr&&lastErr.code)||'';
  if(code.includes('unavailable')||code.includes('network')||code.includes('deadline-exceeded')||navigator.onLine===false){
    return {status:'offline'};
  }
  return {status:'denied'};
}
async function _verifyRoomAccess(u,rid){
  const res=await _verifyRoomAccessDetailed(u,rid);
  return res.status==='ok'?{id:res.id,role:res.role}:null;
}
async function _discoverUserRooms(u){
  if(!u||!_fs)return [];
  const candidates=[];
  const pushId=(id)=>{const s=String(id||'').trim();if(s&&!candidates.includes(s))candidates.push(s);};
  _getLocalUserRooms(u.uid).forEach(pushId);
  const queries=[];
  queries.push(_fs.collection('users').doc(u.uid).get().then(s=>{
    if(s.exists){const d=s.data()||{};if(d.lastRoomId)pushId(d.lastRoomId);if(Array.isArray(d.roomIds))d.roomIds.forEach(pushId);}
  }).catch(()=>{}));
  queries.push(_fs.collection('rooms').where('ownerUid','==',u.uid).get().then(snap=>{
    snap.forEach(d=>pushId(d.id));
  }).catch(()=>{}));
  queries.push(_fs.collectionGroup('members').where('uid','==',u.uid).get().then(snap=>{
    snap.forEach(d=>{const p=d.ref&&d.ref.parent&&d.ref.parent.parent;if(p&&p.id)pushId(p.id);});
  }).catch(()=>{}));
  if(u.email&&u.emailVerified){
    queries.push(_fs.collectionGroup('members').where('email','==',u.email).get().then(snap=>{
      snap.forEach(d=>{const p=d.ref&&d.ref.parent&&d.ref.parent.parent;if(p&&p.id)pushId(p.id);});
    }).catch(()=>{}));
  }
  await Promise.race([Promise.all(queries),new Promise(r=>setTimeout(r,4500))]);
  const checked=await Promise.all(candidates.slice(0,10).map(rid=>_verifyRoomAccess(u,rid)));
  const found=[];
  checked.forEach(r=>{
    if(r&&!found.some(x=>x.id===r.id)){
      found.push(r);
      _addLocalUserRoom(u.uid,r.id);
    }
  });
  return found;
}
function _pickPrimaryRoom(rooms){
  if(!Array.isArray(rooms)||!rooms.length)return null;
  return rooms.find(r=>r&&r.role==='owner')||rooms[0];
}
function _renderSavedRoomButtons(rooms,onPickFnName){
  if(!rooms||!rooms.length)return '';
  const safeFn=onPickFnName==='lgPickRoom'?'lgPickRoom':'cloudPickRoom';
  const title=rooms.length===1?'🏠 Room Keluarga Utama':'🏠 Room Keluarga Tersimpan';
  return '<div style="background:var(--surf2,#EEF2FF);border:1.5px solid var(--bdr2,#C7D2FE);border-radius:12px;padding:10px">'
    +'<div style="font-size:12px;font-weight:700;color:var(--txt2,#334);margin-bottom:8px">'+title+'</div>'
    +rooms.map(r=>'<button type="button" class="btn btn-p" style="width:100%;margin-top:6px;display:flex;align-items:center;justify-content:space-between;gap:8px;text-align:left" onclick="'+safeFn+'('+_jsArg(r.id)+')">'
      +'<span>Masuk Room <strong>'+esc(r.id)+'</strong></span>'
      +'<span style="font-size:11px;opacity:.85">'+(r.role==='owner'?'Pemilik':'Anggota')+' →</span>'
    +'</button>').join('')
  +'</div>';
}

async function bootCloud(){
  const cfg=LS.g('cloudCfg');
  if(!cfg||!cfg.roomId||!_cfgOk())return;
  setSyncStatus('syncing');
  if(!await _waitFirebaseReady(12000)){
    setSyncStatus('err','⚠️ Firebase SDK gagal load — cek internet');
    setTimeout(()=>{if(!syncEnabled)bootCloud();},30000);return;}
  let u;try{u=await initFirebase();}catch(e){setSyncStatus('err','❌ '+e.message);return;}
  if(!u){setSyncStatus('err','🔑 Login diperlukan — buka ☁️ Sinkronisasi');return;}
  if(cfg.uid&&cfg.uid!==u.uid){_origLSs('cloudCfg',null);setSyncStatus('offline');return;}
  try{await u.getIdToken(true);}catch(_){}
  const access=await _verifyRoomAccessDetailed(u,cfg.roomId);
  if(access.status==='denied'){
    _stopSync();
    _origLSs('cloudCfg',null);
    _syncPermDenied=true;
    setSyncStatus('err','⛔ Room tidak valid / bukan anggota — pilih room di Sinkronisasi');
    if(typeof renderMore==='function')renderMore();
    return;
  }
  if(access.status==='ok'&&access.role&&cfg.role!==access.role){
    _origLSs('cloudCfg',{...cfg,role:access.role});
  }
  _addLocalUserRoom(u.uid,cfg.roomId);
  lastSyncAt=parseInt(localStorage.getItem('ukp_lastSync')||'0')||0;
  _startSync(cfg.roomId);  // tidak di-await: UI tidak menunggu
}
async function refreshSync(){
  const cfg=LS.g('cloudCfg');
  const rid=ROOM_ID||(cfg&&cfg.roomId)||'';
  if(!rid){toast('⚠️ Sync belum aktif');showCloudSetup();return;}
  setSyncStatus('syncing');
  const u=_auth&&_auth.currentUser;
  if(!u){
    setSyncStatus('err','🔑 Sesi berakhir — silakan login ulang');
    toast('⚠️ Silakan login ulang');
    showCloudSetup();
    return;
  }
  try{await u.getIdToken(true);}catch(_){}
  const access=await _verifyRoomAccessDetailed(u,rid);
  if(access.status==='denied'){
    _stopSync();
    _origLSs('cloudCfg',null);
    _syncPermDenied=true;
    setSyncStatus('err','⛔ Akses room ditolak — gabung ulang pakai kode undangan');
    if(typeof renderMore==='function')renderMore();
    toast('⛔ Akses room ditolak — gabung ulang pakai kode undangan');
    showCloudSetup();
    return;
  }
  ROOM_ID=rid;_syncDestroyed=false;syncEnabled=true;_permRecoverTried=true;
  await cloudListen();
  if(_fsReady){
    toast('✅ Sync disambungkan ulang');
    if(typeof renderMore==='function')renderMore();
  }else{
    toast('⚠️ Gagal menyambungkan sync — cek koneksi atau gabung ulang room');
  }
}
function disableCloud(){
  _confirm('Matikan sinkronisasi cloud di HP ini?\n\nData lokal & akun tetap aman.',()=>{
    _stopSync();_origLSs('cloudCfg',null);closeSheet('ovGen');renderMore();
    toast('Sync dimatikan');setSyncStatus('offline');
  },{},{icon:'☁️',okLabel:'Matikan Sync'});
}
async function cloudSignOut(){
  _stopSync();_origLSs('cloudCfg',null);
  try{await _auth.signOut();}catch(e){}
  try{localStorage.removeItem(_LG_LOCAL);sessionStorage.removeItem(_LG_ROOM_SKIP);}catch(e){}
  closeSheet('ovGen');renderMore();setSyncStatus('offline');toast('Keluar akun');
  setTimeout(()=>showLogin('auth',_lgRefresh),250);
}

// ── AUTH + ROOM ───────────────────────────────────────
function _authMsg(e){const c=e.code||'';
  if(/invalid-credential|wrong-password|user-not-found/.test(c))return 'Email atau password salah';
  if(c.includes('email-already'))return 'Email sudah terdaftar — pakai Masuk';
  if(c.includes('weak-password'))return 'Password minimal 8 karakter';
  if(c.includes('invalid-email'))return 'Format email tidak valid';
  if(c.includes('network'))return 'Tidak ada koneksi internet';
  if(c.includes('too-many'))return 'Terlalu banyak percobaan, coba lagi nanti';
  return e.message||'Gagal';}
let _cloudAuthBusy=false,_cloudMode='in',_roomActionBusy=false;
function _cErr(m,ok){
  const el=document.getElementById('cErr');
  if(!el)return;
  el.textContent=m||'';
  el.style.color=ok?'var(--inc,#0a8f5b)':'var(--exp,#d33)';
}
function cloudTab(m){
  _cloudMode=m==='up'?'up':'in';
  const up=_cloudMode==='up';
  const tIn=document.getElementById('cTabIn'),tUp=document.getElementById('cTabUp');
  if(tIn){tIn.classList.toggle('on',!up);tIn.setAttribute('aria-selected',!up?'true':'false');}
  if(tUp){tUp.classList.toggle('on',up);tUp.setAttribute('aria-selected',up?'true':'false');}
  const p2Row=document.getElementById('cPass2Row'),p2=document.getElementById('cPass2');
  if(p2Row)p2Row.style.display=up?'block':'none';
  if(!up&&p2)p2.value='';
  const fg=document.getElementById('cForgot');if(fg)fg.style.display=up?'none':'block';
  const go=document.getElementById('cGo');if(go)go.textContent=up?'Daftar':'Masuk';
  const pass=document.getElementById('cPass');if(pass)pass.setAttribute('autocomplete',up?'new-password':'current-password');
  _cErr('');
}
function cloudToggleEye(){
  const p=document.getElementById('cPass'),p2=document.getElementById('cPass2'),btn=document.getElementById('cEye');
  if(!p)return;
  const sh=p.type==='password';
  p.type=sh?'text':'password';
  if(p2)p2.type=p.type;
  if(btn){
    btn.setAttribute('aria-pressed',sh?'true':'false');
    btn.setAttribute('aria-label',sh?'Sembunyikan password':'Tampilkan password');
  }
}
async function cloudForgot(){
  if(_cloudAuthBusy)return;
  const em=(document.getElementById('cEmail')?.value||'').trim();
  if(!/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(em)){_cErr('Isi email dulu, lalu tekan Lupa password');return;}
  const fg=document.getElementById('cForgot');
  _cloudAuthBusy=true;if(fg)fg.disabled=true;
  try{
    await _lgReady();
    await _auth.sendPasswordResetEmail(em);
    _cErr('Tautan reset dikirim ke '+em+'. Cek inbox/spam.',true);
  }catch(e){_cErr(_authMsg(e));}
  finally{_cloudAuthBusy=false;if(fg)fg.disabled=false;}
}
async function cloudLogin(reg){
  if(_cloudAuthBusy)return;
  const isReg=typeof reg==='boolean'?reg:(_cloudMode==='up');
  const em=(document.getElementById('cEmail')?.value||'').trim(),pw=document.getElementById('cPass')?.value||'';
  if(!em||!pw){const msg='Isi email & password';_cErr(msg);toast('⚠️ '+msg);return;}
  if(!/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(em)){const msg='Format email tidak valid';_cErr(msg);toast('⚠️ '+msg);return;}
  if(isReg){
    if(pw.length<8){const msg='Password minimal 8 karakter';_cErr(msg);toast('⚠️ '+msg);return;}
    const p2El=document.getElementById('cPass2');
    if(p2El&&pw!==p2El.value){const msg='Ulangi password tidak sama';_cErr(msg);toast('⚠️ '+msg);return;}
  }
  const btn=document.getElementById('cGo');
  _cloudAuthBusy=true;
  if(btn){btn.disabled=true;btn.textContent='Memproses…';}
  _cErr('');
  try{
    await _lgReady();
    isReg?await _auth.createUserWithEmailAndPassword(em,pw):await _auth.signInWithEmailAndPassword(em,pw);
    try{localStorage.removeItem(_LG_LOCAL);sessionStorage.removeItem(_LG_ROOM_SKIP);}catch(e){}
    const u=_auth.currentUser;
    const cfg=LS.g('cloudCfg');
    if(cfg&&cfg.roomId&&(!cfg.uid||(u&&cfg.uid===u.uid))){
      const access=u?await _verifyRoomAccessDetailed(u,cfg.roomId):{status:'ok'};
      if(access.status!=='denied'){
        _saveRoomCfg(cfg.roomId,true,access.role||cfg.role);
        toast('✅ Masuk — sinkronisasi aktif');
        return;
      }
      _origLSs('cloudCfg',null);
    }
    if(!isReg){
      const rooms=await _discoverUserRooms(u);
      if(rooms.length===1){
        _saveRoomCfg(rooms[0].id,true,rooms[0].role);
        toast('✅ Masuk ke room '+rooms[0].id);
        return;
      }
      showCloudSetup(rooms);
      return;
    }
    showCloudSetup([]);
  }catch(e){const m=_authMsg(e);_cErr(m);toast('❌ '+m);}
  finally{
    _cloudAuthBusy=false;
    if(btn){btn.disabled=false;btn.textContent=_cloudMode==='up'?'Daftar':'Masuk';}
  }
}
function _saveRoomCfg(roomId,silent,role){
  const u=_auth&&_auth.currentUser;
  const uid=u?u.uid:'';
  const email=u?(u.email||''):'';
  const resolvedRole=role||'owner';
  let prevRoomId='';
  try{prevRoomId=localStorage.getItem('ukp_lastRoomId')||'';}catch(e){}
  if(prevRoomId&&prevRoomId!==roomId){
    _delMap={};_dirtyMap={};_aksiMeta={dirty:false,updatedAt:0};
    _saveDelMap();_saveDirtyMap();_saveAksiMeta();
  }
  try{if(roomId)localStorage.setItem('ukp_lastRoomId',roomId);}catch(e){}
  LS.s('cloudCfg',{apiKey:window.FIREBASE_CONFIG.apiKey,roomId,uid,email,role:resolvedRole,fs:2});
  if(uid){
    _addLocalUserRoom(uid,roomId);
    if(_fs&&typeof firebase!=='undefined'&&firebase.firestore&&firebase.firestore.FieldValue){
      _fs.collection('users').doc(uid).set({
        lastRoomId:roomId,
        roomIds:firebase.firestore.FieldValue.arrayUnion(roomId),
        email,
        updatedAt:_TS()
      },{merge:true}).catch(()=>{});
    }
  }
  lastSyncAt=0;_startSync(roomId);closeSheet('ovGen');renderMore();
  if(!silent)toast('☁️ Sync aktif! Data lokal digabung ke cloud');
}
async function cloudCreateRoom(){
  if(_roomActionBusy)return false;
  const u=_auth&&_auth.currentUser;if(!u)return false;
  _roomActionBusy=true;
  try{
    const existing=await _discoverUserRooms(u);
    if(existing.length>0){
      const primary=_pickPrimaryRoom(existing);
      try{sessionStorage.removeItem(_LG_ROOM_SKIP);}catch(e){}
      _saveRoomCfg(primary.id,true,primary.role);
      toast('✅ Akun sudah terhubung ke room '+primary.id);
      return true;
    }
    const rid='R'+_rand(11,'abcdefghjkmnpqrstuvwxyz23456789');
    const b=_fs.batch(),rr=_fs.collection('rooms').doc(rid);
    b.set(rr,{ownerUid:u.uid,createdAt:_TS(),v:2});
    b.set(rr.collection('members').doc(u.uid),{role:'owner',uid:u.uid,email:u.email,joinedAt:_TS()});
    await b.commit();
    try{sessionStorage.removeItem(_LG_ROOM_SKIP);}catch(e){}
    _saveRoomCfg(rid,false,'owner');
    return true;
  }catch(e){toast(_errMsg(e));return false;}
  finally{_roomActionBusy=false;}
}
async function cloudMakeInvite(){
  const u=_auth.currentUser;if(!u||!ROOM_ID)return;
  const code=_rand(8,'ABCDEFGHJKLMNPQRSTUVWXYZ23456789');
  try{
    await _fs.collection('invites').doc(code).set({roomId:ROOM_ID,createdBy:u.uid,exp:firebase.firestore.Timestamp.fromMillis(Date.now()+7*864e5)});
    const el=document.getElementById('inviteOut');
    if(el)el.innerHTML='<div class="ukp-box-info" style="margin-top:12px;padding:12px;border-radius:12px;text-align:center"><div style="font-size:12px;color:var(--txt3)">Kode undangan untuk pasangan (berlaku 7 hari)</div><div style="font-size:24px;font-weight:800;letter-spacing:3px;margin-top:4px">'+code+'</div></div>';
  }catch(e){toast(_errMsg(e));}
}
async function cloudPickRoom(roomId){
  if(_roomActionBusy)return false;
  const u=_auth&&_auth.currentUser;if(!u||!roomId)return false;
  _roomActionBusy=true;
  try{
    const verified=await _verifyRoomAccess(u,roomId);
    if(verified){
      try{sessionStorage.removeItem(_LG_ROOM_SKIP);}catch(e){}
      _saveRoomCfg(verified.id,false,verified.role);
      return true;
    }
    toast('❌ Akses ke room '+roomId+' ditolak atau room tidak ditemukan');
    return false;
  }finally{_roomActionBusy=false;}
}
async function cloudJoinRoom(inputId){
  const u=_auth&&_auth.currentUser;if(!u)return {ok:false,error:'Silakan login terlebih dahulu'};
  const raw=(document.getElementById(inputId||'cCode')?.value||'').trim();
  const clean=raw.replace(/\s+/g,'');
  if(clean.length<6){const msg='⚠️ Masukkan kode undangan dari pasangan';toast(msg);return {ok:false,error:msg};}
  const inviteCode=clean.toUpperCase().replace(/[^A-Z0-9]/g,'');
  const looksLikeRoomId=/^r[a-z0-9]{8,}$/i.test(clean);
  try{
    if(/^[A-Z0-9]{6,16}$/.test(inviteCode)&&!looksLikeRoomId){
      try{
        const s=await _fs.collection('invites').doc(inviteCode).get();
        if(s.exists){
          const iv=s.data();
          if(iv.exp&&iv.exp.toMillis()<Date.now()){
            const msg='❌ Kode undangan sudah kedaluwarsa';toast(msg);return {ok:false,error:msg};
          }
          const memRef=_fs.collection('rooms').doc(iv.roomId).collection('members').doc(u.uid);
          let memRole='member';
          let alreadyMember=false;
          try{
            const memSnap=await memRef.get({source:'server'});
            if(memSnap.exists){alreadyMember=true;memRole=(memSnap.data()||{}).role||'member';}
          }catch(_){}
          if(!alreadyMember){
            await memRef.set({role:'member',uid:u.uid,email:u.email,joinCode:inviteCode,joinedAt:_TS()});
          }
          _saveRoomCfg(iv.roomId,false,memRole);
          return {ok:true,roomId:iv.roomId};
        }
      }catch(e){
        if((e&&e.code||'').includes('permission-denied')){
          const msg=_errMsg(e);toast(msg);return {ok:false,error:msg};
        }
      }
    }
    const roomCandidates=[
      clean,
      looksLikeRoomId?('R'+clean.slice(1).toLowerCase()):null
    ].filter((v,i,a)=>v&&!/[\/\\]/.test(v)&&a.indexOf(v)===i);
    for(const rid of roomCandidates){
      const verified=await _verifyRoomAccess(u,rid);
      if(verified){
        _saveRoomCfg(verified.id,false,verified.role);
        return {ok:true,roomId:verified.id};
      }
    }
    const msg=looksLikeRoomId
      ?'❌ Room tidak ditemukan atau akun ini belum terdaftar di room tersebut. Minta Kode Undangan (8 huruf) dari pasangan.'
      :'❌ Kode undangan tidak valid atau sudah kedaluwarsa';
    toast(msg);
    return {ok:false,error:msg};
  }catch(e){
    const msg=_errMsg(e);toast(msg);return {ok:false,error:msg};
  }
}


// ══════════════════════════════════════════════════════════
// LOGIN — layar masuk/daftar (Firebase Auth email+password)
// Local-first: "Lanjut tanpa akun" tetap tersedia; data hanya disinkron bila login + room.
// ══════════════════════════════════════════════════════════
let _lgMode='in',_lgCb=null,_lgBusy=false,_lgPrevFocus=null,_lgCanDismiss=false;
const _LG_LOCAL='ukp_localMode';
const _LG_ROOM_SKIP='ukp_roomSkippedSession';
// Keputusan murni (mudah diuji): 'none' | 'auth' | 'room'
function _loginDecision(o){
  if(!o.cfgOk||o.localMode)return 'none';
  if(!o.user)return 'auth';
  if(o.hasRoom||o.roomSkipped)return 'none';
  return 'room';
}
function _lgEl(i){return document.getElementById(i);}
function _lgErr(m,ok,id){const e=_lgEl(id||'lgErr');if(!e)return;e.textContent=m||'';e.classList.toggle('lg-ok',!!ok);}
function lgTab(m){
  _lgMode=m==='up'?'up':'in';const up=_lgMode==='up';
  const tIn=_lgEl('lgTabIn'),tUp=_lgEl('lgTabUp');
  if(tIn){tIn.classList.toggle('on',!up);tIn.setAttribute('aria-selected',!up?'true':'false');}
  if(tUp){tUp.classList.toggle('on',up);tUp.setAttribute('aria-selected',up?'true':'false');}
  const nRow=_lgEl('lgNameRow'),p2Row=_lgEl('lgPass2Row');
  if(nRow)nRow.style.display=up?'block':'none';
  if(p2Row)p2Row.style.display=up?'block':'none';
  if(!up){
    if(_lgEl('lgPass2'))_lgEl('lgPass2').value='';
    if(_lgEl('lgName'))_lgEl('lgName').value='';
  }
  if(_lgEl('lgForgot'))_lgEl('lgForgot').style.display=up?'none':'block';
  if(_lgEl('lgGo'))_lgEl('lgGo').textContent=up?'Daftar':'Masuk';
  if(_lgEl('lgPass'))_lgEl('lgPass').setAttribute('autocomplete',up?'new-password':'current-password');
  _lgErr('');
}
function lgToggleEye(){
  const i=_lgEl('lgPass'),sh=i.type==='password';
  i.type=sh?'text':'password';
  const p2=_lgEl('lgPass2');if(p2)p2.type=i.type;
  const eye=_lgEl('lgEye');
  if(eye){
    eye.setAttribute('aria-label',sh?'Sembunyikan password':'Tampilkan password');
    eye.setAttribute('aria-pressed',sh?'true':'false');
  }
}
function _lgStep(step){
  _lgEl('lgAuth').style.display=step==='auth'?'block':'none';_lgEl('lgRoom').style.display=step==='room'?'block':'none';
  _lgEl('lgSub').textContent=step==='room'?'Satu ruang data bersama untuk suami & istri':'Masuk untuk sinkronisasi data suami & istri';
}
function _setLgCreateVisible(show){
  const wrap=_lgEl('lgCreateWrap');
  if(wrap)wrap.style.display=show?'block':'none';
}
function showLogin(step,cb,rooms){
  const el=_lgEl('loginScreen');if(!el)return;
  if(!el.classList.contains('on'))_lgPrevFocus=document.activeElement;
  _lgCb=cb||null;_lgBusy=false;
  _lgCanDismiss=(cb===_lgRefresh);
  const cfg=LS.g('cloudCfg')||{};
  if(step==='room'){
    const u=_auth&&_auth.currentUser;
    _lgEl('lgWho').textContent='Masuk sebagai '+((u&&u.email)||cfg.email||'');
    _lgErr('','', 'lgRoomErr');
    _lgStep('room');
    const savedEl=_lgEl('lgSavedRooms');
    const hasRooms=Array.isArray(rooms)&&rooms.length>0;
    _setLgCreateVisible(!hasRooms);
    if(savedEl){
      if(hasRooms){
        savedEl.innerHTML=_renderSavedRoomButtons(rooms,'lgPickRoom');
        savedEl.style.display='block';
      }else{
        savedEl.innerHTML='';savedEl.style.display='none';
        if(u&&_fs){
          _discoverUserRooms(u).then(found=>{
            const box=_lgEl('lgSavedRooms');
            if(box&&found.length&&_lgEl('lgRoom').style.display!=='none'){
              box.innerHTML=_renderSavedRoomButtons(found,'lgPickRoom');
              box.style.display='block';
              _setLgCreateVisible(false);
            }
          }).catch(()=>{});
        }
      }
    }
  }else{
    _lgStep('auth');lgTab('in');
    const em=_lgEl('lgEmail');if(em&&!em.value&&cfg.email)em.value=cfg.email;
    if(_lgEl('lgPass')){_lgEl('lgPass').value='';_lgEl('lgPass').type='password';}
    if(_lgEl('lgPass2')){_lgEl('lgPass2').value='';_lgEl('lgPass2').type='password';}
    if(_lgEl('lgName'))_lgEl('lgName').value='';
    if(_lgEl('lgEye')){_lgEl('lgEye').setAttribute('aria-pressed','false');_lgEl('lgEye').setAttribute('aria-label','Tampilkan password');}
  }
  el.classList.add('on');
  setTimeout(()=>{try{(step==='room'?_lgEl('lgCode'):_lgEl(_lgEl('lgEmail').value?'lgPass':'lgEmail')).focus();}catch(e){}},80);
}
function hideLogin(){
  const el=_lgEl('loginScreen');if(el)el.classList.remove('on');
  _lgCanDismiss=false;
  const prev=_lgPrevFocus;_lgPrevFocus=null;
  const cb=_lgCb;_lgCb=null;
  if(typeof cb==='function'){try{cb();}catch(e){console.error(e);}}
  if(prev&&prev!==document.body&&document.contains(prev)&&typeof prev.focus==='function'){
    try{prev.focus({preventScroll:true});}catch(e){}
  }
}
async function _lgReady(){
  if(!_cfgOk())throw new Error('Fitur login belum dikonfigurasi (firebase-config.js)');
  if(!await _waitFirebaseReady(8000))throw new Error('Tidak bisa terhubung ke server login — cek internet');
  if(!_auth||!_fs)await initFirebase();
}
async function lgSubmit(){
  if(_lgBusy)return;
  const em=(_lgEl('lgEmail').value||'').trim(),pw=_lgEl('lgPass').value||'',up=_lgMode==='up';
  if(!em||!pw){_lgErr('Isi email dan password');return;}
  if(!/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(em)){_lgErr('Format email tidak valid');return;}
  if(up){
    if(pw.length<8){_lgErr('Password minimal 8 karakter');return;}
    if(pw!==_lgEl('lgPass2').value){_lgErr('Ulangi password tidak sama');return;}
  }
  _lgBusy=true;const b=_lgEl('lgGo');b.disabled=true;b.textContent='Memproses…';_lgErr('');
  try{
    await _lgReady();
    if(up){
      const cr=await _auth.createUserWithEmailAndPassword(em,pw);
      const nm=(_lgEl('lgName').value||'').trim();
      if(nm){try{await cr.user.updateProfile({displayName:nm});}catch(e){}
        if(!S.config.nama||S.config.nama==='Pengguna'){S.config.nama=nm;LS.s('cfg',S.config);}}
    }else{await _auth.signInWithEmailAndPassword(em,pw);}
    await _lgAfterAuth();
  }catch(e){_lgErr(_authMsg(e));}
  finally{_lgBusy=false;b.disabled=false;b.textContent=_lgMode==='up'?'Daftar':'Masuk';}
}
async function _lgAfterAuth(){
  try{localStorage.removeItem(_LG_LOCAL);sessionStorage.removeItem(_LG_ROOM_SKIP);}catch(e){}
  const u=_auth&&_auth.currentUser;
  const cfg=LS.g('cloudCfg');
  if(cfg&&cfg.roomId&&(!cfg.uid||(u&&cfg.uid===u.uid))){
    const access=u?await _verifyRoomAccessDetailed(u,cfg.roomId):{status:'ok'};
    if(access.status!=='denied'){
      LS.s('cloudCfg',{...cfg,uid:u?u.uid:(cfg.uid||''),email:(u&&u.email)||cfg.email||'',role:access.role||cfg.role||'owner'});
      _startSync(cfg.roomId);toast('✅ Masuk — sinkronisasi aktif');hideLogin();if(typeof renderMore==='function')_lgRefresh();return;
    }
    _origLSs('cloudCfg',null);
  }
  if(u){
    const rooms=await _discoverUserRooms(u);
    if(rooms.length===1){
      _saveRoomCfg(rooms[0].id,true,rooms[0].role);
      toast('✅ Masuk ke room '+rooms[0].id);
      hideLogin();_lgRefresh();return;
    }
    showLogin('room',_lgCb,rooms);return;
  }
  showLogin('room',_lgCb,[]);
}
function _lgRefresh(){try{if(typeof renderMore==='function')renderMore();}catch(e){}}
async function lgForgot(){
  if(_lgBusy)return;
  const em=(_lgEl('lgEmail').value||'').trim();
  if(!/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(em)){_lgErr('Isi email dulu, lalu tekan Lupa password');return;}
  const btn=_lgEl('lgForgot');
  _lgBusy=true;if(btn)btn.disabled=true;
  try{await _lgReady();await _auth.sendPasswordResetEmail(em);_lgErr('Tautan reset dikirim ke '+em+'. Cek inbox/spam.',true);}
  catch(e){_lgErr(_authMsg(e));}
  finally{_lgBusy=false;if(btn)btn.disabled=false;}
}
function lgLocal(){try{localStorage.setItem(_LG_LOCAL,'1');sessionStorage.removeItem(_LG_ROOM_SKIP);}catch(e){}hideLogin();}
async function lgCreateRoom(){
  if(_lgBusy)return;
  _lgErr('','','lgRoomErr');
  const btn=_lgEl('lgCreateBtn');
  _lgBusy=true;if(btn){btn.disabled=true;btn.textContent='Membuat room…';}
  try{
    const ok=await cloudCreateRoom();
    if(ok)hideLogin();
    else _lgErr('Gagal membuat room — coba lagi','','lgRoomErr');
  }finally{
    _lgBusy=false;if(btn){btn.disabled=false;btn.textContent='🏠 Buat Room Keluarga';}
  }
}
async function lgPickRoom(roomId){
  if(_lgBusy)return;
  _lgErr('','','lgRoomErr');
  _lgBusy=true;
  const btns=_lgEl('lgSavedRooms')?_lgEl('lgSavedRooms').querySelectorAll('button'):[];
  btns.forEach(b=>{b.disabled=true;});
  try{
    const ok=await cloudPickRoom(roomId);
    if(ok)hideLogin();
    else _lgErr('Gagal masuk ke room '+roomId,'','lgRoomErr');
  }finally{
    _lgBusy=false;btns.forEach(b=>{b.disabled=false;});
  }
}
async function lgJoinRoom(){
  if(_lgBusy)return;
  _lgErr('','','lgRoomErr');
  const btn=_lgEl('lgJoinBtn');
  _lgBusy=true;
  if(btn){btn.disabled=true;btn.textContent='Menghubungkan…';}
  try{
    const res=await cloudJoinRoom('lgCode');
    if(res&&res.ok){
      try{sessionStorage.removeItem(_LG_ROOM_SKIP);}catch(e){}
      hideLogin();
    }else _lgErr((res&&res.error)||'Kode tidak valid, kedaluwarsa, atau gagal bergabung','','lgRoomErr');
  }finally{
    _lgBusy=false;
    if(btn){btn.disabled=false;btn.textContent='Gabung Room Pasangan';}
  }
}
function lgSkipRoom(){
  try{sessionStorage.setItem(_LG_ROOM_SKIP,'1');}catch(e){}
  hideLogin();
  toast('Kamu sudah masuk. Hubungkan room kapan saja di Sinkronisasi.');
}
async function lgSwitchAccount(){
  try{await _auth.signOut();}catch(e){}
  try{localStorage.removeItem(_LG_LOCAL);sessionStorage.removeItem(_LG_ROOM_SKIP);}catch(e){}
  showLogin('auth',_lgCb);
}
// Gerbang saat aplikasi dibuka: tunda splash sampai keputusan login selesai.
async function _loginGate(cont){
  let done=false;
  let gateWatchdog=null;
  const go=()=>{if(done)return;done=true;if(gateWatchdog)clearTimeout(gateWatchdog);cont();};
  try{
    const roomSkipped=(()=>{try{return sessionStorage.getItem(_LG_ROOM_SKIP)==='1';}catch(e){return false;}})();
    if(!_cfgOk()||localStorage.getItem(_LG_LOCAL)==='1')return go();
    gateWatchdog=setTimeout(()=>{console.warn('[Login] gate timeout, lanjut lokal');go();},4200);
    let cfg=LS.g('cloudCfg')||{};
    let user=null;
    if(!await _waitFirebaseReady(2500))return go();            // offline / SDK gagal → jangan blokir
    try{user=await initFirebase();}catch(e){return go();}
    if(done)return;
    if(user&&cfg.uid&&cfg.uid!==user.uid){_origLSs('cloudCfg',null);cfg={};}
    if(user&&!cfg.roomId&&!roomSkipped){
      const rooms=await _discoverUserRooms(user);
      if(done)return;
      if(rooms.length===1){
        _saveRoomCfg(rooms[0].id,true);
        return go();
      }
      if(rooms.length>1){if(gateWatchdog)clearTimeout(gateWatchdog);done=true;showLogin('room',cont,rooms);return;}
    }
    const d=_loginDecision({cfgOk:true,localMode:false,user,hasRoom:!!cfg.roomId,roomSkipped});
    if(d==='none')return go();
    if(gateWatchdog)clearTimeout(gateWatchdog);
    done=true;
    showLogin(d,cont);
  }catch(e){console.warn('[Login] gate:',e);go();}
}
// Baris "Akun" di menu Lainnya
function accountRowTap(){
  const u=_auth&&_auth.currentUser;
  if(u)showCloudSetup();else{if(!_cfgOk()){toast('⚠️ Login belum dikonfigurasi');return;}showLogin('auth',_lgRefresh);}
}

// ── UI ────────────────────────────────────────────────
function showCloudSetup(discoveredRooms){
  if(_cfgOk()&&!_auth){_waitFirebaseReady(8000).then(ready=>{if(!ready)return;return initFirebase();}).then(()=>{const ae=document.activeElement;if(!ae||!['cEmail','cPass','cPass2','cCode'].includes(ae.id))showCloudSetup();}).catch(()=>{});}
  const sh=document.getElementById('genSheet'),cfg=LS.g('cloudCfg')||{},u=_auth&&_auth.currentUser;
  const IS='width:100%;padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;margin-top:8px;box-sizing:border-box;background:var(--surf2);color:var(--txt)';
  const box=(cls,h)=>'<div class="'+cls+'" style="border-radius:12px;padding:12px;margin-bottom:12px;font-size:12px">'+h+'</div>';
  let body;
  if(!_cfgOk())body=box('ukp-box-warn','⚠️ <strong>firebase-config.js belum diisi.</strong><br>Isi apiKey, authDomain, projectId, appId dari Firebase Console (lihat README).');
  else if(!u){
    const up=_cloudMode==='up';
    body=box('ukp-box-info','Masuk atau daftar untuk mengaktifkan sync multi-HP.')+
      '<div class="lg-tabs" role="tablist" style="margin-bottom:10px"><button type="button" class="lg-tab'+(up?'':' on')+'" id="cTabIn" role="tab" aria-selected="'+(!up?'true':'false')+'" onclick="cloudTab(\'in\')">Masuk</button><button type="button" class="lg-tab'+(up?' on':'')+'" id="cTabUp" role="tab" aria-selected="'+(up?'true':'false')+'" onclick="cloudTab(\'up\')">Daftar</button></div>'+
      '<input id="cEmail" type="email" inputmode="email" autocomplete="username" autocapitalize="none" spellcheck="false" placeholder="Email" onkeydown="if(event.key===\'Enter\'){event.preventDefault();cloudLogin();}" style="'+IS+'">'+
      '<div class="lg-pw" style="margin-top:8px"><input id="cPass" type="password" autocomplete="'+(up?'new-password':'current-password')+'" placeholder="Password (min. 8 karakter)" onkeydown="if(event.key===\'Enter\'){event.preventDefault();cloudLogin();}" style="'+IS+';margin-top:0;padding-right:48px"><button type="button" class="lg-eye" id="cEye" aria-label="Tampilkan password" aria-pressed="false" onclick="cloudToggleEye()">👁</button></div>'+
      '<div id="cPass2Row" style="display:'+(up?'block':'none')+'"><input id="cPass2" type="password" autocomplete="new-password" placeholder="Ulangi password" onkeydown="if(event.key===\'Enter\'){event.preventDefault();cloudLogin();}" style="'+IS+'"></div>'+
      '<div id="cErr" role="alert" aria-live="polite" style="min-height:18px;margin-top:8px;font-size:12px;font-weight:700;color:var(--exp)"></div>'+
      '<button type="button" class="btn btn-p" id="cGo" style="width:100%;margin-top:8px" onclick="cloudLogin()">'+(up?'Daftar':'Masuk')+'</button>'+
      '<button type="button" class="lg-link" id="cForgot" style="display:'+(up?'none':'block')+'" onclick="cloudForgot()">Lupa password?</button>';
  }
  else if(!cfg.roomId){
    const hasRooms=Array.isArray(discoveredRooms)&&discoveredRooms.length>0;
    body=box('ukp-box-info','👤 '+esc(u.email))+
      '<div id="cSavedRooms" style="margin-bottom:10px">'+(hasRooms?_renderSavedRoomButtons(discoveredRooms,'cloudPickRoom'):'')+'</div>'+
      '<div id="cCreateWrap" style="display:'+(hasRooms?'none':'block')+'">'+
        '<button type="button" class="btn btn-p" id="cCreateBtn" style="width:100%" onclick="cloudCreateRoomUI(this)">🏠 Buat Room Keluarga</button>'+
        '<div style="font-size:11px;color:var(--txt3);margin-top:6px;text-align:center">Buat room cukup 1x oleh salah satu (suami/istri). Pasangan tinggal gabung pakai kode undangan.</div>'+
        '<div style="text-align:center;font-size:12px;color:var(--txt3);margin:14px 0 2px">atau gabung ke room pasangan</div>'+
      '</div>'+
      '<input id="cCode" placeholder="Kode Undangan dari pasangan" autocapitalize="none" autocomplete="off" spellcheck="false" onkeydown="if(event.key===\'Enter\'){event.preventDefault();cloudJoinRoomUI();}" style="'+IS+';letter-spacing:1px;text-align:center">'+
      '<button type="button" class="btn btn-g" id="cJoinBtn" style="width:100%;margin-top:10px" onclick="cloudJoinRoomUI(this)">Gabung Room Pasangan</button>'+
      '<button type="button" class="btn btn-danger-soft" style="width:100%;margin-top:10px" onclick="cloudSignOut()">Keluar Akun</button>';
  }
  else{
    const isMemberOnly=cfg.role==='member';
    body=box('ukp-box-inc','✅ <strong>Sinkronisasi Aktif</strong> ('+(isMemberOnly?'Anggota':'Pemilik')+')<br>'+esc(cfg.email||'')+' · ID Room: <code style="font-weight:700;user-select:all">'+esc(cfg.roomId)+'</code>')+
      (isMemberOnly
        ?box('ukp-box-info','👥 Akun ini terhubung ke room keluarga bersama pasangan.')
        :'<button class="btn btn-p" style="width:100%" onclick="cloudMakeInvite()">🔗 Buat Kode Undangan untuk Pasangan</button><div id="inviteOut"></div>')+
      '<div style="display:grid;grid-template-columns:1fr 1fr 1fr;gap:9px;margin-top:12px">'+
      '<button class="btn ukp-box-info" style="border-width:1px" onclick="refreshSync()">↺ Refresh</button>'+
      '<button class="btn btn-danger-soft" onclick="disableCloud()">🔌 Matikan</button>'+
      '<button class="btn btn-g" onclick="cloudSignOut()">Keluar</button></div>'+
      '<button class="btn btn-g" style="width:100%;margin-top:10px" onclick="closeSheet(\'ovGen\');showFirebaseDataChecker()">🔍 Cek Data Cloud</button>';
  }
  sh.innerHTML='<div class="sheet-handle"></div><div class="cloud-setup-card"><div class="csc-title">☁️ Sinkronisasi Multi-HP</div><div class="csc-sub">1 ruang data keluarga · tersinkron real-time untuk suami & istri.</div></div>'+body;
  openSheet('ovGen');
  if(u&&!cfg.roomId&&!Array.isArray(discoveredRooms)&&_fs){
    _discoverUserRooms(u).then(rooms=>{
      const el=document.getElementById('cSavedRooms');
      const cw=document.getElementById('cCreateWrap');
      if(el&&rooms.length){
        el.innerHTML=_renderSavedRoomButtons(rooms,'cloudPickRoom');
        if(cw)cw.style.display='none';
      }
    }).catch(()=>{});
  }
}
async function cloudCreateRoomUI(btn){
  if(_roomActionBusy)return;
  const b=btn||document.getElementById('cCreateBtn');
  if(b){b.disabled=true;b.textContent='Membuat room…';}
  try{await cloudCreateRoom();}
  finally{if(b&&document.contains(b)){b.disabled=false;b.textContent='🏠 Buat Room Keluarga';}}
}
async function cloudJoinRoomUI(btn){
  if(_roomActionBusy)return;
  const b=btn||document.getElementById('cJoinBtn');
  _roomActionBusy=true;
  if(b){b.disabled=true;b.textContent='Menghubungkan…';}
  try{await cloudJoinRoom('cCode');}
  finally{_roomActionBusy=false;if(b&&document.contains(b)){b.disabled=false;b.textContent='Gabung Room Pasangan';}}
}
async function showFirebaseDataChecker(){
  const sh=document.getElementById('genSheet');
  if(!ROOM_ID||!_fs){toast('⚠️ Sync belum aktif');return;}
  sh.innerHTML='<div class="sheet-handle"></div><div style="padding:16px;text-align:center">⏳ Membaca cloud…</div>';openSheet('ovGen');
  try{
    const rows=[];
    for(const k of FS_COLS){const s=await _rc().collection(k).get({source:'server'});rows.push([k,s.size,(S[k]||[]).length]);}
    const f=await _rc().collection('fotos').get({source:'server'});rows.push(['foto',f.size,(S.txs||[]).filter(t=>t.fotoUrl).length]);
    sh.innerHTML='<div class="sheet-handle"></div><div style="padding:6px 4px"><div style="font-weight:800;margin-bottom:10px">🔍 Cloud vs Lokal</div><table style="width:100%;font-size:13px;border-collapse:collapse"><tr style="color:var(--txt3)"><td>Data</td><td>Cloud</td><td>Lokal</td></tr>'+
      rows.map(r=>'<tr style="border-top:1px solid var(--bdr)"><td>'+r[0]+'</td><td>'+r[1]+'</td><td style="'+(r[1]!==r[2]?'color:var(--exp);font-weight:700':'')+'">'+r[2]+'</td></tr>').join('')+
      '</table><button class="btn btn-p" style="width:100%;margin-top:14px" onclick="refreshSync();closeSheet(\'ovGen\')">🔄 Sync Ulang</button></div>';
  }catch(e){sh.innerHTML='<div class="sheet-handle"></div><div style="padding:16px;text-align:center;color:var(--exp)">❌ '+esc(_errMsg(e))+'</div>';}
}

// ── WRAPPED LS.s → AUTO PUSH ─────────────────────────
// Catat kapan terakhir kali ada perubahan lokal (deklarasi di sini agar tersedia sebelum LS.s di-wrap)
let _lastLocalChange=0;

const _origLSs=LS.s.bind(LS);
LS.s=function(k,v){
  const nowMs=Date.now();
  if(k==='aksiCepatAktif'&&Array.isArray(v)){
    const prevAksi=LS.g('aksiCepatAktif');
    if(_cj(v)!==_cj(prevAksi||[])){
      _aksiMeta={dirty:true,updatedAt:Math.max(nowMs,(_aksiMeta.updatedAt||0)+1)};
      _saveAksiMeta();
    }
  }else if(k==='budgetHistory'&&v&&typeof v==='object'&&!Array.isArray(v)){
    const prevBh=LS.g('budgetHistory')||{};
    let bhChanged=false,dirtyChanged=false,delChanged=false;
    const dirtyBh=_dirtyMap.budgetHistory||(_dirtyMap.budgetHistory={});
    const delBh=_delMap.budgetHistory||(_delMap.budgetHistory={});
    Object.keys(v).forEach(ym=>{
      if(_cj(v[ym])!==_cj(prevBh[ym])){
        const nextTs=Math.max(nowMs,(Number(_bhMeta[ym])||0)+1);
        _bhMeta[ym]=nextTs;dirtyBh[ym]=nextTs;
        bhChanged=true;dirtyChanged=true;
      }
      if(delBh[ym]){delete delBh[ym];delChanged=true;}
    });
    Object.keys(prevBh).forEach(ym=>{
      if(v[ym]===undefined){
        delBh[ym]=nowMs;delChanged=true;
        if(dirtyBh[ym]){delete dirtyBh[ym];dirtyChanged=true;}
      }
    });
    if(bhChanged)_saveBhMeta();
    if(dirtyChanged)_saveDirtyMap();
    if(delChanged)_saveDelMap();
  }else if(Array.isArray(v)&&FS_COLS.includes(k)&&k!=='budgetHistory'){
    const prevArr=LS.g(k);
    const prevById=new Map();
    if(Array.isArray(prevArr)){
      prevArr.forEach(old=>{
        if(old&&typeof old==='object'&&old.id!=null)prevById.set(String(old.id),old);
      });
    }
    const nextIds=new Set();
    const km=_delMap[k]||(_delMap[k]={});
    const dirtyK=_dirtyMap[k]||(_dirtyMap[k]={});
    let delChanged=false,dirtyChanged=false;
    v.forEach(it=>{
      if(!it||typeof it!=='object')return;
      if(it.id===undefined||it.id===null||it.id===''){
        it.id=typeof luid==='function'?luid():('i'+nowMs.toString(36)+_rand(5,'abcdefghijklmnopqrstuvwxyz0123456789'));
      }
      const id=String(it.id);
      nextIds.add(id);
      if(km[id]){delete km[id];delChanged=true;}
      const prev=prevById.get(id);
      if(!prev){
        if(it.updatedAt===undefined||it.updatedAt===null||it.updatedAt===''){
          it.updatedAt=nowMs;
        }
        dirtyK[id]=Math.max(nowMs,_toEpochMs(it.updatedAt));
        dirtyChanged=true;
      }else{
        if(_cj(_clean(_strip(prev)))!==_cj(_clean(_strip(it)))){
          const prevTs=_toEpochMs(prev.updatedAt);
          const nextTs=_toEpochMs(it.updatedAt);
          if(nextTs<=prevTs){
            it.updatedAt=Math.max(nowMs,prevTs+1);
          }
          dirtyK[id]=Math.max(nowMs,_toEpochMs(it.updatedAt));
          dirtyChanged=true;
        }
      }
    });
    prevById.forEach((_,id)=>{
      if(!nextIds.has(id)){
        km[id]=nowMs;delChanged=true;
        if(dirtyK[id]){delete dirtyK[id];dirtyChanged=true;}
      }
    });
    if(delChanged)_saveDelMap();
    if(dirtyChanged)_saveDirtyMap();
  }
  _origLSs(k,v);
  if(SYNC_KEYS.includes(k)){
    _lastLocalChange=Date.now();
    if(syncEnabled&&DB&&ROOM_ID&&!_syncDestroyed){
      schedulePush(k);
    }
  }
};

// ── AUTO LOCK ─────────────────────────────────────────
function resetAutoLock(){
  clearTimeout(autoLockTimer);
  if(S.config.autoLock==='off')return;
  const ms=S.config.autoLock?parseInt(S.config.autoLock)*60000:AUTO_LOCK_MS;
  autoLockTimer=setTimeout(()=>{
    if(!(S.config.pin||S.config.password))return;
    const sp=document.getElementById('splash');
    const ob=document.getElementById('onboard');
    const ld=document.getElementById('loading');
    const lg=document.getElementById('loginScreen');
    if((sp&&sp.style.display!=='none')||(ob&&ob.style.display!=='none')||(ld&&ld.style.display!=='none')||(lg&&lg.classList.contains('on')))return;
    closeSheet('ovGen');
    startSplash({fromAutoLock:true});
  },ms);
}
document.addEventListener('touchstart',resetAutoLock,{passive:true});
document.addEventListener('click',resetAutoLock,{passive:true});

// ── DEVICE ID ─────────────────────────────────────────
function getOrCreateDeviceId(){
  let did=localStorage.getItem('ukp_deviceId');
  if(!did){ did='dev_'+Date.now()+'_'+Math.random().toString(36).slice(2,8); localStorage.setItem('ukp_deviceId',did); }
  return did;
}

// ══════════════════════════════════════════════════════════
// v42: BIOMETRIC LOGIN — WebAuthn Implementation
// ══════════════════════════════════════════════════════════
async function _checkBiometricAvailable(){
  try{
    if(!window.PublicKeyCredential) return false;
    const avail = await PublicKeyCredential.isUserVerifyingPlatformAuthenticatorAvailable();
    return avail;
  }catch(e){ return false; }
}

async function setupBiometric(){
  // Daftarkan credential WebAuthn baru
  try{
    const userId = new TextEncoder().encode(S.config.deviceId || getOrCreateDeviceId());
    const challenge = crypto.getRandomValues(new Uint8Array(32));
    const cred = await navigator.credentials.create({
      publicKey:{
        challenge,
        rp:{ name:'UangKu Pro', id: location.hostname || 'localhost' },
        user:{ id: userId, name:'UangKuUser', displayName:'UangKu Pro' },
        pubKeyCredParams:[{ alg:-7, type:'public-key' },{ alg:-257, type:'public-key' }],
        authenticatorSelection:{ authenticatorAttachment:'platform', userVerification:'required' },
        timeout: 60000
      }
    });
    localStorage.setItem('ukp_bioCredId', btoa(String.fromCharCode(...new Uint8Array(cred.rawId))));
    toast('✅ Biometrik berhasil didaftarkan!');
    return true;
  }catch(e){
    if(e.name==='NotAllowedError') toast('⚠️ Biometrik dibatalkan');
    else toast('⚠️ Perangkat tidak mendukung biometrik: '+e.message);
    return false;
  }
}

async function doBiometricLogin(opts){
  const testOnly=!!(opts&&opts.testOnly);
  const storedId = localStorage.getItem('ukp_bioCredId');
  if(!storedId){
    _confirm('Biometrik belum didaftarkan.\nDaftarkan sekarang menggunakan sidik jari / Face ID?', async ()=>{
      const ok = await setupBiometric();
      if(ok){
        toast('✅ Biometrik terdaftar! Ketuk tombol Biometrik untuk masuk.');
        if(testOnly) showBiometricSettings();
      }
    });
    return;
  }
  try{
    const rawId = Uint8Array.from(atob(storedId), c=>c.charCodeAt(0));
    const challenge = crypto.getRandomValues(new Uint8Array(32));
    const assertion = await navigator.credentials.get({
      publicKey:{
        challenge,
        allowCredentials:[{ id: rawId, type:'public-key', transports:['internal'] }],
        userVerification:'required',
        timeout: 60000
      }
    });
    if(!assertion || !assertion.rawId || !assertion.response || !assertion.response.clientDataJSON || !assertion.response.signature || assertion.response.signature.byteLength===0){
      throw new Error('Invalid biometric assertion');
    }
    const clientJson=JSON.parse(new TextDecoder().decode(assertion.response.clientDataJSON));
    const expectedChal=btoa(String.fromCharCode(...challenge)).replace(/\+/g,'-').replace(/\//g,'_').replace(/=+$/,'');
    if(clientJson.type!=='webauthn.get' || clientJson.challenge!==expectedChal || clientJson.origin!==location.origin){
      throw new Error('Biometric challenge/origin mismatch');
    }
    if(testOnly){
      toast('✅ Uji biometrik berhasil!');
      return;
    }
    showMain();
    toast('🔐 Login biometrik berhasil!');
  }catch(e){
    if(e.name==='NotAllowedError') toast('⚠️ Biometrik dibatalkan');
    else { toast('⚠️ Biometrik gagal — gunakan PIN'); }
  }
}

async function showBiometricSettings(){
  const avail = await _checkBiometricAvailable();
  const credStored = !!localStorage.getItem('ukp_bioCredId');
  const sh=document.getElementById('genSheet');
  sh.innerHTML=`<div class="sheet-handle"></div>
  <div class="sheet-title">🔐 Pengaturan Biometrik</div>
  ${!avail?`<div class="ukp-box-warn" style="border-radius:12px;padding:14px;margin-bottom:16px;font-size:13px">
    ⚠️ Perangkat ini tidak mendukung autentikasi biometrik (sidik jari / Face ID).
  </div>`:`
  <div class="${credStored?'ukp-box-inc':'ukp-box-purp'}" style="border-radius:12px;padding:14px;margin-bottom:16px;text-align:center">
    <div style="font-size:36px;margin-bottom:6px">${credStored?'✅':'❌'}</div>
    <div style="font-size:14px;font-weight:800;color:var(--txt)">${credStored?'Biometrik Sudah Terdaftar':'Biometrik Belum Terdaftar'}</div>
    <div style="font-size:12px;color:var(--txt3);margin-top:4px">${credStored?'Kamu bisa login dengan sidik jari / Face ID':'Daftarkan biometrik untuk login lebih cepat'}</div>
  </div>
  <button class="btn btn-p" onclick="setupBiometric().then(ok=>{ if(ok){ closeSheet('ovGen'); showBiometricSettings(); } })" style="margin-bottom:8px">
    ${credStored?'🔄 Daftarkan Ulang Biometrik':'➕ Daftarkan Biometrik'}
  </button>
  ${credStored?`<button class="btn btn-g" onclick="localStorage.removeItem('ukp_bioCredId');closeSheet('ovGen');toast('🗑️ Biometrik dihapus');" style="margin-bottom:8px">🗑️ Hapus Biometrik</button>`:''}
  <button class="btn btn-g" onclick="doBiometricLogin({testOnly:true})">🔐 Test Login Biometrik</button>
  `}
  <button class="btn btn-g" onclick="closeSheet('ovGen')" style="margin-top:8px">Tutup</button>`;
  openSheet('ovGen');
}

// ── FIREBASE DATA CHECKER ─────────────────────────────

// ── STATE ──
let S={txs:[],akun:[],kat:[],budget:[],budgetHistory:{},tabungan:[],anggota:[],hutang:[],belanja:[],tagihan:[],aset:[],aksiCepatAktif:[],config:{pin:'',password:'',dark:'false',nama:'Pengguna',homeQuick:['masuk','keluar','tabung','pindah','laporan','tagihan']}};
let dark=false,curTab='home',curType='keluar',editId=null;
let vM=new Date().getMonth(),vY=new Date().getFullYear();
let budgetM=new Date().getMonth(),budgetY=new Date().getFullYear();
let charts={},pinBuf='',obIdx=0;
let curFotoB64='',curFotoMime='',curFotoName='';
let txFilter='all';
let txKatFilter=null; // v31: filter per kategori
let txAkunFilter=null; // v63: filter per akun
let txMinNominal=null; // T2-9: filter nominal min
let txMaxNominal=null; // T2-9: filter nominal max
let txTglDari=null;   // T2-9: filter tanggal dari
let txTglSampai=null; // T2-9: filter tanggal sampai

// ── LocalStorage ── (defined in Cloud Engine above, enhanced with cloud sync)
// LS.g, LS.s, LS.d are available globally

function lsInit(){
  LS.d('txs',[]);
  LS.d('akun',[{id:1,nama:'Kas Tunai',tipe:'kas',saldo:0},{id:2,nama:'Bank BCA',tipe:'bank',saldo:0},{id:3,nama:'GoPay',tipe:'e-wallet',saldo:0},{id:4,nama:'OVO',tipe:'e-wallet',saldo:0}]);
  LS.d('kat',[
  // PEMASUKAN
  {id:1, nama:'Gaji / Upah',          tipe:'pemasukan', ico:'💰'},
  {id:2, nama:'Freelance / Jasa',     tipe:'pemasukan', ico:'💻'},
  {id:3, nama:'Bisnis / Usaha',       tipe:'pemasukan', ico:'🏪'},
  {id:4, nama:'Investasi / Dividen',  tipe:'pemasukan', ico:'📈'},
  {id:5, nama:'Bonus / THR / Rapel',  tipe:'pemasukan', ico:'🎁'},
  {id:6, nama:'Mengajar / Les',       tipe:'pemasukan', ico:'🎓'},
  {id:7, nama:'Sewa Properti',        tipe:'pemasukan', ico:'🏠'},
  {id:8, nama:'Hadiah / Kiriman',     tipe:'pemasukan', ico:'🎀'},
  {id:20,nama:'Penjualan Barang',     tipe:'pemasukan', ico:'🛒'},
  {id:21,nama:'Komisi / Referral',    tipe:'pemasukan', ico:'🤝'},
  {id:22,nama:'Subsidi / Bansos',     tipe:'pemasukan', ico:'🏛️'},
  {id:23,nama:'Hasil Pertanian',      tipe:'pemasukan', ico:'🌾'},
  {id:9, nama:'Lainnya',              tipe:'pemasukan', ico:'💵'},
  // PENGELUARAN
  {id:10,nama:'Makanan & Minuman',    tipe:'pengeluaran',ico:'🍜'},
  {id:11,nama:'Transport & Bensin',   tipe:'pengeluaran',ico:'🚗'},
  {id:41,nama:'Belanja Online',       tipe:'pengeluaran',ico:'📦'},
  {id:12,nama:'Belanja Offline',      tipe:'pengeluaran',ico:'🛍'},
  {id:13,nama:'Tagihan & Utilitas',   tipe:'pengeluaran',ico:'💡'},
  {id:42,nama:'Pulsa & Data',         tipe:'pengeluaran',ico:'📱'},
  {id:43,nama:'Internet & TV Kabel',  tipe:'pengeluaran',ico:'📡'},
  {id:44,nama:'Streaming & Langganan',tipe:'pengeluaran',ico:'🎬'},
  {id:14,nama:'Kesehatan & Obat',     tipe:'pengeluaran',ico:'💊'},
  {id:15,nama:'Hiburan',              tipe:'pengeluaran',ico:'🎮'},
  {id:16,nama:'Pendidikan',           tipe:'pengeluaran',ico:'📚'},
  {id:17,nama:'Keluarga & Anak',      tipe:'pengeluaran',ico:'👨‍👩‍👧'},
  {id:18,nama:'Cicilan / KPR',        tipe:'pengeluaran',ico:'🏦'},
  {id:30,nama:'Sedekah & Zakat',      tipe:'pengeluaran',ico:'🤲'},
  {id:31,nama:'Ibadah & Keagamaan',   tipe:'pengeluaran',ico:'🕌'},
  {id:32,nama:'Perawatan Diri',       tipe:'pengeluaran',ico:'💆'},
  {id:45,nama:'Pakaian & Fashion',    tipe:'pengeluaran',ico:'👗'},
  {id:46,nama:'Olahraga & Fitness',   tipe:'pengeluaran',ico:'🏋️'},
  {id:47,nama:'Parkir & Tol',         tipe:'pengeluaran',ico:'🅿️'},
  {id:48,nama:'Asuransi',             tipe:'pengeluaran',ico:'🛡️'},
  {id:49,nama:'Perbaikan & Servis',   tipe:'pengeluaran',ico:'🔧'},
  {id:19,nama:'Lainnya',              tipe:'pengeluaran',ico:'📦'},
  // TABUNGAN
  {id:33,nama:'Dana Darurat',         tipe:'tabungan',   ico:'🛡️'},
  {id:34,nama:'Tabungan Rumah',       tipe:'tabungan',   ico:'🏠'},
  {id:35,nama:'Tabungan Liburan',     tipe:'tabungan',   ico:'✈️'},
  {id:36,nama:'Tabungan Pendidikan',  tipe:'tabungan',   ico:'🎓'},
  {id:37,nama:'Tabungan Kendaraan',   tipe:'tabungan',   ico:'🚗'},
  {id:38,nama:'Tabungan Pernikahan',  tipe:'tabungan',   ico:'💍'},
  {id:50,nama:'Tabungan Hari Raya',   tipe:'tabungan',   ico:'🌙'},
  {id:51,nama:'Modal Usaha',          tipe:'tabungan',   ico:'🏪'},
  {id:52,nama:'Tabungan Pensiun',     tipe:'tabungan',   ico:'🧓'},
  {id:39,nama:'Investasi Rutin',      tipe:'tabungan',   ico:'📈'},
  {id:40,nama:'Lainnya',              tipe:'tabungan',   ico:'💰'}
]);
  LS.d('budget',[]);LS.d('budgetHistory',{});LS.d('tabungan',[]);LS.d('cfg',{pin:'',password:'',dark:(window.matchMedia&&matchMedia('(prefers-color-scheme: dark)').matches)?'true':'false',nama:'Pengguna'}); // v86: pengguna baru mengikuti tema sistem
  LS.d('nid',60);
  LS.d('anggota',[{id:1,nama:'Ayah',emoji:'👨',warna:'#5B4FE8'},{id:2,nama:'Ibu',emoji:'👩',warna:'#E91E8C'},{id:3,nama:'Anak',emoji:'🧒',warna:'#00B87A'}]);
  LS.d('hutang',[]);
  LS.d('belanja',[]);
  LS.d('tagihan',[]);
  LS.d('aset',[]);
}
// FIX #10: luid() menggunakan timestamp+random untuk menghindari collision antar tab/perangkat
// FIX Bug#8: tambah counter agar luid() tidak collision di loop cepat
let _luidCounter = 0;
function luid(){
  return Date.now()*1000 + ((_luidCounter++)%1000);
}

// ── MIGRASI DATA: jalankan sekali untuk upgrade data lama ──
function migrateData(){
  // Migrasi: tambah kategori tabungan jika belum ada sama sekali (pakai updatedAt:0 agar tidak menimpa data room)
  const hasTabKat=S.kat.some(k=>k.tipe==='tabungan');
  if(!hasTabKat){
    const defaultTabKats=[
      {id:luid(),nama:'Dana Darurat',tipe:'tabungan',ico:'🛡️',updatedAt:0},
      {id:luid(),nama:'Tabungan Rumah',tipe:'tabungan',ico:'🏠',updatedAt:0},
      {id:luid(),nama:'Tabungan Liburan',tipe:'tabungan',ico:'✈️',updatedAt:0},
      {id:luid(),nama:'Tabungan Pendidikan',tipe:'tabungan',ico:'📚',updatedAt:0},
      {id:luid(),nama:'Tabungan Umum',tipe:'tabungan',ico:'🎯',updatedAt:0},
      {id:luid(),nama:'Investasi Rutin',tipe:'tabungan',ico:'📈',updatedAt:0},
      {id:luid(),nama:'Lainnya',tipe:'tabungan',ico:'💰',updatedAt:0}
    ];
    S.kat=S.kat.concat(defaultTabKats);
    _origLSs('kat',S.kat);
  }
  // Migrasi: ubah kategori id:15 'Tabungan' dari tipe pengeluaran → tabungan jika masih ada
  const oldTabKat=S.kat.find(k=>_sameId(k.id,15)&&k.tipe==='pengeluaran'&&k.nama==='Tabungan');
  if(oldTabKat){
    oldTabKat.tipe='tabungan';
    _origLSs('kat',S.kat);
    // B6 FIX: update transaksi lama yang masih bertipe 'pengeluaran' dengan kat:15
    let txUpdated=false;
    S.txs.forEach(t=>{if(_sameId(t.kat,15)&&t.tipe==='pengeluaran'){t.tipe='tabungan';txUpdated=true;}});
    if(txUpdated)_origLSs('txs',S.txs);
  }
  // v58 FIX: tambah updatedAt historis ke transaksi lama yang belum punya (jangan pakai Date.now agar tidak kalahkan edit baru di room)
  let needsSave=false;
  S.txs.forEach(t=>{
    const parsedTgl=t.tgl?_parseLocalDate(t.tgl).getTime():0;
    const baseTs=_toEpochMs(t.createdAt)||(Number.isFinite(parsedTgl)&&parsedTgl>0?parsedTgl:1);
    if(!t.createdAt){ t.createdAt=baseTs; needsSave=true; }
    if(!t.updatedAt){ t.updatedAt=baseTs; needsSave=true; }
  });
  if(needsSave) _origLSs('txs',S.txs);
}

// ── BOOT ──
async function boot(){
  try{
    await hybridStorage.init();
    lsInit();
    S.txs=LS.g('txs')||[];
  // v44 FIX: restore foto terpisah ke masing-masing tx
  S.txs.forEach(t=>{ if(t.id && !t.fotoUrl){ const f=LS.loadFoto(t.id); if(f) t.fotoUrl=f; } });
    S.akun=LS.g('akun')||[];
    S.kat=LS.g('kat')||[];
    S.budget=LS.g('budget')||[];
    S.tabungan=LS.g('tabungan')||[];
    S.anggota=LS.g('anggota')||[];
    S.hutang=LS.g('hutang')||[];
    S.belanja=LS.g('belanja')||[];
    S.tagihan=LS.g('tagihan')||[];
    S.aset=LS.g('aset')||[];
    S.aksiCepatAktif=LS.g('aksiCepatAktif')||[];
    S.budgetHistory=LS.g('budgetHistory')||{};
    FS_COLS.forEach(k=>{if(k!=='budgetHistory'&&_dedupeCol(k))_origLSs(k,S[k]);});
    try{
      let bhChanged=false;
      for(let i=localStorage.length-1;i>=0;i--){
        const lk=localStorage.key(i);
        if(lk&&lk.startsWith('ukp_bhistory_')){
          const ym=lk.slice('ukp_bhistory_'.length);
          const arr=JSON.parse(localStorage.getItem(lk)||'null');
          if(Array.isArray(arr)&&!S.budgetHistory[ym]){S.budgetHistory[ym]=arr;bhChanged=true;}
          localStorage.removeItem(lk);
        }
      }
      if(bhChanged)_origLSs('budgetHistory',S.budgetHistory);
    }catch(e){}
    S.config=LS.g('cfg')||{pin:'',password:'',dark:(window.matchMedia&&matchMedia('(prefers-color-scheme: dark)').matches)?'true':'false',nama:'Pengguna'}; // v86: pengguna baru mengikuti tema sistem
    S.config.deviceId=getOrCreateDeviceId();
    dark=S.config.dark==='true';
    applyDark();
    migrateData();
    syncCycleViews();
    const _jmlLbl=document.getElementById('fJmlLbl');
    if(_jmlLbl)_jmlLbl.textContent='Jumlah ('+getCurrencyCfg().sym+')';
    if(typeof applyTheme==='function')applyTheme();
    if(typeof applyPattern==='function')applyPattern();
    const fs=S.config.fontSize;
    if(fs)document.documentElement.style.fontSize=fs==='small'?'13px':fs==='large'?'17px':'15px';
    if(S.config.highContrast)document.body.classList.add('high-contrast');
    if(S.config.reduceMotion)document.body.classList.add('reduce-motion');

    // Auto-backup cek (non-blocking, setelah app render)
    setTimeout(()=>checkAutoBackup(), 2000);

    // Bersihkan sisa preferensi WA lama bila ada
    try{
      ['ukp_wa_report_cfg','ukp_wa_last_daily','ukp_wa_last_weekly','ukp_waCfg'].forEach(k=>localStorage.removeItem(k));
    }catch(e){}

    // Boot cloud SEBELUM tampilkan splash — user tidak merasakan delay
    // Max tunggu 3 detik, setelah itu tetap lanjut
    const hasCfg=!!(LS.g('cloudCfg')?.apiKey);
    if(hasCfg){
      window.__cloudBootPending=true;
      bootCloud()
        .catch(e=>console.warn('[Cloud] Boot error:',e))
        .finally(()=>{window.__cloudBootPending=false;_showSplashOrApp();});
      // Fallback: jika boot cloud >3 detik, tetap tampilkan app
      setTimeout(()=>{window.__cloudBootPending=false;_showSplashOrApp();}, 3000);
    } else {
      _showSplashOrApp();
    }
  }catch(e){
    console.error('Boot error:',e);
    window.__cloudBootPending=false;
    document.documentElement.classList.remove('dk-pre');
    _showSplashOrApp();
  }
}

let _splashShown=false;
function _runLoginGateThenSplash(){
  const loadEl=document.getElementById('loading');
  const _cont=()=>{
    window.__loginGatePending=false;
    if(window.__emergencyTimeout) clearTimeout(window.__emergencyTimeout);
    if(loadEl)loadEl.style.display='none';
    startSplash();
  };
  const needsGate=_cfgOk()&&localStorage.getItem(_LG_LOCAL)!=='1';
  if(needsGate){
    window.__loginGatePending=true;
    if(loadEl)loadEl.style.display='';
    _loginGate(_cont);
  }else{
    window.__loginGatePending=false;
    if(window.__emergencyTimeout) clearTimeout(window.__emergencyTimeout);
    if(loadEl)loadEl.style.display='none';
    _cont();
  }
}
function _showSplashOrApp(){
  if(_splashShown)return; // hanya jalankan sekali
  _splashShown=true;
  window.__splashShownRef=true;
  document.documentElement.classList.remove('dk-pre');
  const loadEl=document.getElementById('loading');
  const seen=LS.g('onb_seen');
  if(!seen){
    window.__loginGatePending=false;
    if(window.__emergencyTimeout) clearTimeout(window.__emergencyTimeout);
    if(loadEl)loadEl.style.display='none';
    const ob=document.getElementById('onboard');
    if(ob){ob.style.display='flex';return;}
    LS.s('onb_seen',1);
  }
  _runLoginGateThenSplash();
}

// ══════════════════════════════════════════════════════════
// v17 NEW FEATURES & UPGRADES
// ══════════════════════════════════════════════════════════

// ── 1. ANIMATED NUMBER COUNTER ──
function animateNumber(el, from, to, duration=600, formatter=rps){
  if(!el)return;
  const start=performance.now();
  function update(now){
    const t=Math.min((now-start)/duration,1);
    const ease=t<.5?2*t*t:(4-2*t)*t-1;
    const cur=from+(to-from)*ease;
    el.textContent=formatter(cur);
    if(t<1)requestAnimationFrame(update);
  }
  requestAnimationFrame(update);
}

// ── 2. NET WORTH CALCULATOR ──
function calcNetWorth(){
  return calcNetWorthPure(totalSaldoEfektif(), S.aset||[], S.hutang||[], S.tabungan||[]);
}

// ── 3. SMART SUGGESTIONS ENGINE ──
function getSmartSuggestions(){
  const recentTxs=[...S.txs].sort((a,b)=>_parseLocalDate(b.tgl)-_parseLocalDate(a.tgl)).slice(0,30);
  const freq={};
  recentTxs.forEach(t=>{
    if(t.tipe==='pengeluaran'){
      const key=t.desk;
      if(!freq[key]){freq[key]={desk:t.desk,kat:t.kat,akun:t.akun,jumlah:t.jumlah,count:0};}
      freq[key].count++;
    }
  });
  return Object.values(freq).filter(x=>x.desk&&x.count>=2).sort((a,b)=>b.count-a.count).slice(0,5);
}

// ── 4. QUICK AMOUNT PRESETS ──
function setQuickAmt(amt){
  const el=document.getElementById('fJml');
  if(el){el.value=formatMoneyVal(amt);el.dispatchEvent(new Event('input'));}
}

function getSmartAmts(){
  const cc=getCurrencyCfg();
  const minAmt=cc.dec>0?1:1000;
  const maxAmt=cc.dec>0?50000:50000000;
  const freq={};
  S.txs.forEach(t=>{
    const raw=+t.jumlah||0;
    const v=cc.dec>0?Math.round(raw*100)/100:Math.round(raw);
    if(v>=minAmt&&v<=maxAmt) freq[v]=(freq[v]||0)+1;
  });
  const sorted=Object.entries(freq)
    .sort((a,b)=>b[1]-a[1])
    .slice(0,8)
    .map(e=>+e[0])
    .sort((a,b)=>a-b);
  const defaults=cc.quickAmts||[5000,10000,20000,50000,100000,200000,500000];
  return [...new Set([...sorted,...defaults])].sort((a,b)=>a-b).slice(0,10);
}

function renderQuickAmts(){
  const amts=getSmartAmts();
  const symPfx=getCurrencyCfg().sym+'\u00A0';
  return`<div class="quick-amts">${amts.map(a=>`<button class="quick-amt haptic" onclick="setQuickAmt(${a})">${rps(a).replace(symPfx,'')}</button>`).join('')}</div>`;
}

function refreshSmartAmts(){
  const wrap=document.getElementById('smartAmtsWrap');
  if(wrap) wrap.innerHTML=renderQuickAmts();
}

// ── 5. RECURRING TRANSACTION DETECTION ──
function detectRecurring(){
  const cur=getCurrentCycleMY();
  const lm=prevM(cur.m,cur.y);
  const thisMonthTxs=txMonth(cur.m,cur.y);
  const lastMonthTxs=txMonth(lm.m,lm.y);
  const recurring=[];
  lastMonthTxs.forEach(lt=>{
    const match=thisMonthTxs.find(tt=>tt.desk===lt.desk&&_sameId(tt.kat,lt.kat)&&Math.abs(+tt.jumlah-+lt.jumlah)<+lt.jumlah*0.05);
    if(match)recurring.push({...match,isRecurring:true});
  });
  return recurring;
}

// FIX Bug#4&#6: Helper aman untuk tambah bulan — cegah overflow (mis. 31 Jan → 3 Mar)
function addMonthSafe(dateObj, months){
  const d = new Date(dateObj);
  const targetMonth = d.getMonth() + months;
  const targetYear  = d.getFullYear() + Math.floor(targetMonth / 12);
  const clampedMonth = ((targetMonth % 12) + 12) % 12;
  const maxDay = new Date(targetYear, clampedMonth + 1, 0).getDate();
  return new Date(targetYear, clampedMonth, Math.min(d.getDate(), maxDay));
}

// ── v42: RECURRING TX DUE CHECK ──
// A-02: jatuh tempo berikutnya setelah `last`, berjangkar pada tanggal template (`anchor`)
function _recNext(last,period,anchor){
  const d=new Date(last+'T00:00:00'),a=new Date(anchor+'T00:00:00');
  const clamp=(y,m,day)=>new Date(y,m,Math.min(day,new Date(y,m+1,0).getDate()));
  const iso=x=>x.getFullYear()+'-'+String(x.getMonth()+1).padStart(2,'0')+'-'+String(x.getDate()).padStart(2,'0');
  let n;
  if(period==='harian'){n=new Date(d);n.setDate(d.getDate()+1);}
  else if(period==='mingguan'){n=new Date(d);n.setDate(d.getDate()+7);}
  else if(period==='tahunan'){n=clamp(d.getFullYear()+1,a.getMonth(),a.getDate());}
  else{n=clamp(d.getFullYear(),d.getMonth()+1,a.getDate());}
  return iso(n);
}
function _recOccurrences(t,today2){
  const period=t.recurringPeriod||'bulanan';
  let cur=t.lastGenerated||t.tgl,guard=0;const occ=[];
  while(guard++<400){
    const nx=_recNext(cur,period,t.tgl);
    if(nx>today2)break;
    cur=nx;
    const sudah=S.txs.some(tt=>!_sameId(tt.id,t.id)&&tt.tgl===nx&&tt.desk===t.desk&&_sameId(tt.kat,t.kat)&&_sameId(tt.akun,t.akun)&&Math.abs(+tt.jumlah-+t.jumlah)<=+t.jumlah*0.05);
    if(!sudah)occ.push(nx);
  }
  return occ.slice(-12);
}

function checkRecurringDue(){
  const today2=today();
  const snoozeKey='ukp_recurringSnooze';
  if(localStorage.getItem(snoozeKey)===today2)return;
  const recurringTemplates=S.txs.filter(t=>t.isRecurring&&t.recurringPeriod);
  if(!recurringTemplates.length)return;
  const due=[];
  recurringTemplates.forEach(t=>{_recOccurrences(t,today2).forEach(d=>due.push({...t,nextDate:d,_tok:t.id+'|'+d}));});
  if(!due.length)return;
  const sh=document.getElementById('genSheet');
  const periodLabel={harian:'Harian',mingguan:'Mingguan',bulanan:'Bulanan',tahunan:'Tahunan'};
  sh.innerHTML=`<div class="sheet-handle"></div>
  <div class="sheet-title">🔄 Transaksi Berulang Jatuh Tempo</div>
  <div class="ukp-box-purp" style="border-radius:12px;padding:12px 14px;margin-bottom:14px;font-size:13px;font-weight:600">
    Ada <strong>${due.length}</strong> transaksi rutin yang belum dicatat:
  </div>
  <div style="display:flex;flex-direction:column;gap:8px;margin-bottom:16px">
    ${due.map(t=>`
    <div style="background:var(--surf2);border-radius:12px;padding:12px 14px;display:flex;align-items:center;gap:12px">
      <div style="font-size:22px">${t.tipe==='pemasukan'?'⬆️':'⬇️'}</div>
      <div style="flex:1">
        <div style="font-size:13px;font-weight:700;color:var(--txt)">${esc(t.desk)}</div>
        <div style="font-size:12px;color:var(--txt3)">${fmtTgl(t.nextDate)} · ${periodLabel[t.recurringPeriod]||t.recurringPeriod}</div>
      </div>
      <div style="font-size:13px;font-weight:800;color:${t.tipe==='pemasukan'?'var(--inc)':'var(--exp)'}">${rps(t.jumlah)}</div>
    </div>`).join('')}
  </div>
  <button class="btn btn-p" onclick="catetRecurringBatch(${JSON.stringify(due.map(t=>t._tok)).replace(/"/g,'&quot;')})" style="margin-bottom:8px">
    ✅ Catat Semua Sekarang (${due.length} transaksi)
  </button>
  <button class="btn btn-g" onclick="localStorage.setItem('ukp_recurringSnooze','${today2}');closeSheet('ovGen')">Nanti Saja</button>`;
  openSheet('ovGen');
}

function catetRecurringBatch(tokens){
  let count=0,skipped=[];
  const blocked=new Set();
  const list=(tokens||[]).map(tk=>{const [id,tgl]=String(tk).split('|');return {id,tgl};}).sort((x,y)=>x.tgl<y.tgl?-1:x.tgl>y.tgl?1:0);
  list.forEach(({id,tgl})=>{
    const t=S.txs.find(x=>_sameId(x.id,id));
    if(!t||blocked.has(String(id)))return;
    const isTransfer=(t.subTipe==='pindah'||t.subTipe==='mutasi');
    if(isTransfer){
      const linked=t.linkedId?S.txs.find(x=>_sameId(x.id,t.linkedId)):null;
      const outLeg=t.tipe==='pengeluaran'?t:(linked&&linked.tipe==='pengeluaran'?linked:null);
      const inLeg=t.tipe==='pemasukan'?t:(linked&&linked.tipe==='pemasukan'?linked:null);
      if(outLeg){
        const sf=hitungSaldoEfektif(outLeg.akun);
        if((+outLeg.jumlah||0)>sf){
          skipped.push(t.desk);
          blocked.add(String(id));
          if(linked)blocked.add(String(linked.id));
          return;
        }
      }
      const nowIso=new Date().toISOString();
      const idOut=luid(),idIn=inLeg?luid():null;
      if(outLeg){
        const newOut={...outLeg,id:idOut,tgl,fotoUrl:'',fotoId:'',createdAt:Date.now(),updatedAt:nowIso};
        delete newOut.isRecurring;delete newOut.recurringPeriod;delete newOut.lastGenerated;
        newOut.linkedId=idIn||null;
        S.txs.push(newOut);
      }
      if(inLeg){
        const newIn={...inLeg,id:idIn,tgl,fotoUrl:'',fotoId:'',createdAt:Date.now(),updatedAt:nowIso};
        delete newIn.isRecurring;delete newIn.recurringPeriod;delete newIn.lastGenerated;
        newIn.linkedId=outLeg?idOut:null;
        S.txs.push(newIn);
      }
      t.lastGenerated=tgl;t.updatedAt=nowIso;
      if(linked){linked.lastGenerated=tgl;linked.updatedAt=nowIso;blocked.add(String(linked.id));}
      count++;
      return;
    }
    if(t.tipe==='pengeluaran'){
      const sf=hitungSaldoEfektif(t.akun);
      if((+t.jumlah||0)>sf){skipped.push(t.desk);blocked.add(String(id));return;}
    }
    const nowIso=new Date().toISOString();
    const newTx={...t,id:luid(),tgl,fotoUrl:'',fotoId:'',createdAt:Date.now(),updatedAt:nowIso};
    delete newTx.isRecurring;delete newTx.recurringPeriod;delete newTx.lastGenerated;delete newTx.linkedId;
    S.txs.push(newTx);
    if(newTx.subTipe==='tabungan'&&newTx.goalId){
      const g=S.tabungan.find(x=>_sameId(x.id,newTx.goalId));
      if(g){g.saldo=(+g.saldo||0)+(+newTx.jumlah||0);LS.s('tabungan',S.tabungan);}
    }
    t.lastGenerated=tgl;t.updatedAt=nowIso;
    count++;
  });
  if(count>0){
    LS.s('txs',S.txs);
    closeSheet('ovGen');
    renderAll();
    toast('✅ '+count+' transaksi berulang dicatat!'+(skipped.length?'\n⚠️ Dilewati (saldo kurang): '+skipped.join(', '):''));
  }else if(skipped.length){
    closeSheet('ovGen');
    toast('⚠️ Saldo tidak cukup untuk: '+skipped.join(', '));
  }
}

// ── 6. BUDGET ALERT SYSTEM ──
function getBudgetAlerts(){
  if(S.config&&S.config.budgetAlert===false)return[];
  const alerts=[];
  const cur=getCurrentCycleMY();
  const mn=txMonth(cur.m,cur.y);
  S.budget.forEach(b=>{
    const exp=mn.filter(t=>isRealExpense(t)&&_sameId(t.kat,b.katId)).reduce((s,t)=>s+(+t.jumlah),0);
    const pct=b.amount>0?(exp/b.amount)*100:0;
    if(pct>=100)alerts.push({type:'over',katId:b.katId,exp,limit:b.amount,pct});
    else if(pct>=80)alerts.push({type:'near',katId:b.katId,exp,limit:b.amount,pct});
  });
  return alerts;
}

// ── 7. FINANCIAL PROJECTION ENGINE ──
function calcProjection(){
  const cur=getCurrentCycleMY();
  const last3=[];
  for(let i=2;i>=0;i--){
    let m=cur.m-i,y=cur.y;
    while(m<0){m+=12;y--;}
    const s=calcS(txMonth(m,y));
    last3.push(s);
  }
  const avgInc=last3.reduce((s,x)=>s+x.inc,0)/3;
  const avgExp=last3.reduce((s,x)=>s+x.exp,0)/3;
  const avgTab=last3.reduce((s,x)=>s+x.tab,0)/3;
  const avgNet=avgInc-avgExp-avgTab;
  return{avgInc,avgExp,avgTab,avgNet,monthlyGrowth:avgNet};
}

// ── 8. EXPENSE CATEGORY PIE DATA ──
function getCategoryPieData(txs){
  const katMap={};
  txs.filter(t=>isRealExpense(t)).forEach(t=>{
    katMap[t.kat]=(katMap[t.kat]||0)+(+t.jumlah||0);
  });
  const total=Object.values(katMap).reduce((s,v)=>s+v,0)||1;
  const colors=['#6C5CE7','#E17055','#00B894','#FDCB6E','#0984E3','#E91E8C','#00CEC9','#FD79A8','#A29BFE','#55EFC4'];
  return Object.entries(katMap)
    .sort((a,b)=>b[1]-a[1])
    .slice(0,8)
    .map(([kid,amt],i)=>({kid:_idVal(kid),amt,pct:Math.round((amt/total)*100),color:colors[i%colors.length]}));
}

// ── 9. DAYS IN MONTH TRACKER ──
function getDayProgress(){
  const now=new Date();now.setHours(0,0,0,0);
  const cur=getCurrentCycleMY(now);
  const cr=getCycleRange(cur.m,cur.y);
  const daysInMonth=cr.dim;
  const daysPassed=Math.max(1,Math.min(daysInMonth,Math.floor((now-cr.startDate)/86400000)+1));
  const daysLeft=Math.max(0,daysInMonth-daysPassed);
  return{daysPassed,daysLeft,daysInMonth,pct:Math.round((daysPassed/daysInMonth)*100)};
}

// ── 10. CLIPBOARD COPY UTILITY ──
function copyToClipboard(text, msg='Tersalin!'){
  if(navigator.clipboard){
    navigator.clipboard.writeText(text).then(()=>toast('📋 '+msg)).catch(()=>fallbackCopy(text,msg));
  }else{fallbackCopy(text,msg);}
}
function fallbackCopy(text,msg){
  const el=document.createElement('textarea');
  el.value=text;el.style.position='fixed';el.style.opacity='0';
  document.body.appendChild(el);el.focus();el.select();
  try{document.execCommand('copy');toast('📋 '+msg);}catch(e){toast('Gagal salin');}
  document.body.removeChild(el);
}

// ── 11. ENHANCED EXPORT XLSX ──
// ── NATIVE FILE SAVE HELPER (v54) ──────────────────────────────────────────
// Menangani download file di Android WebView (APK) dan browser biasa.
// Di WebView, XLSX.writeFile / doc.save() hanya trigger notif kosong
// karena <a download> tidak didukung. Solusi: encode Base64 lalu
// kirim ke native layer via NativeBridge.saveFile / Android interface.
//
// Cara pakai di sisi Android (WebView):
//   webView.addJavascriptInterface(new Object() {
//     @JavascriptInterface
//     public void saveFile(String base64Data, String fileName, String mimeType) {
//       // decode base64 → bytes → simpan ke Downloads via MediaStore
//     }
//   }, "AndroidBridge");
//
// Fungsi ini otomatis memilih jalur yang tersedia.
// ────────────────────────────────────────────────────────────────────────────
function _isWebView(){
  const ua = navigator.userAgent||'';
  // WebView Android ditandai 'wv', atau tidak ada 'Chrome/' versi full,
  // atau objek Android/NativeBridge tersedia (injected oleh native layer)
  return /wv/.test(ua)
    || (window.AndroidBridge != null)
    || (window.Android != null)
    || (/Android/.test(ua) && !/Chrome\/\d+\.\d+/.test(ua));
}

async function _saveFileNative(blob, fileName, mimeType){
  // ── Jalur 1: AndroidBridge.saveFile (interface baru yang disarankan) ──
  if(window.AndroidBridge && typeof window.AndroidBridge.saveFile === 'function'){
    try{
      const b64 = await _blobToBase64(blob);
      window.AndroidBridge.saveFile(b64.split(',')[1], fileName, mimeType);
      return true;
    }catch(e){ console.warn('[saveFile] AndroidBridge gagal:', e); }
  }
  // ── Jalur 2: NativeBridge.saveFile (interface lama / custom) ──
  if(window.NativeBridge && typeof window.NativeBridge.saveFile === 'function'){
    try{
      const b64 = await _blobToBase64(blob);
      window.NativeBridge.saveFile(b64.split(',')[1], fileName, mimeType);
      return true;
    }catch(e){ console.warn('[saveFile] NativeBridge.saveFile gagal:', e); }
  }
  // ── Jalur 3: Android (legacy interface) ──
  if(window.Android && typeof window.Android.saveFile === 'function'){
    try{
      const b64 = await _blobToBase64(blob);
      window.Android.saveFile(b64.split(',')[1], fileName, mimeType);
      return true;
    }catch(e){ console.warn('[saveFile] Android gagal:', e); }
  }
  // ── Jalur 4: postMessage ke parent (Flutter WebView / Capacitor) ──
  if(window.flutter_inappwebview || window.FlutterChannel){
    try{
      const b64 = await _blobToBase64(blob);
      const msg = {type:'saveFile',data:b64.split(',')[1],fileName,mimeType};
      if(window.flutter_inappwebview) window.flutter_inappwebview.callHandler('saveFile', msg);
      else window.FlutterChannel.postMessage(JSON.stringify(msg));
      return true;
    }catch(e){ console.warn('[saveFile] Flutter bridge gagal:', e); }
  }
  // ── Jalur 5: fallback browser biasa (<a download>) ──
  try{
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url; a.download = fileName;
    document.body.appendChild(a); a.click();
    setTimeout(()=>{ URL.revokeObjectURL(url); a.remove(); }, 1500);
    return true;
  }catch(e){ console.warn('[saveFile] <a download> gagal:', e); }
  return false;
}

function _blobToBase64(blob){
  return new Promise((res, rej)=>{
    const r = new FileReader();
    r.onload = ()=> res(r.result);
    r.onerror = ()=> rej(r.error);
    r.readAsDataURL(blob);
  });
}

// Wrapper untuk XLSX — menggantikan XLSX.writeFile di WebView
async function _xlsxSave(wb, fileName){
  if(_isWebView()){
    try{
      const wbout = XLSX.write(wb, {bookType:'xlsx', type:'array'});
      const blob = new Blob([wbout], {type:'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet'});
      const ok = await _saveFileNative(blob, fileName, 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
      if(!ok) throw new Error('Semua jalur save gagal');
      return true;
    }catch(e){
      console.warn('[xlsxSave] WebView path gagal, fallback ke writeFile:', e);
    }
  }
  // Browser biasa — pakai XLSX.writeFile normal
  XLSX.writeFile(wb, fileName);
  return true;
}

// Wrapper untuk jsPDF — menggantikan doc.save() di WebView
async function _pdfSave(doc, fileName){
  if(_isWebView()){
    try{
      const pdfBytes = doc.output('arraybuffer');
      const blob = new Blob([pdfBytes], {type:'application/pdf'});
      const ok = await _saveFileNative(blob, fileName, 'application/pdf');
      if(!ok) throw new Error('Semua jalur save gagal');
      return true;
    }catch(e){
      console.warn('[pdfSave] WebView path gagal, fallback ke doc.save:', e);
    }
  }
  doc.save(fileName);
  return true;
}
// ────────────────────────────────────────────────────────────────────────────

function exportSummarySheet(wb){
  const now=new Date();
  const nw=calcNetWorth();
  const proj=calcProjection();
  const data=[
    ['RINGKASAN KEUANGAN - UangKu Pro '+APP_VERSION,''],
    ['Tanggal Ekspor',now.toLocaleString('id-ID')],
    [''],
    ['=== KEKAYAAN BERSIH ===',''],
    ['Total Saldo Akun',nw.akun],
    ['Total Aset',nw.aset],
    ['Total Hutang',nw.hutang],
    ['Kekayaan Bersih (Net Worth)',nw.netto],
    [''],
    ['=== PROYEKSI 3 BULAN ===',''],
    ['Rata-rata Pemasukan/bln',proj.avgInc],
    ['Rata-rata Pengeluaran/bln',proj.avgExp],
    ['Rata-rata Tabungan/bln',proj.avgTab],
    ['Rata-rata Surplus/bln',proj.avgNet],
    [''],
    ['=== STATISTIK KESELURUHAN ===',''],
    ['Total Transaksi',S.txs.length],
    ['Total Akun',S.akun.length],
    ['Total Kategori',S.kat.length],
    ['Goal Tabungan Aktif',S.tabungan.filter(g=>g.saldo<g.target).length],
    ['Hutang Aktif',S.hutang.filter(h=>h.sisa>0).length],
    ['Tagihan Aktif',S.tagihan.filter(t=>!t.lunas).length],
  ];
  const ws=XLSX.utils.aoa_to_sheet(data);
  ws['!cols']=[{wch:30},{wch:20}];
  XLSX.utils.book_append_sheet(wb,'Ringkasan',ws);
}

// ── 12. HAPTIC FEEDBACK (if available) ──
function haptic(type='light'){
  if(window.navigator&&window.navigator.vibrate){
    if(type==='light')navigator.vibrate(5);
    else if(type==='medium')navigator.vibrate(10);
    else if(type==='heavy')navigator.vibrate([15,5,15]);
  }
}

// ── 13. SMART DATE FORMATTING ──
function smartDate(tgl){
  if(!tgl)return'';
  const today=new Date();today.setHours(0,0,0,0);
  const d=new Date(tgl+'T00:00:00');
  const diff=Math.round((today-d)/(1000*60*60*24));
  if(diff===0)return'Hari ini';
  if(diff===1)return'Kemarin';
  if(diff<=7)return diff+' hari lalu';
  if(diff<=30)return Math.round(diff/7)+' minggu lalu';
  return d.toLocaleDateString('id-ID',{day:'numeric',month:'short',year:d.getFullYear()!==today.getFullYear()?'numeric':undefined});
}

// ── 14. TAGIHAN COUNTDOWN ──
function tagihanCountdown(tgl){
  const today=new Date();today.setHours(0,0,0,0);
  const due=new Date(tgl+'T00:00:00');
  const diff=Math.round((due-today)/(1000*60*60*24));
  if(diff<0)return`<span class="tagihan-countdown tc-late">Terlambat ${Math.abs(diff)} hari</span>`;
  if(diff===0)return`<span class="tagihan-countdown tc-urgent">Jatuh tempo hari ini!</span>`;
  if(diff<=3)return`<span class="tagihan-countdown tc-urgent">${diff} hari lagi</span>`;
  if(diff<=7)return`<span class="tagihan-countdown tc-soon">${diff} hari lagi</span>`;
  return`<span class="tagihan-countdown tc-ok">${diff} hari lagi</span>`;
}

// ── 15. SPENDING TREND ANALYSIS ──
function getSpendingTrend(){
  const curCy=getCurrentCycleMY();
  const m=curCy.m,y=curCy.y;
  const prev=prevM(m,y);
  const cur=calcS(txMonth(m,y));
  const prd=calcS(txMonth(prev.m,prev.y));
  const pLbl=getStartDay()>1?'periode lalu':'bulan lalu';
  if(!prd.exp)return{pct:0,dir:'eq',label:'sama seperti '+pLbl};
  const pct=Math.round(((cur.exp-prd.exp)/prd.exp)*100);
  if(pct>5)return{pct,dir:'up',label:`naik ${Math.abs(pct)}% dari ${pLbl}`};
  if(pct<-5)return{pct,dir:'dn',label:`turun ${Math.abs(pct)}% dari ${pLbl}`};
  return{pct,dir:'eq',label:'stabil dibanding '+pLbl};
}

// ── 16. TRANSACTION DUPLICATE CHECKER ──
function checkDuplicate(desk,jumlah,tgl){
  const recent=S.txs.filter(t=>t.tgl===tgl&&t.desk===desk&&Math.abs(+t.jumlah-+jumlah)<10);
  return recent.length>0;
}

// ── 17. INCOME DIVERSITY SCORE ──
function calcIncomeDiversity(){
  const cur=getCurrentCycleMY();
  const mn=txMonth(cur.m,cur.y);
  const incTxs=mn.filter(t=>t.tipe==='pemasukan');
  const katCounts={};
  incTxs.forEach(t=>{katCounts[t.kat]=(katCounts[t.kat]||0)+(+t.jumlah||0);});
  const sources=Object.keys(katCounts).length;
  if(sources===0)return{score:0,label:'Belum ada pemasukan',sources};
  if(sources===1)return{score:30,label:'1 sumber pendapatan',sources};
  if(sources===2)return{score:60,label:'2 sumber pendapatan',sources};
  return{score:Math.min(100,60+(sources-2)*10),label:sources+' sumber pendapatan',sources};
}

// ── 18. BUDGET EFFICIENCY ──
function calcBudgetEfficiency(){
  const cur=getCurrentCycleMY();
  const mn=txMonth(cur.m,cur.y);
  if(!S.budget.length)return null;
  let totalBudget=0,totalSpent=0;
  S.budget.forEach(b=>{
    const spent=mn.filter(t=>isRealExpense(t)&&_sameId(t.kat,b.katId)).reduce((s,t)=>s+(+t.jumlah),0);
    totalBudget+=b.amount;totalSpent+=Math.min(spent,b.amount);
  });
  return totalBudget>0?Math.round((totalSpent/totalBudget)*100):null;
}

// ── 19. EXPORT TO TEXT SUMMARY ──
function exportTextSummary(){
  const cur=getCurrentCycleMY();
  const mn=txMonth(cur.m,cur.y);
  const ms=calcS(mn);
  const nw=calcNetWorth();
  const bulan=cycleMonthLabel(cur.m,cur.y,'long');
  const txt=`📊 LAPORAN KEUANGAN - ${bulan}
━━━━━━━━━━━━━━━━━━━━━
💰 PEMASUKAN : ${rp(ms.inc)}
💸 PENGELUARAN: ${rp(ms.exp)}
🎯 TABUNGAN  : ${rp(ms.tab)}
📈 SURPLUS   : ${rp(ms.net)}
━━━━━━━━━━━━━━━━━━━━━
🏦 KEKAYAAN BERSIH: ${rp(nw.netto)}
━━━━━━━━━━━━━━━━━━━━━
Dibuat oleh UangKu Pro ${APP_VERSION}`;
  copyToClipboard(txt,'Laporan tersalin!');
}

// ── 20. SMART NOTIFICATION SYSTEM ──
function _getStorageUsageInfo(){
  try{
    let total=0;
    for(const k in localStorage){
      if(Object.prototype.hasOwnProperty.call(localStorage,k)){
        total+=((localStorage[k]||'').length+(k||'').length)*2;
      }
    }
    const kb=Math.round(total/1024);
    const pct=Math.round((kb/5120)*100);
    return {kb,pct};
  }catch(e){
    return {kb:0,pct:0};
  }
}

function getActiveNotifications(){
  const items=[];
  const now=new Date();
  const today0=new Date(now.getFullYear(),now.getMonth(),now.getDate());

  // 1. Hutang jatuh tempo (lewat & <= 3 hari ke depan)
  S.hutang.filter(h=>h.tipe==='hutang'&&h.sisa>0&&h.jatuhTempo).forEach(h=>{
    const due=_parseLocalDate(h.jatuhTempo);
    if(isNaN(due.getTime()))return;
    const due0=new Date(due.getFullYear(),due.getMonth(),due.getDate());
    const diff=Math.round((due0-today0)/86400000);
    if(diff<0){
      items.push({
        kind:'hutang',
        ico:'💸',
        color:'var(--exp)',
        title:'Hutang Jatuh Tempo',
        body:`${esc(h.nama)} — ${rps(h.sisa)} (lewat ${Math.abs(diff)} hari)`,
        insightMsg:`Hutang ke ${esc(h.nama)} lewat jatuh tempo ${Math.abs(diff)} hari`,
        onclick:'showHutang()',
        urgent:true,
      });
    }else if(diff<=3){
      items.push({
        kind:'hutang',
        ico:'💸',
        color:diff===0?'var(--exp)':'var(--gold)',
        title:diff===0?'Hutang Jatuh Tempo Hari Ini':'Hutang Mendekati Jatuh Tempo',
        body:`${esc(h.nama)} — ${rps(h.sisa)} (${diff===0?'hari ini':'dalam '+diff+' hari'})`,
        insightMsg:`Hutang ke ${esc(h.nama)} jatuh tempo ${diff===0?'hari ini':'dalam '+diff+' hari'}`,
        onclick:'showHutang()',
        urgent:diff===0,
      });
    }
  });

  // 2. Tagihan rutin (-2 s/d +7 hari)
  S.tagihan.filter(t=>!t.lunas&&t.tgl).forEach(t=>{
    const due=_parseLocalDate(t.tgl);
    if(isNaN(due.getTime()))return;
    const due0=new Date(due.getFullYear(),due.getMonth(),due.getDate());
    const diff=Math.round((due0-today0)/86400000);
    if(diff<=7&&diff>=-2){
      const label=diff<0?`Lewat ${Math.abs(diff)} hari`:diff===0?'Hari ini':`${diff} hari lagi`;
      items.push({
        kind:'tagihan',
        ico:esc(t.emoji||'📅'),
        color:diff<0?'var(--exp)':'var(--gold)',
        title:`Tagihan: ${esc(t.nama)}`,
        body:`${rps(t.jumlah)} — ${label}`,
        insightMsg:`Tagihan ${esc(t.nama)} ${diff<0?'terlambat '+Math.abs(diff)+' hari':diff===0?'jatuh tempo hari ini':'dalam '+diff+' hari'}`,
        onclick:'showTagihan()',
        urgent:diff<=0,
      });
    }
  });

  // 3. Budget >= 80% (menghormati toggle Notifikasi Budget)
  if(S.config&&S.config.budgetAlert!==false){
    getBudgetAlerts().forEach(a=>{
      const katName=kn(a.katId)||'Kategori';
      const isOver=a.type==='over';
      items.push({
        kind:'budget',
        ico:'🎯',
        color:isOver?'var(--exp)':'var(--gold)',
        title:`Budget ${esc(katName)} ${isOver?'Terlampaui':'Hampir Habis'}`,
        body:`${Math.round(a.pct)}% terpakai — ${isOver?'lebih '+rps(a.exp-a.limit):'sisa '+rps(a.limit-a.exp)}`,
        insightMsg:`Budget ${esc(katName)} ${isOver?'sudah terlampaui':'hampir habis'} (${Math.round(a.pct)}%)`,
        onclick:'showBudget()',
        urgent:isOver,
      });
    });
  }

  // 4. Saldo minus non-kredit (menghormati toggle Peringatan Saldo Minus)
  if(S.config&&S.config.saldoWarning!==false){
    S.akun.filter(a=>a.tipe!=='kredit').forEach(a=>{
      const s=hitungSaldoEfektif(a.id);
      if(s<0){
        items.push({
          kind:'saldo',
          ico:'⚠️',
          color:'var(--exp)',
          title:`Saldo Minus: ${esc(a.nama)}`,
          body:`Saldo: ${rps(s)} — perlu penyesuaian`,
          insightMsg:`Saldo ${esc(a.nama)} minus (${rps(s)})`,
          onclick:'showAkun()',
          urgent:true,
        });
      }
    });
  }

  // 5. Peringatan localStorage bila mendekati limit 5MB (mis. fallback non-IDB)
  const {pct:lsPct}=_getStorageUsageInfo();
  if(lsPct>=75){
    items.push({
      kind:'storage',
      ico:'💾',
      color:lsPct>=90?'var(--exp)':'var(--gold)',
      title:'Penyimpanan '+(lsPct>=90?'Hampir Penuh':'Perlu Diperhatikan'),
      body:`Terpakai ${lsPct}% — disarankan backup data sekarang`,
      insightMsg:`Penyimpanan lokal terpakai ${lsPct}%`,
      onclick:'showBackupCenter()',
      urgent:lsPct>=90,
    });
  }

  items.sort((a,b)=>(b.urgent?1:0)-(a.urgent?1:0));
  return items;
}

function getUrgentNotifications(){
  return getActiveNotifications()
    .filter(n=>n.kind!=='storage')
    .map(n=>({type:n.kind,msg:n.insightMsg,ico:n.ico,urgent:n.urgent}));
}

// ── 21. RENDER URGENT NOTIFICATIONS BADGE ──
function renderNotifBadge(){
  const count=getActiveNotifications().length;
  const moreBtn=document.querySelector('.nb:last-child');
  if(moreBtn){
    const existing=moreBtn.querySelector('.notif-badge');
    if(existing)existing.remove();
    if(count>0){
      const badge=document.createElement('div');
      badge.className='notif-badge';
      badge.textContent=count>9?'9+':count;
      moreBtn.style.position='relative';
      moreBtn.appendChild(badge);
    }
  }
}

// ══════════════════════════════════════════════════════
// v28 UI UPGRADE — 10 IDEAS RENDER FUNCTIONS
// ══════════════════════════════════════════════════════

// IDEA 10: Bento Grid
function renderBentoGrid(ms,mn,totalSaldo){
  const now=new Date();
  // streak = how many consecutive days user has logged a tx ending today
  const sortedDays=[...new Set(S.txs.map(t=>t.tgl))].sort().reverse();
  let streak=0;
  const today=now.toLocalISODate();
  let checkDate=new Date(now);
  for(let i=0;i<365;i++){
    const ds=checkDate.toLocalISODate();
    if(sortedDays.includes(ds)){streak++;checkDate.setDate(checkDate.getDate()-1);}
    else if(i===0&&ds!==today){break;}
    else{break;}
  }
  const ratioSave=ms.inc>0?Math.round((ms.tab||0)/ms.inc*100):0;
  const topKatM={};
  mn.filter(t=>isRealExpense(t)).forEach(t=>{topKatM[t.kat]=(topKatM[t.kat]||0)+(+t.jumlah);});
  const topKatArr=Object.entries(topKatM).sort((a,b)=>b[1]-a[1]);
  const borosKat=topKatArr[0];
  const borosKatId=borosKat?_idVal(borosKat[0]):null;
  const borosName=borosKat?kn(borosKatId):'–';
  const borosIco=borosKat?ki(borosKatId):'–';
  const netPos=ms.net>=0;
  const pLbl=getStartDay()>1?'siklus ini':'bulan ini';

  return `<div style="margin:0 14px 4px;display:flex;justify-content:space-between;align-items:center">
    <span class="sec-title" style="color:var(--txt);font-size:13px;font-weight:800"><svg class="sec-ico" aria-hidden="true" viewBox="0 0 24 24"><use href="#sc-bars"/></svg>Ringkasan Cepat</span>
  </div>
  <div class="bento-grid">
    <div class="bento-cell bento-tall" style="background:linear-gradient(145deg,var(--p),var(--p2));color:#fff" onclick="goTab('tx')">
      <div class="bento-content" style="min-height:200px">
        <div>
          <div class="bento-lbl">Total Saldo</div>
          <div style="font-size:12px;opacity:.55;margin-bottom:8px">${S.akun.length} akun aktif</div>
        </div>
        <div>
          <div class="bento-val" style="font-size:20px;color:#fff">${rps(totalSaldo)}</div>
          <div class="bento-sub">${netPos?'+':''}${rps(ms.net)} ${pLbl}</div>
        </div>
      </div>
    </div>
    <div class="bento-cell" style="background:${ratioSave>=20?'#ecfdf5':'rgba(245,158,11,.1)'};color:${ratioSave>=20?'#065f46':'#92400e'}">
      <div class="bento-content">
        <span class="bento-ico-top">💰</span>
        <div>
          <div class="bento-lbl">Rasio Hemat</div>
          <div class="bento-val" style="font-size:26px;color:${ratioSave>=20?'#059669':'#d97706'}">${ratioSave}%</div>
          <div class="bento-sub">${ratioSave>=30?'Luar biasa!':ratioSave>=15?'Bagus':'Perlu ditingkatkan'}</div>
        </div>
      </div>
    </div>
    <div class="bento-cell" style="background:rgba(232,68,90,.08);color:var(--exp)" onclick="goTab('lap')">
      <div class="bento-content">
        <span class="bento-ico-top">${borosIco}</span>
        <div>
          <div class="bento-lbl" style="color:var(--exp)">Terboros</div>
          <div style="font-size:13px;font-weight:800;color:var(--exp);line-height:1.2">${esc(borosName)}</div>
          <div class="bento-sub" style="color:var(--exp)">${borosKat?rps(borosKat[1]):'belum ada'}</div>
        </div>
      </div>
    </div>
    <div class="bento-cell bento-wide" style="background:linear-gradient(135deg,rgba(255,112,67,.12),rgba(232,68,90,.08))">
      <div class="bento-content" style="flex-direction:row;align-items:center;gap:14px;min-height:70px">
        <div>
          <div class="bento-streak" style="color:var(--exp)">🔥 ${streak}</div>
          <div class="bento-streak-lbl" style="color:var(--txt3)">HARI CATAT BERTURUT</div>
        </div>
        <div style="flex:1;text-align:right">
          <div style="font-size:12px;color:var(--txt2);font-weight:700">${mn.length} transaksi</div>
          <div style="font-size:12px;color:var(--txt3);margin-top:2px">${pLbl}</div>
        </div>
      </div>
    </div>
  </div>`;
}

// IDEA 5: Budget Ring Cards
function renderBudgetRingCards(mn){
  if(!S.budget||!S.budget.length)return'';
  const COLORS=['#3158D4','#E8445A','#F59E0B','#0BAB6A','#FF7043','#8B5CF6'];
  const cards=S.budget.slice(0,6).map((b,i)=>{
    const spent=mn.filter(t=>isRealExpense(t)&&_sameId(t.kat,b.katId)).reduce((s,t)=>s+(+t.jumlah),0);
    const pct=b.amount>0?Math.min(100,Math.round(spent/b.amount*100)):0;
    const clr=pct>=100?'#E8445A':pct>=80?'#F59E0B':'#0BAB6A';
    const clsCard=pct>=100?'over-budget':pct>=80?'near-budget':'';
    const circ=2*Math.PI*16;
    const dash=(pct/100)*circ;
    return `<div class="budget-ring-card ${clsCard}" onclick="goToBudget()">
      <div class="budget-ring-ico">${ki(b.katId)||'📦'}</div>
      <svg width="42" height="42" viewBox="0 0 42 42">
        <circle cx="21" cy="21" r="16" fill="none" stroke="var(--bdr)" stroke-width="5"/>
        <circle cx="21" cy="21" r="16" fill="none" stroke="${clr}" stroke-width="5"
          stroke-dasharray="${dash.toFixed(1)} ${circ.toFixed(1)}"
          stroke-dashoffset="${(circ/4).toFixed(1)}" stroke-linecap="round"
          style="transform-origin:center;transform:rotate(-90deg)"/>
        <text x="21" y="25" text-anchor="middle" font-size="8" font-weight="900" fill="${clr}">${pct}%</text>
      </svg>
      <div class="budget-ring-name">${esc(kn(b.katId)||'')}</div>
      <div class="budget-ring-pct" style="color:${clr}">${rps(spent)}</div>
    </div>`;
  }).join('');

  return `<div class="sec-hdr"><div class="sec-hdr-left"><div class="sec-hdr-dot gold"></div><span class="sec-title"><svg class="sec-ico" aria-hidden="true" viewBox="0 0 24 24"><use href="#sc-target"/></svg>Budget Bulan Ini</span></div><button class="sec-see-all" onclick="goToBudget()">Kelola</button></div>
  <div class="budget-rings-section"><div class="budget-rings-scroll">${cards}</div></div>`;
}

// IDEA 4: Cashflow Timeline per Jam
function renderCashflowTimeline(mn){
  const today=new Date().toLocalISODate();
  const todayTxs=mn.filter(t=>t.tgl===today&&isRealExpense(t));
  if(!todayTxs.length)return'';

  const hrMap={};
  todayTxs.forEach((t,idx)=>{
    // FIX v58: gunakan field createdAt (epoch ms) jika tersedia, fallback ke distribusi merata
    let hr;
    if(t.createdAt && typeof t.createdAt === 'number'){
      hr = new Date(t.createdAt).getHours();
    } else if(t.jam && typeof t.jam === 'number'){
      hr = t.jam;
    } else {
      // Distribusi merata antar jam aktif (8-21) berdasarkan urutan transaksi
      const activeHours=[8,9,10,11,12,13,14,15,16,17,18,19,20,21];
      hr = activeHours[idx % activeHours.length];
    }
    hrMap[hr]=(hrMap[hr]||0)+(+t.jumlah);
  });

  const maxHr=Math.max(...Object.values(hrMap),1);
  const totalToday=todayTxs.reduce((s,t)=>s+(+t.jumlah),0);
  const peakHr=Object.entries(hrMap).sort((a,b)=>b[1]-a[1])[0];

  const hours=[7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22];
  const bars=hours.map(hr=>{
    const amt=hrMap[hr]||0;
    const h=amt?Math.max(6,Math.round((amt/maxHr)*56)):3;
    const clr=amt>=maxHr*.8?'#E8445A':amt>=maxHr*.4?'#F59E0B':'#3158D4';
    const bg=amt?clr:'var(--bdr)';
    return `<div class="cft-col">
      <div class="cft-bar" style="height:${h}px;background:${bg}"></div>
      <div class="cft-hr">${hr<10?'0'+hr:hr}</div>
    </div>`;
  }).join('');

  const fmt=n=>`${n.toString().padStart(2,'0')}:00`;
  return `<div class="sec-hdr"><div class="sec-hdr-left"><div class="sec-hdr-dot p"></div><span class="sec-title"><svg class="sec-ico" aria-hidden="true" viewBox="0 0 24 24"><use href="#sc-clock"/></svg>Alur Belanja Hari Ini</span></div></div>
  <div class="cashflow-timeline">
    <div class="cft-header">
      <div class="cft-title">Aktivitas Per Jam</div>
      <div class="cft-date">${new Date().toLocaleDateString('id-ID',{weekday:'short',day:'numeric',month:'short'})}</div>
    </div>
    <div class="cft-bars-wrap">${bars}</div>
    <div class="cft-summary">
      <div class="cft-sum-item">
        <div class="cft-sum-lbl">Total Hari Ini</div>
        <div class="cft-sum-val" style="color:var(--exp)">${rps(totalToday)}</div>
      </div>
      <div class="cft-sum-item">
        <div class="cft-sum-lbl">Transaksi</div>
        <div class="cft-sum-val">${todayTxs.length}x</div>
      </div>
      <div class="cft-sum-item">
        <div class="cft-sum-lbl">Jam Tersibuk</div>
        <div class="cft-sum-val" style="color:var(--p)">${peakHr?fmt(+peakHr[0]):'–'}</div>
      </div>
    </div>
  </div>`;
}

// IDEA 8: Material You Category Chips
function renderMatCatChips(topKat){
  if(!topKat.length)return'';
  const palettes=[
    {bg:'#fce7f3',txt:'#831843',dark:'rgba(252,231,243,.15)'},
    {bg:'#dbeafe',txt:'#1e3a8a',dark:'rgba(219,234,254,.15)'},
    {bg:'#d1fae5',txt:'#064e3b',dark:'rgba(209,250,229,.15)'},
    {bg:'#fef3c7',txt:'#713f12',dark:'rgba(254,243,199,.12)'},
    {bg:'#ede9fe',txt:'#3b0764',dark:'rgba(237,233,254,.12)'},
  ];
  const chips=topKat.slice(0,5).map(([kid,amt],i)=>{
    const pal=palettes[i%palettes.length];
    const kId=_idVal(kid);
    return `<div class="matcat-chip" style="background:${pal.bg};min-width:100px" onclick="goTab('lap')">
      <div class="matcat-ico">${ki(kId)}</div>
      <div class="matcat-lbl" style="color:${pal.txt}">${esc(kn(kId))}</div>
      <div class="matcat-amt" style="color:${pal.txt}">${rps(amt)}</div>
    </div>`;
  }).join('');
  return `<div class="matcat-row">${chips}</div>`;
}

// IDEA 7: Radial Donut Dark
function renderRadialDonut(topKat,ms){
  if(!topKat.length||!ms.exp)return'';
  const COLORS=['#3158D4','#E8445A','#F59E0B','#0BAB6A','#FF7043'];
  const total=topKat.reduce((s,[,v])=>s+v,0)||1;
  const SIZE=140;const R=52;const CX=70;const CY=70;
  const circ=2*Math.PI*R;
  let offset=circ/4; // start from top
  const slices=topKat.slice(0,5).map(([kid,amt],i)=>{
    const pct=amt/total;
    const dash=pct*circ;
    const gap=circ-dash;
    const slice=`<circle cx="${CX}" cy="${CY}" r="${R}" fill="none" stroke="${COLORS[i]}" stroke-width="22"
      stroke-dasharray="${dash.toFixed(2)} ${gap.toFixed(2)}"
      stroke-dashoffset="${-offset+circ/4}" opacity=".92"/>`;
    offset+=dash;
    return slice;
  }).join('');

  const legend=topKat.slice(0,5).map(([kid,amt],i)=>{
    const pct=Math.round(amt/total*100);
    const kId=_idVal(kid);
    return `<div class="radial-leg-item">
      <div class="radial-leg-dot" style="background:${COLORS[i]}"></div>
      <div class="radial-leg-name">${ki(kId)} ${esc(kn(kId))}</div>
      <div class="radial-leg-pct">${pct}%</div>
    </div>`;
  }).join('');

  return `<div class="radial-spend-card">
    <div class="radial-spend-inner">
      <div style="font-size:12px;color:rgba(255,255,255,.5);letter-spacing:.8px;font-weight:700;text-transform:uppercase;margin-bottom:12px">Distribusi Pengeluaran</div>
      <div class="radial-donut-wrap">
        <svg width="${SIZE}" height="${SIZE}" viewBox="0 0 ${SIZE} ${SIZE}">
          <circle cx="${CX}" cy="${CY}" r="${R}" fill="none" stroke="rgba(255,255,255,.06)" stroke-width="22"/>
          ${slices}
        </svg>
        <div class="radial-center">
          <div class="radial-center-val">${rps(ms.exp)}</div>
          <div class="radial-center-lbl">Total</div>
        </div>
      </div>
      <div class="radial-legend-grid">${legend}</div>
    </div>
  </div>`;
}

// IDEA 9: Neo-Brutalist Summary Card
function renderBrutSummary(ms,bulan){
  const netPos=ms.net>=0;
  return `<div class="brut-summary">
    <div class="brut-summary-hdr">
      <span class="brut-summary-title">Rekap ${bulan}</span>
      <span class="brut-summary-badge">${netPos?'✓ SURPLUS':'✗ DEFISIT'}</span>
    </div>
    <div class="brut-summary-row">
      <span class="brut-row-lbl">Pemasukan</span>
      <span class="brut-row-val" style="color:var(--inc)">+${rps(ms.inc)}</span>
    </div>
    <div class="brut-summary-row">
      <span class="brut-row-lbl">Pengeluaran</span>
      <span class="brut-row-val" style="color:var(--exp)">−${rps(ms.exp)}</span>
    </div>
    ${ms.tab?`<div class="brut-summary-row">
      <span class="brut-row-lbl">Ditabung</span>
      <span class="brut-row-val" style="color:var(--p)">💰 ${rps(ms.tab)}</span>
    </div>`:''}
    <div class="brut-summary-row" style="border-top:2.5px solid var(--txt)">
      <span class="brut-row-lbl">Bersih</span>
      <span class="brut-row-val" style="font-size:20px;color:${netPos?'var(--inc)':'var(--exp)'}">${netPos?'+':'−'}${rps(Math.abs(ms.net))}</span>
    </div>
  </div>`;
}

// ── 22. ENHANCED HOME HEADER ──
function renderNetWorthBanner(){
  const nw=calcNetWorth();
  const proj=calcProjection();
  const trend=getSpendingTrend();
  const day=getDayProgress();
  const trendIco=trend.dir==='up'?'📈':trend.dir==='dn'?'📉':'➡️';
  return`<div class="nw-card">
    <div>
      <div style="font-size:12px;font-weight:800;color:var(--txt3);text-transform:uppercase;letter-spacing:.7px;margin-bottom:3px">Kekayaan Bersih</div>
      <div style="font-size:22px;font-weight:800;color:var(--txt);letter-spacing:-1px">${rps(nw.netto)}</div>
      <div style="font-size:12px;color:var(--txt3);margin-top:2px">Aset ${rps(nw.akun+nw.aset)} · Hutang ${rps(nw.hutang)}</div>
    </div>
    <div style="text-align:right">
      <div class="nw-trend ${trend.dir==='up'?'nw-dn':trend.dir==='dn'?'nw-up':''}">
        ${trendIco} Pengeluaran ${trend.label}
      </div>
      <div style="font-size:12px;color:var(--txt3);margin-top:5px">Hari ke-${day.daysPassed} · Sisa ${day.daysLeft} hari</div>
    </div>
  </div>`;
}

// ── 23. QUICK ADD SHORTCUTS ──
function renderQuickActions(){
  const suggestions=getSmartSuggestions();
  if(!suggestions.length)return'';
  return`<div style="padding:0 14px 4px">
    <div style="font-size:12px;font-weight:800;color:var(--txt3);text-transform:uppercase;letter-spacing:.7px;margin-bottom:8px">⚡ Catat Cepat</div>
  </div>
  <div class="sug-row">
    ${suggestions.map(s=>`<button class="sug-chip haptic" onclick="quickAddTx(${_jsArg(s.kat)},${_jsArg(s.akun)},${_jsArg(s.desk)},${+s.jumlah||0})" title="${esc(s.desk)}">${ki(s.kat)} ${esc(s.desk.length>12?s.desk.slice(0,12)+'…':s.desk)}</button>`).join('')}
    <button class="sug-chip" onclick="openAdd()" style="border-color:var(--p);color:var(--p)">+ Baru</button>
  </div>`;
}

function quickAddTx(kat,akun,desk,jumlah){
  editId=null;
  setType('keluar');
  setTimeout(()=>{
    populateTxSelects('keluar',kat,akun);
    const dEl=document.getElementById('fDesk');if(dEl)dEl.value=desk;
    const jEl=document.getElementById('fJml');if(jEl)jEl.value=formatMoneyVal(+jumlah);
    document.getElementById('fTgl').value=today();
  },50);
  openSheet('ovTx');
  haptic('light');
}

// ── 24. BUDGET ALERTS WIDGET ──
function renderBudgetAlerts(){
  const alerts=getBudgetAlerts();
  if(!alerts.length)return'';
  const urgent=alerts.filter(a=>a.type==='over');
  const warn=alerts.filter(a=>a.type==='near');
  let h='';
  urgent.forEach(a=>{
    h+=`<div class="budget-alert budget-alert-urgent" onclick="goToBudget()" style="cursor:pointer">
      <div style="font-size:20px;flex-shrink:0">${ki(a.katId)}</div>
      <div style="flex:1;min-width:0;overflow-wrap:anywhere"><div style="font-size:12px;font-weight:800;color:var(--exp)">Budget ${esc(kn(a.katId))} Terlampaui!</div>
      <div style="font-size:12px;color:var(--txt2);margin-top:1px">Sudah ${rps(a.exp)} dari ${rps(a.limit)} (${Math.round(a.pct)}%)</div></div>
      <div style="font-size:12px;font-weight:800;color:var(--exp);flex-shrink:0;white-space:nowrap">+${rps(a.exp-a.limit)} ›</div>
    </div>`;
  });
  warn.forEach(a=>{
    h+=`<div class="budget-alert" onclick="goToBudget()" style="cursor:pointer">
      <div style="font-size:20px;flex-shrink:0">${ki(a.katId)}</div>
      <div style="flex:1;min-width:0;overflow-wrap:anywhere"><div style="font-size:12px;font-weight:800;color:var(--gold2)">⚠️ Budget ${esc(kn(a.katId))} Hampir Habis</div>
      <div style="font-size:12px;color:var(--txt2);margin-top:1px">${rps(a.exp)} dari ${rps(a.limit)} (${Math.round(a.pct)}%)</div></div>
      <div style="font-size:12px;font-weight:800;color:var(--gold2);flex-shrink:0;white-space:nowrap">${rps(a.limit-a.exp)} sisa ›</div>
    </div>`;
  });
  return h;
}

// ── 25. INCOME VS EXPENSE RATIO BAR ──
function renderRatioBar(inc,exp){
  const total=(inc+exp)||1;
  const incPct=Math.round((inc/total)*100);
  const expPct=100-incPct;
  return`<div class="ratio-bar">
    <div class="ratio-inc" style="width:${incPct}%"></div>
    <div class="ratio-exp" style="width:${expPct}%"></div>
  </div>
  <div style="display:flex;justify-content:space-between;font-size:12px;font-weight:700;margin-top:3px">
    <span style="color:var(--inc)">↑ ${incPct}% Masuk</span>
    <span style="color:var(--exp)">${expPct}% Keluar ↓</span>
  </div>`;
}

// ── 26. HEALTH SCORE WIDGET ──
function renderHealthWidget(){
  const cur=getCurrentCycleMY();
  const mn=txMonth(cur.m,cur.y);
  const ms=calcS(mn);
  const {score}=calcHealthScore(mn,ms);
  const color=score>=75?'var(--inc)':score>=50?'var(--gold)':'var(--exp)';
  const label=score>=80?'Sangat Sehat 🌟':score>=65?'Sehat 👍':score>=50?'Cukup ⚠️':'Perlu Perhatian 🚨';
  return`<div class="health-score-card" onclick="showHealthDetail()">
    <div style="position:relative">
      <svg class="prog-ring" width="60" height="60" viewBox="0 0 60 60">
        <circle cx="30" cy="30" r="24" fill="none" stroke="var(--bdr)" stroke-width="5"/>
        <circle class="prog-ring-circle" cx="30" cy="30" r="24" fill="none" stroke="${color}" stroke-width="5"
          stroke-dasharray="${2*Math.PI*24}" stroke-dashoffset="${2*Math.PI*24*(1-score/100)}"
          stroke-linecap="round"/>
      </svg>
      <div style="position:absolute;inset:0;display:flex;align-items:center;justify-content:center;flex-direction:column">
        <div style="font-size:14px;font-weight:800;color:${color}">${score}</div>
      </div>
    </div>
    <div class="health-score-right">
      <div class="health-score-title">Kesehatan Keuangan</div>
      <div class="health-score-sub">${label}</div>
      <div class="health-score-bar"><div class="health-score-fill" style="width:${score}%;background:${color}"></div></div>
    </div>
    <div style="color:var(--txt3);font-size:18px">›</div>
  </div>`;
}

// ── 27. TAGIHAN UPCOMING WIDGET ──
function renderUpcomingTagihan(){
  const today=new Date();today.setHours(0,0,0,0);
  const upcoming=S.tagihan.filter(t=>!t.lunas&&t.tgl).map(t=>{
    const due=new Date(t.tgl+'T00:00:00');
    const diff=Math.round((due-today)/(1000*60*60*24));
    return{...t,diff};
  }).filter(t=>t.diff<=14&&t.diff>=-1).sort((a,b)=>a.diff-b.diff).slice(0,3);
  if(!upcoming.length)return'';
  return`<div class="sh"><span class="st"><svg class="sec-ico" aria-hidden="true" viewBox="0 0 24 24"><use href="#sc-cal"/></svg>Tagihan Mendatang</span><button class="slink" onclick="showTagihan()">Semua</button></div>
  <div class="card" style="overflow:visible">
    ${upcoming.map(t=>`<div class="tx">
      <div class="tico" style="background:var(--surf2);font-size:18px">${t.emoji||'📋'}</div>
      <div class="tx-inf"><div class="tx-n">${esc(t.nama)}</div>
        <div class="tx-sub">${tagihanCountdown(t.tgl)}</div>
      </div>
      <div><div class="tx-amt ae">${rp(t.jumlah)}</div></div>
    </div>`).join('')}
  </div>`;
}

// ── 28. GOALS PROGRESS WIDGET ──
function renderGoalsWidget(){
  const activeGoals=S.tabungan.filter(g=>g.saldo<g.target).slice(0,2);
  if(!activeGoals.length)return'';
  return`<div class="sh"><span class="st"><svg class="sec-ico" aria-hidden="true" viewBox="0 0 24 24"><use href="#sc-target"/></svg>Target Tabungan</span><button class="slink" onclick="goTab('tab')">Lihat</button></div>
  <div style="padding:0 14px 4px">
    ${activeGoals.map(g=>{
      const pct=Math.min(100,g.target>0?Math.round((g.saldo/g.target)*100):0);
      const color=pct>=80?'var(--inc)':pct>=50?'var(--p)':'var(--gold)';
      return`<div style="background:var(--surf);border:1px solid var(--bdr);border-radius:16px;padding:14px;margin-bottom:8px;box-shadow:var(--sh)">
        <div style="display:flex;align-items:center;gap:10px;margin-bottom:10px">
          <div style="font-size:22px">${g.ico||'🎯'}</div>
          <div style="flex:1"><div style="font-size:13px;font-weight:700;color:var(--txt)">${esc(g.nama)}</div>
            <div style="font-size:12px;color:var(--txt3)">${rps(g.saldo)} dari ${rps(g.target)}</div>
          </div>
          <div style="font-size:15px;font-weight:800;color:${color}">${pct}%</div>
        </div>
        <div class="spend-meter"><div class="spend-meter-fill" style="width:${pct}%;background:${color}"></div></div>
      </div>`;
    }).join('')}
  </div>`;
}

// ── 29. SMART INSIGHTS ENGINE ──
function renderSmartInsights(){
  const cur=getCurrentCycleMY();
  const mn=txMonth(cur.m,cur.y);
  const ms=calcS(mn);
  const {score}=calcHealthScore(mn,ms);
  const prev=prevM(vM,vY);
  const ps=calcS(txMonth(prev.m,prev.y));
  const ins=genInsights(ms,ps,mn,score);
  const notifs=getUrgentNotifications();
  
  let h='';
  // Urgent notifs first
  notifs.slice(0,2).forEach(n=>{
    h+=`<div class="ins-card ins-d">
      <div class="ins-ico">${n.ico}</div>
      <div class="ins-body"><div class="ins-title">${n.urgent?'🚨 ':''} ${n.msg}</div></div>
    </div>`;
  });
  // Regular insights  
  ins.slice(0,2).forEach(i=>{
    const cls=i.type==='g'?'ins-g':i.type==='d'?'ins-d':i.type==='w'?'ins-w':'ins-i';
    h+=`<div class="ins-card ${cls}">
      <div class="ins-ico">${i.ico}</div>
      <div class="ins-body"><div class="ins-title">${i.title}</div><div class="ins-text">${i.body}</div></div>
    </div>`;
  });
  if(!h)return'';
  return`<div class="sh"><span class="st"><svg class="sec-ico" aria-hidden="true" viewBox="0 0 24 24"><use href="#sc-bulb"/></svg>Insight</span></div>${h}`;
}

// ── 30. ANIMATE BALANCE ON HOME ──
function animateBalanceNumber(){
  const el=document.querySelector('.bal-num');
  if(!el)return;
  const target=totalSaldoEfektif();
  el.classList.add('num-flip');
  setTimeout(()=>el.classList.remove('num-flip'),300);
}

// ── 31. TRANSACTION SEARCH ENHANCED ──
function renderSearchBar(id='txSrch'){
  return`<div class="search-wrap">
    <input id="${id}" class="srch" placeholder="Cari transaksi, kategori, akun..." oninput="renderTxList()" style="padding-left:36px">
  </div>`;
}

// ── END v17 FEATURES ──

// ── ONBOARDING ──
function _obSyncUI(){
  const sl=document.getElementById('obSlides');
  if(sl)sl.style.transform=`translateX(-${obIdx*33.333}%)`;
  [0,1,2].forEach(i=>document.getElementById('od'+i)?.classList.toggle('on',i===obIdx));
  const nxt=document.getElementById('obNext');
  if(nxt)nxt.textContent=obIdx===2?'Mulai \u2192':'Lanjut \u2192';
  const bk=document.getElementById('obBack');
  if(bk)bk.style.display=obIdx>0?'inline-flex':'none';
}
function obStep(){
  obIdx++;
  if(obIdx>=3){obFinish();return;}
  _obSyncUI();
}
function obPrev(){
  if(obIdx<=0)return;
  obIdx--;
  _obSyncUI();
}
function obGo(i){
  obIdx=Math.max(0,Math.min(2,i));
  _obSyncUI();
}
(function(){
  const sl=document.getElementById('obSlides');
  if(!sl)return;
  let sx=0,sy=0;
  sl.addEventListener('touchstart',e=>{if(e.touches&&e.touches[0]){sx=e.touches[0].clientX;sy=e.touches[0].clientY;}},{passive:true});
  sl.addEventListener('touchend',e=>{
    if(!e.changedTouches||!e.changedTouches[0])return;
    const dx=e.changedTouches[0].clientX-sx,dy=e.changedTouches[0].clientY-sy;
    if(Math.abs(dx)>45&&Math.abs(dx)>Math.abs(dy)*1.3){
      if(dx<0&&obIdx<2)obStep();
      else if(dx>0&&obIdx>0)obPrev();
    }
  },{passive:true});
})();
function obFinish(){
  LS.s('onb_seen',1);
  const ob=document.getElementById('onboard');
  if(ob)ob.style.display='none';
  _runLoginGateThenSplash();
}

// ── SPLASH ──
function _updatePinPadLockUI(locked){
  const pad=document.querySelectorAll('#panPin .ppad .pkey');
  pad.forEach(btn=>{
    if(btn.getAttribute('aria-hidden')==='true')return;
    btn.disabled=!!locked;
  });
}
function _updatePwLockUI(locked){
  const pwIn=document.getElementById('pwIn');
  const pwBtn=document.getElementById('spPwBtn');
  if(pwIn)pwIn.disabled=!!locked;
  if(pwBtn)pwBtn.disabled=!!locked;
}

// ── FIX #3: Biometric check dipindah ke dalam startSplash() ──
function startSplash(opts){
  const fromAutoLock=!!(opts&&opts.fromAutoLock);
  if(!S.config.pin&&!S.config.password){showMain();return;}
  // Bersihkan buffer & input setiap kali lock screen dibuka
  pinBuf='';
  [0,1,2,3].forEach(i=>{const d=document.getElementById('pd'+i);if(d)d.classList.remove('on');});
  const pwIn=document.getElementById('pwIn');if(pwIn){pwIn.value='';pwIn.type='password';}
  const pwEye=document.getElementById('pwEyeBtn');
  if(pwEye){pwEye.setAttribute('aria-pressed','false');pwEye.setAttribute('aria-label','Tampilkan kata sandi');}
  const perr=document.getElementById('perr');if(perr)perr.textContent='';
  const pwerr=document.getElementById('pwerr');if(pwerr)pwerr.textContent='';

  // Cek WebAuthn & NativeBridge biometric support
  const bioWrap=document.getElementById('biometricBtnWrap');
  if(bioWrap){
    const nativeBio=!!(window.NativeBridge && typeof window.NativeBridge.isBiometricAvailable === 'function' && window.NativeBridge.isBiometricAvailable());
    if(nativeBio){
      bioWrap.style.display='block';
    }else{
      _checkBiometricAvailable().then(avail=>{
        if(bioWrap) bioWrap.style.display = avail ? 'block' : 'none';
      });
    }
  }

  const sp=document.getElementById('splash');
  if(sp)sp.style.display='flex';
  // Hide forgot btn if no pin set (only password)
  const fb=document.getElementById('spForgotBtn');
  if(fb)fb.style.display=S.config.pin?'inline-block':'none';
  // Atur visibilitas tab PIN vs Kata Sandi sesuai konfigurasi
  const spTabs=document.getElementById('spTabs');
  const hasBoth=!!(S.config.pin&&S.config.password);
  if(spTabs)spTabs.style.display=hasBoth?'grid':'none';
  if(!S.config.pin&&S.config.password){spTab('pw');}
  else{spTab('pin');}
  // Resume persisted brute-force lockout timers across reloads
  const pinLocked=_isPinLocked();
  _updatePinPadLockUI(pinLocked);
  if(pinLocked){
    const rem=Math.ceil((_pinLockUntil-Date.now())/1000);
    if(perr)perr.textContent=`🔒 Terlalu banyak percobaan. Tunggu ${rem} detik.`;
    _startPinCountdown();
  }
  const pwLocked=!!(_pwLockUntil&&Date.now()<_pwLockUntil);
  _updatePwLockUI(pwLocked);
  if(pwLocked){
    const rem=Math.ceil((_pwLockUntil-Date.now())/1000);
    if(pwerr)pwerr.textContent=`🔒 Terlalu banyak percobaan. Tunggu ${rem} detik.`;
    _startPwCountdown();
  }
  if(fromAutoLock)toast('🔒 Auto-lock aktif');
  setTimeout(()=>{
    try{
      if(!S.config.pin&&S.config.password&&pwIn&&!pwIn.disabled)pwIn.focus();
      else if(sp)sp.focus();
    }catch(e){}
  },60);
}
function showForgotPin(){
  const sh=document.getElementById('genSheet');
  sh.innerHTML=`<div class="sheet-handle"></div>
    <div class="sheet-title">🔐 Reset PIN / Akses Darurat</div>
    <div class="dk-warn-box" style="border-radius:12px;padding:14px;margin-bottom:16px;font-size:13px;line-height:1.6">
      ⚠️ Masukkan kata kunci darurat untuk membuka kunci.${S.config.emergencyKey?'':' <strong>Kata kunci darurat belum pernah diatur di HP ini</strong>, gunakan Reset Lokal di bawah.'}
    </div>
    <div class="fld"><label>Kata Kunci Darurat</label>
      <input id="emergencyKey" type="password" placeholder="Masukkan kata kunci..." style="width:100%;padding:12px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit">
      <div style="font-size:12px;color:var(--txt3);margin-top:5px">⚠️ Wajib diatur ulang di Pengaturan → Keamanan → Kata Kunci Darurat</div>
    </div>
    <div style="display:grid;grid-template-columns:1fr 2fr;gap:9px;margin-top:16px">
      <button class="btn btn-g" onclick="closeSheet('ovGen')">Batal</button>
      <button class="btn btn-p" onclick="doEmergencyAccess()" style="background:linear-gradient(135deg,#F0455A,#CC2D40)">🔓 Akses Darurat</button>
    </div>
    <div style="height:1px;background:var(--bdr);margin:16px 0 12px"></div>
    <div style="font-size:12px;color:var(--txt3);line-height:1.6;margin-bottom:8px">Tidak ingat kata kunci? Hapus data di HP ini dan buang PIN-nya.${LS.g('cloudCfg')?' Data akan dipulihkan dari cloud setelah login ulang.':' <strong>Sync cloud tidak aktif, data akan hilang</strong> kecuali kamu punya file Backup JSON.'}</div>
    <button class="btn btn-g" onclick="forgotPinResetLocal()" style="width:100%">🗑️ Reset Lokal${LS.g('cloudCfg')?' & Pulihkan dari Cloud':''}</button>`;
  openSheet('ovGen');
}
// #11: hapus data HANYA di HP ini. Sync dihentikan dulu supaya penghapusan tidak terkirim ke cloud.
// Konfigurasi cloud, penanda onboarding, dan ID perangkat dipertahankan agar sync tersambung lagi.
async function _wipeLocalKeepCloud(){
  try{_stopSync();}catch(e){}
  const keep=['ukp_deviceId'],saved={};
  keep.forEach(k=>{const v=localStorage.getItem(k);if(v!==null)saved[k]=v;});
  const cloudCfgVal=LS.g('cloudCfg');
  const onbSeenVal=LS.g('onb_seen');
  await hybridStorage.clearAll();
  Object.keys(saved).forEach(k=>localStorage.setItem(k,saved[k]));
  if(cloudCfgVal)LS.s('cloudCfg',cloudCfgVal);
  if(onbSeenVal)LS.s('onb_seen',onbSeenVal);
  await hybridStorage.flush();
}
function forgotPinResetLocal(){
  const hasCloud=!!LS.g('cloudCfg');
  _confirm(hasCloud
    ?'Hapus data & PIN di HP ini?\n\nData dipulihkan dari cloud setelah kamu login ulang di ☁️ Sinkronisasi. Data cloud tidak dihapus.'
    :'Hapus data & PIN di HP ini?\n\n⚠️ Sync cloud tidak aktif. Data akan HILANG permanen kecuali kamu punya file Backup JSON.',
    async()=>{await _wipeLocalKeepCloud();location.reload();},{},{icon:'🗑️',okLabel:'Ya, Reset Lokal',danger:true});
}
function doEmergencyAccess(){
  const key=document.getElementById('emergencyKey').value.trim();
  if(!key){toast('Masukkan kata kunci darurat');return;}
  const saved=S.config.emergencyKey||'';
  if(!saved){toast('❌ Kata kunci darurat belum diatur');return;}
  (async()=>{
    let match=false;
    if(saved.startsWith('pbkdf2:')){
      const[,salt,storedHash]=saved.split(':');
      if(salt&&storedHash){
        const h=await pbkdf2Hash(key,salt);
        match=(h===storedHash);
      }
    } else if(saved.startsWith('sha256:')){
      const h=await sha256(key+'ukp_emkey_v72');
      match=(h===saved.slice(7));
      if(match){
        const salt=generateSalt();const newHash=await pbkdf2Hash(key,salt);
        S.config.emergencyKey='pbkdf2:'+salt+':'+newHash;LS.s('cfg',S.config);
      }
    } else {
      match=(saved&&key===saved);
      if(match){
        const salt=generateSalt();const newHash=await pbkdf2Hash(key,salt);
        S.config.emergencyKey='pbkdf2:'+salt+':'+newHash;LS.s('cfg',S.config);
      }
    }
    if(match){
      S.config.pin='';S.config.password='';LS.s('cfg',S.config);
      closeSheet('ovGen');
      document.getElementById('splash').style.display='none';
      showMain();
      toast('Akses darurat berhasil. Silakan atur PIN baru di Pengaturan.');
    }else{
      toast('❌ Kata kunci darurat salah');
    }
  })();
}
function spTab(t){
  const isPin=t==='pin';
  const tPin=document.getElementById('tabPin'),tPw=document.getElementById('tabPw');
  if(tPin){tPin.classList.toggle('on',isPin);tPin.setAttribute('aria-selected',isPin?'true':'false');}
  if(tPw){tPw.classList.toggle('on',!isPin);tPw.setAttribute('aria-selected',!isPin?'true':'false');}
  const pPin=document.getElementById('panPin'),pPw=document.getElementById('panPw');
  if(pPin)pPin.style.display=isPin?'block':'none';
  if(pPw)pPw.style.display=isPin?'none':'block';
  pinBuf='';
  [0,1,2,3].forEach(i=>{const d=document.getElementById('pd'+i);if(d)d.classList.remove('on');});
  if(!isPin){
    setTimeout(()=>{try{const pw=document.getElementById('pwIn');if(pw&&!pw.disabled)pw.focus();}catch(e){}},40);
  }
}
// FIX v72: Brute-force protection — maks 5 percobaan, lockout 30 detik (persisted in localStorage)
function _loadLockState(key){
  try{
    const d=JSON.parse(localStorage.getItem(key)||'{}');
    const until=Number(d.until)||0,fails=Number(d.fails)||0;
    if(until&&Date.now()>=until){localStorage.removeItem(key);return{fails:0,until:0};}
    return{fails,until};
  }catch(e){return{fails:0,until:0};}
}
function _saveLockState(key,fails,until){
  try{
    if(!fails&&!until)localStorage.removeItem(key);
    else localStorage.setItem(key,JSON.stringify({fails,until}));
  }catch(e){}
}
const _pinInit=_loadLockState('ukp_pinLock');
let _pinFailCount=_pinInit.fails;
let _pinLockUntil=_pinInit.until;
let _pinCountdownTimer=null;
let _pwCountdownTimer=null;
function _startPinCountdown(){
  if(_pinCountdownTimer)clearInterval(_pinCountdownTimer);
  _updatePinPadLockUI(true);
  _pinCountdownTimer=setInterval(()=>{
    const el=document.getElementById('perr');if(!el){clearInterval(_pinCountdownTimer);return;}
    if(Date.now()>=_pinLockUntil){clearInterval(_pinCountdownTimer);_pinLockUntil=0;_pinFailCount=0;_saveLockState('ukp_pinLock',0,0);_updatePinPadLockUI(false);if(el)el.textContent='';return;}
    const rem=Math.ceil((_pinLockUntil-Date.now())/1000);
    el.textContent=`🔒 Terlalu banyak percobaan. Tunggu ${rem} detik.`;
  },1000);
}
function _startPwCountdown(){
  if(_pwCountdownTimer)clearInterval(_pwCountdownTimer);
  _updatePwLockUI(true);
  _pwCountdownTimer=setInterval(()=>{
    const el=document.getElementById('pwerr');if(!el){clearInterval(_pwCountdownTimer);return;}
    if(Date.now()>=_pwLockUntil){clearInterval(_pwCountdownTimer);_pwLockUntil=0;_pwFailCount=0;_saveLockState('ukp_pwLock',0,0);_updatePwLockUI(false);if(el)el.textContent='';return;}
    const rem=Math.ceil((_pwLockUntil-Date.now())/1000);
    el.textContent=`🔒 Terlalu banyak percobaan. Tunggu ${rem} detik.`;
  },1000);
}
function _isPinLocked(){
  if(_pinLockUntil&&Date.now()<_pinLockUntil)return true;
  if(_pinLockUntil&&Date.now()>=_pinLockUntil){_pinLockUntil=0;_pinFailCount=0;_saveLockState('ukp_pinLock',0,0);}
  return false;
}
function pk(k){
  if(_isPinLocked()){
    const rem=Math.ceil((_pinLockUntil-Date.now())/1000);
    document.getElementById('perr').textContent=`🔒 Terlalu banyak percobaan. Tunggu ${rem} detik.`;
    return;
  }
  if(pinBuf.length>=4)return;
  pinBuf+=k;
  [0,1,2,3].forEach(i=>document.getElementById('pd'+i).classList.toggle('on',i<pinBuf.length));
  document.getElementById('perr').textContent='';
  if(pinBuf.length===4){
    (async()=>{
      const stored=S.config.pin||'';
      if(!stored){showMain();return;}
      let match=false;
      if(stored.startsWith('pbkdf2:')){
        const[,salt,storedHash]=stored.split(':');
        const h=await pbkdf2Hash(pinBuf,salt);
        match=(h===storedHash);
      } else {
        const legacyH=await sha256(pinBuf+'ukpv14salt');
        match=(legacyH===stored);
        if(match){
          // Upgrade ke PBKDF2
          const salt=generateSalt();const newHash=await pbkdf2Hash(pinBuf,salt);
          S.config.pin='pbkdf2:'+salt+':'+newHash;LS.s('cfg',S.config);
        }
      }
      if(match){
        _pinFailCount=0;_pinLockUntil=0;_saveLockState('ukp_pinLock',0,0);
        showMain();
      } else {
        _pinFailCount++;
        if(_pinFailCount>=5){
          _pinLockUntil=Date.now()+30000; // lockout 30 detik
          _saveLockState('ukp_pinLock',_pinFailCount,_pinLockUntil);
          _startPinCountdown();
          document.getElementById('perr').textContent='🔒 Terlalu banyak percobaan. Tunggu 30 detik.';
        } else {
          _saveLockState('ukp_pinLock',_pinFailCount,0);
          document.getElementById('perr').textContent=`PIN salah, coba lagi (${_pinFailCount}/5)`;
        }
        setTimeout(()=>{pinBuf='';[0,1,2,3].forEach(i=>document.getElementById('pd'+i).classList.remove('on'));},500);
      }
    })();return;
  }
}
function pdel(){if(!pinBuf.length)return;pinBuf=pinBuf.slice(0,-1);[0,1,2,3].forEach(i=>document.getElementById('pd'+i).classList.toggle('on',i<pinBuf.length));}
// FIX v72: Brute-force protection untuk password login
const _pwInit=_loadLockState('ukp_pwLock');
let _pwFailCount=_pwInit.fails;
let _pwLockUntil=_pwInit.until;
async function tryPw(){
  if(_pwLockUntil&&Date.now()<_pwLockUntil){
    const rem=Math.ceil((_pwLockUntil-Date.now())/1000);
    document.getElementById('pwerr').textContent=`🔒 Terlalu banyak percobaan. Tunggu ${rem} detik.`;
    return;
  }
  if(_pwLockUntil&&Date.now()>=_pwLockUntil){_pwLockUntil=0;_pwFailCount=0;_saveLockState('ukp_pwLock',0,0);}
  const v=document.getElementById('pwIn').value;
  if(!v){document.getElementById('pwerr').textContent='Masukkan kata sandi';return;}
  const stored=S.config.password||'';
  let match=false;
  if(!stored.startsWith('pbkdf2:')){
    if(v===stored){
      if(stored){const salt=generateSalt();const hash=await pbkdf2Hash(v,salt);S.config.password='pbkdf2:'+salt+':'+hash;LS.s('cfg',S.config);}
      match=true;
    }
  } else {
    const[,salt,storedHash]=stored.split(':');
    const inputHash=await pbkdf2Hash(v,salt);
    match=(inputHash===storedHash);
  }
  if(match){
    _pwFailCount=0;_pwLockUntil=0;_saveLockState('ukp_pwLock',0,0);
    _updatePwLockUI(false);
    showMain();
  } else {
    _pwFailCount++;
    if(_pwFailCount>=5){
      _pwLockUntil=Date.now()+30000;
      _saveLockState('ukp_pwLock',_pwFailCount,_pwLockUntil);
      _startPwCountdown();
      document.getElementById('pwerr').textContent='🔒 Terlalu banyak percobaan. Tunggu 30 detik.';
    } else {
      _saveLockState('ukp_pwLock',_pwFailCount,0);
      document.getElementById('pwerr').textContent=`Kata sandi salah (${_pwFailCount}/5)`;
    }
  }
}
function togglePwEye(){
  const i=document.getElementById('pwIn');
  if(!i)return;
  const sh=i.type==='password';
  i.type=sh?'text':'password';
  const btn=document.getElementById('pwEyeBtn');
  if(btn){
    btn.setAttribute('aria-pressed',sh?'true':'false');
    btn.setAttribute('aria-label',sh?'Sembunyikan kata sandi':'Tampilkan kata sandi');
  }
}
function showMain(){
  document.documentElement.classList.remove('dk-pre');
  const sp=document.getElementById('splash');if(sp)sp.style.display='none';
  const ld=document.getElementById('loading');if(ld)ld.style.display='none';
  const ob=document.getElementById('onboard');if(ob)ob.style.display='none';
  resetAutoLock();
  // FIX #9: Dukung tab awal dari shortcut PWA (?tab=...)
  if(window._initTab){const t=window._initTab;window._initTab=null;curTab=t;renderAll();}
  else renderAll();

  // T1-2: Cek storage saat boot — warning proaktif sebelum penuh
  setTimeout(()=>{
    const {kb,pct}=_getStorageUsageInfo();
    if(pct>=90){
      toast(`⚠️ Penyimpanan HP hampir penuh (${pct}%)\nHapus foto transaksi lama atau backup & bersihkan data.`,5000);
    } else if(pct>=75){
      toast(`💾 Penyimpanan terpakai ${pct}% (${kb}KB)\nDisarankan backup data sekarang.`,4000);
    }
  },2000);
  setTimeout(()=>{
    if(typeof checkTagihanNotif==='function')checkTagihanNotif();
    if(typeof checkBudgetNotif==='function')checkBudgetNotif();
    if(typeof _ensureTagihanNotifScheduler==='function')_ensureTagihanNotifScheduler();
  },1000);
  // v42: Cek transaksi berulang yang jatuh tempo hari ini
  setTimeout(checkRecurringDue, 1500);
  // v42: Quick Add shortcut
  if(window._initQuickAdd){window._initQuickAdd=false;setTimeout(openQuickAdd,500);}
}
function changeLogo(){
  const sh=document.getElementById('genSheet');
  sh.innerHTML=`<div class="sheet-handle"></div>
    <div class="sheet-title">&#x1F3A8; Kustomisasi Aplikasi</div>
    <div class="fld"><label>Nama Aplikasi</label><input id="cfgAppNama" value="${esc(S.config.appNama||'UangKu Pro')}" style="width:100%;padding:12px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div>
    <div class="fld" style="margin-top:12px"><label>Logo (tap untuk pilih gambar)</label>
      <div style="display:flex;align-items:center;gap:12px;margin-top:6px">
        <div id="logoPreviewBox" style="width:64px;height:64px;border-radius:14px;border:2px dashed var(--bdr2);display:flex;align-items:center;justify-content:center;font-size:30px;overflow:hidden;cursor:pointer;flex-shrink:0" onclick="document.getElementById('logoFileInput').click()">${(_safeImgUrl(S.config.logoUrl)?`<img src="${esc(_safeImgUrl(S.config.logoUrl))}" alt="Logo aplikasi" style="width:100%;height:100%;object-fit:cover">`:(S.config.logoUrl&&S.config.logoUrl.startsWith('emoji:')?esc(S.config.logoUrl.slice(6)):'<svg viewBox="0 0 48 48" width="52" height="52"><use href="#ico-app"/></svg>'))}</div>
        <div>
          <input type="file" id="logoFileInput" accept="image/*" style="display:none" onchange="onLogoSel(event)">
          <div style="display:flex;gap:6px;flex-wrap:wrap;margin-bottom:8px">
            <button type="button" onclick="document.getElementById('logoFileInput').click()" class="btn btn-g" style="padding:9px 14px;font-size:12px">&#x1F4F7; Pilih Gambar</button>
            <button type="button" onclick="window._logoUrl='';var b=document.getElementById('logoPreviewBox');if(b)b.innerHTML='<svg viewBox=\\'0 0 48 48\\' width=\\'52\\' height=\\'52\\'><use href=\\'#ico-app\\'/></svg>';" class="btn btn-g" style="padding:9px 12px;font-size:12px">Reset Default</button>
          </div>
          <div style="font-size:12px;color:var(--txt3)">JPG, PNG, GIF, WEBP &middot; Maks 2MB<br>Atau pilih emoji sebagai logo:</div>
          <div style="display:flex;flex-wrap:wrap;gap:4px;margin-top:6px">
            ${['💰','🏦','💵','💎','🌟','🎯','🏆','🌈','🌙','☀️','🦁','🐬','🚀','🔥','✨','💫','🌺','🦋','🐯','🦊','🐉','🍀','🌻','🎪','🧩','🎸','⚡','🌊','🏔️','🎨','🛸','🔮','🌴','🦅','🎭','💡'].map(e=>`<button onclick="setLogoEmoji('${e}')" style="font-size:20px;padding:4px 6px;border:1.5px solid var(--bdr);border-radius:8px;background:var(--surf2);cursor:pointer">${e}</button>`).join('')}
          </div>
        </div>
      </div>
    </div>
    <div style="display:grid;grid-template-columns:1fr 2fr;gap:9px;margin-top:16px">
      <button class="btn btn-g" onclick="closeSheet('ovGen')">Batal</button>
      <button class="btn btn-p" onclick="saveAppConfig()">&#x2713; Simpan</button>
    </div>`;
  openSheet('ovGen');
}
function onLogoSel(event){
  const file=event.target.files[0];if(!file)return;
  if(file.size>2*1024*1024){toast('Ukuran gambar maks 2MB');return;}
  const reader=new FileReader();
  reader.onload=e=>{
    const safeUrl=_safeImgUrl(e.target.result||'');
    if(!safeUrl){toast('Format gambar harus PNG, JPG, WEBP, atau GIF');return;}
    window._logoUrl=safeUrl;
    const box=document.getElementById('logoPreviewBox');
    if(box){box.innerHTML=`<img src="${esc(safeUrl)}" alt="Preview logo aplikasi" style="width:100%;height:100%;object-fit:cover">`;}
  };
  reader.readAsDataURL(file);
}
function setLogoEmoji(e){
  window._logoUrl='emoji:'+String(e||'');
  const box=document.getElementById('logoPreviewBox');
  if(box)box.innerHTML=`<span style="font-size:30px">${esc(e)}</span>`;
}
function saveAppConfig(){
  const nama=document.getElementById('cfgAppNama').value.trim()||'UangKu Pro';
  S.config.appNama=nama;
  if(window._logoUrl!==undefined){
    const candidate=String(window._logoUrl||'');
    S.config.logoUrl=candidate.startsWith('emoji:')?candidate:_safeImgUrl(candidate);
  }
  LS.s('cfg',S.config);
  window._logoUrl=undefined;
  closeSheet('ovGen');
  renderAll();
  toast('Tampilan aplikasi diperbarui &#x2713;');
}

// ── HELPERS ──
const CURRENCY_CFG={
  IDR:{code:'IDR',sym:'Rp',locale:'id-ID',dec:0,rateToIDR:1,minBudget:10000,bigLimit:500000,quickAmts:[5000,10000,20000,50000,100000,200000,500000],dailyPicks:[50000,100000,150000,200000,300000,500000]},
  USD:{code:'USD',sym:'$',locale:'en-US',dec:2,rateToIDR:16000,minBudget:1,bigLimit:50,quickAmts:[5,10,20,50,100,200,500],dailyPicks:[10,25,50,100,150,250]},
  SGD:{code:'SGD',sym:'S$',locale:'en-SG',dec:2,rateToIDR:12000,minBudget:1,bigLimit:50,quickAmts:[5,10,20,50,100,200,500],dailyPicks:[10,25,50,100,150,250]},
  MYR:{code:'MYR',sym:'RM',locale:'ms-MY',dec:2,rateToIDR:3600,minBudget:1,bigLimit:200,quickAmts:[5,10,20,50,100,200,500],dailyPicks:[20,50,100,150,250,500]}
};
function getCurrencyCfg(){
  const code=(S&&S.config&&S.config.currency)||'IDR';
  return CURRENCY_CFG[code]||CURRENCY_CFG.IDR;
}
function _sameId(a,b){if(a==null||b==null||a===''||b==='')return false;return String(a)===String(b);}
function _idVal(v){if(v==null||v==='')return'';const s=String(v).trim();return /^\d+$/.test(s)?Number(s):s;}
function _jsArg(v){if(v==null)return'null';if(typeof v==='number'&&isFinite(v))return String(v);return esc(JSON.stringify(String(v)));}
function formatMoneyVal(n){
  const cc=getCurrencyCfg();
  const num=+n||0;
  if(!num)return'';
  if(cc.dec>0){
    const r=Math.round(num*100)/100;
    const hasDec=Math.abs(r-Math.trunc(r))>1e-9;
    return r.toLocaleString(cc.locale,{minimumFractionDigits:hasDec?cc.dec:0,maximumFractionDigits:cc.dec});
  }
  return Math.round(num).toLocaleString(cc.locale);
}
function compactNum(v){
  const cc=getCurrencyCfg();
  const n=+v||0,abs=Math.abs(n),sg=n<0?'-':'';
  if(abs===0)return'0';
  if(cc.code==='IDR'){
    if(abs>=1e9)return sg+_fd1(abs/1e9)+'M';
    if(abs>=1e6)return sg+(abs>=10e6?Math.round(abs/1e6).toLocaleString(cc.locale):_fd1(abs/1e6))+'jt';
    if(abs>=1e3)return sg+Math.round(abs/1e3)+'rb';
    return sg+Math.round(abs);
  }
  if(abs>=1e9)return sg+_fd1(abs/1e9)+'B';
  if(abs>=1e6)return sg+_fd1(abs/1e6)+'M';
  if(abs>=1e3)return sg+_fd1(abs/1e3)+'K';
  return sg+(cc.dec>0?(Math.round(abs*100)/100).toLocaleString(cc.locale,{maximumFractionDigits:cc.dec}):Math.round(abs));
}
function rp(n){
  const cc=getCurrencyCfg();
  const num=+n||0;
  const v=cc.dec>0?Math.round(num*100)/100:Math.round(num);
  const abs=Math.abs(v);
  const hasDec=cc.dec>0&&Math.abs(abs-Math.trunc(abs))>1e-9;
  return(v<0?'-':'')+cc.sym+'\u00A0'+abs.toLocaleString(cc.locale,{minimumFractionDigits:hasDec?cc.dec:0,maximumFractionDigits:cc.dec});
}
function _fd1(x){const cc=getCurrencyCfg();return x.toLocaleString(cc.locale,{maximumFractionDigits:1});}
function rps(n){
  const cc=getCurrencyCfg();
  const num=+n||0,r=cc.dec>0?Math.round(num*100)/100:Math.round(num),v=Math.abs(r),sg=r<0?'-':'';
  if(cc.code==='IDR'){
    if(v>=999950000)return sg+cc.sym+'\u00A0'+_fd1(v/1e9)+'\u00A0M';
    if(v>=999500)return sg+cc.sym+'\u00A0'+_fd1(v/1e6)+'\u00A0jt';
    if(v>=1e3)return sg+cc.sym+'\u00A0'+Math.round(v/1e3)+'\u00A0rb';
    return rp(n);
  }
  if(v>=1e9)return sg+cc.sym+'\u00A0'+_fd1(v/1e9)+'B';
  if(v>=1e6)return sg+cc.sym+'\u00A0'+_fd1(v/1e6)+'M';
  if(v>=1e3)return sg+cc.sym+'\u00A0'+_fd1(v/1e3)+'K';
  return rp(n);
}
function today(){return new Date().toLocalISODate();}
function kn(id){return S.kat.find(x=>_sameId(x.id,id))?.nama||'\u2014';}
function an(id){return S.akun.find(x=>_sameId(x.id,id))?.nama||(id===0||id==='0'?'Tanpa Akun':'\u2014');}
function esc(s){return String(s==null?'':s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;').replace(/'/g,'&#39;');}
function getStartDay(){return Math.max(1,Math.min(28,parseInt(S&&S.config&&S.config.startDay,10)||1));}
function getCycleRange(m,y){
  const sd=getStartDay();
  const startDate=sd<=1?new Date(y,m,1):new Date(y,m,sd);
  const endExclusive=sd<=1?new Date(y,m+1,1):new Date(y,m+1,sd);
  const endDate=new Date(endExclusive.getFullYear(),endExclusive.getMonth(),endExclusive.getDate()-1);
  const dim=Math.round((endExclusive-startDate)/86400000);
  return{startDate,endDate,endExclusive,startISO:startDate.toLocalISODate(),endISO:endDate.toLocalISODate(),endExclusiveISO:endExclusive.toLocalISODate(),dim};
}
function getCurrentCycleMY(refDate){
  const d=refDate?new Date(refDate):new Date();
  const sd=getStartDay();
  if(sd<=1||d.getDate()>=sd)return{m:d.getMonth(),y:d.getFullYear()};
  let m=d.getMonth()-1,y=d.getFullYear();if(m<0){m=11;y--;}
  return{m,y};
}
function cycleMonthLabel(m,y,styleOrOpts){
  const sd=getStartDay();
  const r=getCycleRange(m,y);
  if(sd<=1){
    if(styleOrOpts&&typeof styleOrOpts==='object')return r.startDate.toLocaleDateString('id-ID',styleOrOpts);
    return r.startDate.toLocaleDateString('id-ID',styleOrOpts==='short'?{month:'short',year:'2-digit'}:{month:'long',year:'numeric'});
  }
  const f=dt=>dt.toLocaleDateString('id-ID',{day:'numeric',month:'short'});
  if(styleOrOpts==='short')return f(r.startDate)+'–'+f(r.endDate);
  if(styleOrOpts&&typeof styleOrOpts==='object'&&styleOrOpts.year==='2-digit')return f(r.startDate)+'–'+f(r.endDate);
  return f(r.startDate)+' – '+r.endDate.toLocaleDateString('id-ID',{day:'numeric',month:'short',year:'numeric'});
}
function cycleDayIndex(tgl,cr){
  const r=cr||getCycleRange(vM,vY);
  const dt=new Date(tgl+'T00:00:00');
  return Math.floor((dt-r.startDate)/86400000)+1;
}
function cycleWeekBuckets(dim){
  return [[1,7],[8,14],[15,21],[22,28],[29,Math.max(29,dim)]];
}
function syncCycleViews(){
  const cur=getCurrentCycleMY();
  vM=cur.m;vY=cur.y;
  budgetM=cur.m;budgetY=cur.y;
}

// ── GREETING (time-based) ──
function _getGreeting(){
  const h=new Date().getHours();
  if(h<5)return'Selamat Malam';
  if(h<11)return'Selamat Pagi';
  if(h<15)return'Selamat Siang';
  if(h<18)return'Selamat Sore';
  return'Selamat Malam';
}

// ── QUICK ACTIONS HOME ──
const QA_ITEMS={
  masuk:  {ico:'💚',cls:'qa-masuk', lbl:'Catat\nMasuk',  fn:()=>openAddWithType('masuk')},
  keluar: {ico:'💸',cls:'qa-keluar',lbl:'Catat\nKeluar', fn:()=>openAddWithType('keluar')},
  tabung: {ico:'🎯',cls:'qa-nabung',lbl:'Nabung',         fn:()=>openAddWithType('tabung')},
  pindah: {ico:'🔄',cls:'qa-pindah',lbl:'Pindah\nAkun',  fn:()=>openAddWithType('pindah')},
  laporan:{ico:'📊',cls:'qa-laporan',lbl:'Laporan',       fn:()=>goTab('lap')},
  tagihan:{ico:'📅',cls:'qa-tagihan',lbl:'Tagihan',       fn:()=>showTagihan()},
  hutang: {ico:'💳',cls:'qa-keluar', lbl:'Hutang',        fn:()=>showHutang()},
  belanja:{ico:'🛒',cls:'qa-nabung', lbl:'Belanja',       fn:()=>showBelanja()},
  budget: {ico:'📉',cls:'qa-laporan',lbl:'Budget',        fn:()=>showBudget()},
};
// v42: renderHomeQuickAct dihapus (deprecated sejak v38 — diganti renderAksiCepat)
function showQuickActSetting(){
  const all=Object.keys(QA_ITEMS);
  const active=S.config.homeQuick||['masuk','keluar','tabung','laporan'];
  const sh=document.getElementById('genSheet');
  sh.innerHTML=`<div class="sheet-handle"></div>
    <div class="sheet-title">⚡ Atur Aksi Cepat</div>
    <div style="font-size:13px;color:var(--txt3);margin:-10px 0 16px;line-height:1.5">Pilih aksi yang ingin tampil di beranda. Bisa pilih beberapa.</div>
    <div style="display:grid;grid-template-columns:1fr 1fr 1fr;gap:10px;margin-bottom:20px" id="qaPickGrid">
      ${all.map(k=>{
        const q=QA_ITEMS[k];
        const on=active.includes(k);
        return`<div onclick="toggleQA('${k}',this)" data-key="${k}" style="display:flex;flex-direction:column;align-items:center;gap:6px;padding:14px 10px;border-radius:18px;border:2px solid ${on?'var(--p)':'var(--bdr)'};background:${on?'var(--surf3)':'var(--surf2)'};cursor:pointer;transition:all .15s;position:relative">
          ${on?`<div style="position:absolute;top:6px;right:6px;width:16px;height:16px;border-radius:50%;background:var(--p);display:flex;align-items:center;justify-content:center;font-size:12px;color:#fff">✓</div>`:''}
          <div style="font-size:26px">${q.ico}</div>
          <div style="font-size:12px;font-weight:800;color:${on?'var(--p)':'var(--txt2)'};text-align:center;line-height:1.3">${q.lbl.replace('\n','<br>')}</div>
        </div>`;
      }).join('')}
    </div>
    <button class="btn btn-p" onclick="saveQAConfig()" style="width:100%">✓ Simpan Aksi Cepat</button>`;
  openSheet('ovGen');
}
function toggleQA(key,el){
  const active=S.config.homeQuick||[];
  const idx=active.indexOf(key);
  const q=QA_ITEMS[key];
  if(idx>=0){
    active.splice(idx,1);
    el.style.borderColor='var(--bdr)';el.style.background='var(--surf2)';
    el.querySelector('div[style*="font-size:12px"]').style.color='var(--txt2)';
    const badge=el.querySelector('div[style*="border-radius:50%"]');if(badge)badge.remove();
  }else{
    active.push(key);
    el.style.borderColor='var(--p)';el.style.background='var(--surf3)';
    el.querySelector('div[style*="font-size:12px"]').style.color='var(--p)';
    const badge=document.createElement('div');
    badge.style.cssText='position:absolute;top:6px;right:6px;width:16px;height:16px;border-radius:50%;background:var(--p);display:flex;align-items:center;justify-content:center;font-size:12px;color:#fff';
    badge.textContent='✓';el.appendChild(badge);
  }
  S.config.homeQuick=active;
}
function saveQAConfig(){
  LS.s('cfg',S.config);closeSheet('ovGen');
  renderHome();
  toast('✅ Aksi cepat diperbarui!');
}
// BUG8 FIX: calcS - tabungan dihitung sebagai bagian pengeluaran untuk konsistensi saldo akun,
// tapi ditampilkan terpisah di UI. net = masuk - keluar (keluar sudah include tabungan)
// L2: SATU definisi "pengeluaran nyata": bukan tabungan dan bukan transfer antar akun (pindah/mutasi).
function isRealExpense(t){return _isRealExpensePure(t);}
function netOf(c){return _netOfPure(c||{});}
function isRealIncome(t){return _isRealIncomePure(t);}
function calcS(txs){return _calcSPure(txs||[]);}
function txMonth(m,y){
  return _cycleTxCache.getMonthTxs(S.txs||[], m, y, getStartDay(), getCycleRange);
}
function prevM(m,y){return m===0?{m:11,y:y-1}:{m:m-1,y};}
function projMonth(cs,m,y){
  const now=new Date();now.setHours(0,0,0,0);
  const cur=getCurrentCycleMY(now);
  const isCur=y===cur.y&&m===cur.m;
  const r=getCycleRange(m,y);
  const dim=r.dim;
  const daysPassed=isCur?Math.max(1,Math.min(dim,Math.floor((now-r.startDate)/86400000)+1)):dim;
  const daysLeft=isCur?Math.max(0,dim-daysPassed):0;
  const totalExp=cs.exp||0,totalInc=cs.inc||0,totalTab=cs.tab||0;
  const avgExpPerDay=daysPassed>0?totalExp/daysPassed:0;
  const projExp=Math.round(avgExpPerDay*dim);
  const pm=prevM(m,y);
  const prevInc=calcS(txMonth(pm.m,pm.y)).inc;
  const incFromPrev=isCur&&totalInc===0&&prevInc>0;
  const projInc=incFromPrev?prevInc:totalInc;
  const projTab=totalTab;
  return {isCurrentMonth:isCur,dim,daysPassed,daysLeft,totalExp,totalInc,totalTab,avgExpPerDay,projExp,prevInc,incFromPrev,projInc,projTab,projNet:projInc-projExp-projTab};
}
function mtdPrev(m,y){
  const now=new Date();now.setHours(0,0,0,0);
  const cur=getCurrentCycleMY(now);
  if(m!==cur.m||y!==cur.y)return null;
  const rC=getCycleRange(m,y);
  const p=prevM(m,y);
  const rP=getCycleRange(p.m,p.y);
  const cut=Math.max(1,Math.min(rC.dim,Math.floor((now-rC.startDate)/86400000)+1));
  return calcS(txMonth(p.m,p.y).filter(t=>cycleDayIndex(t.tgl,rP)<=cut));
}
function dChart(id){
  if(charts[id]){try{charts[id].destroy();}catch(e){}delete charts[id];}
  // Jika Chart.js belum dimuat, tampilkan placeholder
  if(typeof Chart === 'undefined'){
    const el=document.getElementById(id);
    if(el){
      const parent=el.parentElement;
      if(parent&&!parent.querySelector('.chart-unavail')){
        const ph=document.createElement('div');
        ph.className='chart-unavail';
        ph.style.cssText='display:flex;align-items:center;justify-content:center;height:100%;min-height:120px;color:var(--txt3);font-size:12px;flex-direction:column;gap:6px;';
        ph.innerHTML='<span style="font-size:24px">📊</span><span>Grafik membutuhkan koneksi internet</span><span style="font-size:12px">Chart.js belum berhasil dimuat</span>';
        parent.style.position='relative';
        parent.appendChild(ph);
      }
      el.style.display='none';
    }
    return true; // signal: skip rendering
  }
  // Chart tersedia: hapus placeholder jika ada
  const el2=document.getElementById(id);
  if(el2){
    el2.style.display='';
    const parent2=el2.parentElement;
    if(parent2){parent2.querySelectorAll('.chart-unavail').forEach(x=>x.remove());}
  }
  return false;
}
function applyDark(){
  // FIX v49: Terapkan class dk ke body DULU, baru beri tahu NativeBridge
  document.body.classList.toggle('dk',dark);
  // FIX #14: hapus pre-dark class setelah boot selesai
  document.documentElement.classList.remove('dk-pre');
  // FIX v49 DarkAPK: gunakan variabel 'dark' langsung (bukan baca classList yg sudah diupdate)
  // Update meta theme-color agar status bar mengikuti mode gelap
  const themeColor=dark?'#0F0E1A':'#3158D4';
  const metaTheme=document.querySelector('meta[name="theme-color"]');
  if(metaTheme)metaTheme.setAttribute('content',themeColor);
  if(window.NativeBridge&&typeof window.NativeBridge.setStatusBarColor==='function'){
    try{window.NativeBridge.setStatusBarColor(themeColor,!dark);}catch(e){}
  }
  if(window.NativeBridge&&typeof window.NativeBridge.setDarkMode==='function'){
    try{window.NativeBridge.setDarkMode(dark);}catch(e){}
  }
}
function toggleDark(){
  const t=S.config.theme||'';
  if(!dark&&(t==='th-aesthetic'||t==='th-nature')){
    S.config.theme='';
  }else if(dark&&t==='th-neondark'){
    S.config.theme='';
  }
  dark=!dark;
  S.config.dark=String(dark);
  applyDark();
  LS.s('cfg',S.config);
  applyTheme();
  // FIX v45 Bug#1: Re-render header supaya ikon ☀️/🌙 update
  updHdr();
  renderHome();
  // Refresh settings sheet jika sedang terbuka
  const gs=document.getElementById('genSheet');
  if(gs&&gs.closest&&gs.closest('.overlay')&&gs.closest('.overlay').classList.contains('open')&&gs.querySelector('.sw')){
    showSetting();
  }
}
const _ACCENT_IDS=['th-midnight','th-emerald','th-crimson','th-rosegold','th-slate','th-amber','th-violet','th-tealink'];
function applyTheme(){
  let t=S.config.theme||'';
  if(_ACCENT_IDS.includes(t)&&!S.config.accent){
    S.config.accent=t;
    S.config.theme='';
    t='';
    LS.s('cfg',S.config);
  }
  const a=S.config.accent||'';
  const allThemes=['th-hijau','th-merah','th-orange','th-pink','th-teal','th-coklat','th-navy','th-gold','th-midnight','th-emerald','th-crimson','th-rosegold','th-slate','th-amber','th-violet','th-tealink','th-aesthetic','th-neondark','th-nature'];
  allThemes.forEach(x=>document.body.classList.remove(x));
  if(t)document.body.classList.add(t);
  if(t!=='th-neondark'&&a)document.body.classList.add(a);

  // Neon Dark: force dark mode
  if(t==='th-neondark'){
    document.body.classList.add('dk');
    const meta=document.querySelector('meta[name="theme-color"]');
    if(meta)meta.setAttribute('content','#080808');
    if(window.NativeBridge&&typeof window.NativeBridge.setStatusBarColor==='function'){try{window.NativeBridge.setStatusBarColor('#080808',false);}catch(e){}}
    if(window.NativeBridge&&typeof window.NativeBridge.setDarkMode==='function'){try{window.NativeBridge.setDarkMode(true);}catch(e){}}
  } else if(t==='th-aesthetic'){
    document.body.classList.remove('dk');
    const meta=document.querySelector('meta[name="theme-color"]');
    if(meta)meta.setAttribute('content','#C17C5A');
    if(window.NativeBridge&&typeof window.NativeBridge.setStatusBarColor==='function'){try{window.NativeBridge.setStatusBarColor('#C17C5A',true);}catch(e){}}
  } else if(t==='th-nature'){
    document.body.classList.remove('dk');
    const meta=document.querySelector('meta[name="theme-color"]');
    if(meta)meta.setAttribute('content','#5C7A5F');
    if(window.NativeBridge&&typeof window.NativeBridge.setStatusBarColor==='function'){try{window.NativeBridge.setStatusBarColor('#5C7A5F',true);}catch(e){}}
  } else {
    document.body.classList.toggle('dk',dark);
    const accentMeta={'th-midnight':'#1D4ED8','th-emerald':'#059669','th-crimson':'#B91C1C','th-rosegold':'#BE185D','th-slate':'#334155','th-amber':'#B45309','th-violet':'#7C3AED','th-tealink':'#0D9488'};
    const themeColor=dark?'#0F0E1A':(accentMeta[a]||'#3158D4');
    const meta=document.querySelector('meta[name="theme-color"]');
    if(meta)meta.setAttribute('content',themeColor);
    if(window.NativeBridge&&typeof window.NativeBridge.setStatusBarColor==='function'){try{window.NativeBridge.setStatusBarColor(themeColor,!dark);}catch(e){}}
  }
}
function setTheme(id){
  const prev=S.config.theme||'';
  S.config.theme=id;
  if(id==='th-neondark'){
    if(prev!=='th-neondark'&&prev!=='th-aesthetic'&&prev!=='th-nature')S.config._darkBeforeTheme=String(dark);
    dark=true;
    S.config.dark='true';
    applyDark();
  } else if(id==='th-aesthetic'||id==='th-nature'){
    if(prev==='')S.config._darkBeforeTheme=String(dark);
    dark=false;
    S.config.dark='false';
    applyDark();
  } else if(prev==='th-neondark'||prev==='th-aesthetic'||prev==='th-nature'){
    if(S.config._darkBeforeTheme!==undefined)dark=S.config._darkBeforeTheme==='true';
    else if(S.config._darkBeforeNeon!==undefined)dark=S.config._darkBeforeNeon==='true';
    S.config.dark=String(dark);
    applyDark();
  }
  LS.s('cfg',S.config);
  applyTheme();
  renderAll();
  showSetting();
}
function setAccent(id){
  S.config.accent=id||'';
  if(S.config.theme==='th-neondark'&&id){
    S.config.theme='';
    if(S.config._darkBeforeTheme!==undefined){dark=S.config._darkBeforeTheme==='true';S.config.dark=String(dark);applyDark();}
  }
  LS.s('cfg',S.config);
  applyTheme();
  renderAll();
  showSetting();
}
// FIX #4: toast() didefinisikan sekali di bawah (versi enhanced v17) — tidak duplikat
function openLb(url){const safe=_safeImgUrl(url);if(!safe)return;const ov=document.getElementById('lightbox');document.getElementById('lbImg').src=safe;ov.classList.add('open');window._onDialogOpened?.(ov);}
function closeLb(){const ov=document.getElementById('lightbox');ov.classList.remove('open');window._onDialogClosed?.(ov);}

// FIX #1 & #2: Saldo efektif akun
// v42 FIX Bug#4: memoization cache untuk hitungSaldoEfektif — cegah O(n) per render
let _saldoCache={}, _saldoCacheKey='';
function _clearSaldoCache(){ _saldoCache={}; _saldoCacheKey=Date.now()+''; }

function hitungSaldoEfektif(akunId){
  const key=String(akunId);
  if(_saldoCache[key]!==undefined) return _saldoCache[key];
  const akun=S.akun.find(a=>_sameId(a.id,akunId));
  if(!akun){ _saldoCache[key]=0; return 0; }
  const saldoAwal=+akun.saldo||0;
  let masukA=0,keluarA=0;
  S.txs.forEach(t=>{
    const amt=+t.jumlah||0;
    if(_sameId(t.akun,akunId)){
      if(t.tipe==='pemasukan')masukA+=amt;
      else if(t.tipe==='pengeluaran'){
        // Nabung 'dalam' tetap tersimpan di dalam akun/ATM ini, tidak mengurangi saldo rekening
        if(t.subTipe==='tabungan'&&t.tabungMode==='dalam')return;
        keluarA+=amt;
      }
    }
    // Nabung 'pindah' memindahkan dana ke akun tabungan tujuan (t.akunTo)
    if(t.subTipe==='tabungan'&&t.tabungMode==='pindah'&&t.akunTo&&_sameId(t.akunTo,akunId)){
      masukA+=amt;
    }
  });
  const result=saldoAwal+masukA-keluarA;
  _saldoCache[key]=result;
  return result;
}
function totalSaldoEfektif(){
  return S.akun.reduce((s,a)=>s+hitungSaldoEfektif(a.id),0);
}
function hitungTabunganDiAkun(akunId){
  return S.txs.reduce((s,t)=>{
    if(t.subTipe!=='tabungan')return s;
    const amt=+t.jumlah||0;
    if(t.tabungMode==='dalam'&&_sameId(t.akun,akunId))return s+amt;
    if(t.tabungMode==='pindah'&&t.akunTo&&_sameId(t.akunTo,akunId))return s+amt;
    return s;
  },0);
}
function hitungLegacyTabunganAkun(akunId){
  return S.txs.reduce((s,t)=>{
    if(t.subTipe==='tabungan'&&!t.tabungMode&&_sameId(t.akun,akunId))return s+(+t.jumlah||0);
    return s;
  },0);
}
function totalTabunganAkumulasi(){
  const txByGoal={};
  let txTabAll=0;
  S.txs.forEach(t=>{
    if(t.subTipe!=='tabungan')return;
    const amt=+t.jumlah||0;
    txTabAll+=amt;
    if(t.goalId){const gk=String(t.goalId);txByGoal[gk]=(txByGoal[gk]||0)+amt;}
  });
  const manualGoalBase=(S.tabungan||[]).reduce((s,g)=>{
    const linked=txByGoal[String(g.id)]||0;
    return s+Math.max(0,(+g.saldo||0)-linked);
  },0);
  return txTabAll+manualGoalBase;
}
function _convertLegacyTabungToDalam(akunId,returnView){
  let n=0,tot=0;
  const nowIso=new Date().toISOString();
  S.txs.forEach(t=>{
    if(t.subTipe==='tabungan'&&!t.tabungMode&&_sameId(t.akun,akunId)){
      t.tabungMode='dalam';
      t.updatedAt=nowIso;
      n++;tot+=(+t.jumlah||0);
    }
  });
  if(!n){toast('Tidak ada transaksi tabungan lama di akun ini');return;}
  LS.s('txs',S.txs);
  _clearSaldoCache();
  renderAll();
  if(returnView==='akun')showAkun();
  if(syncEnabled&&DB&&ROOM_ID)cloudPushWithCallback('fixTabungAkun',()=>{});
  toast('✅ '+n+' tabungan ('+rps(tot)+') dipulihkan ke dalam saldo '+an(akunId));
}

const KAT_ICO={1:'\uD83D\uDCB0',2:'\uD83D\uDCBB',3:'\uD83C\uDFAA',4:'\uD83D\uDCC8',5:'\uD83C\uDF81',6:'\uD83C\uDF5C',7:'\uD83D\uDE97',8:'\uD83D\uDECD',9:'\uD83D\uDCA1',10:'\uD83D\uDC8A',11:'\uD83C\uDFAE',12:'\uD83D\uDCDA',13:'\uD83D\uDC68\u200D\uD83D\uDC69\u200D\uD83D\uDC67',14:'\uD83C\uDFE6',15:'\uD83C\uDFAF',16:'\uD83D\uDCE6'};
// ── AKUN ICON SVG PREMIUM (tema-adaptif) ──
const _AKUN_SVG_TPL={
  kas:`<svg viewBox="0 0 24 24" fill="none" stroke="__C__" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><rect x="2" y="6" width="20" height="14" rx="3"/><path d="M22 10H2"/><circle cx="12" cy="15" r="2" fill="__C__" stroke="none"/><path d="M6 10V6a6 6 0 0 1 12 0v4" stroke-width="1.8"/></svg>`,
  bank:`<svg viewBox="0 0 24 24" fill="none" stroke="__C__" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><path d="M3 21h18M3 10h18M12 3L3 6h18L12 3z"/><line x1="5" y1="10" x2="5" y2="21" stroke-width="1.5"/><line x1="8" y1="10" x2="8" y2="21" stroke-width="1.5"/><line x1="12" y1="10" x2="12" y2="21" stroke-width="1.5"/><line x1="16" y1="10" x2="16" y2="21" stroke-width="1.5"/><line x1="19" y1="10" x2="19" y2="21" stroke-width="1.5"/></svg>`,
  'e-wallet':`<svg viewBox="0 0 24 24" fill="none" stroke="__C__" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><rect x="5" y="2" width="14" height="20" rx="3"/><path d="M9 7h6M9 11h6M9 15h4"/><circle cx="16" cy="15" r="1.2" fill="__C__" stroke="none"/></svg>`,
  investasi:`<svg viewBox="0 0 24 24" fill="none" stroke="__C__" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><polyline points="22 7 13.5 15.5 8.5 10.5 2 17"/><polyline points="16 7 22 7 22 13"/></svg>`,
  lainnya:`<svg viewBox="0 0 24 24" fill="none" stroke="__C__" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><rect x="2" y="5" width="20" height="14" rx="3"/><path d="M2 10h20"/><circle cx="7" cy="15" r="1.5" fill="__C__" stroke="none"/><path d="M12 15h5" stroke-width="2"/></svg>`
};
// Warna stroke icon: putih di atas gradient gelap (neondark/dark), putih di tema biasa juga
// karena gradient background icon sudah cukup gelap utk kontras
const _AKUN_ICO_CLR={
  kas:{light:'#fff',dark:'#fff',aesthetic:'#fff',nature:'#fff',neondark:'#00F5D4'},
  bank:{light:'#fff',dark:'#fff',aesthetic:'#fff',nature:'#fff',neondark:'#6F8BE8'},
  'e-wallet':{light:'#fff',dark:'#fff',aesthetic:'#fff',nature:'#fff',neondark:'#06b6d4'},
  investasi:{light:'#fff',dark:'#fff',aesthetic:'#fff',nature:'#fff',neondark:'#f59e0b'},
  lainnya:{light:'#fff',dark:'#fff',aesthetic:'#fff',nature:'#fff',neondark:'#c4b5fd'}
};
const _AKUN_CLS={kas:'akun-ico-kas',bank:'akun-ico-bank','e-wallet':'akun-ico-ewallet',investasi:'akun-ico-investasi',lainnya:'akun-ico-lainnya'};
const AKUN_ICO={kas:'💵',bank:'🏦','e-wallet':'📱',investasi:'📈',lainnya:'💳'};
const KC=['#5B4FE8','#00B87A','#F0455A','#F5A623','#9B59B6','#3498DB','#1ABC9C','#E67E22'];
function ki(id){const k=S.kat.find(x=>_sameId(x.id,id));const raw=(k&&k.ico)||KAT_ICO[id]||(function(n){var c=String(n||'').trim().charAt(0);return /[A-Za-z0-9]/.test(c)?c.toUpperCase():'•'})((k&&k.nama)||kn(id));return esc(raw);}
function _getThemeKey(){
  const b=document.body;
  if(b.classList.contains('th-neondark'))return'neondark';
  if(b.classList.contains('th-aesthetic'))return'aesthetic';
  if(b.classList.contains('th-nature'))return'nature';
  if(b.classList.contains('dk'))return'dark';
  return'light';
}
function ai(tipe,id){
  const a=id?S.akun.find(x=>_sameId(x.id,id)):null;
  const customIco=a&&a.ico&&!['💵','🏦','📱','📈','💳'].includes(a.ico)?a.ico:null;
  const cls=_AKUN_CLS[tipe]||'akun-ico-lainnya';
  if(customIco)return`<div class="akun-ico ${cls}" style="font-size:22px">${esc(customIco)}</div>`;
  const thKey=_getThemeKey();
  const clrMap=_AKUN_ICO_CLR[tipe]||_AKUN_ICO_CLR.lainnya;
  const clr=clrMap[thKey]||'#fff';
  const tpl=_AKUN_SVG_TPL[tipe]||_AKUN_SVG_TPL.lainnya;
  return`<div class="akun-ico ${cls}">${tpl.replace(/__C__/g,clr)}</div>`;
}
function kc(i){return KC[i%KC.length];}

// ── NAVIGATION ──
function _backFromSubPane(){
  const dst=(window._prevMainTab&&['home','tx','lap','more'].includes(window._prevMainTab))?window._prevMainTab:'home';
  goTab(dst);
}
function goTab(t){
  if(['home','tx','lap','more'].includes(t))window._prevMainTab=t;
  else if(['home','tx','lap','more'].includes(curTab))window._prevMainTab=curTab;
  curTab=t;
  ['home','tx','lap','tab','more'].forEach(x=>{
    const p=document.getElementById('p'+x.charAt(0).toUpperCase()+x.slice(1));
    const n=document.getElementById('nb'+x.charAt(0).toUpperCase()+x.slice(1));
    // Sembunyikan semua pane biasa saat tab 'kal' aktif
    if(p)p.classList.toggle('active',x===t&&t!=='kal');
    if(n)n.classList.toggle('on',x===t);
  });
  // Kalender pane (flex display, not active class)
  const pKal=document.getElementById('pKal');
  if(pKal)pKal.style.display=(t==='kal')?'flex':'none';
  // FIX #1: scroll ke atas saat ganti tab (dipindah dari override di bawah)
  const paneId='p'+t.charAt(0).toUpperCase()+t.slice(1);
  const activePane=document.getElementById(paneId);
  if(activePane)activePane.scrollTop=0;
  setTimeout(renderNotifBadge,100);
  if(t==='home')renderHome();
  else if(t==='tx')renderTxList();
  else if(t==='lap')renderLap();
  else if(t==='tab')renderTab();
  else if(t==='more')renderMore();
  else if(t==='kal')renderKal();
  if(typeof window._syncNavAria==='function')window._syncNavAria();
  if(typeof window._schedulePostRender==='function')window._schedulePostRender();
}
function renderAll(){updHdr();(window.goTab||goTab)(curTab);if(typeof window._schedulePostRender==='function')window._schedulePostRender();}
function updHdr(){
  const totalSaldo=totalSaldoEfektif();
  const cur=getCurrentCycleMY();
  const mn=txMonth(cur.m,cur.y);
  const ms=calcS(mn);
  const pLbl=getStartDay()>1?'siklus ini':'bulan ini';
  const pLblCap=getStartDay()>1?'Siklus ini':'Bulan ini';
  const totalTabAll=totalTabunganAkumulasi();
  const hS=document.getElementById('hSaldo');if(hS)hS.textContent=rp(totalSaldo);
  const hI=document.getElementById('hInc');if(hI)hI.textContent=rps(ms.inc);
  const hE=document.getElementById('hExp');if(hE)hE.textContent=rps(ms.exp);
  const hT=document.getElementById('hTab');if(hT)hT.textContent=rps(ms.tab||0);
  const hTS=document.getElementById('hTabSub');
  if(hTS)hTS.textContent=totalTabAll>(ms.tab||0)?(pLblCap+' · Total '+rps(totalTabAll)):pLblCap;
  const hSS=document.getElementById('hSaldoSub');if(hSS)hSS.textContent='Saldo bersih '+pLbl+': '+rp(ms.net);
  if(typeof window._schedulePostRender==='function')window._schedulePostRender();
}

// ── Format Currency Input ──
function formatRupiahInput(el){
  const cc=getCurrencyCfg();
  const pos=el.selectionStart||0;
  const oldLen=el.value.length;
  if(cc.dec===0){
    let raw=el.value.replace(/\D/g,'');
    if(raw===''){el.value='';return;}
    const num=parseInt(raw,10);
    el.value=num.toLocaleString('id-ID');
    const diff=el.value.length-oldLen;
    try{el.setSelectionRange(Math.max(0,pos+diff),Math.max(0,pos+diff));}catch(e){}
    return;
  }
  let s=el.value.replace(/[^0-9.]/g,'');
  if(s===''){el.value='';return;}
  const dot=s.indexOf('.');
  if(dot>=0){
    const intRaw=s.slice(0,dot).replace(/\D/g,'');
    const decRaw=s.slice(dot+1).replace(/\D/g,'').slice(0,cc.dec);
    const intVal=intRaw?parseInt(intRaw,10).toLocaleString(cc.locale):'0';
    el.value=intVal+'.'+decRaw;
  }else{
    const intVal=parseInt(s,10);
    el.value=isFinite(intVal)?intVal.toLocaleString(cc.locale):'';
  }
  const diff=el.value.length-oldLen;
  try{el.setSelectionRange(Math.max(0,pos+diff),Math.max(0,pos+diff));}catch(e){}
}
function parseRupiahInput(el){
  const cc=getCurrencyCfg();
  const s=String(el&&el.value!==undefined?el.value:(el||'')).trim();
  if(!s)return 0;
  if(cc.dec===0)return parseInt(s.replace(/\D/g,''),10)||0;
  const v=parseFloat(s.replace(/,/g,'').replace(/[^0-9.]/g,''));
  return isFinite(v)?Math.round(v*100)/100:0;
}
function formatDecimalInput(el){
  if(!el)return;
  let s=String(el.value||'').replace(/[^0-9.,]/g,'').replace(/\./g,',');
  const firstComma=s.indexOf(',');
  if(firstComma>=0){
    s=s.slice(0,firstComma+1)+s.slice(firstComma+1).replace(/,/g,'').slice(0,4);
  }
  el.value=s;
}
function parseDecimalInput(el){
  const s=String(el&&el.value!==undefined?el.value:(el||'')).trim().replace(',','.');
  if(!s)return 0;
  const v=parseFloat(s.replace(/[^0-9.]/g,''));
  return isFinite(v)&&v>0?Math.round(v*10000)/10000:0;
}

// ── HOME ──
function calcHealthScore(txs,ms){
  let score=0,details=[];
  const total=ms.inc||1;
  const pLbl=getStartDay()>1?'siklus ini':'bulan ini';
  const tabRatio=ms.tab/total;
  const tabScore=Math.min(25,Math.round(tabRatio*125));
  score+=tabScore;details.push({lbl:'Nabung '+pLbl,sublbl:'Target ideal >20% pemasukan',val:tabScore,max:25,color:'#5B4FE8'});
  const expRatio=ms.exp/total;
  const expScore=expRatio<=0.7?30:expRatio<=0.9?Math.round(30*(1-(expRatio-0.7)/0.4)):0;
  score+=expScore;details.push({lbl:'Kontrol pengeluaran',sublbl:'Target <70% dari pemasukan',val:expScore,max:30,color:'#00B87A'});
  const _nowMid0=new Date();_nowMid0.setHours(0,0,0,0);const overdue=(S.hutang||[]).filter(h=>h.tipe==='hutang'&&h.jatuhTempo&&new Date(h.jatuhTempo+'T00:00:00')<_nowMid0&&h.sisa>0).length;
  const hutScore=Math.max(0,25-overdue*8);
  score+=hutScore;details.push({lbl:'Bebas hutang jatuh tempo',sublbl:overdue===0?'Tidak ada hutang menunggak':`${overdue} hutang melewati jatuh tempo`,val:hutScore,max:25,color:'#F5A623'});
  const cur=getCurrentCycleMY();
  const cr=getCycleRange(cur.m,cur.y);
  const weeks=[[1,7],[8,14],[15,21],[22,28]];
  const aktif=weeks.filter(([s,e])=>txs.some(t=>{const d=cycleDayIndex(t.tgl,cr);return d>=s&&d<=e;})).length;
  const konScore=Math.round((aktif/4)*20);
  score+=konScore;details.push({lbl:'Rutin catat keuangan',sublbl:`Aktif ${aktif} dari 4 minggu ${pLbl}`,val:konScore,max:20,color:'#F0455A'});
  return{score:Math.min(100,score),details};
}

// ── AKSI CEPAT CONFIG — v71: SVG icons dengan warna premium ──
const AC_ICONS = {
  hutang:   {svg:`<svg viewBox="0 0 20 20" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" width="22" height="22"><rect x="2" y="6" width="16" height="11" rx="2.5"/><path d="M2 10h16"/><path d="M6 14h3"/><circle cx="14.5" cy="14" r="1.2" fill="currentColor" stroke="none"/></svg>`, bg:'#FFEEF1', color:'#C43348'},
  belanja:  {svg:`<svg viewBox="0 0 20 20" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" width="22" height="22"><path d="M3 3h1.5l2.5 9h8l2-6H6.5"/><circle cx="9" cy="17" r="1.5" fill="currentColor" stroke="none"/><circle cx="14" cy="17" r="1.5" fill="currentColor" stroke="none"/></svg>`, bg:'#FFF0EB', color:'#C05020'},
  tagihan:  {svg:`<svg viewBox="0 0 20 20" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" width="22" height="22"><rect x="3" y="2" width="14" height="16" rx="2"/><path d="M7 7h6M7 11h4"/><path d="M13 15l1.5-1.5L16 15"/></svg>`, bg:'#FFF8E5', color:'#B07000'},
  lapkel:   {svg:`<svg viewBox="0 0 20 20" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" width="22" height="22"><circle cx="8" cy="7" r="2.5"/><path d="M3 17c0-3 2.2-5 5-5h.5"/><circle cx="14" cy="9" r="2"/><path d="M11 17c0-2.5 1.3-4 3-4s3 1.5 3 4"/></svg>`, bg:'#EEF2FF', color:'#173B7A'},
  aset:     {svg:`<svg viewBox="0 0 20 20" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" width="22" height="22"><path d="M10 2l2 4 4.5.7-3.3 3.2.8 4.5L10 12.2l-4 2.2.8-4.5L3.5 6.7 8 6z"/></svg>`, bg:'#F0FFF4', color:'#006040'},
  goal:     {svg:`<svg viewBox="0 0 20 20" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" width="22" height="22"><circle cx="10" cy="10" r="7.5"/><circle cx="10" cy="10" r="4"/><circle cx="10" cy="10" r="1.5" fill="currentColor" stroke="none"/></svg>`, bg:'#F5F0FF', color:'#5B4FE8'},
  kalender: {svg:`<svg viewBox="0 0 20 20" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" width="22" height="22"><rect x="2" y="4" width="16" height="14" rx="2.5"/><path d="M2 9h16"/><path d="M6 2v4M14 2v4"/><rect x="6" y="12" width="3" height="3" rx="1" fill="currentColor" stroke="none"/></svg>`, bg:'#EFF6FF', color:'#1D4ED8'},
  transfer: {svg:`<svg viewBox="0 0 20 20" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" width="22" height="22"><path d="M5 8l-3 3 3 3"/><path d="M2 11h13a3 3 0 000-6H12"/><path d="M15 12l3-3-3-3" transform="translate(0,8)"/><path d="M18 9H5a3 3 0 000 6H8" transform="translate(0,0)"/></svg>`, bg:'#ECFDF5', color:'#047857'},
  budget:   {svg:`<svg viewBox="0 0 20 20" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" width="22" height="22"><path d="M2 16l4-8 4 5 3-4 4 7"/><path d="M2 16h16"/></svg>`, bg:'#FFF7ED', color:'#C2410C'},
  catatan:  {svg:`<svg viewBox="0 0 20 20" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" width="22" height="22"><rect x="3" y="2" width="14" height="16" rx="2"/><path d="M7 7h6M7 11h6M7 15h3"/></svg>`, bg:'#F0F9FF', color:'#0369A1'},
  quickadd: {svg:`<svg viewBox="0 0 20 20" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" width="22" height="22"><circle cx="10" cy="10" r="8"/><path d="M10 6v8M6 10h8"/></svg>`, bg:'#FDF4FF', color:'#7E22CE'},
  voice:    {svg:`<svg viewBox="0 0 20 20" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" width="22" height="22"><rect x="7.5" y="2.5" width="5" height="9" rx="2.5"/><path d="M4.5 9.5a5.5 5.5 0 0011 0M10 15v2.5M7.5 17.5h5"/></svg>`, bg:'#EEF2FF', color:'#3158D4'},
};
const AC_ALL = [
  {id:'hutang',   ico:'💳', lbl:'Hutang & Piutang',    fn:'showHutang()',      val:()=>`${S.hutang.filter(h=>h.sisa>0).length} aktif`},
  {id:'belanja',  ico:'🛒', lbl:'Daftar Belanja',       fn:'showBelanja()',     val:()=>`${S.belanja.filter(b=>!b.done).reduce((s,b)=>s+b.items.filter(i=>!i.done).length,0)} item`},
  {id:'tagihan',  ico:'📅', lbl:'Tagihan Rutin',        fn:'showTagihan()',     val:()=>`${S.tagihan.filter(t=>!t.lunas).length} aktif`},
  {id:'lapkel',   ico:'👨‍👩‍👧', lbl:'Laporan Keluarga',     fn:'showLapAnggota()', val:()=>`${S.anggota.length} anggota`},
  {id:'aset',     ico:'💎', lbl:'Aset & Kekayaan',      fn:'goTab(\'more\');setTimeout(()=>showAsetPage(),80);',   val:()=>`${S.aset.length} item`},
  {id:'goal',     ico:'🏆', lbl:'Target Tabungan',       fn:"goTab('tab');",    val:()=>`${(S.tabungan||[]).length} goal`},
  {id:'kalender', ico:'🗓️', lbl:'Kalender Keuangan',   fn:"goTab('kal');",    val:()=>'Lihat kalender'},
  {id:'transfer', ico:'🔄', lbl:'Transfer Saldo',        fn:'openAdd();setTimeout(()=>{setType("pindah");},150);', val:()=>'Pindah antar akun'},
  {id:'budget',   ico:'📉', lbl:'Budget Bulanan',        fn:'goToBudget()',     val:()=>`${(S.budget||[]).length} kategori`},
  {id:'catatan',  ico:'📝', lbl:'Catat Transaksi',       fn:'openAdd();',       val:()=>'Tambah cepat'},
  {id:'quickadd', ico:'⚡', lbl:'Catat Cepat',           fn:'openQuickAdd();',  val:()=>'2 tap selesai'},
  {id:'voice',    ico:'🎤', lbl:'Catat Suara',           fn:'openQuickAdd(true);', val:()=>'Ucapkan transaksi'},
];

function getAksiAktif(){
  try{
    // v73: prioritaskan S.aksiCepatAktif (dari Firebase sync), fallback ke localStorage lama
    if(Array.isArray(S.aksiCepatAktif)&&S.aksiCepatAktif.length>0)return S.aksiCepatAktif;
    const saved=JSON.parse(localStorage.getItem('aksiCepatAktif')||'null');
    if(Array.isArray(saved)&&saved.length>0){
      // Migrasi: pindahkan ke S.aksiCepatAktif agar ikut sync
      S.aksiCepatAktif=saved;
      localStorage.removeItem('aksiCepatAktif');
      LS.s('aksiCepatAktif', S.aksiCepatAktif);
      return S.aksiCepatAktif;
    }
  }catch(e){}
  return ['hutang','belanja','tagihan','kalender','aset'];
}

function renderAksiCepat(soon){
  const aktif=getAksiAktif();
  const items=aktif.map(id=>AC_ALL.find(a=>a.id===id)).filter(Boolean);
  let h=`<div style="background:var(--surf);border-bottom:1px solid var(--bdr)">
    <div style="display:flex;align-items:center;justify-content:space-between;padding:14px 14px 10px">
      <span style="font-size:12px;font-weight:800;color:var(--txt3);text-transform:uppercase;letter-spacing:.7px">⚡ Aksi Cepat</span>
      <button onclick="showManageAksi()" style="background:var(--surf2);border:1px solid var(--bdr);border-radius:20px;padding:4px 12px;font-size:12px;font-weight:700;color:var(--txt2);cursor:pointer;font-family:inherit">Atur ✏️</button>
    </div>
    <div style="display:flex;gap:10px;padding:0 14px 14px;overflow-x:auto;scrollbar-width:none">`;
  items.forEach(a=>{
    const ic=AC_ICONS[a.id]||{svg:a.ico,bg:'var(--surf2)',color:'var(--txt)'};
    const shortLbl=a.lbl.replace(' & ','&').replace(' Bulanan','').replace(' Keuangan','').replace(' Saldo','').replace('Catat ','');
    h+=`<div onclick="${a.fn}" style="flex-shrink:0;display:flex;flex-direction:column;align-items:center;gap:7px;cursor:pointer;min-width:62px" class="qa-btn">
      <div style="width:54px;height:54px;border-radius:18px;display:flex;align-items:center;justify-content:center;background:${ic.bg};border:1.5px solid rgba(0,0,0,.06);box-shadow:0 3px 10px rgba(0,0,0,.09);transition:transform .15s;color:${ic.color}">${ic.svg}</div>
      <div style="font-size:12px;font-weight:800;color:var(--txt2);text-align:center;line-height:1.3;max-width:60px">${shortLbl}</div>
    </div>`;
  });
  if(items.length===0){
    h+=`<div style="color:var(--txt3);font-size:13px;padding:8px 0">Tap <b>Atur</b> untuk pilih aksi cepat</div>`;
  }
  h+=`</div></div>`;
  return h;
}

function showManageAksi(){
  _aksiTemp=null; // reset setiap kali dibuka agar state bersih
  const aktif=getAksiAktif();
  let h=`<div class="sheet-handle"></div>
  <div class="sheet-title">⚡ Kelola Aksi Cepat</div>
  <div style="font-size:12px;color:var(--txt3);margin-bottom:14px">Pilih fitur yang tampil di Home (maks 6)</div>
  <div class="ac-manage-grid" id="acManageGrid">`;
  AC_ALL.forEach(a=>{
    const on=aktif.includes(a.id);
    const ic=AC_ICONS[a.id];
    h+=`<div class="ac-manage-item${on?' active':''}" id="acItem_${a.id}" onclick="toggleAksi('${a.id}')">
      <div class="ac-manage-check">${on?'✓':''}</div>
      <div class="ac-manage-ico" style="${ic?`background:${ic.bg};color:${ic.color}`:''}">${ic?ic.svg:a.ico}</div>
      <div class="ac-manage-lbl">${a.lbl}</div>
    </div>`;
  });
  h+=`</div>
  <div style="display:grid;grid-template-columns:1fr 1fr;gap:10px;margin-top:6px">
    <button class="btn btn-g" onclick="closeSheet('ovGen')">Batal</button>
    <button class="btn btn-p" onclick="saveAksiCepat()">&#x2713; Simpan</button>
  </div>`;
  const sh=document.querySelector('#ovGen .sheet');
  if(sh){sh.innerHTML=h;openSheet('ovGen');}
}

let _aksiTemp=null;
function toggleAksi(id){
  if(!_aksiTemp)_aksiTemp=[...getAksiAktif()];
  const el=document.getElementById('acItem_'+id);
  if(_aksiTemp.includes(id)){
    _aksiTemp=_aksiTemp.filter(x=>x!==id);
    el.classList.remove('active');
    el.querySelector('.ac-manage-check').textContent='';
  }else{
    if(_aksiTemp.length>=6){toast('Maksimal 6 aksi cepat');return;}
    _aksiTemp.push(id);
    el.classList.add('active');
    el.querySelector('.ac-manage-check').textContent='✓';
  }
}

function saveAksiCepat(){
  const toSave=_aksiTemp||getAksiAktif();
  if(toSave.length===0){toast('Pilih minimal 1 aksi');return;}
  // v73: simpan ke S.aksiCepatAktif + LS.s agar ikut sync Firebase
  S.aksiCepatAktif=toSave;
  LS.s('aksiCepatAktif', S.aksiCepatAktif);
  _aksiTemp=null;
  closeSheet('ovGen');
  renderHome();
  toast('✅ Aksi cepat diperbarui!');
}

// ── FIX v72: WEEKLY SUMMARY — Ringkasan Minggu Ini (CSS sudah ada sejak v71) ──
function renderWeeklySummary(){
  const now=new Date();
  const day=now.getDay(); // 0=Sun
  // Mulai minggu dari Senin
  const startOfWeek=new Date(now);
  startOfWeek.setDate(now.getDate()-(day===0?6:day-1));
  startOfWeek.setHours(0,0,0,0);
  const endOfWeek=new Date(startOfWeek);
  endOfWeek.setDate(startOfWeek.getDate()+6);
  endOfWeek.setHours(23,59,59,999);

  const txsWeek=S.txs.filter(t=>{
    const d=new Date(t.tgl+'T00:00:00');
    return d>=startOfWeek&&d<=endOfWeek;
  });
  if(!txsWeek.length)return'';

  const _wc=calcS(txsWeek);const wInc=_wc.inc,wExp=_wc.exp,wTab=_wc.tab||0,wNet=netOf(_wc);

  const startStr=startOfWeek.toLocaleDateString('id-ID',{day:'numeric',month:'short'});
  const endStr=endOfWeek.toLocaleDateString('id-ID',{day:'numeric',month:'short'});

  return`<div class="wsc-flat" style="margin:0 14px 12px">
    <div class="wsc-header">
      <div class="wsc-title"><svg class="sec-ico" aria-hidden="true" viewBox="0 0 24 24"><use href="#sc-cal"/></svg>Ringkasan Minggu Ini</div>
      <div class="wsc-range">${startStr} – ${endStr}</div>
    </div>
    <div class="wsc-body">
      <div class="wsc-item wsc-inc">
        <div class="wsc-ico"><svg viewBox="0 0 16 16" fill="none" stroke="var(--inc)" stroke-width="2.2" stroke-linecap="round" width="14" height="14"><line x1="8" y1="12" x2="8" y2="4"/><polyline points="4,7 8,3 12,7"/></svg></div>
        <div class="wsc-lbl">Masuk</div>
        <div class="wsc-val" style="color:var(--inc)">${rps(wInc)}</div>
      </div>
      <div class="wsc-item wsc-exp">
        <div class="wsc-ico"><svg viewBox="0 0 16 16" fill="none" stroke="var(--exp)" stroke-width="2.2" stroke-linecap="round" width="14" height="14"><line x1="8" y1="4" x2="8" y2="12"/><polyline points="12,9 8,13 4,9"/></svg></div>
        <div class="wsc-lbl">Keluar</div>
        <div class="wsc-val" style="color:var(--exp)">${rps(wExp)}</div>
      </div>
      <div class="wsc-item wsc-tab">
        <div class="wsc-lbl">Ditabung</div>
        <div class="wsc-val" style="color:var(--gold2)">${rps(wTab)}</div>
      </div>
<div class="wsc-item wsc-net">
        <div class="wsc-ico"><svg viewBox="0 0 16 16" fill="none" stroke="${wNet>=0?'var(--p)':'var(--exp)'}" stroke-width="2.2" stroke-linecap="round" width="14" height="14"><line x1="2" y1="8" x2="14" y2="8"/>${wNet>=0?'<polyline points="10,4 14,8 10,12"/>':'<polyline points="6,4 2,8 6,12"/>'}</svg></div>
        <div class="wsc-lbl">Sisa</div>
        <div class="wsc-val" style="color:${wNet>=0?'var(--p)':'var(--exp)'}">${wNet>=0?'+':''}${rps(wNet)}</div>
      </div>
    </div>
  </div>`;
}

let _prevHomeSaldo=null,_curAnimSaldo=null,_saldoAnimRaf=0;
function _animHomeTotalSaldo(el,from,to,dur=650){
  if(_saldoAnimRaf){try{cancelAnimationFrame(_saldoAnimRaf);}catch(e){}_saldoAnimRaf=0;}
  if(!el)return;
  if(typeof matchMedia==='function'&&matchMedia('(prefers-reduced-motion:reduce)').matches){
    _curAnimSaldo=to;el.textContent=rp(to);return;
  }
  if(from===to){_curAnimSaldo=to;el.textContent=rp(to);return;}
  const start=typeof performance!=='undefined'?performance.now():Date.now();
  const dec=getCurrencyCfg().dec;
  const pow=dec>0?Math.pow(10,dec):1;
  el.textContent=rp(from);
  function step(now){
    const t=Math.min((now-start)/dur,1);
    const ease=1-Math.pow(1-t,3);
    const raw=from+(to-from)*ease;
    const val=dec>0?Math.round(raw*pow)/pow:Math.round(raw);
    _curAnimSaldo=val;
    el.textContent=rp(val);
    if(t<1){_saldoAnimRaf=requestAnimationFrame(step);}
    else{_saldoAnimRaf=0;_curAnimSaldo=to;el.textContent=rp(to);}
  }
  _saldoAnimRaf=requestAnimationFrame(step);
}
function renderHome(){
  const curCy=getCurrentCycleMY();
  const mn=txMonth(curCy.m,curCy.y);
  const ms=calcS(mn);
  const prev=prevM(curCy.m,curCy.y);
  const ps=calcS(txMonth(prev.m,prev.y));
  const pLbl=getStartDay()>1?'siklus ini':'bulan ini';
  const pLblCap=getStartDay()>1?'Siklus ini':'Bulan ini';
  const totalSaldo=totalSaldoEfektif();
  const _fromSaldo=(_saldoAnimRaf&&_curAnimSaldo!==null)?_curAnimSaldo:(_prevHomeSaldo!==null?_prevHomeSaldo:0);
  const _shouldAnimSaldo=(_prevHomeSaldo===null&&totalSaldo!==0)||(_prevHomeSaldo!==null&&totalSaldo!==_prevHomeSaldo);
  const recent=[...S.txs].sort((a,b)=>{const td=_parseLocalDate(b.tgl)-_parseLocalDate(a.tgl);if(td!==0)return td;return (b.createdAt||0)-(a.createdAt||0);}).slice(0,5);

  const logoSrc=S.config.logoUrl||'';
  const safeLogoUrl=_safeImgUrl(logoSrc);
  let logoHtml;
  if(logoSrc&&logoSrc.startsWith('emoji:')){
    const em=esc(logoSrc.replace('emoji:',''));
    logoHtml=`<div class="hico" onclick="changeLogo()" title="Ganti logo" style="cursor:pointer">${em}</div>`;
  }else if(safeLogoUrl){
    logoHtml=`<img src="${esc(safeLogoUrl)}" alt="Logo aplikasi" style="width:34px;height:34px;border-radius:10px;object-fit:cover;cursor:pointer" onclick="changeLogo()" title="Ganti logo">`;
  }else{
    logoHtml=`<div class="hico" onclick="changeLogo()" title="Ganti logo" style="cursor:pointer"><svg viewBox="0 0 24 24" width="22" height="22" fill="none" stroke="rgba(255,255,255,.95)" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round"><use href="#ico-wallet"/></svg></div>`;
  }

  // Tagihan jatuh tempo soon (7 hari) & hutang overdue untuk kartu Beranda
  const now=new Date();
  const nowMid=new Date(now.getFullYear(),now.getMonth(),now.getDate());
  const soon=S.tagihan.filter(t=>{
    if(t.lunas||!t.tgl)return false;
    const jt=_parseLocalDate(t.tgl);
    if(isNaN(jt.getTime()))return false;
    const jt0=new Date(jt.getFullYear(),jt.getMonth(),jt.getDate());
    const diff=Math.round((jt0-nowMid)/86400000);
    return diff<=7&&diff>=-2;
  });

  // Hutang overdue
  const overdueHutang=S.hutang.filter(h=>{
    if(h.tipe!=='hutang'||!h.jatuhTempo||!(h.sisa>0))return false;
    const jt=_parseLocalDate(h.jatuhTempo);
    return !isNaN(jt.getTime())&&new Date(jt.getFullYear(),jt.getMonth(),jt.getDate())<nowMid;
  });

  // Notif count konsisten dengan Pusat Notifikasi & tab Lainnya
  const notifCount=getActiveNotifications().length;

  let h=`<div class="hdr">
    <div class="hdr-blob1"></div>
    <div class="hdr-blob2"></div>
    <div class="hdr-blob3"></div>
    <div class="htop" style="position:relative;z-index:1">
      <div class="htitle">${logoHtml}<div><div class="hname">${esc(S.config.appNama||'UangKu Pro')}</div><div style="font-size:12px;opacity:.55;font-weight:600">${_getGreeting()}${S.config.nama?', '+esc(S.config.nama):''}</div></div></div>
      <div class="hbtns">
        <button class="hbtn" onclick="openQuickAdd(true)" title="Catat dengan suara" aria-label="Catat dengan suara"><svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><rect x="9" y="3" width="6" height="11" rx="3"/><path d="M5 11a7 7 0 0014 0M12 18v3"/></svg></button>
        <button class="hbtn" onclick="toggleDark()" title="Mode gelap">${dark?`<svg viewBox="0 0 24 24" width="18" height="18"><use href="#ico-sun"/></svg>`:`<svg viewBox="0 0 24 24" width="18" height="18"><use href="#ico-moon"/></svg>`}</button>
        <button class="hbtn" style="position:relative" onclick="showNotifCenter()" title="Notifikasi" aria-label="Buka notifikasi${notifCount>0?' ('+notifCount+' aktif)':''}"><svg viewBox="0 0 24 24" width="18" height="18"><use href="#ico-bell"/></svg>${notifCount>0?`<span class="badge-cnt">${notifCount>9?'9+':notifCount}</span>`:''}</button>
      </div>
    </div>
    <div class="bal">
      <div class="bal-lbl"><svg class="sec-ico" aria-hidden="true" viewBox="0 0 24 24" style="color:currentColor;opacity:.85"><use href="#sc-coin"/></svg>Total Saldo Keluarga</div>
      <div class="bal-num" id="hSaldo">${rp(_shouldAnimSaldo?_fromSaldo:totalSaldo)}</div>
      <div class="bal-sub" id="hSaldoSub">Bersih ${pLbl}: <strong style="color:${ms.net>=0?'#86EFAC':'#FCA5A5'}">${ms.net>=0?'+':''}${rp(ms.net)}</strong></div>
      ${typeof heroSparkHtml==='function'?heroSparkHtml():''}
      <div class="bal-row" style="grid-template-columns:1fr 1fr 1fr;margin-top:12px">
        <div class="bal-s"><div class="bsl"><span class="bal-s-ico"><svg viewBox="0 0 12 12" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" width="10" height="10"><line x1="6" y1="10" x2="6" y2="2"/><polyline points="2,5 6,1 10,5"/></svg></span>Masuk</div><div class="bsv bsi" id="hInc">${rps(ms.inc)}</div><div class="bal-s-sublbl">${pLblCap}</div></div>
        <div class="bal-s"><div class="bsl"><span class="bal-s-ico"><svg viewBox="0 0 12 12" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" width="10" height="10"><line x1="6" y1="2" x2="6" y2="10"/><polyline points="10,7 6,11 2,7"/></svg></span>Keluar</div><div class="bsv bse" id="hExp">${rps(ms.exp)}</div><div class="bal-s-sublbl">${pLblCap}</div></div>
        <div class="bal-s" onclick="goTab('tab')" style="cursor:pointer"><div class="bsl"><span class="bal-s-ico"><svg viewBox="0 0 12 12" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" width="10" height="10"><circle cx="6" cy="6" r="4"/><line x1="6" y1="4" x2="6" y2="6"/><line x1="6" y1="6" x2="8" y2="7"/></svg></span>Nabung</div><div class="bsv" style="color:#D4BFFF" id="hTab">${rps(ms.tab||0)}</div><div class="bal-s-sublbl" id="hTabSub">${(()=>{const _tt=totalTabunganAkumulasi();return _tt>(ms.tab||0)?`${pLblCap} · Total ${rps(_tt)}`:pLblCap;})()}</div></div>
      </div>
    </div>
  </div>`;


  // v31: Saldo minus warning & reminder
  h+=renderSaldoMinusWarning();
  h+=renderHariIniReminder(mn);

  // ── v72 FIX: Ringkasan Minggu Ini ──
  h+=renderWeeklySummary();

  // ── PERLU PERHATIAN (tagihan + hutang) — posisi tinggi ──
  if(soon.length||overdueHutang.length){
    h+=`<div style="margin:0 14px 10px">`;
    if(overdueHutang.length){
      h+=`<div onclick="showHutang()" class="ukp-grad-exp" style="border-radius:13px;padding:12px 14px;margin-bottom:8px;cursor:pointer;display:flex;align-items:center;gap:10px">
        <div style="font-size:22px">🚨</div>
        <div style="flex:1">
          <div style="font-size:13px;font-weight:700;color:var(--exp)">${overdueHutang.length} Hutang Sudah Jatuh Tempo!</div>
          <div style="font-size:12px;color:var(--exp);opacity:.85;margin-top:2px">Total: ${rps(overdueHutang.reduce((s,h2)=>s+h2.sisa,0))} — Tap untuk lihat</div>
        </div>
        <div style="font-size:18px;color:var(--exp)">›</div>
      </div>`;
    }
    if(soon.length){
      const nearest=soon.sort((a,b)=>_parseLocalDate(a.tgl)-_parseLocalDate(b.tgl))[0];
      const diffDays=Math.round((_parseLocalDate(nearest.tgl)-nowMid)/(1000*60*60*24));
      const urgCls=diffDays<0?'ukp-box-exp':diffDays<=3?'ukp-box-warn':'ukp-box-inc';
      const urgColor=diffDays<0?'var(--exp)':diffDays<=3?'var(--gold2)':'var(--inc)';
      h+=`<div onclick="showTagihan()" class="${urgCls}" style="border-radius:13px;padding:12px 14px;cursor:pointer;display:flex;align-items:center;gap:10px">
        <div style="font-size:22px">${nearest.emoji||'📅'}</div>
        <div style="flex:1">
          <div style="font-size:13px;font-weight:700;color:${urgColor}">${diffDays<0?'Terlambat':diffDays===0?'Hari ini jatuh tempo':diffDays+' hari lagi'}: ${esc(nearest.nama)}</div>
          <div style="font-size:12px;color:${urgColor};opacity:.85;margin-top:2px">${rps(nearest.jumlah)}${soon.length>1?' · '+soon.length+' tagihan mendatang':''} — Tap untuk kelola</div>
        </div>
        <div style="font-size:18px;color:${urgColor}">›</div>
      </div>`;
    }
    h+=`</div>`;
  }

  // ── TRANSAKSI TERAKHIR — naik ke posisi ke-2 ──
  h+=`<div class="sec-hdr"><div class="sec-hdr-left"><div class="sec-hdr-dot p"></div><span class="sec-title"><svg class="sec-ico" aria-hidden="true" viewBox="0 0 24 24"><use href="#sc-clock"/></svg>Transaksi Terakhir</span></div><button class="sec-see-all" onclick="goTab('tx')">Lihat semua</button></div>
  <div class="card" style="overflow:hidden">`;
  if(!recent.length)h+=`<div class="empty-state-v59"><div class="es-ico">💰</div><div class="es-title">Selamat datang di UangKu Pro!</div><div class="es-sub">Belum ada transaksi bulan ini. Yuk mulai catat keuangan keluarga — satu langkah kecil untuk finansial yang lebih sehat.</div><button class="es-cta" onclick="openAdd()">+ Catat Transaksi Pertama</button><div class="es-tip">💡 Konsistensi mencatat adalah kunci</div></div>`;
  else recent.forEach(t=>h+=txRow(t));
  h+=`</div>`;

  // ── QUICK ACTIONS ──
  h+=renderQuickActions();

  // ── BUDGET ALERTS ──
  h+=renderBudgetAlerts();

  // ── GOALS PROGRESS ──
  h+=renderGoalsWidget();

  // ── AKUN KEUANGAN ──
  if(S.akun.length){
    h+=`<div class="sec-hdr"><div class="sec-hdr-left"><div class="sec-hdr-dot p"></div><span class="sec-title"><svg class="sec-ico" aria-hidden="true" viewBox="0 0 24 24"><use href="#sc-bank"/></svg>Akun Keuangan</span></div><button class="sec-see-all" onclick="showAkun()">Lihat semua</button></div>`;
    S.akun.slice(0,5).forEach(a=>{
      const rs=hitungSaldoEfektif(a.id);
      const tabDalam=hitungTabunganDiAkun(a.id);
      const tabLegacy=hitungLegacyTabunganAkun(a.id);
      h+=`<div class="akun-card" onclick="showAkun(${_jsArg(a.id)})" style="cursor:pointer;-webkit-tap-highlight-color:transparent;flex-wrap:wrap">${ai(a.tipe,a.id)}<div class="akun-inf"><div class="akun-name">${esc(a.nama)}</div><div class="akun-tipe">${a.tipe}${tabDalam>0?` · 🎯 Tabungan ${rps(tabDalam)}`:''}</div></div><div style="display:flex;align-items:center;gap:8px"><div class="akun-saldo ${rs>=0?'ai':'ae'}">${rps(rs)}</div><div style="font-size:16px;color:var(--txt3)">›</div></div>${tabLegacy>0?`<div style="flex-basis:100%;margin-top:4px;padding:7px 10px;border-radius:10px;background:rgba(245,158,11,.12);border:1px solid rgba(245,158,11,.3);display:flex;align-items:center;justify-content:space-between;gap:8px"><span style="font-size:11px;font-weight:700;color:var(--gold2)">⚠️ ${rps(tabLegacy)} tabungan lama memotong saldo</span><button type="button" onclick="event.stopPropagation();_convertLegacyTabungToDalam(${_jsArg(a.id)})" style="background:var(--p);color:#fff;border:none;border-radius:8px;padding:4px 9px;font-size:11px;font-weight:800;cursor:pointer;white-space:nowrap;font-family:inherit">Pulihkan ke ATM</button></div>`:''}</div>`;
    });
  }

  // ── KESEHATAN KEUANGAN — compact, tap → detail ──
  const {score,details}=calcHealthScore(mn,ms);
  const scoreColor=score>=75?'#00B87A':score>=50?'#F5A623':'#F0455A';
  const scoreLabel=score>=80?'Sangat Sehat 🌟':score>=65?'Sehat 👍':score>=50?'Cukup ⚠️':'Perlu Perhatian 🚨';
  h+=`<div class="sec-hdr"><div class="sec-hdr-left"><div class="sec-hdr-dot inc"></div><span class="sec-title"><svg class="sec-ico" aria-hidden="true" viewBox="0 0 24 24"><use href="#sc-heart"/></svg>Kesehatan Keuangan</span></div><button class="sec-see-all" onclick="showHealthDetail()">Detail</button></div>
  <div onclick="showHealthDetail()" style="margin:0 14px 12px;background:var(--surf);border-radius:16px;border:1px solid var(--bdr);padding:14px 16px;display:flex;align-items:center;gap:14px;cursor:pointer;box-shadow:var(--sh)">
    <div style="position:relative;width:52px;height:52px;flex-shrink:0">
      <svg viewBox="0 0 52 52" width="52" height="52">
        <circle cx="26" cy="26" r="21" fill="none" stroke="var(--bdr)" stroke-width="5"/>
        <circle cx="26" cy="26" r="21" fill="none" stroke="${scoreColor}" stroke-width="5" stroke-linecap="round"
          stroke-dasharray="${2*Math.PI*21}" stroke-dashoffset="${2*Math.PI*21-(score/100)*2*Math.PI*21}" transform="rotate(-90 26 26)" style="transition:stroke-dashoffset 1s ease"/>
      </svg>
      <div style="position:absolute;inset:0;display:flex;align-items:center;justify-content:center;font-size:13px;font-weight:800;color:${scoreColor}">${score}</div>
    </div>
    <div style="flex:1">
      <div style="font-size:14px;font-weight:800;color:var(--txt)">${scoreLabel}</div>
      <div style="font-size:12px;color:var(--txt3);margin-top:3px">Skor keuangan ${pLbl} · Tap untuk detail</div>
    </div>
    <div style="font-size:18px;color:var(--txt3)">›</div>
  </div>`;

  // ── AI INSIGHT — 1 item paling relevan ──
  const insights=genInsights(ms,ps,mn,score);
  if(insights.length){
    const ins=insights[0];
    const cls=ins.type==='g'?'ins-g':ins.type==='d'?'ins-d':ins.type==='w'?'ins-w':'ins-i';
    h+=`<div class="sec-hdr"><div class="sec-hdr-left"><div class="sec-hdr-dot gold"></div><span class="sec-title"><svg class="sec-ico" aria-hidden="true" viewBox="0 0 24 24"><use href="#sc-bulb"/></svg>Insight</span></div></div>
    <div class="ins-card ${cls}">
      <div class="ins-ico">${ins.ico}</div>
      <div class="ins-body"><div class="ins-title">${ins.title}</div><div class="ins-text">${ins.body}</div></div>
    </div>`;
  }

  // ── NET WORTH ──
  // Net worth banner dipindah ke halaman Aset (T3-16)

  document.getElementById('homeBody').innerHTML=h;
  _prevHomeSaldo=totalSaldo;
  if(_shouldAnimSaldo){
    _animHomeTotalSaldo(document.getElementById('hSaldo'),_fromSaldo,totalSaldo,650);
  }else{
    _curAnimSaldo=totalSaldo;
  }
  setTimeout(()=>{
    renderNotifBadge();
  },50);
}
function setHomePeriod(p,el){
  homePeriod=p;
  el.closest('.homePeriodPills').querySelectorAll('.pill').forEach(x=>x.classList.remove('on'));
  el.classList.add('on');
  renderChartHomePeriod();
}
function setHomePeriodView(v,el){
  homePeriodView=v;
  el.parentElement.querySelectorAll('.cvt').forEach(x=>{x.className='cvt';});
  if(v==='gabungan')el.classList.add('on');
  else if(v==='pemasukan')el.classList.add('on-inc');
  else el.classList.add('on-exp');
  renderChartHomePeriod();
}
function renderChartHomePeriod(){
  if(dChart('chartHomePeriod'))return;
  const ctx=document.getElementById('chartHomePeriod');if(!ctx)return;
  const CC=getChartColors();
  const now=new Date();now.setHours(0,0,0,0);
  const cur=getCurrentCycleMY(now);
  const cr=getCycleRange(cur.m,cur.y);
  const curTxs=txMonth(cur.m,cur.y);
  const opts=chartDefaults();
  opts.plugins.legend.labels.padding=12;
  const barRadius=homePeriod==='harian'?5:10;
  const view=homePeriodView||'gabungan';
  const sd=getStartDay();
  try{
    if(homePeriod==='harian'){
      const dim=cr.dim;
      const incD=[],expD=[],tabD=[],tickLbls=[];
      for(let i=1;i<=dim;i++){
        const dt=curTxs.filter(t=>cycleDayIndex(t.tgl,cr)===i);
        const s=calcS(dt);incD.push(s.inc);expD.push(s.exp);tabD.push(s.tab||0);
        if(sd===1){tickLbls.push((i===1||i%5===0||i===dim)?String(i):'');}
        else{
          if(i===1||i%5===0||i===dim){
            const cDt=new Date(cr.startDate.getFullYear(),cr.startDate.getMonth(),cr.startDate.getDate()+i-1);
            tickLbls.push(cDt.getDate()+'/'+(cDt.getMonth()+1));
          }else tickLbls.push('');
        }
      }
      const todayIdx=Math.max(0,Math.min(dim-1,Math.floor((now-cr.startDate)/86400000)));
      opts.plugins.annotation={annotations:{todayLine:{type:'line',xMin:todayIdx,xMax:todayIdx,borderColor:'rgba(99,102,241,0.5)',borderWidth:2,borderDash:[4,4],label:{content:'Hari ini',display:true,font:{size:9,weight:'700'},color:'rgba(99,102,241,0.9)',backgroundColor:'transparent',padding:0,position:'start'}}}};
      let datasets;
      if(view==='pemasukan'){
        const dyn=yScaleDynamic([{data:incD}]);if(dyn.suggestedMin!==undefined){opts.scales.y.suggestedMin=dyn.suggestedMin;opts.scales.y.suggestedMax=dyn.suggestedMax;delete opts.scales.y.beginAtZero;}
        datasets=[mkBarDS('Masuk',incD,CC.inc,ctx,barRadius)];
      }else if(view==='pengeluaran'){
        const dyn=yScaleDynamic([{data:expD}]);if(dyn.suggestedMin!==undefined){opts.scales.y.suggestedMin=dyn.suggestedMin;opts.scales.y.suggestedMax=dyn.suggestedMax;delete opts.scales.y.beginAtZero;}
        datasets=[mkBarDS('Keluar',expD,CC.exp,ctx,barRadius)];
      }else{
        const dyn=yScaleDynamic([{data:incD},{data:expD},{data:tabD}]);if(dyn.suggestedMin!==undefined){opts.scales.y.suggestedMin=dyn.suggestedMin;opts.scales.y.suggestedMax=dyn.suggestedMax;delete opts.scales.y.beginAtZero;}
        datasets=[mkBarDS('Masuk',incD,CC.inc,ctx,barRadius),mkBarDS('Keluar',expD,CC.exp,ctx,barRadius),mkBarDS('Nabung',tabD,CC.tab,ctx,barRadius)];
      }
      charts['chartHomePeriod']=new Chart(ctx,{type:'bar',data:{labels:tickLbls,datasets},options:opts});
    }else{
      const wks=cycleWeekBuckets(cr.dim);
      const incData=[],expData=[],tabData=[],netData=[];
      wks.forEach(([s,e])=>{const wt=curTxs.filter(t=>{const d=cycleDayIndex(t.tgl,cr);return d>=s&&d<=e;});const cs=calcS(wt);incData.push(cs.inc);expData.push(cs.exp);tabData.push(cs.tab||0);netData.push(netOf(cs));});
      let datasets;
      if(view==='pemasukan'){
        const dyn=yScaleDynamic([{data:incData}]);if(dyn.suggestedMin!==undefined){opts.scales.y.suggestedMin=dyn.suggestedMin;opts.scales.y.suggestedMax=dyn.suggestedMax;delete opts.scales.y.beginAtZero;}
        datasets=[{...mkBarDS('Pemasukan',incData,CC.inc,ctx,barRadius),order:2},{label:'Net',data:netData,type:'line',borderColor:'#10B981',backgroundColor:'transparent',borderWidth:2,pointRadius:4,pointBackgroundColor:'#10B981',pointBorderColor:'#fff',pointBorderWidth:2,tension:0.35,order:1}];
      }else if(view==='pengeluaran'){
        const dyn=yScaleDynamic([{data:expData}]);if(dyn.suggestedMin!==undefined){opts.scales.y.suggestedMin=dyn.suggestedMin;opts.scales.y.suggestedMax=dyn.suggestedMax;delete opts.scales.y.beginAtZero;}
        datasets=[{...mkBarDS('Pengeluaran',expData,CC.exp,ctx,barRadius),order:2},{label:'Tren',data:expData,type:'line',borderColor:'rgba(239,68,68,.55)',backgroundColor:'transparent',borderWidth:2,borderDash:[4,3],pointRadius:0,tension:0.4,order:1}];
      }else{
        const dyn=yScaleDynamic([{data:incData},{data:expData},{data:tabData}]);if(dyn.suggestedMin!==undefined){opts.scales.y.suggestedMin=dyn.suggestedMin;opts.scales.y.suggestedMax=dyn.suggestedMax;delete opts.scales.y.beginAtZero;}
        datasets=[{...mkBarDS('Pemasukan',incData,CC.inc,ctx,barRadius),order:2},{...mkBarDS('Pengeluaran',expData,CC.exp,ctx,barRadius),order:3},{...mkBarDS('Tabungan',tabData,CC.tab,ctx,barRadius),order:4},{label:'Net',data:netData,type:'line',borderColor:netData.map(v=>v>=0?'#10B981':'#EF4444'),backgroundColor:'transparent',borderWidth:2,pointRadius:4,pointBackgroundColor:netData.map(v=>v>=0?'#10B981':'#EF4444'),pointBorderColor:'#fff',pointBorderWidth:2,tension:0.3,order:1}];
      }
      charts['chartHomePeriod']=new Chart(ctx,{type:'bar',data:{labels:['Mg 1','Mg 2','Mg 3','Mg 4','Mg 5'],datasets},options:opts});
    }
  }catch(e){console.error(e);}
}

// ══════════════════════════════════════════════════════
// BANK LOGO ENGINE — SVG logos berdasarkan nama akun
// ══════════════════════════════════════════════════════
function getBankLogo(namaAkun){
  const n=(namaAkun||'').toLowerCase();
  const ff=`'Plus Jakarta Sans',system-ui,sans-serif`;
  // BCA
  if(n.includes('bca')||n.includes('central asia'))
    return `<svg viewBox="0 0 48 48" width="100%" height="100%" xmlns="http://www.w3.org/2000/svg">
      <rect width="48" height="48" rx="14" fill="#005BAA"/>
      <text x="24" y="20" font-size="8.5" font-weight="800" fill="#fff" text-anchor="middle" font-family="${ff}">BANK</text>
      <text x="24" y="33" font-size="13" font-weight="800" fill="#fff" text-anchor="middle" font-family="${ff}" letter-spacing=".8">BCA</text>
      <line x1="8" y1="23" x2="40" y2="23" stroke="rgba(255,255,255,.35)" stroke-width="1"/>
    </svg>`;
  // Mandiri
  if(n.includes('mandiri'))
    return `<svg viewBox="0 0 48 48" width="100%" height="100%" xmlns="http://www.w3.org/2000/svg">
      <rect width="48" height="48" rx="14" fill="#003D8F"/>
      <rect x="7" y="16" width="5" height="17" rx="1.5" fill="#F5A623"/>
      <rect x="14" y="12" width="5" height="21" rx="1.5" fill="#F5A623"/>
      <rect x="21" y="16" width="5" height="17" rx="1.5" fill="#F5A623"/>
      <rect x="28" y="12" width="5" height="21" rx="1.5" fill="#F5A623"/>
      <rect x="35" y="16" width="5" height="17" rx="1.5" fill="#F5A623"/>
    </svg>`;
  // BRI
  if(n.includes('bri')||n.includes('rakyat indonesia'))
    return `<svg viewBox="0 0 48 48" width="100%" height="100%" xmlns="http://www.w3.org/2000/svg">
      <rect width="48" height="48" rx="14" fill="#00529B"/>
      <text x="24" y="20" font-size="8.5" font-weight="800" fill="#fff" text-anchor="middle" font-family="${ff}">BANK</text>
      <text x="24" y="33" font-size="13" font-weight="800" fill="#F5A623" text-anchor="middle" font-family="${ff}" letter-spacing=".8">BRI</text>
      <line x1="8" y1="23" x2="40" y2="23" stroke="rgba(255,255,255,.35)" stroke-width="1"/>
    </svg>`;
  // BNI
  if(n.includes('bni')||n.includes('negara indonesia'))
    return `<svg viewBox="0 0 48 48" width="100%" height="100%" xmlns="http://www.w3.org/2000/svg">
      <rect width="48" height="48" rx="14" fill="#FF6600"/>
      <text x="24" y="20" font-size="8.5" font-weight="800" fill="#fff" text-anchor="middle" font-family="${ff}">BANK</text>
      <text x="24" y="33" font-size="13" font-weight="800" fill="#fff" text-anchor="middle" font-family="${ff}" letter-spacing=".8">BNI</text>
      <line x1="8" y1="23" x2="40" y2="23" stroke="rgba(255,255,255,.35)" stroke-width="1"/>
    </svg>`;
  // BSI (Bank Syariah Indonesia)
  if(n.includes('bsi')||n.includes('syariah indonesia'))
    return `<svg viewBox="0 0 48 48" width="100%" height="100%" xmlns="http://www.w3.org/2000/svg">
      <rect width="48" height="48" rx="14" fill="#00A39D"/>
      <text x="24" y="20" font-size="8.5" font-weight="800" fill="#fff" text-anchor="middle" font-family="${ff}">BANK</text>
      <text x="24" y="33" font-size="13" font-weight="800" fill="#FDE047" text-anchor="middle" font-family="${ff}" letter-spacing=".8">BSI</text>
      <line x1="8" y1="23" x2="40" y2="23" stroke="rgba(255,255,255,.35)" stroke-width="1"/>
    </svg>`;
  // CIMB Niaga
  if(n.includes('cimb')||n.includes('niaga'))
    return `<svg viewBox="0 0 48 48" width="100%" height="100%" xmlns="http://www.w3.org/2000/svg">
      <rect width="48" height="48" rx="14" fill="#C8102E"/>
      <text x="24" y="22" font-size="11" font-weight="800" fill="#fff" text-anchor="middle" font-family="${ff}" letter-spacing=".4">CIMB</text>
      <text x="24" y="34" font-size="9" font-weight="700" fill="rgba(255,255,255,.86)" text-anchor="middle" font-family="${ff}">Niaga</text>
    </svg>`;
  // Danamon
  if(n.includes('danamon'))
    return `<svg viewBox="0 0 48 48" width="100%" height="100%" xmlns="http://www.w3.org/2000/svg">
      <rect width="48" height="48" rx="14" fill="#EE2E24"/>
      <text x="24" y="28" font-size="8.5" font-weight="800" fill="#fff" text-anchor="middle" font-family="${ff}">Danamon</text>
    </svg>`;
  // BTN
  if(n.includes('btn')||n.includes('tabungan negara'))
    return `<svg viewBox="0 0 48 48" width="100%" height="100%" xmlns="http://www.w3.org/2000/svg">
      <rect width="48" height="48" rx="14" fill="#F37021"/>
      <text x="24" y="20" font-size="8.5" font-weight="800" fill="#fff" text-anchor="middle" font-family="${ff}">BANK</text>
      <text x="24" y="33" font-size="13" font-weight="800" fill="#fff" text-anchor="middle" font-family="${ff}" letter-spacing=".8">BTN</text>
      <line x1="8" y1="23" x2="40" y2="23" stroke="rgba(255,255,255,.35)" stroke-width="1"/>
    </svg>`;
  // Permata
  if(n.includes('permata'))
    return `<svg viewBox="0 0 48 48" width="100%" height="100%" xmlns="http://www.w3.org/2000/svg">
      <rect width="48" height="48" rx="14" fill="#01426A"/>
      <text x="24" y="22" font-size="9" font-weight="800" fill="#fff" text-anchor="middle" font-family="${ff}">BANK</text>
      <text x="24" y="34" font-size="8.5" font-weight="800" fill="#fff" text-anchor="middle" font-family="${ff}">Permata</text>
    </svg>`;
  // OCBC
  if(n.includes('ocbc')||n.includes('nisp'))
    return `<svg viewBox="0 0 48 48" width="100%" height="100%" xmlns="http://www.w3.org/2000/svg">
      <rect width="48" height="48" rx="14" fill="#E60012"/>
      <text x="24" y="29" font-size="11.5" font-weight="800" fill="#fff" text-anchor="middle" font-family="${ff}" letter-spacing=".4">OCBC</text>
    </svg>`;
  // Bank Mega
  if(n.includes('mega'))
    return `<svg viewBox="0 0 48 48" width="100%" height="100%" xmlns="http://www.w3.org/2000/svg">
      <rect width="48" height="48" rx="14" fill="#1D3C6A"/>
      <text x="24" y="20" font-size="8.5" font-weight="800" fill="#F59E0B" text-anchor="middle" font-family="${ff}">BANK</text>
      <text x="24" y="33" font-size="11.5" font-weight="800" fill="#fff" text-anchor="middle" font-family="${ff}">MEGA</text>
    </svg>`;
  // Panin
  if(n.includes('panin'))
    return `<svg viewBox="0 0 48 48" width="100%" height="100%" xmlns="http://www.w3.org/2000/svg">
      <rect width="48" height="48" rx="14" fill="#003087"/>
      <text x="24" y="29" font-size="11" font-weight="800" fill="#fff" text-anchor="middle" font-family="${ff}" letter-spacing=".4">Panin</text>
    </svg>`;
  // Maybank
  if(n.includes('maybank'))
    return `<svg viewBox="0 0 48 48" width="100%" height="100%" xmlns="http://www.w3.org/2000/svg">
      <rect width="48" height="48" rx="14" fill="#FFCD00"/>
      <text x="24" y="28" font-size="8.5" font-weight="800" fill="#003087" text-anchor="middle" font-family="${ff}">Maybank</text>
    </svg>`;
  // Blu by BCA Digital
  if(n.includes('blu'))
    return `<svg viewBox="0 0 48 48" width="100%" height="100%" xmlns="http://www.w3.org/2000/svg">
      <rect width="48" height="48" rx="14" fill="#0070FF"/>
      <text x="24" y="30" font-size="14" font-weight="800" fill="#fff" text-anchor="middle" font-family="${ff}">blu</text>
    </svg>`;
  // Neobank / BNC
  if(n.includes('neobank')||n.includes('neo bank')||n.includes('bnc'))
    return `<svg viewBox="0 0 48 48" width="100%" height="100%" xmlns="http://www.w3.org/2000/svg">
      <rect width="48" height="48" rx="14" fill="#FFD100"/>
      <text x="24" y="29" font-size="12" font-weight="800" fill="#1E293B" text-anchor="middle" font-family="${ff}">NEO</text>
    </svg>`;
  // Allo Bank
  if(n.includes('allo'))
    return `<svg viewBox="0 0 48 48" width="100%" height="100%" xmlns="http://www.w3.org/2000/svg">
      <rect width="48" height="48" rx="14" fill="#6D28D9"/>
      <text x="24" y="29" font-size="12" font-weight="800" fill="#fff" text-anchor="middle" font-family="${ff}">Allo</text>
    </svg>`;
  // GoPay / Gopay
  if(n.includes('gopay'))
    return `<svg viewBox="0 0 48 48" width="100%" height="100%" xmlns="http://www.w3.org/2000/svg">
      <rect width="48" height="48" rx="14" fill="#00AED6"/>
      <text x="24" y="22" font-size="11" font-weight="800" fill="#fff" text-anchor="middle" font-family="${ff}">Go</text>
      <text x="24" y="34" font-size="11" font-weight="800" fill="#fff" text-anchor="middle" font-family="${ff}">Pay</text>
    </svg>`;
  // OVO
  if(n.includes('ovo'))
    return `<svg viewBox="0 0 48 48" width="100%" height="100%" xmlns="http://www.w3.org/2000/svg">
      <rect width="48" height="48" rx="14" fill="#4C3494"/>
      <text x="24" y="30" font-size="14" font-weight="800" fill="#fff" text-anchor="middle" font-family="${ff}" letter-spacing=".8">OVO</text>
    </svg>`;
  // DANA
  if(n.includes('dana'))
    return `<svg viewBox="0 0 48 48" width="100%" height="100%" xmlns="http://www.w3.org/2000/svg">
      <rect width="48" height="48" rx="14" fill="#108EE9"/>
      <text x="24" y="30" font-size="12.5" font-weight="800" fill="#fff" text-anchor="middle" font-family="${ff}" letter-spacing=".6">DANA</text>
    </svg>`;
  // ShopeePay
  if(n.includes('shopee'))
    return `<svg viewBox="0 0 48 48" width="100%" height="100%" xmlns="http://www.w3.org/2000/svg">
      <rect width="48" height="48" rx="14" fill="#EE4D2D"/>
      <text x="24" y="22" font-size="8.5" font-weight="800" fill="#fff" text-anchor="middle" font-family="${ff}">Shopee</text>
      <text x="24" y="33" font-size="8.5" font-weight="800" fill="#fff" text-anchor="middle" font-family="${ff}">Pay</text>
    </svg>`;
  // LinkAja
  if(n.includes('linkaja')||n.includes('link aja'))
    return `<svg viewBox="0 0 48 48" width="100%" height="100%" xmlns="http://www.w3.org/2000/svg">
      <rect width="48" height="48" rx="14" fill="#E3272D"/>
      <text x="24" y="22" font-size="8.5" font-weight="800" fill="#fff" text-anchor="middle" font-family="${ff}">Link</text>
      <text x="24" y="33" font-size="8.5" font-weight="800" fill="#fff" text-anchor="middle" font-family="${ff}">Aja!</text>
    </svg>`;
  // SeaBank / Seabank
  if(n.includes('seabank')||n.includes('sea bank'))
    return `<svg viewBox="0 0 48 48" width="100%" height="100%" xmlns="http://www.w3.org/2000/svg">
      <rect width="48" height="48" rx="14" fill="#2B6CB0"/>
      <text x="24" y="29" font-size="9" font-weight="800" fill="#fff" text-anchor="middle" font-family="${ff}">SeaBank</text>
    </svg>`;
  // Jago
  if(n.includes('jago'))
    return `<svg viewBox="0 0 48 48" width="100%" height="100%" xmlns="http://www.w3.org/2000/svg">
      <rect width="48" height="48" rx="14" fill="#00C48C"/>
      <text x="24" y="30" font-size="13" font-weight="800" fill="#fff" text-anchor="middle" font-family="${ff}">Jago</text>
    </svg>`;
  // Jenius / BTPN
  if(n.includes('jenius')||n.includes('btpn'))
    return `<svg viewBox="0 0 48 48" width="100%" height="100%" xmlns="http://www.w3.org/2000/svg">
      <rect width="48" height="48" rx="14" fill="#00A3E0"/>
      <text x="24" y="29" font-size="10.5" font-weight="800" fill="#fff" text-anchor="middle" font-family="${ff}">Jenius</text>
    </svg>`;
  // Kas / Dompet / Tunai / Cash (vektor tanpa emoji)
  if(n.includes('kas')||n.includes('tunai')||n.includes('cash')||n.includes('dompet'))
    return `<svg viewBox="0 0 48 48" width="100%" height="100%" fill="none" xmlns="http://www.w3.org/2000/svg">
      <rect width="48" height="48" rx="14" fill="#059669"/>
      <rect x="11" y="16" width="26" height="17" rx="3.5" stroke="#fff" stroke-width="2.4"/>
      <path d="M11 21h26" stroke="rgba(255,255,255,.55)" stroke-width="2"/>
      <circle cx="24" cy="27" r="2.6" fill="#fff"/>
      <path d="M15 16v-2a6 6 0 0 1 12 0v2" stroke="#fff" stroke-width="2.2" stroke-linecap="round"/>
    </svg>`;
  // Investasi / Saham (vektor tanpa emoji)
  if(n.includes('investasi')||n.includes('saham')||n.includes('reksadana'))
    return `<svg viewBox="0 0 48 48" width="100%" height="100%" fill="none" xmlns="http://www.w3.org/2000/svg">
      <rect width="48" height="48" rx="14" fill="#7C3AED"/>
      <polyline points="12,31 19,24 24,28 35,17" stroke="#fff" stroke-width="2.8" stroke-linecap="round" stroke-linejoin="round"/>
      <polyline points="28,17 35,17 35,24" stroke="#fff" stroke-width="2.8" stroke-linecap="round" stroke-linejoin="round"/>
      <line x1="12" y1="35" x2="36" y2="35" stroke="rgba(255,255,255,.45)" stroke-width="2" stroke-linecap="round"/>
    </svg>`;
  return null; // null = pakai emoji kategori biasa
}

function txRow(t,grp){
  const inc=t.tipe==='pemasukan';
  const isTab=t.subTipe==='tabungan';
  const isTabDalam=isTab&&t.tabungMode==='dalam';
  const isTabPindah=isTab&&t.tabungMode==='pindah'&&t.akunTo;
  const isPindah=t.subTipe==='pindah'||t.subTipe==='mutasi';
  const tileClr=isTab?'tic-tab':isPindah?'tic-mut':(inc?'tic-i':'tic-e');
  const bdgClr=isTab?'bt':isPindah?'bm':(inc?'bi':'be');
  const bdgLabel=isTabDalam?'Nabung (Akun)':isTabPindah?'Nabung → ATM':isTab?'Nabung':isPindah?(inc?'Masuk':'Pindah'):(inc?'Masuk':'Keluar');
  const amtClr=isTab?'at':isPindah?'am':(inc?'ai':'ae');
  const amtPfx=isTabDalam?'':isTabPindah?'⇄ ':inc?'+':'-';
  const akunLbl=isTabPindah?(an(t.akun)+' → '+an(t.akunTo)):an(t.akun);
  const goalTag=t.goalId?'<div class="tx-dot"></div><span style="color:var(--p);font-weight:700">Goal</span>':'';
  const safeFoto=_safeImgUrl(t.fotoUrl);
  const fotoTag=safeFoto?('<button type="button" class="fthu-btn" aria-label="Lihat foto struk" onclick="openLb('+_jsArg(safeFoto)+')"><img class="fthu" src="'+esc(safeFoto)+'" alt=""></button>'):'';
  // Bank logo or category emoji
  const akunObj=S.akun.find(x=>_sameId(x.id,isTabPindah?t.akunTo:t.akun));
  const bankLogo=getBankLogo(akunObj?.nama||'');
  const icoHtml=bankLogo
    ?`<div class="tico" style="overflow:hidden;padding:0">${bankLogo}</div>`
    :`<div class="tico ${tileClr}">${ki(t.kat)}</div>`;
  const recBadge=t.isRecurring?('<span style="font-size:12px;background:rgba(49,88,212,.12);color:var(--p);border-radius:6px;padding:1px 5px;margin-left:5px;font-weight:700">🔔 Reminder '+({harian:'Harian',mingguan:'Mingguan',bulanan:'Bulanan',tahunan:'Tahunan'}[t.recurringPeriod]||'Berkala')+'</span>'):'';
  return '<div class="tx">'
    +'<div class="tx-main" onclick="openTxDetail('+_jsArg(t.id)+')">'
    +icoHtml
    +'<div class="tx-inf"><div class="tx-n">'+esc(t.desk||'(tanpa deskripsi)')+recBadge+'</div>'
    +'<div class="tx-sub"><span class="bdg '+bdgClr+'">'+bdgLabel+'</span>'
    +'<div class="tx-dot"></div><span>'+esc(kn(t.kat))+'</span>'
    +(grp?'':'<div class="tx-dot"></div><span>'+esc(akunLbl)+'</span>')+goalTag
    +'</div>'
    +(t.tags&&t.tags.length?'<div class="tx-tag-row">'+t.tags.map(tg=>`<span class="tx-tag">#${esc(tg)}</span>`).join('')+'</div>':'')
    +'</div>'
    +'<div><div class="tx-amt '+amtClr+'">'+amtPfx+rp(t.jumlah)+'</div>'+(grp?'<div class="tx-d tx-acc">'+esc(akunLbl)+'</div>':'<div class="tx-d">'+fmtTgl(t.tgl)+'</div>')+'</div>'
    +'</div>'
    +fotoTag
    +'</div>';
}
function _txAccBadgeHtml(akunId){
  const a=akunId?S.akun.find(x=>_sameId(x.id,akunId)):null;
  const logo=getBankLogo(a?.nama||'');
  if(logo)return`<div class="tx-tr-ico">${logo}</div>`;
  return`<div class="tx-tr-ico">${ai(a?.tipe||'bank',a?.id)}</div>`;
}
function openTxDetail(id){
  const t=S.txs.find(x=>_sameId(x.id,id));if(!t)return;
  const sh=document.getElementById('genSheet');
  const inc=t.tipe==='pemasukan';
  const isTab=t.subTipe==='tabungan';
  const isTabDalam=isTab&&t.tabungMode==='dalam';
  const isTabPindah=isTab&&t.tabungMode==='pindah'&&t.akunTo;
  const isPindah=t.subTipe==='pindah'||t.subTipe==='mutasi';
  const jenis=isTabDalam?'Nabung di Akun':isTabPindah?'Nabung Pindah ATM':isTab?'Nabung (Keluar App)':isPindah?'Pindah Akun':(inc?'Uang Masuk':'Uang Keluar');
  const warna=isTab?'var(--p)':isPindah?'var(--gold)':(inc?'var(--inc)':'var(--exp)');
  const linked=isPindah&&t.linkedId?S.txs.find(x=>_sameId(x.id,t.linkedId)):null;
  const srcAkunId=(isPindah&&inc&&linked)?linked.akun:t.akun;
  const dstAkunId=isTabPindah?t.akunTo:(isPindah&&linked?(inc?t.akun:linked.akun):(isPindah&&t.akunTo?t.akunTo:null));
  const goalObj=t.goalId?S.tabungan.find(g=>_sameId(g.id,t.goalId)):null;
  let transferFlowHtml='';
  if((isPindah||isTabPindah)&&dstAkunId){
    const orbClr=isTabPindah?'var(--p)':'var(--gold)';
    transferFlowHtml='<div class="tx-transfer-stage" aria-label="Animasi perpindahan dana antar akun">'
      +'<div class="tx-tr-card tx-tr-card-src">'
      +_txAccBadgeHtml(srcAkunId)
      +'<div class="tx-tr-role">Dari</div>'
      +'<div class="tx-tr-name">'+esc(an(srcAkunId))+'</div>'
      +'</div>'
      +'<div class="tx-tr-lane">'
      +'<div class="tx-tr-track">'
      +'<div class="tx-tr-line"></div>'
      +'<div class="tx-tr-orb-ghost" style="background:'+orbClr+'"></div>'
      +'<div class="tx-tr-orb" style="background:'+orbClr+'" aria-hidden="true">'
      +'<svg viewBox="0 0 16 16" width="14" height="14" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><line x1="2" y1="8" x2="13" y2="8"/><polyline points="9,4 13,8 9,12"/></svg>'
      +'</div>'
      +'</div>'
      +'<div class="tx-tr-amt" style="color:'+orbClr+'">'+rps(t.jumlah)+'</div>'
      +'</div>'
      +'<div class="tx-tr-card tx-tr-card-dst">'
      +_txAccBadgeHtml(dstAkunId)
      +'<div class="tx-tr-role">Ke</div>'
      +'<div class="tx-tr-name">'+esc(an(dstAkunId))+'</div>'
      +'</div>'
      +'</div>';
  }
  let rows='';
  rows+='<div style="display:grid;grid-template-columns:1fr 1fr;gap:8px">';
  rows+='<div style="background:var(--surf);border-radius:10px;padding:10px 12px"><div style="font-size:12px;color:var(--txt3);font-weight:700;text-transform:uppercase">Kategori</div><div style="font-size:13px;font-weight:600;margin-top:3px">'+ki(t.kat)+' '+esc(kn(t.kat))+'</div></div>';
  rows+='<div style="background:var(--surf);border-radius:10px;padding:10px 12px"><div style="font-size:12px;color:var(--txt3);font-weight:700;text-transform:uppercase">'+(dstAkunId?'Dari Akun':'Akun')+'</div><div style="font-size:13px;font-weight:600;margin-top:3px">'+esc(an(srcAkunId))+'</div></div>';
  if(isPindah&&dstAkunId)rows+='<div style="grid-column:1/-1;background:var(--surf);border-radius:10px;padding:10px 12px"><div style="font-size:12px;color:var(--txt3);font-weight:700;text-transform:uppercase">Ke Akun</div><div style="font-size:13px;font-weight:600;margin-top:3px">&#x2192; '+esc(an(dstAkunId))+'</div></div>';
  if(isTabPindah)rows+='<div style="grid-column:1/-1;background:var(--surf);border-radius:10px;padding:10px 12px"><div style="font-size:12px;color:var(--txt3);font-weight:700;text-transform:uppercase">Simpan di Akun Tujuan</div><div style="font-size:13px;font-weight:600;margin-top:3px">&#x2192; '+esc(an(t.akunTo))+'</div></div>';
  if(isTab)rows+='<div style="grid-column:1/-1;background:var(--surf);border-radius:10px;padding:10px 12px"><div style="font-size:12px;color:var(--txt3);font-weight:700;text-transform:uppercase">Lokasi Tabungan</div><div style="font-size:13px;font-weight:600;margin-top:3px">'+(isTabDalam?'🏦 Tersimpan di dalam akun '+esc(an(t.akun))+' (saldo akun tetap)':isTabPindah?'🔁 Dipindahkan ke rekening '+esc(an(t.akunTo)):'🐷 Disimpan di luar akun (saldo '+esc(an(t.akun))+' dikurangi)')+'</div></div>';
  if(goalObj)rows+='<div style="grid-column:1/-1;background:var(--surf);border-radius:10px;padding:10px 12px"><div style="font-size:12px;color:var(--txt3);font-weight:700;text-transform:uppercase">Goal Tabungan</div><div style="font-size:13px;font-weight:600;margin-top:3px">&#x1F3AF; '+esc(goalObj.nama)+'</div></div>';
  if(t.note)rows+='<div style="grid-column:1/-1;background:var(--surf);border-radius:10px;padding:10px 12px"><div style="font-size:12px;color:var(--txt3);font-weight:700;text-transform:uppercase">Catatan</div><div style="font-size:13px;margin-top:3px">'+esc(t.note)+'</div></div>';
  if(t.tags&&t.tags.length)rows+='<div style="grid-column:1/-1;background:var(--surf);border-radius:10px;padding:10px 12px"><div style="font-size:12px;color:var(--txt3);font-weight:700;text-transform:uppercase;margin-bottom:6px">🏷️ Tag</div><div style="display:flex;flex-wrap:wrap;gap:5px">'+t.tags.map(tg=>`<span style="padding:3px 10px;border-radius:20px;font-size:12px;font-weight:700;background:rgba(49,88,212,.12);color:var(--p);border:1px solid rgba(49,88,212,.2)">#${esc(tg)}</span>`).join('')+'</div></div>';
  rows+='</div>';
  const safeDetailFoto=_safeImgUrl(t.fotoUrl);
  if(safeDetailFoto)rows+='<img src="'+esc(safeDetailFoto)+'" alt="Lampiran foto transaksi" style="width:100%;border-radius:12px;margin-top:10px;cursor:pointer" onclick="openLb('+_jsArg(safeDetailFoto)+')">';
  sh.innerHTML='<div class="sheet-handle"></div>'
    +'<div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:14px">'
    +'<div class="sheet-title" style="margin-bottom:0">Detail Transaksi</div>'
    +'<div style="display:flex;gap:8px">'
    +'<button onclick="closeSheet(\'ovGen\');openEdit('+_jsArg(t.id)+')" style="padding:8px 14px;border-radius:10px;font-size:13px;font-weight:700;border:2px solid var(--bdr);background:var(--surf2);color:var(--txt);cursor:pointer;font-family:inherit">&#x270F;&#xFE0F; Edit</button>'
    +'<button class="btn-danger-soft" onclick="confirmDelTx('+_jsArg(t.id)+')" style="padding:8px 14px;border-radius:10px;font-size:13px;font-weight:700;border:none;cursor:pointer;font-family:inherit">&#x1F5D1; Hapus</button>'
    +'</div></div>'
    +'<div style="background:var(--surf2);border-radius:16px;padding:16px">'
    +'<div style="display:flex;align-items:center;gap:12px;margin-bottom:14px">'
    +(()=>{const aD=S.akun.find(x=>_sameId(x.id,isTabPindah?t.akunTo:t.akun));const bL=getBankLogo(aD?.nama||'');return bL?`<div style="width:46px;height:46px;border-radius:14px;overflow:hidden;flex-shrink:0">${bL}</div>`:`<div style="width:46px;height:46px;border-radius:14px;background:${warna}22;display:flex;align-items:center;justify-content:center;font-size:22px;flex-shrink:0">${ki(t.kat)}</div>`;})()
    +'<div><div style="font-size:15px;font-weight:700;color:var(--txt)">'+esc(t.desk||'(tanpa deskripsi)')+'</div>'
    +'<div style="font-size:12px;color:'+warna+';font-weight:600;margin-top:2px">'+jenis+'</div></div>'
    +'<div style="margin-left:auto;text-align:right">'
    +'<div style="font-size:18px;font-weight:800;color:'+warna+'">'+(inc&&!isPindah?'+':isTabDalam?'':isTabPindah?'⇄ ':isTab?'-':'-')+rp(t.jumlah)+'</div>'
    +'<div style="font-size:12px;color:var(--txt3)">'+t.tgl+'</div></div></div>'
    +transferFlowHtml
    +rows
    +'</div>';
  openSheet('ovGen');
}
function confirmDelTx(id){
  const t=S.txs.find(x=>_sameId(x.id,id));if(!t)return;
  _confirm('Hapus transaksi ini?', ()=>{
  if(t.subTipe==='tabungan'&&t.goalId){const g=S.tabungan.find(x=>_sameId(x.id,t.goalId));if(g){g.saldo=Math.max(0,(+g.saldo||0)-(+t.jumlah||0));LS.s('tabungan',S.tabungan);}}
  if((t.subTipe==='pindah'||t.subTipe==='mutasi')&&t.linkedId){
    LS.delFoto(t.id); LS.delFoto(t.linkedId);
    S.txs=S.txs.filter(x=>!_sameId(x.id,t.id)&&!_sameId(x.id,t.linkedId));
  } else{
    LS.delFoto(t.id);
    S.txs=S.txs.filter(x=>!_sameId(x.id,t.id));
  }
  LS.s('txs',S.txs);closeSheet('ovGen');renderAll();toast('Transaksi dihapus');
  },{},{ icon:'🗑️', okLabel:'Hapus Transaksi', danger:true });
}

function fmtTgl(d){
  if(!d)return'';
  const dt=new Date(d+'T00:00:00');
  const today2=new Date().toLocalISODate();
  if(d===today2)return'Hari ini';
  const y=new Date();y.setDate(y.getDate()-1);
  if(d===y.toLocalISODate())return'Kemarin';
  return dt.toLocaleDateString('id-ID',{day:'numeric',month:'short'});
}

// ══════════════════════════════════════════
// CHART v24 — PREMIUM UPGRADE ENGINE
// ══════════════════════════════════════════

// FIX #22: getChartColors membaca tema aktif dan mengembalikan palet dinamis
function getChartColors(){
  const style=getComputedStyle(document.body);
  const p=style.getPropertyValue('--p').trim()||'#6C5CE7';
  const inc=style.getPropertyValue('--inc').trim()||'#10B981';
  const exp=style.getPropertyValue('--exp').trim()||'#EF4444';
  const isDark=document.body.classList.contains('dk');
  return {
    inc:{line:inc,dark:inc,
      grad:[[0,inc+'BB'],[0.3,inc+'55'],[0.7,inc+'18'],[1,inc+'00']],
      bar:[[0,inc+'FF'],[1,inc+'BB']]},
    exp:{line:exp,dark:exp,
      grad:[[0,exp+'AA'],[0.3,exp+'44'],[0.7,exp+'14'],[1,exp+'00']],
      bar:[[0,exp+'FF'],[1,exp+'BB']]},
    tab:{line:p,dark:p,
      grad:[[0,p+'99'],[0.3,p+'40'],[0.7,p+'12'],[1,p+'00']],
      bar:[[0,p+'FF'],[1,p+'CC']]},
    gridColor:isDark?'rgba(255,255,255,0.035)':'rgba(0,0,0,0.035)',
    txtColor:isDark?'#6B7280':'#9CA3AF',
  };
}

const CHART_COLORS={
  inc:{line:'#10B981',grad:[[0,'rgba(16,185,129,.70)'],[0.3,'rgba(16,185,129,.28)'],[0.7,'rgba(16,185,129,.07)'],[1,'rgba(16,185,129,0)']],bar:[[0,'#34D399'],[1,'#059669']]},
  exp:{line:'#EF4444',grad:[[0,'rgba(239,68,68,.65)'],[0.3,'rgba(239,68,68,.24)'],[0.7,'rgba(239,68,68,.06)'],[1,'rgba(239,68,68,0)']],bar:[[0,'#F87171'],[1,'#DC2626']]},
  tab:{line:'#818CF8',grad:[[0,'rgba(111,139,232,.60)'],[0.3,'rgba(111,139,232,.22)'],[0.7,'rgba(111,139,232,.05)'],[1,'rgba(111,139,232,0)']],bar:[[0,'#A5B4FC'],[1,'#6366F1']]},
};

// Donut palette — rich 10-color
const DONUT_PALETTE=['#6366F1','#EC4899','#F59E0B','#10B981','#3B82F6','#8B5CF6','#EF4444','#06B6D4','#84CC16','#F97316'];

const yFmtDef=v=>compactNum(v);

// Helper: hitung suggestedMin dan suggestedMax dari array data agar skala Y dinamis
function yScaleDynamic(datasets){
  const allVals=datasets.flatMap(d=>(d.data||[]).filter(v=>typeof v==='number'&&isFinite(v)));
  if(!allVals.length)return{};
  const minV=Math.min(...allVals);
  const maxV=Math.max(...allVals);
  if(maxV===0&&minV===0)return{beginAtZero:true};
  // Jika semua nilai 0, biarkan default
  const nonZero=allVals.filter(v=>v>0);
  if(!nonZero.length)return{beginAtZero:true};
  const minNZ=Math.min(...nonZero);
  const maxNZ=Math.max(...nonZero);
  // Mulai sumbu dari 80% nilai terkecil yang >0, beri ruang 10% di atas maksimum
  const pad=(maxNZ-minNZ)*0.15||minNZ*0.2||1000;
  const suggested_min=Math.max(0,minNZ-pad);
  const suggested_max=maxNZ+pad;
  return{suggestedMin:suggested_min,suggestedMax:suggested_max};
}

function mkGrad(ctx,stops,h){
  const g=ctx.getContext('2d').createLinearGradient(0,0,0,h||220);
  stops.forEach(([s,c])=>g.addColorStop(s,c));
  return g;
}
function mkBarGrad(ctx,stops,h){
  const g=ctx.getContext('2d').createLinearGradient(0,0,0,h||180);
  stops.forEach(([s,c])=>g.addColorStop(s,c));
  return g;
}

// Premium chart defaults dengan shadow plugin
function chartDefaults(yFmt,extra){
  const CC=getChartColors();
  const isDark=document.body.classList.contains('dk');
  // IDE #08: Pre-compute periode sebelumnya untuk tooltip delta
  const prevData=_getPrevMonthData();
  return {
    responsive:true,
    maintainAspectRatio:false,
    animation:{duration:900,easing:'easeInOutQuart'},
    interaction:{mode:'index',intersect:false},
    plugins:{
      legend:{
        labels:{
          font:{size:11,weight:'700'},
          boxWidth:8,usePointStyle:true,pointStyle:'circle',
          padding:16,color:CC.txtColor
        }
      },
      tooltip:{
        backgroundColor:isDark?'rgba(10,8,28,0.96)':'rgba(15,23,42,0.93)',
        titleColor:'#F1F5F9',
        bodyColor:'#CBD5E1',
        titleFont:{size:12,weight:'800'},
        bodyFont:{size:12,weight:'500'},
        padding:14,cornerRadius:16,
        borderColor:isDark?'rgba(139,92,246,0.35)':'rgba(99,102,241,0.18)',borderWidth:1.5,
        displayColors:true,
        boxWidth:8,boxHeight:8,usePointStyle:true,
        callbacks:{
          label:c=>' '+c.dataset.label+': '+rp(c.raw),
          // IDE #08: afterBody — delta vs bulan lalu
          afterBody:(items)=>{
            if(!items||!items.length)return[];
            const lines=[];
            // Anomali: jika nilai > 3x rata-rata, tandai
            const vals=items[0].dataset.data||[];
            const avg=vals.reduce((a,b)=>a+(+b||0),0)/(vals.filter(v=>v>0).length||1);
            if(items[0].raw>avg*2.5&&items[0].raw>0){
              lines.push('⚠️ Pengeluaran tidak biasa!');
            }
            return lines;
          }
        }
      },
      ...(extra||{})
    },
    scales:{
      x:{
        grid:{display:false},
        border:{display:false},
        ticks:{font:{size:10,weight:'600'},color:CC.txtColor,maxRotation:0,maxTicksLimit:8,autoSkip:true,padding:4}
      },
      y:{
        grid:{color:CC.gridColor,lineWidth:1,drawBorder:false},
        border:{display:false,dash:[4,4]},
        ticks:{font:{size:10,weight:'500'},color:CC.txtColor,callback:yFmt||yFmtDef,maxTicksLimit:5,padding:6},
        beginAtZero:true
      }
    }
  };
}
// IDE #08: helper ambil data periode lalu
function _getPrevMonthData(){
  try{
    const cur=getCurrentCycleMY();
    const pv=prevM(cur.m,cur.y);
    return calcS(txMonth(pv.m,pv.y));
  }catch(e){return{};}
}

function mkLineDS(label,data,cc,ctx,h,opts){
  // IDE #01: Animated Gradient Area Chart — gradient lebih tebal, tension lebih halus
  const isDark=document.body.classList.contains('dk');
  let bg;
  if(cc.grad){
    // Buat gradient premium dengan 3 stop untuk efek area yang lebih dramatis
    const grad=ctx.getContext('2d').createLinearGradient(0,0,0,h||220);
    const baseColor=cc.line;
    if(isDark){
      // Dark mode: vivid neon glow gradient
      grad.addColorStop(0,baseColor+'CC');
      grad.addColorStop(0.25,baseColor+'66');
      grad.addColorStop(0.65,baseColor+'1A');
      grad.addColorStop(1,baseColor+'00');
    } else {
      grad.addColorStop(0,baseColor+'AA');
      grad.addColorStop(0.25,baseColor+'55');
      grad.addColorStop(0.65,baseColor+'14');
      grad.addColorStop(1,baseColor+'00');
    }
    bg=grad;
  } else {
    bg=cc.line+'22';
  }
  return {
    label,data,
    borderColor:cc.line,
    backgroundColor:bg,
    tension:0.5,fill:true,
    borderWidth:3,
    cubicInterpolationMode:'default',
    pointRadius:0,
    pointHoverRadius:8,
    pointHoverBackgroundColor:'#fff',
    pointHoverBorderColor:cc.line,
    pointHoverBorderWidth:3,
    segment:{borderWidth:ctx2=>ctx2.p0.skip||ctx2.p1.skip?0:3},
    ...( opts||{})
  };
}

function mkBarDS(label,data,cc,ctx,radius){
  return {
    label,data,
    backgroundColor:cc.bar?mkBarGrad(ctx,cc.bar):cc.line,
    borderRadius:radius||10,
    borderSkipped:false,
    borderWidth:0,
    hoverBackgroundColor:cc.bar?mkBarGrad(ctx,[[0,cc.line+'FF'],[1,cc.line+'CC']]):cc.line,
    hoverBorderWidth:0,
  };
}

// ── Helper: hitung insight tren (naik/turun/stabil) ──
function calcTrend(arr,prevOv){
  if(!arr||arr.length<2)return{dir:'stabil',pct:0};
  const last=arr[arr.length-1];const prev=(prevOv!=null)?prevOv:arr[arr.length-2]; // prevOv = pembanding MTD (R4)
  if(prev===0)return{dir:last>0?'naik':'stabil',pct:0};
  const pct=Math.round(((last-prev)/prev)*100);
  return{dir:pct>5?'naik':pct<-5?'turun':'stabil',pct};
}

// ── Helper: warna delta ──
function deltaColor(pct,inverted){
  if(pct>0)return inverted?'#DC2626':'#059669';
  if(pct<0)return inverted?'#059669':'#DC2626';
  return '#6B7280';
}
function deltaArrow(pct){return pct>0?'▲':pct<0?'▼':'–';}

// ═══════════════════════════════════════════
// CHART 1: renderChart6M — Area Line Premium
// Home tab: Tren 6 Bulan
// ═══════════════════════════════════════════
function renderChart6M(canvasId){
  if(dChart(canvasId))return;
  const CC=getChartColors();
  const months=[];const incD=[];const expD=[];const tabD6=[];
  for(let i=5;i>=0;i--){
    let m=vM-i;let y=vY;
    while(m<0){m+=12;y--;}
    months.push(cycleMonthLabel(m,y,'short'));
    const s=calcS(txMonth(m,y));incD.push(s.inc);expD.push(s.exp);tabD6.push(s.tab||0);
  }
  const ctx=document.getElementById(canvasId);if(!ctx)return;
  try{
    const h=ctx.parentElement?.offsetHeight||200;
    const opts=chartDefaults();
    // IDE #01: smoother animation easing
    opts.animation={duration:1000,easing:'easeInOutQuart'};
    opts.plugins.legend.labels.padding=14;
    // Tentukan dataset berdasarkan filter (khusus chartHome)
    let datasets=[];
    const isHome=(canvasId==='chartHome');
    const f=isHome?(home6mFilter||'gabungan'):'gabungan';
    if(f==='masuk'){
      datasets=[{...mkLineDS('Pemasukan',incD,CC.inc,ctx,h),order:1}];
    }else if(f==='keluar'){
      datasets=[{...mkLineDS('Pengeluaran',expD,CC.exp,ctx,h),order:1}];
    }else if(f==='tabungan'){
      datasets=[{...mkLineDS('Nabung',tabD6,CC.tab,ctx,h),order:1}];
    }else{
      // gabungan
      const avgExp=expD.reduce((a,b)=>a+b,0)/(expD.filter(v=>v>0).length||1);
      if(typeof Chart!=='undefined'&&Chart.registry?.plugins?.get?.('annotation')){
        opts.plugins.annotation={annotations:{avgLine:{type:'line',yMin:avgExp,yMax:avgExp,borderColor:'rgba(239,68,68,0.4)',borderWidth:1.5,borderDash:[5,5],label:{content:'Avg keluar',display:true,position:'end',font:{size:9,weight:'700'},color:'rgba(239,68,68,0.8)',backgroundColor:'transparent',padding:0}}}};
      }
      datasets=[
        {...mkLineDS('Pemasukan',incD,CC.inc,ctx,h),order:1},
        {...mkLineDS('Pengeluaran',expD,CC.exp,ctx,h),order:2},
        {...mkLineDS('Nabung',tabD6,CC.tab,ctx,h),order:3},
      ];
    }
    const allDS=datasets;
    const dyn=yScaleDynamic(allDS);
    if(dyn.suggestedMin!==undefined){opts.scales.y.suggestedMin=dyn.suggestedMin;opts.scales.y.suggestedMax=dyn.suggestedMax;delete opts.scales.y.beginAtZero;}
    // IDE #10: Render summary strip dengan animasi angka
    _renderAnimatedSummaryStrip(incD,expD,tabD6,mtdPrev(vM,vY));
    charts[canvasId]=new Chart(ctx,{data:{labels:months,datasets},type:'line',options:opts});
  }catch(e){console.error(e);}
}
// ── TRANSAKSI ──
function setTxFilter(f,el){
  txFilter=f;
  // v31: reset kat filter saat pilih filter tipe lain
  txKatFilter=null;
  txAkunFilter=null;
  if(f==='all'){
    famFilter=null;
    _activeTagFilter=null;
    txMinNominal=null;
    txMaxNominal=null;
    txTglDari=null;
    txTglSampai=null;
  }
  const chipKat=document.getElementById('chipKatFilter');
  if(chipKat){chipKat.classList.remove('on');chipKat.textContent='📂 Kategori';}
  const chipAkun=document.getElementById('chipAkunFilter');
  if(chipAkun){chipAkun.classList.remove('on');chipAkun.textContent='🏦 Akun';}
  document.querySelectorAll('#txChips .chip').forEach(c=>c.classList.remove('on'));
  if(el)el.classList.add('on');
  renderTxList();
}

function resetAllTxFilters(){
  const srch=document.getElementById('txSrch');
  if(srch)srch.value='';
  famFilter=null;_activeTagFilter=null;txMinNominal=null;txMaxNominal=null;txTglDari=null;txTglSampai=null;
  setTxFilter('all',document.querySelector('#txChips .chip'));
}
function renderTxList(){
  const q=(document.getElementById('txSrch')?.value||'').toLowerCase();
  let txs=[...S.txs].sort((a,b)=>{const td=(b.tgl||'').localeCompare(a.tgl||'');return td!==0?td:(+b.createdAt||0)-(+a.createdAt||0);});
  if(txFilter==='tabungan')txs=txs.filter(t=>t.subTipe==='tabungan');
  else if(txFilter==='pindah')txs=txs.filter(t=>t.subTipe==='pindah'||t.subTipe==='mutasi');
  else if(txFilter==='masuk')txs=txs.filter(t=>isRealIncome(t));
  else if(txFilter==='keluar')txs=txs.filter(t=>isRealExpense(t));
  if(txKatFilter)txs=txs.filter(t=>_sameId(t.kat,txKatFilter));
  if(txAkunFilter)txs=txs.filter(t=>_sameId(t.akun,txAkunFilter)||_sameId(t.akunTo,txAkunFilter));
  if(famFilter)txs=txs.filter(t=>_sameId(t.anggotaId,famFilter));
  // Tag filter
  if(_activeTagFilter)txs=txs.filter(t=>(t.tags||[]).includes(_activeTagFilter));
  if(txMinNominal!==null)txs=txs.filter(t=>+t.jumlah>=txMinNominal);
  if(txMaxNominal!==null)txs=txs.filter(t=>+t.jumlah<=txMaxNominal);
  if(txTglDari)txs=txs.filter(t=>t.tgl>=txTglDari);
  if(txTglSampai)txs=txs.filter(t=>t.tgl<=txTglSampai);
  if(q)txs=txs.filter(t=>{
    // Juga cari by nominal
    const nomStr=Math.round(+t.jumlah).toString();
    return (t.desk||'').toLowerCase().includes(q)||kn(t.kat).toLowerCase().includes(q)||an(t.akun).toLowerCase().includes(q)||(t.note||'').toLowerCase().includes(q)||(t.tags||[]).some(tg=>tg.toLowerCase().includes(q))||nomStr.includes(q.replace(/\./g,'').replace(/,/g,''));
  });

  // Update advanced filter bar
  const advBar=document.getElementById('txAdvFilterBar');
  if(advBar){
    const chips=[];
    if(txMinNominal!==null||txMaxNominal!==null){
      const label=(txMinNominal!==null&&txMaxNominal!==null)?`${rps(txMinNominal)}–${rps(txMaxNominal)}`:txMinNominal!==null?`≥ ${rps(txMinNominal)}`:`≤ ${rps(txMaxNominal)}`;
      chips.push(`<div class="tag-filter-chip on" onclick="txMinNominal=null;txMaxNominal=null;renderTxList()">💰 ${label} ✕</div>`);
    }
    if(txTglDari||txTglSampai){
      const label=(txTglDari&&txTglSampai)?`${txTglDari} s/d ${txTglSampai}`:txTglDari?`Dari ${txTglDari}`:`Sampai ${txTglSampai}`;
      chips.push(`<div class="tag-filter-chip on" onclick="txTglDari=null;txTglSampai=null;renderTxList()">📅 ${label} ✕</div>`);
    }
    advBar.innerHTML=chips.join('');
    advBar.style.display=chips.length?'flex':'none';
  }
  // Update filter button visual
  const advBtn=document.getElementById('txAdvFilterBtn');
  const hasAdv=txMinNominal!==null||txMaxNominal!==null||txTglDari||txTglSampai;
  if(advBtn){advBtn.style.background=hasAdv?'var(--p)':'var(--surf2)';advBtn.style.color=hasAdv?'#fff':'inherit';advBtn.textContent=hasAdv?'⚙️✓':'⚙️';}

  // Render tag filter bar
  const allTags=getAllTags();
  const tagBarEl=document.getElementById('txTagFilterBar');
  if(tagBarEl){
    if(allTags.length){
      tagBarEl.style.display='flex';
      // S4-06 FIX: gunakan data-tag attribute (aman) bukan inline onclick dengan nilai user
      tagBarEl.innerHTML=`<div class="tag-filter-chip${!_activeTagFilter?' on':''}" data-tag="">Semua</div>`
        +allTags.map(t=>`<div class="tag-filter-chip${_activeTagFilter===t?' on':''}" data-tag="${esc(t)}">#${esc(t)}</div>`).join('');
      tagBarEl.onclick=function(e){const chip=e.target.closest('[data-tag]');if(!chip)return;const v=chip.dataset.tag||null;setTagFilter(v||null,chip);};
    }else{tagBarEl.style.display='none';}
  }

  const famInfo=famFilter?S.anggota.find(a=>_sameId(a.id,famFilter)):null;
  let header='';
  if(famInfo)header=`<div style="background:${famInfo.warna}22;border:1px solid ${famInfo.warna}44;border-radius:12px;padding:9px 14px;margin:8px 14px;display:flex;align-items:center;gap:8px;font-size:13px;font-weight:600;color:var(--txt)">${famInfo.emoji} Transaksi ${esc(famInfo.nama)}<button onclick="famFilter=null;renderTxList()" style="margin-left:auto;background:none;border:none;color:var(--txt3);cursor:pointer;font-size:16px">✕</button></div>`;
  if(_activeTagFilter)header+=`<div style="background:rgba(49,88,212,.08);border:1px solid rgba(49,88,212,.2);border-radius:12px;padding:9px 14px;margin:0 14px 8px;display:flex;align-items:center;gap:8px;font-size:13px;font-weight:700;color:var(--p)">🏷️ #${esc(_activeTagFilter)}<button onclick="_activeTagFilter=null;renderTxList()" style="margin-left:auto;background:none;border:none;color:var(--txt3);cursor:pointer;font-size:16px">✕</button></div>`;
  if(!txs.length){
    const _hasActiveFilter=!!(q||_activeTagFilter||txFilter!=='all'||txKatFilter||txAkunFilter||famFilter||txMinNominal!==null||txMaxNominal!==null||txTglDari||txTglSampai);
    document.getElementById('txList').innerHTML=header+`<div class="empty-state-v59"><div class="es-ico">${_hasActiveFilter?'🔍':'💸'}</div><div class="es-title">${_hasActiveFilter?'Tidak ada hasil yang cocok':'Belum ada transaksi'}</div><div class="es-sub">${_hasActiveFilter?'Coba ubah kata kunci atau reset filter yang sedang aktif.':'Mulai catat pemasukan & pengeluaran. Konsistensi = keuangan sehat!'}</div>${_hasActiveFilter?'<button class="es-cta" onclick="resetAllTxFilters()">🔄 Reset Semua Filter</button>':'<button class="es-cta" onclick="openAdd()">+ Catat Transaksi Pertama</button><div class="es-tip">💡 Atau tekan tombol ＋ di bawah</div>'}</div>`;
    return;
  }
  // S4-02 FIX: Render bertahap jika TX banyak (>100) — hindari freeze UI
  const TX_PAGE=100;
  let html='';let lastD='';
  const visibleTxs=txs.slice(0,TX_PAGE);
  visibleTxs.forEach(t=>{
    const d=t.tgl||'';
    if(d!==lastD){
      const label=d===today()?'Hari ini':(()=>{const y=new Date();y.setDate(y.getDate()-1);return d===y.toLocalISODate()?'Kemarin':new Date(d+'T00:00:00').toLocaleDateString('id-ID',{weekday:'long',day:'numeric',month:'long',year:'numeric'});})();
      html+=`<div style="padding:9px 14px 4px;font-size:12px;font-weight:700;color:var(--txt3);background:var(--bg)">${label}</div>`;
      lastD=d;
    }
    html+=txRow(t,true);
  });
  // Tombol "Muat lebih banyak" jika ada sisa
  let loadMoreHtml='';
  if(txs.length>TX_PAGE){
    loadMoreHtml=`<div style="padding:12px 14px;text-align:center"><button onclick="_loadMoreTx()" style="background:var(--surf2);border:1.5px solid var(--bdr);border-radius:12px;padding:9px 20px;font-size:13px;font-weight:700;color:var(--p);cursor:pointer">Muat ${txs.length-TX_PAGE} transaksi lagi ↓</button></div>`;
    window._txRenderAll=txs;window._txRenderOffset=TX_PAGE;
  }else{window._txRenderAll=null;window._txRenderOffset=0;}
  const _ds=txs.map(t=>t.tgl).filter(Boolean).sort();
  const _fm=d=>new Date(d+'T00:00:00').toLocaleDateString('id-ID',{month:'short',year:'numeric'});
  const _a=_ds.length?_fm(_ds[0]):'',_z=_ds.length?_fm(_ds[_ds.length-1]):'';
  const rangeHtml=`<div class="tx-range">${txs.length} transaksi${_a?' · '+(_a===_z?_a:_a+' – '+_z):''}</div>`;
  document.getElementById('txList').innerHTML=rangeHtml+header+`<div class="card" style="margin-top:4px">${html}</div>`+loadMoreHtml;
}

// S4-02: Helper muat lebih banyak TX
function _loadMoreTx(){
  if(!window._txRenderAll)return;
  const txs=window._txRenderAll;
  const offset=window._txRenderOffset||0;
  const TX_PAGE=100;
  const nextBatch=txs.slice(offset,offset+TX_PAGE);
  let html='';let lastD='';
  // Cari lastD dari yang sudah dirender (tanggal TX terakhir sebelum batch ini)
  if(offset>0){lastD=txs[offset-1].tgl||'';}
  nextBatch.forEach(t=>{
    const d=t.tgl||'';
    if(d!==lastD){
      const label=d===today()?'Hari ini':(()=>{const y=new Date();y.setDate(y.getDate()-1);return d===y.toLocalISODate()?'Kemarin':new Date(d+'T00:00:00').toLocaleDateString('id-ID',{weekday:'long',day:'numeric',month:'long',year:'numeric'});})();
      html+=`<div style="padding:9px 14px 4px;font-size:12px;font-weight:700;color:var(--txt3);background:var(--bg)">${label}</div>`;
      lastD=d;
    }
    html+=txRow(t,true);
  });
  const newOffset=offset+nextBatch.length;
  window._txRenderOffset=newOffset;
  // Hapus tombol load more lama, append konten baru
  const txListEl=document.getElementById('txList');
  const oldBtn=txListEl.querySelector('[onclick="_loadMoreTx()"]')?.parentElement;
  if(oldBtn)oldBtn.remove();
  const card=txListEl.querySelector('.card');
  if(card)card.insertAdjacentHTML('beforeend',html);
  // Tambah tombol baru jika masih ada sisa
  if(newOffset<txs.length){
    txListEl.insertAdjacentHTML('beforeend',`<div style="padding:12px 14px;text-align:center"><button onclick="_loadMoreTx()" style="background:var(--surf2);border:1.5px solid var(--bdr);border-radius:12px;padding:9px 20px;font-size:13px;font-weight:700;color:var(--p);cursor:pointer">Muat ${txs.length-newOffset} transaksi lagi ↓</button></div>`);
  }
}

// ── LAPORAN ──
let lapTrend='all3',lapPeriod='bulanan',lapPeriodChart='harian',lapPeriodView='gabungan',homePeriod='harian',homePeriodView='gabungan',home6mFilter='gabungan';

function setHome6mFilter(f,el){
  home6mFilter=f;
  // Update pill active state
  document.querySelectorAll('[id^="home6mPill_"]').forEach(p=>p.classList.remove('on'));
  el.classList.add('on');
  // Update badges
  const badges=document.getElementById('home6mBadges');
  const ico=document.getElementById('home6mIco');
  const ins=document.getElementById('home6mInsight');
  const CC=getChartColors();
  const months=[];const incD=[];const expD=[];const tabD=[];
  const curCy=getCurrentCycleMY();
  for(let i=5;i>=0;i--){let m=curCy.m-i,y=curCy.y;while(m<0){m+=12;y--;}const s=calcS(txMonth(m,y));incD.push(s.inc);expD.push(s.exp);tabD.push(s.tab||0);}
  const _mp=mtdPrev(curCy.m,curCy.y)||{inc:0,exp:0,tab:0};
  if(f==='masuk'){
    const t=calcTrend(incD,_mp.inc);
    if(badges)badges.innerHTML=`<div class="chart-stat-badge csb-inc">💚 Pemasukan ${deltaArrow(t.pct)} ${Math.abs(t.pct)}%</div>`;
    if(ico)ico.textContent=t.dir==='naik'?'📈':'📉';
    if(ins)ins.textContent=t.dir==='naik'?`Pemasukan naik ${Math.abs(t.pct)}% dari bulan lalu`:t.dir==='turun'?`Pemasukan turun ${Math.abs(t.pct)}%`:'Pemasukan stabil';
  }else if(f==='keluar'){
    const t=calcTrend(expD,_mp.exp);
    if(badges)badges.innerHTML=`<div class="chart-stat-badge csb-exp">🔴 Pengeluaran ${deltaArrow(t.pct)} ${Math.abs(t.pct)}%</div>`;
    if(ico)ico.textContent=t.dir==='naik'?'😬':'😊';
    if(ins)ins.textContent=t.dir==='naik'?`Pengeluaran naik ${Math.abs(t.pct)}%`:`Pengeluaran turun ${Math.abs(t.pct)}% — hemat!`;
  }else if(f==='tabungan'){
    const t=calcTrend(tabD,_mp.tab||0);
    if(badges)badges.innerHTML=`<div class="chart-stat-badge csb-inc">Nabung ${deltaArrow(t.pct)} ${Math.abs(t.pct)}%</div>`;
    if(ico)ico.textContent='🎯';
    if(ins)ins.textContent=t.dir==='naik'?`Nabung naik ${Math.abs(t.pct)}% — semangat!`:t.dir==='turun'?`Nabung turun ${Math.abs(t.pct)}%`:'Tabungan stabil';
  }else{
    const t=calcTrend(expD,_mp.exp);const _ti=calcTrend(incD,_mp.inc);
    if(badges)badges.innerHTML=`<div class="chart-stat-badge csb-inc">Masuk ${deltaArrow(_ti.pct)} ${Math.abs(_ti.pct)}%</div><div class="chart-stat-badge csb-exp">Keluar ${deltaArrow(t.pct)} ${Math.abs(t.pct)}%</div>`;
    if(ico)ico.textContent=t.dir==='naik'?'📈':'📉';
    if(ins)ins.textContent=t.dir==='naik'?`Pengeluaran naik ${Math.abs(t.pct)}%`:`Pengeluaran turun ${Math.abs(t.pct)}%`;
  }
  renderChart6M('chartHome');
}
function renderLap(){
  const curTxs=txMonth(vM,vY);
  const cs=calcS(curTxs);
  const prev=prevM(vM,vY);
  const ps=calcS(txMonth(prev.m,prev.y));
  const _mtd=mtdPrev(vM,vY),psC=_mtd||ps;
  const _curRng=getCycleRange(vM,vY);
  const _today0=new Date(); _today0.setHours(0,0,0,0);
  const mtdDay=_mtd?Math.max(1,Math.min(_curRng.dim,Math.floor((_today0-_curRng.startDate)/86400000)+1)):_curRng.dim;
  const mn=cycleMonthLabel(vM,vY,'long');
  const diffI=cs.inc-psC.inc;const diffE=cs.exp-psC.exp;const diffT=(cs.tab||0)-(psC.tab||0);const diffN=cs.net-psC.net;
  const prevHas=txMonth(prev.m,prev.y).length>0;
  const NOPREV='Belum ada data bulan lalu';
  const dArrow=d=>d===0?'Sama dengan bulan lalu':(d>0?'▲ +':'▼ -')+rps(Math.abs(d));
  const katMap={};
  curTxs.filter(t=>isRealExpense(t)).forEach(t=>{katMap[t.kat]=(katMap[t.kat]||0)+(+t.jumlah);});
  const topKat=Object.entries(katMap).sort((a,b)=>b[1]-a[1]);

  let h=`
  <div style="background:var(--hdr-grad,linear-gradient(135deg,var(--p) 0%,var(--p2) 100%));padding:18px 16px 36px;padding-top:calc(18px + env(safe-area-inset-top,0));position:relative;overflow:hidden">
        <div style="font-size:12px;font-weight:800;opacity:.6;color:#fff;text-transform:uppercase;letter-spacing:.8px;margin-bottom:6px;position:relative;z-index:1">Laporan Keuangan</div>
    <div class="mnav" style="background:transparent;padding:0;margin:0">
      <button class="mnav-btn" onclick="chM(-1)" style="background:rgba(255,255,255,.2);border:1px solid rgba(255,255,255,.25);color:#fff">‹</button>
      <div class="mnav-tit" style="color:#fff;font-size:18px;font-weight:800">${mn}</div>
      <button class="mnav-btn" onclick="chM(1)" style="background:rgba(255,255,255,.2);border:1px solid rgba(255,255,255,.25);color:#fff">›</button>
    </div>
    <div style="display:grid;grid-template-columns:1fr 1fr;gap:8px;margin-top:14px;position:relative;z-index:1">
      <div style="background:rgba(255,255,255,.14);border:0;border-radius:14px;padding:12px;text-align:center">
        <div style="font-size:12px;color:rgba(255,255,255,.6);font-weight:700;text-transform:uppercase;letter-spacing:.5px;margin-bottom:5px">Masuk</div>
        <div style="font-size:15px;font-weight:800;color:#86EFAC">${rps(cs.inc)}</div>
        <div style="font-size:12px;color:rgba(255,255,255,.5);margin-top:3px">${prevHas?dArrow(diffI):'&nbsp;'}</div>
      </div>
      <div style="background:rgba(255,255,255,.14);border:0;border-radius:14px;padding:12px;text-align:center">
        <div style="font-size:12px;color:rgba(255,255,255,.6);font-weight:700;text-transform:uppercase;letter-spacing:.5px;margin-bottom:5px">Keluar</div>
        <div style="font-size:15px;font-weight:800;color:#FCA5A5">${rps(cs.exp)}</div>
        <div style="font-size:12px;color:rgba(255,255,255,.5);margin-top:3px">${prevHas?dArrow(diffE):'&nbsp;'}</div>
      </div>
      <div style="background:rgba(255,255,255,.14);border:0;border-radius:14px;padding:12px;text-align:center">
        <div style="font-size:12px;color:rgba(255,255,255,.6);font-weight:700;text-transform:uppercase;letter-spacing:.5px;margin-bottom:5px">Ditabung</div>
        <div style="font-size:15px;font-weight:800;color:#FCD34D">${rps(cs.tab||0)}</div>
        <div style="font-size:12px;color:rgba(255,255,255,.5);margin-top:3px">${prevHas?dArrow(diffT):'&nbsp;'}</div>
      </div>
      <div style="background:rgba(255,255,255,.14);border:0;border-radius:14px;padding:12px;text-align:center">
        <div style="font-size:12px;color:rgba(255,255,255,.6);font-weight:700;text-transform:uppercase;letter-spacing:.5px;margin-bottom:5px">Sisa</div>
        <div style="font-size:15px;font-weight:800;color:${cs.net>=0?'#86EFAC':'#FCA5A5'}">${cs.net>=0?'+':''}${rps(cs.net)}</div>
        <div style="font-size:12px;color:rgba(255,255,255,.5);margin-top:3px">${prevHas?dArrow(diffN):'&nbsp;'}</div>
      </div>
    </div>
    <div style="text-align:center;font-size:12px;color:rgba(255,255,255,.6);margin-top:8px;position:relative;z-index:1">${curTxs.length} transaksi${prevHas?' · selisih vs periode lalu'+(_mtd?' (hari ke-1 s.d. '+mtdDay+')':''):''}</div>
    <!-- Action buttons di laporan -->
    <div style="display:flex;gap:8px;margin-top:12px;position:relative;z-index:1">
      <button class="tgt44" onclick="shareReport()" style="flex:1;display:flex;align-items:center;justify-content:center;gap:6px;background:rgba(255,255,255,.16);border:1px solid rgba(255,255,255,.3);border-radius:22px;padding:9px 14px;color:#fff;font-size:12px;font-weight:800;cursor:pointer;font-family:inherit;white-space:nowrap">
        🔗 Bagikan Laporan
      </button>
    </div>
  </div>`;

  h+=`<div style="margin:-16px 14px 0;position:relative;z-index:10;background:var(--surf);border-radius:22px 22px 0 0;padding:12px 0 0;box-shadow:0 -4px 24px rgba(0,0,0,.06)">`;

  const _sec={};let _hS;
  _hS=h;h='';
  // ── LAJU PENGELUARAN (garis kumulatif periode ini vs periode lalu) ──
  (()=>{
    const d=lapCumul(vM,vY);
    const nm=cycleMonthLabel(vM,vY,'long');
    let msg,col='var(--txt3)';
    if(d.prevTot<=0){msg='Belum ada pengeluaran periode lalu sebagai pembanding';}
    else{
      const diff=d.curTo-d.prevTo;
      const pre=d.isCur?'s.d. hari ke-'+d.lastDay:'total '+nm;
      if(diff===0){msg=`${pre}: ${rps(d.curTo)} · sama dengan ${d.pLabel}`;}
      else{msg=`${pre}: ${rps(d.curTo)} vs ${rps(d.prevTo)} (${d.pLabel}) · ${diff>0?'lebih boros':'lebih hemat'} ${rps(Math.abs(diff))}`;col=diff>0?'var(--exp)':'var(--inc)';}
    }
    h+=`<div class="sec-hdr"><div class="sec-hdr-left"><div class="sec-hdr-dot exp"></div><span class="sec-title"><svg class="sec-ico" aria-hidden="true" viewBox="0 0 24 24"><use href="#sc-down"/></svg>Laju Pengeluaran</span></div></div>
    <div class="chart-card-premium">
      <div style="padding:12px 16px 0;display:flex;gap:6px;flex-wrap:wrap">
        <div class="chart-stat-badge csb-exp">${nm}${d.isCur?' s.d. H'+d.lastDay:''} ${rps(d.curTo)}</div>
        <div class="chart-stat-badge csb-neu">${d.pLabel}${d.isCur?' s.d. H'+d.lastDay:''} ${rps(d.prevTo)}</div>
      </div>
      <div id="chartCumulWrap" style="height:200px;padding:8px 8px 0"><canvas id="chartCumul"></canvas></div>
      <div class="chart-insight-strip" style="color:${col}">${msg}</div>
    </div>`;
  })();

  _sec.laju=h;h=_hS;
  _hS=h;h='';
  // ── HEATMAP KALENDER ──
  (()=>{
    const rng=_curRng;
    const dim=rng.dim;
    const firstDow=rng.startDate.getDay(); // 0=Sun
    const dayExp={};const dayInc={};const dayTx={};
    curTxs.forEach(t=>{
      const iso=t.tgl||'';
      if(!iso)return;
      const st=t.subTipe||'';
      if(t.tipe==='pengeluaran'&&st!=='tabungan'&&st!=='pindah'&&st!=='mutasi'){dayExp[iso]=(dayExp[iso]||0)+(+t.jumlah);}
      else if(t.tipe==='pemasukan'&&st!=='pindah'&&st!=='mutasi'){dayInc[iso]=(dayInc[iso]||0)+(+t.jumlah);}
      dayTx[iso]=(dayTx[iso]||0)+1;
    });
    const curCy=getCurrentCycleMY();
    const isCurrentMonth=vY===curCy.y&&vM===curCy.m;
    const todayIso=new Date().toLocalISODate();
    const hv=window._heatmapView||'pengeluaran';
    const dayVals=hv==='pengeluaran'?dayExp:dayInc;
    const maxVal=Math.max(1,...Object.values(dayVals));

    let cells='';
    const dow=['Min','Sen','Sel','Rab','Kam','Jum','Sab'];
    cells+=dow.map(d=>`<div class="hm-dow">${d}</div>`).join('');
    for(let i=0;i<firstDow;i++) cells+=`<div class="hm-cell hm-empty"></div>`;
    for(let i=0;i<dim;i++){
      const cellDt=new Date(rng.startDate.getFullYear(),rng.startDate.getMonth(),rng.startDate.getDate()+i);
      const iso=cellDt.toLocalISODate();
      const d=cellDt.getDate();
      const val=dayVals[iso]||0;
      const pct=val/maxVal;
      const isToday=iso===todayIso;
      const hasTx=dayTx[iso]>0;
      let bg='var(--bdr)';
      if(val>0){
        const op=0.15+pct*0.85;
        bg=hv==='pengeluaran'?`rgba(239,68,68,${op.toFixed(2)})`:`rgba(16,185,129,${op.toFixed(2)})`;
      }
      cells+=`<div class="hm-cell${isToday?' hm-today':''}${val===0?' hm-nodata':''}" data-val="${val}" style="background:${bg}" onclick="showHeatmapDay(${d},${cellDt.getMonth()},${cellDt.getFullYear()})" title="${d} — ${val>0?rp(val):'Tidak ada'}">
        <span class="hm-d">${d}</span>
        ${hasTx?`<span class="hm-dot"></span>`:''}
      </div>`;
    }
    const totalExp=Object.values(dayExp).reduce((a,b)=>a+b,0);
    const activeDays=Object.keys(dayExp).length;
    const avgPerDay=activeDays>0?Math.round(totalExp/activeDays):0;
    const _pj=projMonth(cs,vM,vY);
    const projExp=_pj.projExp,projInc=_pj.projInc,projNet=_pj.projNet;

    h+=`<div class="sec-hdr"><div class="sec-hdr-left"><div class="sec-hdr-dot gold"></div><span class="sec-title"><svg class="sec-ico" aria-hidden="true" viewBox="0 0 24 24"><use href="#sc-cal"/></svg>Kalender Aktivitas</span></div>
    <div style="display:flex;gap:4px">
      <div class="cvt ${hv==='pengeluaran'?'on-exp':''}" onclick="setHeatmapView('pengeluaran',this)">Keluar</div>
      <div class="cvt ${hv==='pemasukan'?'on-inc':''}" onclick="setHeatmapView('pemasukan',this)">Masuk</div>
    </div></div>
    <div style="padding:0 14px 4px">
      <div class="heatmap-card">
        <!-- Legend -->
        <div class="hm-legend">
          <span style="font-size:12px;color:var(--txt3)">Rendah</span>
          ${[.15,.35,.55,.75,.95].map(o=>`<div style="width:14px;height:14px;border-radius:4px;background:${hv==='pengeluaran'?`rgba(239,68,68,${o})`:`rgba(16,185,129,${o})`}"></div>`).join('')}
          <span style="font-size:12px;color:var(--txt3)">Tinggi</span>
        </div>
        <!-- Grid -->
        <div class="hm-grid">${cells}</div>
        <!-- Stats bar -->
        <div class="hm-stats">
          <div class="hm-stat"><div class="hm-stat-lbl">Hari aktif</div><div class="hm-stat-val">${activeDays} hari</div></div>
          <div class="hm-stat"><div class="hm-stat-lbl">Rata/hari aktif</div><div class="hm-stat-val" style="color:var(--exp)">${rps(avgPerDay)}</div></div>
          <div class="hm-stat"><div class="hm-stat-lbl">🔮 Proyeksi keluar</div><div class="hm-stat-val" style="color:${projInc>0&&projNet<0?'var(--exp)':'var(--txt)'}">${rps(projExp)}</div></div>
          <div class="hm-stat"><div class="hm-stat-lbl">🔮 Proyeksi net</div><div class="hm-stat-val" style="color:${projInc<=0?'var(--txt3)':projNet>=0?'var(--inc)':'var(--exp)'}">${projInc<=0?'–':(projNet>=0?'+':'')+rps(projNet)}</div></div>
        </div>
        ${projInc>0?`<div style="font-size:12px;color:var(--txt3);margin-top:8px;text-align:center">Proyeksi net = ${rps(projInc)} masuk − ${rps(projExp)} keluar − ${rps(_pj.projTab)} ditabung${_pj.incFromPrev?' (pemasukan: estimasi bulan lalu)':''}</div>`:''}
        ${isCurrentMonth&&projInc>0&&projNet<0?`<div style="background:rgba(239,68,68,.1);border:1px solid rgba(239,68,68,.25);border-radius:10px;padding:8px 12px;margin-top:8px;font-size:12px;font-weight:700;color:var(--exp)">⚠️ Proyeksi pengeluaran melebihi pemasukan ${rps(-projNet)}. Waktunya rem pengeluaran!</div>`:''}
        ${isCurrentMonth&&projInc>0&&projNet>0?`<div style="background:rgba(16,185,129,.1);border:1px solid rgba(16,185,129,.25);border-radius:10px;padding:8px 12px;margin-top:8px;font-size:12px;font-weight:700;color:var(--inc)">✅ Proyeksi surplus ${rps(projNet)} sampai akhir bulan. Bagus!</div>`:''}
      </div>
    </div>
    <!-- Modal detail hari -->
    <div id="heatmapDayModal" role="dialog" aria-modal="true" aria-label="Detail transaksi harian" tabindex="-1" style="display:none;position:fixed;inset:0;z-index:9999;background:rgba(0,0,0,.55);backdrop-filter:blur(6px)" onclick="if(event.target===this)closeHeatmapDayModal()">
      <div class="hm-day-sheet">
        <div style="width:36px;height:4px;background:var(--bdr2);border-radius:4px;margin:0 auto 14px"></div>
        <div id="heatmapDayContent"></div>
      </div>
    </div>`;
  })();


  _sec.heat=h;h=_hS;
  _hS=h;h='';
  // Tren 6 Bulan — upgraded
  (()=>{
    const _t6d=_getLapTrend6Data(vM,vY);
    const {inc6,exp6,tab6,lab6,net6,tInc,tExp,tTab,avgInc,avgExp,bestMonth,ratioSave}=_t6d;

    h+=`<div class="sec-hdr"><div class="sec-hdr-left"><div class="sec-hdr-dot exp"></div><span class="sec-title"><svg class="sec-ico" aria-hidden="true" viewBox="0 0 24 24"><use href="#sc-bars"/></svg>Tren 6 Bulan</span></div>
    <div class="lapTrendPills" style="display:flex;gap:4px;flex-wrap:wrap">
      <div class="pill ${lapTrend==='all3'?'on':''}" onclick="setLapTrend('all3',this)" style="padding:4px 10px;font-size:12px">3 Panel</div>
      <div class="pill ${lapTrend==='gabungan'?'on':''}" onclick="setLapTrend('gabungan',this)" style="padding:4px 10px;font-size:12px">Gabungan</div>
      <div class="pill ${lapTrend==='pengeluaran'?'on':''}" onclick="setLapTrend('pengeluaran',this)" style="padding:4px 10px;font-size:12px">Keluar</div>
      <div class="pill ${lapTrend==='pemasukan'?'on':''}" onclick="setLapTrend('pemasukan',this)" style="padding:4px 10px;font-size:12px">Masuk</div>
      <div class="pill ${lapTrend==='tabungan'?'on':''}" onclick="setLapTrend('tabungan',this)" style="padding:4px 10px;font-size:12px">Nabung</div>
    </div></div>`;

    h+=`<div id="lapTrendContent">${_renderLapTrendMarkup(_t6d)}</div>`;

    // Smart Insights section
    const insights=[];
    if(tExp.dir==='naik'&&Math.abs(tExp.pct)>10)insights.push({ico:'⚠️',title:'Pengeluaran Meningkat Signifikan',sub:`Naik ${Math.abs(tExp.pct)}% dari bulan lalu. Periksa kategori terbesar kamu.`,color:'var(--exp)'});
    if(tInc.dir==='naik'&&Math.abs(tInc.pct)>5)insights.push({ico:'🎉',title:'Pemasukan Naik!',sub:`Bertumbuh ${Math.abs(tInc.pct)}% — pertahankan dan alokasikan ke tabungan.`,color:'var(--inc)'});
    if(ratioSave>=20)insights.push({ico:'🏆',title:'Rasio Tabungan Bagus!',sub:`Kamu menabung ${ratioSave}% dari pemasukan bulan ini. Ideal di atas 20%.`,color:'var(--p)'});
    else if(inc6[5]>0&&ratioSave<10)insights.push({ico:'💡',title:'Tingkatkan Tabungan',sub:`Baru ${ratioSave}% dari pemasukan ditabung. Targetkan minimal 20%.`,color:'var(--gold)'});
    if(inc6[5]-exp6[5]<0)insights.push({ico:'🚨',title:'Defisit Bulan Ini',sub:`Pengeluaran melebihi pemasukan ${rps(Math.abs(inc6[5]-exp6[5]))}. Waktunya review budget.`,color:'var(--exp)'});
    if(insights.length){
      _sec.ins=`<div class="sec-hdr"><div class="sec-hdr-left"><div class="sec-hdr-dot gold"></div><span class="sec-title"><svg class="sec-ico" aria-hidden="true" viewBox="0 0 24 24"><use href="#sc-bulb"/></svg>Smart Insights</span></div></div>
      <div class="insight-card">
        ${insights.slice(0,3).map(ins=>`<div class="insight-row"><div class="insight-ico">${ins.ico}</div><div class="insight-body"><div class="insight-title" style="color:${ins.color}">${ins.title}</div><div class="insight-sub">${ins.sub}</div></div></div>`).join('')}
      </div>`;
    }
  })();

  _sec.t6=h;h=_hS;
  _hS=h;h='';
  if(topKat.length){
    // Donut chart kategori pengeluaran
    h+=`<div class="sh"><span class="st">Kategori Pengeluaran</span></div>
    <div class="chart-card-premium">
      <div class="chart-donut-row">
        <div class="donut-canvas-wrap">
          <canvas id="chartDonutKat" style="width:130px!important;height:130px!important"></canvas>
          <div class="donut-center-label" id="chartDonutKat_center"></div>
        </div>
        <div class="donut-legend" id="chartDonutKat_legend"></div>
      </div>
    </div>`;
    // Ranking list tetap ada
    h+=`<div class="card">`;
    const maxK=topKat[0]?.[1]||1;
    topKat.forEach(([kid,amt],i)=>{
      const pct=Math.min(100,(amt/maxK)*100);
      h+=`<div class="rank-item"><div class="rk-n ${['g1','g2','g3','',''][i]||''}">${i+1}</div>
        <div style="font-size:17px;flex-shrink:0">${ki(kid)}</div>
        <div class="rk-inf"><div class="rk-name">${esc(kn(kid))}</div><div class="rk-bg"><div class="rk-fill" style="width:${pct}%;background:${kc(i)}"></div></div></div>
        <div class="rk-amt">${rps(amt)}</div></div>`;
    });
    h+=`</div>`;
  }

  _sec.donut=h;h=_hS;
  _hS=h;h='';
  // ── PREDIKSI AKHIR BULAN ──
  if(S.config?.showPrediksi!==false)(()=>{
    const now0=new Date();
    const _pj=projMonth(cs,vM,vY);
    const {isCurrentMonth,dim,daysPassed,daysLeft,totalExp,totalInc,totalTab,avgExpPerDay,projExp,projInc,projTab,projNet,incFromPrev}=_pj;
    const daysRem=isCurrentMonth?daysLeft+1:0; // R9: hari ini ikut dihitung (belum selesai)
    const pctDone=Math.round((daysPassed/dim)*100);
    // By-week projection
    const rng=_curRng;
    const wks=[[1,7],[8,14],[15,21],[22,28],[29,dim]];
    const wkActual=wks.map(([s,e])=>{
      const wt=curTxs.filter(t=>{
        const dOff=Math.floor((new Date(t.tgl+'T00:00:00')-rng.startDate)/86400000)+1;
        return dOff>=s&&dOff<=e;
      });
      return calcS(wt);
    });
    // Spending pace: ahead/on-track/below
    const expBudgetDaily=projInc>0?projInc/dim:0;
    const pace=expBudgetDaily>0?avgExpPerDay/expBudgetDaily:1;
    const paceKnown=expBudgetDaily>0; // R5: tanpa pemasukan tidak ada pembanding
    const paceLabel=!paceKnown?'Belum ada pembanding':pace>1.15?'Boros 🚨':pace>1.0?'Di atas rata ⚠️':pace<0.85?'Hemat ✅':'Sesuai rencana 👍';
    const paceColor=!paceKnown?'var(--txt3)':pace>1.15?'var(--exp)':pace>1.0?'var(--gold)':'var(--inc)';
    // Predicted saving rate
    const predSaveRate=projInc>0?Math.max(0,Math.round((projTab/projInc)*100)):0; // R9: rate = simpanan / pemasukan

    h+=`<div class="sec-hdr"><div class="sec-hdr-left"><div class="sec-hdr-dot gold"></div><span class="sec-title"><svg class="sec-ico" aria-hidden="true" viewBox="0 0 24 24"><use href="#sc-spark"/></svg>Prediksi Akhir Periode</span></div>
    <div style="display:flex;align-items:center;gap:6px">
      ${isCurrentMonth?`<div style="font-size:12px;font-weight:800;color:var(--txt3);background:var(--surf2);padding:3px 8px;border-radius:20px">${daysLeft} hari lagi</div>`:''}
      <button onclick="togglePrediksi();renderLap()" style="font-size:12px;font-weight:700;padding:3px 9px;border-radius:20px;border:1.5px solid var(--bdr);background:var(--surf2);color:var(--txt3);cursor:pointer;-webkit-tap-highlight-color:transparent">Sembunyikan</button>
    </div></div>
    <div style="padding:0 14px 14px">
      <div class="pred-card">
        <!-- Progress hari -->
        <div style="margin-bottom:14px">
          <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:6px">
            <span style="font-size:12px;font-weight:700;color:var(--txt2)">Progres Periode</span>
            <span style="font-size:12px;font-weight:800;color:var(--p)">${daysPassed}/${dim} hari (${pctDone}%)</span>
          </div>
          <div class="pred-bar-wrap">
            <div class="pred-bar-fill" style="width:${pctDone}%;background:linear-gradient(90deg,var(--p),#6F8BE8)"></div>
            ${isCurrentMonth?`<div class="pred-bar-proj" style="left:${pctDone}%"></div>`:''}
          </div>
          <div style="display:flex;justify-content:space-between;margin-top:4px">
            <span style="font-size:12px;color:var(--txt3)">${rng.startDate.toLocaleDateString('id-ID',{day:'numeric',month:'short'})}</span>
            <span style="font-size:12px;color:var(--txt3)">${rng.endDate.toLocaleDateString('id-ID',{day:'numeric',month:'short'})}</span>
          </div>
        </div>

        <!-- Pace indicator -->
        ${isCurrentMonth?`<div style="background:var(--surf2);border-radius:12px;padding:10px 12px;margin-bottom:14px;display:flex;align-items:center;justify-content:space-between">
          <div><div style="font-size:12px;color:var(--txt3);font-weight:700;margin-bottom:2px">Kecepatan Belanja</div>
          <div style="font-size:13px;font-weight:800;color:${paceColor}">${paceLabel}</div></div>
          <div style="text-align:right"><div style="font-size:12px;color:var(--txt3);margin-bottom:2px">Rata-rata/hari</div>
          <div style="font-size:13px;font-weight:800;color:var(--exp)">${rps(Math.round(avgExpPerDay))}</div></div>
        </div>`:''}

        <!-- 4 prediksi angka -->
        <div class="pred-grid">
          <div class="pred-item" style="border-left:3px solid var(--inc)">
            <div class="pred-lbl">Prediksi Pemasukan</div>
            <div class="pred-val" style="color:var(--inc)">${rps(projInc)}</div>
            <div class="pred-sub">Aktual: ${rps(totalInc)}${incFromPrev?' · estimasi dari periode lalu':''}</div>
          </div>
          <div class="pred-item" style="border-left:3px solid var(--exp)">
            <div class="pred-lbl">Prediksi Pengeluaran</div>
            <div class="pred-val" style="color:var(--exp)">${rps(projExp)}</div>
            <div class="pred-sub">Aktual: ${rps(totalExp)}${isCurrentMonth?' · perkiraan linier':''}</div>
          </div>
          <div class="pred-item" style="border-left:3px solid ${projNet>=0?'var(--inc)':'var(--exp)'}">
            <div class="pred-lbl">Prediksi Saldo Bersih</div>
            <div class="pred-val" style="color:${projNet>=0?'var(--inc)':'var(--exp)'}">${projNet>=0?'+':''}${rps(projNet)}</div>
            <div class="pred-sub">${projNet>=0?'Surplus 🎉':'Defisit 🚨'}</div>
          </div>
          <div class="pred-item" style="border-left:3px solid var(--p)">
            <div class="pred-lbl">Simpanan Periode Ini</div>
            <div class="pred-val" style="color:var(--p)">${rps(projTab)}</div>
            <div class="pred-sub">Aktual · ~${predSaveRate}% pemasukan</div>
          </div>
        </div>

        <div style="font-size:12px;color:var(--txt3);margin-top:8px;text-align:center">Saldo bersih = pemasukan − pengeluaran − simpanan</div>

        <!-- Mingguan breakdown -->
        <div style="margin-top:14px">
          <div style="font-size:12px;font-weight:800;color:var(--txt2);margin-bottom:8px">Breakdown per Minggu</div>
          ${wkActual.map((w,i)=>{
            const pfxW=getStartDay()===1?'':'Hari ';
            const wLabel=[`Mg 1 (${pfxW}1–7)`,`Mg 2 (${pfxW}8–14)`,`Mg 3 (${pfxW}15–21)`,`Mg 4 (${pfxW}22–28)`,`Mg 5 (${pfxW}29–${dim})`][i];
            const wNet=netOf(w);
            const wPct=projExp>0?Math.round((w.exp/projExp)*100):0;
            const _wStart=wks[i][0];
            if(w.inc===0&&w.exp===0&&(w.tab||0)===0)return `<div class="pred-week pred-week-empty"><span class="pred-week-lbl">${wLabel}</span><span style="font-size:12px;color:var(--txt3)">${isCurrentMonth&&_wStart>daysPassed?'Belum dimulai':'Belum ada data'}</span></div>`;
            return `<div class="pred-week">
              <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:5px">
                <span class="pred-week-lbl">${wLabel}</span>
                <span style="font-size:12px;font-weight:800;color:${wNet>=0?'var(--inc)':'var(--exp)'}">${wNet>=0?'+':''}${rps(wNet)}</span>
              </div>
              <div style="display:flex;gap:4px;align-items:center">
                <div style="flex:1;height:6px;background:var(--bdr);border-radius:6px;overflow:hidden">
                  <div style="height:100%;width:${Math.min(100,wPct)}%;background:var(--exp);border-radius:6px"></div>
                </div>
                <span style="font-size:12px;color:var(--txt3);min-width:32px;text-align:right">${rps(w.exp)}</span>
              </div>
              <div style="font-size:12px;color:var(--txt3);margin-top:5px">Masuk ${rps(w.inc)} · Keluar ${rps(w.exp)} · Ditabung ${rps(w.tab||0)}</div>
            </div>`;
          }).join('')}
        </div>

        <!-- Sisa anggaran harian -->
        ${isCurrentMonth&&daysRem>0?(()=>{const _sisa=Math.max(0,projInc-totalExp-totalTab);const _pos=_sisa>0;const _c=_pos?'var(--inc)':'var(--exp)';return `<div style="margin-top:14px;background:${_pos?'rgba(16,185,129,.08)':'rgba(239,68,68,.08)'};border:1px solid ${_pos?'rgba(16,185,129,.2)':'rgba(239,68,68,.2)'};border-radius:14px;padding:12px 14px">
          <div style="font-size:12px;font-weight:800;color:var(--txt2);margin-bottom:4px">💰 Anggaran Harian Sisa</div>
          <div style="font-size:22px;font-weight:800;color:${_c}">${rps(Math.round(_sisa/daysRem))}<span style="font-size:12px;font-weight:700;color:var(--txt3)">/hari</span></div>
          <div style="font-size:12px;color:var(--txt3);margin-top:4px">Sisa ${rps(_sisa)} untuk ${daysRem} hari (termasuk hari ini)</div>
        </div>`;})():''}
      </div>
    </div>`;
  })();

  _sec.pred=h;h=_hS;
  _hS=h;h='';
  // ── BUDGET HARIAN ──
  if(S.config?.showBudgetHarian!==false)(()=>{
    const now=new Date();
    const curCy=getCurrentCycleMY();
    const isCurrentMonth=vY===curCy.y&&vM===curCy.m;
    const rng=_curRng;
    const dim=rng.dim;
    const today0=new Date(); today0.setHours(0,0,0,0);
    const daysPassed=isCurrentMonth?Math.max(1,Math.min(dim,Math.floor((today0-rng.startDate)/86400000)+1)):dim;
    const daysLeft=isCurrentMonth?Math.max(0,dim-daysPassed):0;
    const totalInc=cs.inc;
    const totalExp=cs.exp;

    // R5: bulan yang sudah lewat -> ringkasan bulan itu (bukan "hari ini")
    if(!isCurrentMonth){
      const dayE={};curTxs.filter(t=>isRealExpense(t)).forEach(t=>{if(t.tgl)dayE[t.tgl]=(dayE[t.tgl]||0)+(+t.jumlah||0);});
      const topD=Object.entries(dayE).sort((a,b)=>b[1]-a[1])[0];
      const topLbl=topD?new Date(topD[0]+'T00:00:00').toLocaleDateString('id-ID',{day:'numeric',month:'short'}):'-';
      h+=`<div class="sec-hdr"><div class="sec-hdr-left"><div class="sec-hdr-dot gold"></div><span class="sec-title"><svg class="sec-ico" aria-hidden="true" viewBox="0 0 24 24"><use href="#sc-coin"/></svg>Ringkasan Harian</span></div></div>
      <div style="padding:0 14px 14px"><div class="bh-card">
        <div style="display:grid;grid-template-columns:1fr 1fr 1fr;gap:6px">
          <div class="bh-stat"><div class="bh-stat-lbl">Rata-rata/hari</div><div class="bh-stat-val" style="color:var(--exp)">${rps(Math.round(totalExp/dim))}</div></div>
          <div class="bh-stat"><div class="bh-stat-lbl">Hari terboros</div><div class="bh-stat-val">${topLbl}</div><div style="font-size:12px;color:var(--exp);font-weight:700">${topD?rps(topD[1]):''}</div></div>
          <div class="bh-stat"><div class="bh-stat-lbl">Total keluar</div><div class="bh-stat-val" style="color:var(--exp)">${rps(totalExp)}</div></div>
        </div></div></div>`;
      return;
    }

    // Hitung budget harian dari pemasukan atau custom
    const cfgHarian=S.config?.budgetHarian||0;
    const budgetPerHari=cfgHarian>0?cfgHarian:(totalInc>0?Math.round(totalInc/dim):0);
    const spentToday=(()=>{
      const todayStr=now.toLocalISODate();
      const todayTxs=curTxs.filter(t=>t.tgl===todayStr&&isRealExpense(t));
      return todayTxs.reduce((s,t)=>s+(+t.jumlah),0);
    })();
    const avgExpPerDay=daysPassed>0?Math.round(totalExp/daysPassed):0;
    const budgetUsedPct=budgetPerHari>0?Math.min(100,Math.round((spentToday/budgetPerHari)*100)):0;
    const paceColor=budgetPerHari<=0?'var(--txt)':budgetUsedPct>=100?'var(--exp)':budgetUsedPct>=75?'var(--gold)':'var(--inc)';
    const sisaHari=Math.max(0,budgetPerHari-spentToday);
    const noBudget=budgetPerHari<=0; // R5: tanpa budget tidak ada status
    const statusLabel=noBudget?'':budgetUsedPct>=100?'⚠️ Budget Habis!':budgetUsedPct>=75?'🟡 Hampir Habis':budgetUsedPct>=50?'🟢 Setengah Jalan':'✅ Aman';

    h+=`<div class="sec-hdr"><div class="sec-hdr-left"><div class="sec-hdr-dot gold"></div><span class="sec-title"><svg class="sec-ico" aria-hidden="true" viewBox="0 0 24 24"><use href="#sc-coin"/></svg>Budget Harian</span></div>
    <div style="display:flex;align-items:center;gap:6px">
      <button class="tgt44" onclick="openBudgetHarianSetting()" style="font-size:12px;font-weight:700;padding:4px 10px;border-radius:20px;border:1.5px solid var(--bdr);background:var(--surf2);color:var(--txt2);cursor:pointer">⚙️ Atur</button>
      <button onclick="toggleBudgetHarian();renderLap()" style="font-size:12px;font-weight:700;padding:3px 9px;border-radius:20px;border:1.5px solid var(--bdr);background:var(--surf2);color:var(--txt3);cursor:pointer;-webkit-tap-highlight-color:transparent">Sembunyikan</button>
    </div></div>
    <div style="padding:0 14px 14px">
      <div class="bh-card">
        <div style="display:flex;justify-content:space-between;align-items:flex-start;margin-bottom:12px">
          <div>
            <div style="font-size:12px;color:var(--txt3);font-weight:700;margin-bottom:3px">Budget Per Hari ${cfgHarian>0?'(custom)':noBudget?'':'(auto dari pemasukan)'}</div>
            <div style="font-size:22px;font-weight:800;color:var(--p)">${noBudget?'–':rps(budgetPerHari)}</div>
          </div>
          <div style="text-align:right">
            <div style="font-size:12px;color:var(--txt3);margin-bottom:3px">Hari ini</div>
            <div style="font-size:16px;font-weight:800;color:${paceColor}">${rps(spentToday)}</div>
            <div style="font-size:12px;font-weight:700;color:${paceColor}">${statusLabel}</div>
          </div>
        </div>
        <!-- Progress bar hari ini -->
        ${noBudget?`<div style="padding:12px;border-radius:12px;background:var(--surf2);border:1px dashed var(--bdr2);margin-bottom:10px;text-align:center"><div style="font-size:13px;font-weight:700;color:var(--txt2);margin-bottom:8px">Belum ada budget harian. Akan otomatis dihitung dari pemasukan, atau atur sendiri.</div><button class="tgt44" onclick="openBudgetHarianSetting()" style="font-size:13px;font-weight:800;padding:8px 16px;border-radius:20px;border:0;background:var(--p);color:#fff;cursor:pointer">⚙️ Atur budget harian</button></div>`:`<div style="margin-bottom:10px">
          <div style="display:flex;justify-content:space-between;font-size:12px;color:var(--txt3);font-weight:700;margin-bottom:4px">
            <span>Terpakai ${budgetUsedPct}%</span>
            <span>Sisa ${rps(sisaHari)}</span>
          </div>
          <div style="height:10px;background:var(--bdr);border-radius:10px;overflow:hidden">
            <div style="height:100%;width:${budgetUsedPct}%;background:${paceColor};border-radius:10px;transition:width 1s"></div>
          </div>
        </div>`}
        <!-- 3 stat -->
        <div style="display:grid;grid-template-columns:1fr 1fr 1fr;gap:6px">
          <div class="bh-stat"><div class="bh-stat-lbl">Rata-rata/hari</div><div class="bh-stat-val" style="color:var(--exp)">${rps(avgExpPerDay)}</div></div>
          <div class="bh-stat"><div class="bh-stat-lbl">${isCurrentMonth?'Sisa hari':'Total hari'}</div><div class="bh-stat-val">${isCurrentMonth?daysLeft:dim} hari</div></div>
          <div class="bh-stat"><div class="bh-stat-lbl">Sisa anggaran</div><div class="bh-stat-val" style="color:${totalInc<=0?'var(--txt3)':Math.max(0,totalInc-totalExp)>0?'var(--inc)':'var(--exp)'}">${totalInc<=0?'–':rps(Math.max(0,totalInc-totalExp))}</div></div>
        </div>
        ${budgetUsedPct>=75?`<div style="margin-top:10px;padding:9px 12px;border-radius:10px;background:${budgetUsedPct>=100?'rgba(239,68,68,.1)':'rgba(245,158,11,.1)'};border:1px solid ${budgetUsedPct>=100?'rgba(239,68,68,.25)':'rgba(245,158,11,.25)'};font-size:12px;font-weight:700;color:${budgetUsedPct>=100?'var(--exp)':'var(--gold2)'}">
          ${budgetUsedPct>=100?`🚨 Kamu sudah melebihi budget harian ${rps(spentToday-budgetPerHari)}. Tahan pengeluaran sampai besok!`:`⚠️ Budget harian tersisa ${rps(sisaHari)} (${100-budgetUsedPct}%). Hati-hati belanja!`}
        </div>`:''}
      </div>
    </div>`;
  })();

  _sec.bh=h;h=_hS;
  _hS=h;h='';
  // ── IDE #04: Waterfall Cashflow Chart ──
  const _wfCur=getCurrentCycleMY();
  const _wfIsCur=(vM===_wfCur.m&&vY===_wfCur.y);
  const _wfLbl=cycleMonthLabel(vM,vY,'long');
  h+=`<div class="sec-hdr"><div class="sec-hdr-left"><div class="sec-hdr-dot p"></div><span class="sec-title"><svg class="sec-ico" aria-hidden="true" viewBox="0 0 24 24"><use href="#sc-drop"/></svg>Cashflow Bridge ${_wfIsCur?'Periode Ini':_wfLbl}</span></div></div>
  <div class="chart-waterfall-wrap">
    <div class="chart-wf-title">💹 Saldo awal → saldo akhir ${_wfLbl}</div>
    <div id="chartWaterfallWrap"><canvas id="chartWaterfall"></canvas></div>
    <div id="chartWaterfallSummary"></div>
  </div>`;

  _sec.wf=h;h=_hS;
  const _lo=_lapOpenState();
  const _grp=(id,title,sub,body)=>{const o=!!_lo[id];return `<div id="lapg-${id}"><button type="button" class="lap-grp-hd" aria-expanded="${o}" aria-controls="lapgb-${id}" onclick="toggleLapGroup('${id}')"><span>${title}<small>${sub}</small></span><span class="lap-grp-chev" aria-hidden="true">▾</span></button><div class="lap-grp-bd" id="lapgb-${id}"${o?'':' hidden'}>${body}</div></div>`;};
  h+=(_sec.laju||'')+'</div>';
  h+=(_sec.pred||'')+(_sec.bh||'');
  h+=_sec.ins||'';
  h+=_grp('peng','Pengeluaran','Kategori dan kalender harian',(_sec.donut||'')+(_sec.heat||''));
  h+=_grp('tren','Tren &amp; Saldo','6 bulan terakhir dan saldo awal → akhir',(_sec.t6||'')+(_sec.wf||''));

  h+=`<div class="sh"><span class="st">Export Laporan</span></div>
  <div class="export-row"><button class="export-btn exp-xls" onclick="exportExcel('bulan')">&#x1F4E5; Excel Bulan Ini</button></div>
  <div class="export-row">
    <button class="export-btn exp-xls" onclick="exportExcel('semua')">&#x1F4E5; Excel Semua Data</button>
    <button class="export-btn exp-json" onclick="exportJSON()">&#x1F4E6; Backup JSON</button>
  </div>
  <div class="export-row" style="padding-bottom:6px">
    <button class="export-btn exp-pdf" onclick="exportPDFLaporan()">&#x1F4CB; Export PDF Laporan</button>
  </div>`;

  document.getElementById('lapBody').innerHTML=h;
  // v42 FIX Bug#5: destroy semua lap charts sebelum buat ulang untuk cegah memory leak
  // S5-01 FIX: tambah chartT6Inc/Exp/All + IDE charts yang juga direbuild tiap renderLap()
  ['chartTrend','chartTrend0','chartTrend1','chartTrend2','chartDonutKat','chartMingguan',
   'chartT6Inc','chartT6Exp','chartT6All','chartCumul',
   'chartWaterfall'].forEach(id=>{
    if(charts[id]){try{charts[id].destroy();}catch(e){}delete charts[id];}
  });
  setTimeout(()=>{
    // FIX v45 Bug#2: guard Chart.js offline
    if(typeof Chart==='undefined'){
      document.querySelectorAll('#lapBody canvas').forEach(cv=>{
        if(cv.parentElement)cv.parentElement.innerHTML='<div style="text-align:center;padding:20px 14px;color:var(--txt3);font-size:12px;background:var(--surf2);border-radius:12px;margin:8px 14px">📵 Grafik tidak tersedia (mode offline)<br><span style="font-size:12px">Data tetap tampil di tabel atas</span></div>';
      });
      return;
    }
    renderChartCumul();
    _lapRenderGroups(katMap,topKat);
    setTimeout(_upgradeHeatmap,200);
  },50);
}
// ── Laporan: grup lipat + Laju Pengeluaran ──
function _lapOpenState(){let o={};try{o=JSON.parse(localStorage.getItem('ukp_lapOpen')||'{}')||{};}catch(e){}return{peng:o.peng!==undefined?!!o.peng:true,tren:o.tren!==undefined?!!o.tren:false};}
function _lapRenderGroups(katMap,topKat){
  const o=_lapOpenState();
  if(typeof Chart==='undefined')return;
  if(o.peng&&topKat&&topKat.length)renderChartDonutKat('chartDonutKat',katMap);
  if(o.tren)_lapRenderTren();
}
function _lapRenderTren(){
  ['chartTrend','chartTrend0','chartTrend1','chartTrend2','chartT6Inc','chartT6Exp','chartT6All','chartWaterfall'].forEach(id=>{if(charts[id]){try{charts[id].destroy();}catch(e){}delete charts[id];}});
  try{if(lapTrend==='all3')renderChartT6Panels();else renderChartTrend();}catch(e){console.error(e);}
  try{renderChartWaterfall('chartWaterfall');}catch(e){console.error(e);}
}
function toggleLapGroup(id){
  const o=_lapOpenState();o[id]=!o[id];
  try{localStorage.setItem('ukp_lapOpen',JSON.stringify(o));}catch(e){}
  const bd=document.getElementById('lapgb-'+id),hd=document.querySelector('#lapg-'+id+' .lap-grp-hd');
  if(bd){if(o[id])bd.removeAttribute('hidden');else bd.setAttribute('hidden','');}
  if(hd)hd.setAttribute('aria-expanded',o[id]?'true':'false');
  if(o[id]&&typeof Chart!=='undefined'){
    setTimeout(()=>{
      if(id==='tren')_lapRenderTren();
      else if(id==='peng'){const km={};txMonth(vM,vY).filter(isRealExpense).forEach(t=>{km[t.kat]=(km[t.kat]||0)+(+t.jumlah);});if(Object.keys(km).length)renderChartDonutKat('chartDonutKat',km);}
    },30);
  }
}
function lapCumul(m,y){
  const cur=getCurrentCycleMY(),isCur=m===cur.m&&y===cur.y;
  const pv=prevM(m,y);
  const rngC=getCycleRange(m,y),rngP=getCycleRange(pv.m,pv.y);
  const dimC=rngC.dim,dimP=rngP.dim;
  const dimMax=Math.max(dimC,dimP);
  const today0=new Date(); today0.setHours(0,0,0,0);
  const lastDay=isCur?Math.max(1,Math.min(dimC,Math.floor((today0-rngC.startDate)/86400000)+1)):dimC;
  const daily=(mm,yy,rng)=>{const a={};txMonth(mm,yy).filter(isRealExpense).forEach(t=>{const d=Math.floor((new Date(t.tgl+'T00:00:00')-rng.startDate)/86400000)+1;if(d>=1&&d<=rng.dim)a[d]=(a[d]||0)+(+t.jumlah);});return a;};
  const dc=daily(m,y,rngC),dp=daily(pv.m,pv.y,rngP);
  const c=[],p=[];let sc=0,sp=0,prevAtLast=0;
  for(let d=1;d<=dimMax;d++){
    if(d<=dimC&&d<=lastDay){sc+=dc[d]||0;c.push(sc);}else c.push(null);
    if(d<=dimP){sp+=dp[d]||0;p.push(sp);if(d<=lastDay)prevAtLast=sp;}else p.push(null);
  }
  const prevTot=sp;
  return{isCur,lastDay,dimMax,c,p,curTo:sc,prevTot,prevTo:isCur?prevAtLast:prevTot,rngC,
    pLabel:cycleMonthLabel(pv.m,pv.y,'short'),
    cLabel:cycleMonthLabel(m,y,'short')};
}
function renderChartCumul(){
  if(dChart('chartCumul'))return;
  const ctx=document.getElementById('chartCumul');if(!ctx)return;
  const d=lapCumul(vM,vY);
  const opts=chartDefaults();const CC=getChartColors();
  const sd=getStartDay();
  const labels=[];
  for(let i=1;i<=d.dimMax;i++){
    if(sd===1){labels.push((i===1||i%5===0||i===d.dimMax)?String(i):'');}
    else{
      if(i===1||i%5===0||i===d.dimMax){
        const dt=new Date(d.rngC.startDate.getFullYear(),d.rngC.startDate.getMonth(),d.rngC.startDate.getDate()+i-1);
        labels.push(dt.getDate()+'/'+(dt.getMonth()+1));
      }else labels.push('');
    }
  }
  opts.scales=opts.scales||{};opts.scales.x={...(opts.scales.x||{}),ticks:{...((opts.scales.x||{}).ticks||{}),autoSkip:false,maxRotation:0,minRotation:0}};
  opts.plugins=opts.plugins||{};opts.plugins.legend={display:true,position:'bottom',labels:{boxWidth:10,font:{size:11}}};
  opts.plugins.tooltip={...(opts.plugins.tooltip||{}),filter:it=>it.raw!==null&&it.raw!==undefined,callbacks:{title:it=>{const idx=it[0].dataIndex;const dt=new Date(d.rngC.startDate.getFullYear(),d.rngC.startDate.getMonth(),d.rngC.startDate.getDate()+idx);return sd===1?('Tgl '+(idx+1)):('Hari '+(idx+1)+' ('+dt.toLocaleDateString('id-ID',{day:'numeric',month:'short'})+')');},label:it=>it.dataset.label+': '+rps(it.raw),afterBody:()=>[]}};
  charts['chartCumul']=new Chart(ctx,{type:'line',data:{labels,datasets:[
    {label:d.pLabel,data:d.p,borderColor:'rgba(148,163,184,.9)',backgroundColor:'transparent',borderWidth:2,borderDash:[5,4],pointRadius:0,tension:.2,spanGaps:false},
    {label:d.cLabel,data:d.c,borderColor:(CC.exp&&CC.exp.line)||'#EF4444',backgroundColor:'rgba(239,68,68,.10)',fill:true,borderWidth:2.5,pointRadius:0,tension:.2,spanGaps:false}
  ]},options:opts});
}
function chM(d){vM+=d;if(vM<0){vM=11;vY--;}if(vM>11){vM=0;vY++;}renderLap();
  if(charts['chartHome']){try{charts['chartHome'].destroy();}catch(e){}delete charts['chartHome'];}
}
function _getLapTrend6Data(vm,vy){
  const inc6=[],exp6=[],tab6=[],lab6=[];
  for(let i=5;i>=0;i--){let m=vm-i,y=vy;while(m<0){m+=12;y--;}lab6.push(cycleMonthLabel(m,y,'short'));const s=calcS(txMonth(m,y));inc6.push(s.inc);exp6.push(s.exp);tab6.push(s.tab||0);}
  const net6=inc6.map((v,i)=>v-exp6[i]-tab6[i]);
  const _m6=mtdPrev(vm,vy);const tInc=calcTrend(inc6,_m6?_m6.inc:null),tExp=calcTrend(exp6,_m6?_m6.exp:null),tTab=calcTrend(tab6,_m6?(_m6.tab||0):null);
  const avgInc=Math.round(inc6.reduce((a,b)=>a+b,0)/(inc6.filter(v=>v>0).length||1));
  const avgExp=Math.round(exp6.reduce((a,b)=>a+b,0)/(exp6.filter(v=>v>0).length||1));
  const bestNetIdx=net6.indexOf(Math.max(...net6));
  const bestMonth=lab6[bestNetIdx]||'-';
  const ratioSave=inc6[5]>0?Math.round((tab6[5]/inc6[5])*100):0;
  return{inc6,exp6,tab6,lab6,net6,tInc,tExp,tTab,avgInc,avgExp,bestMonth,ratioSave};
}
function _renderLapTrendMarkup(d){
  const {inc6,exp6,net6,tInc,tExp,tTab,avgInc,avgExp,bestMonth,ratioSave}=d;
  if(lapTrend==='all3'){
    return `<div style="padding:0 14px 4px">
      <div class="t6panel" style="border-left:3px solid var(--inc)">
        <div style="display:flex;justify-content:space-between;align-items:flex-start;margin-bottom:8px">
          <div><div style="font-size:12px;font-weight:800;color:var(--inc)">💚 PEMASUKAN</div><div style="font-size:12px;color:var(--txt3);margin-top:2px">Rata-rata ${rps(avgInc)}/bln</div></div>
          <div style="text-align:right"><div style="font-size:15px;font-weight:800;color:var(--inc)">${rps(inc6[5])}</div><div style="font-size:12px;font-weight:700;color:${tInc.dir==='naik'?'var(--inc)':'var(--exp)'}">${tInc.dir==='naik'?'▲':'▼'} ${Math.abs(tInc.pct)}% vs bln lalu</div></div>
        </div>
        <div style="height:78px;position:relative"><canvas id="chartT6Inc"></canvas></div>
      </div>
      <div class="t6panel" style="border-left:3px solid var(--exp)">
        <div style="display:flex;justify-content:space-between;align-items:flex-start;margin-bottom:8px">
          <div><div style="font-size:12px;font-weight:800;color:var(--exp)">🔴 PENGELUARAN</div><div style="font-size:12px;color:var(--txt3);margin-top:2px">Rata-rata ${rps(avgExp)}/bln</div></div>
          <div style="text-align:right"><div style="font-size:15px;font-weight:800;color:var(--exp)">${rps(exp6[5])}</div><div style="font-size:12px;font-weight:700;color:${tExp.dir==='naik'?'var(--exp)':'var(--inc)'}">${tExp.dir==='naik'?'▲ naik':'▼ turun'} ${Math.abs(tExp.pct)}%</div></div>
        </div>
        <div style="height:78px;position:relative"><canvas id="chartT6Exp"></canvas></div>
      </div>
      <div class="t6panel" style="border-left:3px solid var(--p)">
        <div style="display:flex;justify-content:space-between;align-items:flex-start;margin-bottom:8px">
          <div><div style="font-size:12px;font-weight:800;color:var(--p)">📊 GABUNGAN + NET</div><div style="font-size:12px;color:var(--txt3);margin-top:2px">Terbaik: ${bestMonth} · Nabung ${ratioSave}%</div></div>
          <div style="text-align:right"><div style="font-size:15px;font-weight:800;color:${net6[5]>=0?'var(--inc)':'var(--exp)'}">${net6[5]>=0?'+':''}${rps(net6[5])}</div><div style="font-size:12px;color:var(--txt3)">net bulan ini</div></div>
        </div>
        <div style="height:100px;position:relative"><canvas id="chartT6All"></canvas></div>
      </div>
    </div>`;
  }
  return `<div class="chart-card-premium">
    <div class="chart-stat-badges">
      ${lapTrend==='gabungan'?`<div class="chart-stat-badge csb-inc">↑ ${rps(inc6[5])}</div><div class="chart-stat-badge csb-exp">↓ ${rps(exp6[5])}</div><div class="chart-stat-badge ${net6[5]>=0?'csb-inc':'csb-exp'}">${net6[5]>=0?'+':''}${rps(net6[5])} net</div>`:
      lapTrend==='pemasukan'?`<div class="chart-stat-badge csb-inc">💚 ${deltaArrow(tInc.pct)} ${Math.abs(tInc.pct)}%</div><div class="chart-stat-badge csb-neu">Avg ${rps(avgInc)}/bln</div>`:
      lapTrend==='pengeluaran'?`<div class="chart-stat-badge csb-exp">🔴 ${deltaArrow(tExp.pct)} ${Math.abs(tExp.pct)}%</div><div class="chart-stat-badge csb-neu">Avg ${rps(avgExp)}/bln</div>`:
      `<div class="chart-stat-badge csb-tab">Nabung ${deltaArrow(tTab.pct)} ${Math.abs(tTab.pct)}%</div>`}
    </div>
    <div class="chart-wrap-prem"><canvas id="chartTrend"></canvas></div>
    <div class="chart-insight-strip">
      <span class="chart-insight-ico">${lapTrend==='pengeluaran'&&tExp.dir==='naik'?'⚠️':lapTrend==='pemasukan'&&tInc.dir==='naik'?'📈':'📉'}</span>
      <span class="chart-insight-txt">${lapTrend==='pengeluaran'?`Pengeluaran ${tExp.dir} ${Math.abs(tExp.pct)}% dari bulan lalu`:lapTrend==='pemasukan'?`Pemasukan ${tInc.dir} ${Math.abs(tInc.pct)}% dari bulan lalu`:lapTrend==='tabungan'?`Nabungan ${tTab.dir} ${Math.abs(tTab.pct)}%`:`Bulan terbaik: ${bestMonth} · Nabung ${ratioSave}%`}</span>
    </div>
  </div>`;
}
function setLapTrend(t,el){
  const hadAll3=!document.getElementById('chartTrend');
  lapTrend=t;
  if(el&&el.closest('.lapTrendPills')){
    el.closest('.lapTrendPills').querySelectorAll('.pill').forEach(p=>p.classList.remove('on'));
    el.classList.add('on');
  }
  const wrap=document.getElementById('lapTrendContent');
  if(wrap){
    ['chartTrend','chartTrend0','chartTrend1','chartTrend2','chartT6Inc','chartT6Exp','chartT6All'].forEach(id=>dChart(id));
    if(t==='all3'||hadAll3){wrap.innerHTML=_renderLapTrendMarkup(_getLapTrend6Data(vM,vY));}
    if(t==='all3'){renderChartT6Panels();}else{renderChartTrend();}
  }else{
    renderLap();
  }
}
function setLapPeriod(p,el){lapPeriod=p;el.closest('.pill-row').querySelectorAll('.pill').forEach(x=>x.classList.remove('on'));el.classList.add('on');renderChartTrend();}
function setLapPeriodChart(p,el){lapPeriodChart=p;el.closest('.lapPeriodChartPills').querySelectorAll('.pill').forEach(x=>x.classList.remove('on'));el.classList.add('on');renderChartPeriod();}
function setLapPeriodView(v,el){lapPeriodView=v;el.parentElement.querySelectorAll('.cvt').forEach(x=>{x.className='cvt';});if(v==='gabungan')el.classList.add('on');else if(v==='pemasukan')el.classList.add('on-inc');else el.classList.add('on-exp');renderChartPeriod();}

// ══════════════════════════════════════════════
// TAG SYSTEM — Fitur 3
// ══════════════════════════════════════════════
const TAG_PRESETS=['Rutin','Darurat','Prioritas','Hiburan','Bisnis','Keluarga','Kesehatan','Investasi','Perjalanan','Makanan'];
let _curTags=[]; // tags for current form

// v42: Recurring TX toggle
function toggleRecurringField(){
  const sw=document.getElementById('swRecurring');
  const lbl=document.getElementById('swRecurringLbl');
  const row=document.getElementById('recurringPeriodRow');
  const note=document.getElementById('recurringNote');
  if(!sw)return;
  const on=!sw.classList.contains('on');
  sw.classList.toggle('on',on);
  if(lbl)lbl.textContent=on?'Aktif':'Nonaktif';
  if(row)row.style.display=on?'block':'none';
  if(note)note.style.display=on?'block':'none';
}

function initTagUI(){
  _curTags=[];
  renderTagChips();
  renderTagPresets();
}

function loadTagsForEdit(tx){
  _curTags=[...(tx.tags||[])];
  renderTagChips();
  renderTagPresets();
}

function renderTagChips(){
  const wrap=document.getElementById('tagChipsWrap');
  if(!wrap)return;
  // S7-03 FIX: esc() pada tag nama — user-controlled input
  wrap.innerHTML=_curTags.map((t,i)=>`<span class="tag-chip">#${esc(t)}<span class="tag-x" onclick="removeTag(${i})">×</span></span>`).join('')
    +`<input class="tag-input" id="tagInput" placeholder="${_curTags.length===0?'Ketik tag + Enter...':''}" onkeydown="onTagKey(event)" onblur="commitTagInput()">`;
  const inp=document.getElementById('tagInput');
  if(inp)wrap.onclick=()=>inp.focus();
}

function renderTagPresets(){
  const row=document.getElementById('tagPresets');
  if(!row)return;
  // Show all presets, mark used ones
  row.innerHTML=TAG_PRESETS.map(t=>`<div class="tag-preset${_curTags.includes(t)?' used':''}" onclick="togglePresetTag('${t}')">${_curTags.includes(t)?'✓ ':''} #${t}</div>`).join('');
}

function onTagKey(e){
  if(e.key==='Enter'||e.key===','||e.key===' '){
    e.preventDefault();
    commitTagInput();
  }else if(e.key==='Backspace'&&e.target.value===''&&_curTags.length>0){
    _curTags.pop();
    renderTagChips();
    renderTagPresets();
  }
}

function commitTagInput(){
  const inp=document.getElementById('tagInput');
  if(!inp)return;
  const val=inp.value.replace(/[,#\s]+/g,'').trim();
  if(val&&!_curTags.includes(val)){
    _curTags.push(val);
    renderTagChips();
    renderTagPresets();
  }else if(inp){inp.value='';}
}

function removeTag(i){
  _curTags.splice(i,1);
  renderTagChips();
  renderTagPresets();
}

function togglePresetTag(t){
  const i=_curTags.indexOf(t);
  if(i>=0)_curTags.splice(i,1);
  else _curTags.push(t);
  renderTagChips();
  renderTagPresets();
}

function getTagsFromForm(){return[..._curTags];}

// All unique tags in use
function getAllTags(){
  const set=new Set();
  (S.txs||[]).forEach(t=>(t.tags||[]).forEach(tag=>set.add(tag)));
  return [...set].sort();
}

// Filter state
let _activeTagFilter=null;
function setTagFilter(tag,el){
  _activeTagFilter=_activeTagFilter===tag?null:tag;
  document.querySelectorAll('.tag-filter-chip').forEach(c=>c.classList.remove('on'));
  if(_activeTagFilter&&el)el.classList.add('on');
  renderTxList();
}

// ══════════════════════════════════════════════
// TAG SYSTEM END
// ══════════════════════════════════════════════

// ══════════════════════════════════════════════
// NO.4 — EXPORT PDF LAPORAN
// ══════════════════════════════════════════════
async function exportPDFLaporan(){
  if(!(window.jspdf?.jsPDF||window.jsPDF)){toast('⏳ Memuat PDF library...');await _loadLib('jspdf');}
  const J=window.jspdf?.jsPDF||window.jsPDF;
  if(!J){toast('❌ PDF library gagal dimuat. Cek koneksi internet.');return;}
  toast('📋 Membuat PDF laporan...');
  await new Promise(r=>setTimeout(r,100));

  const doc=new J({orientation:'portrait',unit:'mm',format:'a4'});
  const pw=210,ph=297,mg=14;
  let y=mg;

  const _pdfSafe=(s)=>String(s||'').replace(/\u00A0/g,' ').replace(/[^\x20-\xFF]/g,'').trim();
  const txt=(t,x,yy,sz=10,col='#111827',bold=false,align='left')=>{
    doc.setFontSize(sz);doc.setTextColor(col);doc.setFont('helvetica',bold?'bold':'normal');
    doc.text(_pdfSafe(t),x,yy,{align});
  };
  const hline=(yy,col='#E5E7EB',w=0.3)=>{doc.setDrawColor(col);doc.setLineWidth(w);doc.line(mg,yy,pw-mg,yy);};
  const fillBox=(x,yy,bw,bh,fill,stroke)=>{doc.setFillColor(fill||'#F9FAFB');doc.setDrawColor(stroke||'#E5E7EB');doc.setLineWidth(0.3);doc.roundedRect(x,yy,bw,bh,2,2,'FD');};
  const checkPage=(need=12)=>{if(y+need>ph-16){doc.addPage();y=mg+6;}};

  const mn=cycleMonthLabel(vM,vY,'long');
  const cs=calcS(txMonth(vM,vY));
  const curTxs=txMonth(vM,vY);

  // HEADER
  doc.setFillColor('#3158D4');doc.rect(0,0,pw,30,'F');
  doc.setFillColor(63,102,220);doc.circle(pw-20,10,28,'F');
  txt('LAPORAN KEUANGAN',pw/2,13,17,'#FFFFFF',true,'center');
  txt(mn.toUpperCase(),pw/2,21,10,'#C7D2FE',false,'center');
  txt(S.config.appNama||'UangKu Pro',mg,25,8,'#A5B4FC',false,'left');
  txt('Dibuat: '+new Date().toLocaleDateString('id-ID'),pw-mg,25,8,'#A5B4FC',false,'right');
  y=38;

  // RINGKASAN 4 KOTAK
  const bw3=(pw-mg*2-12)/4;
  [['Pemasukan',rp(cs.inc),'#059669','#D1FAE5'],['Pengeluaran',rp(cs.exp),'#DC2626','#FEE2E2'],['Ditabung',rp(cs.tab||0),'#B45309','#FEF3C7'],['Sisa',(cs.net>=0?'+':'')+rp(cs.net),cs.net>=0?'#059669':'#DC2626',cs.net>=0?'#D1FAE5':'#FEE2E2']].forEach(([lb,val,col,bg],i)=>{
    const bx=mg+i*(bw3+4);
    fillBox(bx,y,bw3,18,bg,col+'55');
    txt(lb,bx+bw3/2,y+6.5,7,col,true,'center');
    txt(val,bx+bw3/2,y+13.5,9,col,true,'center');
  });
  y+=24;

  // TREN 6 BULAN
  txt('Tren 6 Bulan Terakhir',mg,y,11,'#1F2937',true);y+=5;hline(y);y+=4;
  const cw=(pw-mg*2)/7;
  txt('Bulan',mg+1,y,7.5,'#6B7280',true);txt('Masuk',mg+cw*2,y,7.5,'#059669',true,'right');
  txt('Keluar',mg+cw*4,y,7.5,'#DC2626',true,'right');txt('Net',pw-mg,y,7.5,'#3158D4',true,'right');
  y+=4;hline(y,'#E5E7EB',0.2);y+=2;
  const m6=[],i6=[],e6=[],t6=[];
  for(let i=5;i>=0;i--){let m=vM-i,yr=vY;while(m<0){m+=12;yr--;}m6.push(cycleMonthLabel(m,yr,'short'));const s=calcS(txMonth(m,yr));i6.push(s.inc);e6.push(s.exp);t6.push(s.tab);}
  m6.forEach((m,i)=>{
    checkPage(8);
    if(i%2===0)fillBox(mg,y-1.5,pw-mg*2,6.5,'#F9FAFB','#F9FAFB');
    const net=i6[i]-e6[i]-t6[i];
    txt(m,mg+1,y+3.5,7.5,'#374151');txt(rp(i6[i]),mg+cw*2,y+3.5,7.5,'#059669',false,'right');
    txt(rp(e6[i]),mg+cw*4,y+3.5,7.5,'#DC2626',false,'right');
    txt((net>=0?'+':'')+rp(net),pw-mg,y+3.5,7.5,net>=0?'#059669':'#DC2626',true,'right');
    y+=6.5;
  });
  y+=4;

  // TOP KATEGORI
  const katMap={};
  curTxs.filter(t=>isRealExpense(t)).forEach(t=>{katMap[t.kat]=(katMap[t.kat]||0)+(+t.jumlah);});
  const topKat=Object.entries(katMap).sort((a,b)=>b[1]-a[1]).slice(0,8);
  if(topKat.length){
    checkPage(50);
    txt('Top Kategori Pengeluaran',mg,y,11,'#1F2937',true);y+=5;hline(y);y+=4;
    const maxK=topKat[0][1];
    topKat.forEach(([kid,val],i)=>{
      checkPage(8);
      const pct=val/maxK;const barMax=pw-mg*2-54;
      txt((i+1)+'. '+kn(_idVal(kid)),mg,y+3.5,8,'#374151');
      fillBox(mg+44,y+0.5,barMax,4.5,'#F3F4F6','#E5E7EB');
      doc.setFillColor('#3158D4');doc.roundedRect(mg+44,y+0.5,Math.max(1,barMax*pct),4.5,1,1,'F');
      txt(rp(val),pw-mg,y+3.5,8,'#374151',false,'right');
      y+=7.5;
    });
    y+=3;
  }

  // TRANSAKSI
  checkPage(30);
  txt('Daftar Transaksi ('+curTxs.length+')',mg,y,11,'#1F2937',true);y+=5;hline(y);y+=4;
  txt('Tgl',mg,y,7,'#6B7280',true);txt('Keterangan',mg+18,y,7,'#6B7280',true);
  txt('Kat',mg+88,y,7,'#6B7280',true);txt('Jumlah',pw-mg,y,7,'#6B7280',true,'right');
  y+=4;hline(y,'#E5E7EB',0.2);y+=2;
  const sorted=[...curTxs].sort((a,b)=>_parseLocalDate(b.tgl)-_parseLocalDate(a.tgl));
  sorted.forEach((t,i)=>{
    checkPage(8);
    if(i%2===0)fillBox(mg,y-1.5,pw-mg*2,6.5,'#F9FAFB','#F9FAFB');
    const st=t.subTipe||'';
    const isNeutral=(st==='pindah'||st==='mutasi'||st==='transfer'||st==='koreksi');
    const isInc=t.tipe==='pemasukan';
    const sign=isNeutral?'':(isInc?'+':'-');
    const amtCol=isNeutral?'#6B7280':(isInc?'#059669':'#DC2626');
    const deskStr=(isNeutral?'['+(st==='koreksi'?'Koreksi':'Pindah')+'] ':'')+(t.desk||'');
    txt((t.tgl||'').slice(5),mg,y+3.5,7,'#9CA3AF');
    txt(deskStr.slice(0,28),mg+18,y+3.5,7,'#374151');
    txt(kn(t.kat).slice(0,12),mg+88,y+3.5,7,'#6B7280');
    txt(sign+rp(t.jumlah),pw-mg,y+3.5,7.5,amtCol,true,'right');
    y+=6.5;
  });

  // FOOTER tiap halaman
  const np=doc.internal.getNumberOfPages();
  for(let p=1;p<=np;p++){
    doc.setPage(p);
    hline(ph-12,'#E5E7EB',0.3);
    txt((S.config.appNama||'UangKu Pro')+' — Laporan Keuangan '+mn,mg,ph-7,7,'#9CA3AF');
    txt('Hal '+p+'/'+np,pw-mg,ph-7,7,'#9CA3AF',false,'right');
  }

  const pdfFname = 'Laporan_'+mn.replace(/\s+/g,'_')+'.pdf';
  toast('⏳ Menyimpan file PDF...');
  await _pdfSave(doc, pdfFname);
  setTimeout(()=>{toast('✅ PDF tersimpan di folder Downloads kamu');},600);
}

// ══════════════════════════════════════════════
// NO.5 — BUDGET HARIAN SETTING
// ══════════════════════════════════════════════
function openBudgetHarianSetting(){
  const cur=S.config?.budgetHarian||0;
  const cr=getCycleRange(vM,vY);
  const dim=cr.dim;
  const inc=calcS(txMonth(vM,vY)).inc;
  const cfg=getCurrencyCfg();
  const autoVal=inc>0?(cfg.dec>0?Math.round((inc/dim)*100)/100:Math.round(inc/dim)):0;
  const sh=document.getElementById('genSheet');
  sh.innerHTML=`<div class="sheet-handle"></div>
  <div class="sheet-title">💰 Budget Harian</div>
  <div style="background:rgba(49,88,212,.08);border:1px solid rgba(49,88,212,.2);border-radius:14px;padding:12px 14px;margin-bottom:14px">
    <div style="font-size:12px;color:var(--txt3);font-weight:700;margin-bottom:3px">Auto dari pemasukan siklus ini</div>
    <div style="font-size:16px;font-weight:800;color:var(--p)">${rps(autoVal)}<span style="font-size:12px;font-weight:600;color:var(--txt3)">/hari</span></div>
    <div style="font-size:12px;color:var(--txt3);margin-top:2px">${rps(inc)} ÷ ${dim} hari</div>
  </div>
  <div class="fld"><label>Nominal custom (${cfg.sym}) (kosongkan = pakai auto)</label>
    <input type="text" id="bhInput" inputmode="decimal" placeholder="${rps(autoVal)}" value="${cur>0?formatMoneyVal(cur):''}" oninput="formatRupiahInput(this)">
  </div>
  <div style="font-size:12px;font-weight:700;color:var(--txt3);margin-bottom:8px">Pilih cepat:</div>
  <div style="display:grid;grid-template-columns:1fr 1fr 1fr;gap:6px;margin-bottom:16px">
    ${cfg.dailyPicks.map(v=>`<div onclick="document.getElementById('bhInput').value='${formatMoneyVal(v)}'" style="padding:8px;border-radius:12px;border:1.5px solid var(--bdr);background:var(--surf2);text-align:center;cursor:pointer;font-size:12px;font-weight:700;color:var(--p);transition:all .15s" onmousedown="this.style.background='var(--surf3)'" onmouseup="this.style.background='var(--surf2)'">${rps(v)}</div>`).join('')}
  </div>
  <div class="btn-row">
    <button class="btn btn-g" onclick="closeSheet('ovGen')">Batal</button>
    <button class="btn btn-p" onclick="saveBudgetHarian()">✓ Simpan</button>
  </div>`;
  openSheet('ovGen');
}
function saveBudgetHarian(){
  const el=document.getElementById('bhInput');
  const val=el?parseRupiahInput(el):0;
  if(!S.config)S.config={};
  S.config.budgetHarian=val||0;
  LS.s('cfg',S.config);
  closeSheet('ovGen');
  toast(val>0?`✅ Budget ${rps(val)}/hari disimpan`:'✅ Budget harian diset otomatis');
  renderLap();
}
  // Heatmap is rendered inline in renderLap HTML — this is a no-op placeholder
  // (heatmap is built via template literal in renderLap)
function setHeatmapView(v,el){
  window._heatmapView=v;
  renderLap();
}
function closeHeatmapDayModal(){
  const hm=document.getElementById('heatmapDayModal');
  if(!hm||hm.style.display==='none')return;
  hm.style.display='none';
  const prev=window._hmLastFocus;window._hmLastFocus=null;
  if(prev&&document.contains(prev)){try{prev.focus({preventScroll:true});}catch(e){}}
}
function showHeatmapDay(day,month,year){
  window._hmLastFocus=document.activeElement;
  const targetIso=new Date(year,month,day).toLocalISODate();
  const txs=S.txs.filter(t=>t.tgl===targetIso);
  const tgl=new Date(year,month,day).toLocaleDateString('id-ID',{weekday:'long',day:'numeric',month:'long',year:'numeric'});
  const cs=calcS(txs);

  let html=``;

  // ── Header tanggal ──
  html+=`<div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:12px">
    <div>
      <div style="font-size:16px;font-weight:800;color:var(--txt);letter-spacing:-.3px">${tgl}</div>
      <div style="font-size:12px;color:var(--txt2);margin-top:2px">${txs.length} transaksi</div>
    </div>
    <button class="tgt44" aria-label="Tutup detail harian" onclick="closeHeatmapDayModal()" style="width:44px;height:44px;border-radius:50%;border:1px solid var(--bdr);background:var(--surf2);font-size:16px;cursor:pointer;color:var(--txt2);display:flex;align-items:center;justify-content:center;font-family:inherit;flex-shrink:0">✕</button>
  </div>`;

  if(!txs.length){
    html+=`<div style="text-align:center;padding:32px 0">
      <div style="font-size:36px;margin-bottom:10px">📭</div>
      <div style="font-size:13px;color:var(--txt3);font-weight:600">Tidak ada transaksi di hari ini</div>
    </div>`;
  } else {
    // ── Summary bar ──
    const net=cs.net;
    html+=`<div style="display:grid;grid-template-columns:1fr 1fr 1fr;gap:6px;margin-bottom:14px">
      <div style="background:rgba(16,185,129,.1);border:1px solid rgba(16,185,129,.2);border-radius:11px;padding:9px 8px;text-align:center">
        <div style="font-size:12px;color:var(--inc);font-weight:800;text-transform:uppercase;letter-spacing:.5px;margin-bottom:3px">▲ Masuk</div>
        <div style="font-size:13px;font-weight:800;color:var(--inc)">${rps(cs.inc)}</div>
      </div>
      <div style="background:rgba(239,68,68,.1);border:1px solid rgba(239,68,68,.2);border-radius:11px;padding:9px 8px;text-align:center">
        <div style="font-size:12px;color:var(--exp);font-weight:800;text-transform:uppercase;letter-spacing:.5px;margin-bottom:3px">▼ Keluar</div>
        <div style="font-size:13px;font-weight:800;color:var(--exp)">${rps(cs.exp)}</div>
      </div>
      <div style="background:${net>=0?'rgba(16,185,129,.08)':'rgba(239,68,68,.08)'};border:1px solid ${net>=0?'rgba(16,185,129,.2)':'rgba(239,68,68,.2)'};border-radius:11px;padding:9px 8px;text-align:center">
        <div style="font-size:12px;color:${net>=0?'var(--inc)':'var(--exp)'};font-weight:800;text-transform:uppercase;letter-spacing:.5px;margin-bottom:3px">= Bersih</div>
        <div style="font-size:13px;font-weight:800;color:${net>=0?'var(--inc)':'var(--exp)'}">${net>=0?'+':''}${rps(net)}</div>
      </div>
    </div>`;

    // ── Daftar transaksi — bisa diklik ──
    html+=`<div style="font-size:12px;font-weight:800;color:var(--txt3);text-transform:uppercase;letter-spacing:.8px;margin-bottom:8px">Tap transaksi untuk detail & edit</div>`;
    html+=`<div style="display:flex;flex-direction:column;gap:0">`;

    const sorted=[...txs].sort((a,b)=>(b.createdAt||0)-(a.createdAt||0));
    sorted.forEach((t,i)=>{
      const isInc=t.tipe==='pemasukan';
      const isTab=t.subTipe==='tabungan';
      const isPindah=t.subTipe==='pindah'||t.subTipe==='mutasi';
      const warna=isTab?'var(--p)':isPindah?'var(--gold)':(isInc?'var(--inc)':'var(--exp)');
      const warnaLite=isTab?'rgba(49,88,212,.1)':isPindah?'rgba(245,158,11,.1)':(isInc?'rgba(16,185,129,.1)':'rgba(239,68,68,.1)');
      const pfx=isInc&&!isPindah||isTab?'+':'-';
      const jenis=isTab?'Nabung':isPindah?'Transfer':(isInc?'Pemasukan':'Pengeluaran');
      const isLast=i===sorted.length-1;

      html+=`<div onclick="closeHeatmapDayModal();openTxDetail(${_jsArg(t.id)})"
        style="display:flex;align-items:center;gap:11px;padding:11px 12px;background:var(--surf);border:1px solid var(--bdr);border-radius:${i===0?'13px 13px':'0 0'}${!isLast?'0 0':' 13px 13px'};${i>0?'border-top:none':''}margin:0;cursor:pointer;transition:background .15s;-webkit-tap-highlight-color:rgba(49,88,212,.08)"
        onmouseenter="this.style.background='var(--surf2)'" onmouseleave="this.style.background='var(--surf)'">
        <div style="width:42px;height:42px;border-radius:12px;background:${warnaLite};display:flex;align-items:center;justify-content:center;font-size:20px;flex-shrink:0">${ki(t.kat)||'💸'}</div>
        <div style="flex:1;min-width:0">
          <div style="font-size:13px;font-weight:700;color:var(--txt);white-space:nowrap;overflow:hidden;text-overflow:ellipsis">${esc(t.desk||'(tanpa deskripsi)')}</div>
          <div style="display:flex;align-items:center;gap:5px;margin-top:3px;flex-wrap:wrap">
            <span style="font-size:12px;font-weight:700;padding:2px 7px;border-radius:6px;background:${warnaLite};color:${warna}">${jenis}</span>
            <span style="font-size:12px;color:var(--txt2);font-weight:600">${esc(kn(t.kat))}</span>
            <span style="width:2px;height:2px;border-radius:50%;background:var(--txt3);display:inline-block"></span>
            <span style="font-size:12px;color:var(--txt2);font-weight:600">${esc(an(t.akun))}</span>
            ${t.anggota?`<span style="width:2px;height:2px;border-radius:50%;background:var(--txt3);display:inline-block"></span><span style="font-size:12px;color:var(--txt2);font-weight:600">👤 ${esc(t.anggota)}</span>`:''}
          </div>
          ${t.note?`<div style="font-size:12px;color:var(--txt3);margin-top:2px;font-style:italic;white-space:nowrap;overflow:hidden;text-overflow:ellipsis">📝 ${esc(t.note)}</div>`:''}
          ${t.tags&&t.tags.length?`<div style="display:flex;flex-wrap:wrap;gap:3px;margin-top:4px">${t.tags.map(tg=>`<span style="font-size:12px;font-weight:700;padding:1px 6px;border-radius:10px;background:rgba(49,88,212,.1);color:var(--p)">#${esc(tg)}</span>`).join('')}</div>`:''}
        </div>
        <div style="text-align:right;flex-shrink:0">
          <div style="font-size:14px;font-weight:800;color:${warna}">${pfx}${rps(+t.jumlah)}</div>
          ${t.fotoUrl?`<div style="font-size:12px;color:var(--txt3);margin-top:2px">📷 foto</div>`:''}
          <div style="font-size:18px;color:var(--txt3);margin-top:2px;line-height:1">›</div>
        </div>
      </div>`;
    });

    html+=`</div>`;

    // ── Tombol lihat semua di tab Transaksi ──
    html+=`<button onclick="closeHeatmapDayModal();goTab('tx')"
      style="width:100%;margin-top:10px;padding:11px;border-radius:13px;border:1.5px solid var(--bdr2);background:var(--surf2);font-size:13px;font-weight:700;color:var(--p);cursor:pointer;font-family:inherit;display:flex;align-items:center;justify-content:center;gap:6px">
      📋 Lihat Semua Transaksi
    </button>`;
  }

  document.getElementById('heatmapDayContent').innerHTML=html;
  const hm=document.getElementById('heatmapDayModal');
  if(hm){
    hm.style.display='block';
    setTimeout(()=>{try{hm.focus({preventScroll:true});}catch(e){}},40);
  }
}

// ══════════════════════════════════════════════
// CHART: renderChartT6Panels — 3 panel terpisah (Pemasukan, Pengeluaran, Gabungan)
// ══════════════════════════════════════════════
function renderChartT6Panels(){
  const CC=getChartColors();
  const months=[],incD=[],expD=[],tabD=[];
  for(let i=5;i>=0;i--){let m=vM-i,y=vY;while(m<0){m+=12;y--;}months.push(cycleMonthLabel(m,y,'short'));const s=calcS(txMonth(m,y));incD.push(s.inc);expD.push(s.exp);tabD.push(s.tab||0);}
  const netD=incD.map((v,i)=>v-expD[i]-tabD[i]);
  // Gradient factory
  function _mkMiniGrad(ctx,color1,color2){
    try{const g=ctx.getContext('2d').createLinearGradient(0,0,0,ctx.offsetHeight||80);g.addColorStop(0,color1);g.addColorStop(1,color2);return g;}catch(e){return color1;}
  }
  function mkMini(id,datasets,h2=78){
    dChart(id);const el=document.getElementById(id);if(!el)return;
    // Upgrade gradient fills
    datasets.forEach(ds=>{if(ds._gradTop&&ds._gradBot)ds.backgroundColor=_mkMiniGrad(el,ds._gradTop,ds._gradBot);});
    const opts={responsive:true,maintainAspectRatio:false,
      animation:{duration:900,easing:'easeOutCubic',delay:(ctx)=>ctx.dataIndex*60},
      interaction:{mode:'index',intersect:false},
      plugins:{
        legend:{display:datasets.length>1,labels:{font:{size:9,weight:'700'},padding:8,boxWidth:12,usePointStyle:true,pointStyle:'circle'}},
        tooltip:{
          backgroundColor:'rgba(10,10,20,.92)',titleColor:'#F9FAFB',bodyColor:'#D1D5DB',
          titleFont:{size:11,weight:'800'},bodyFont:{size:11},padding:10,cornerRadius:12,
          borderColor:'rgba(255,255,255,.08)',borderWidth:1,
          callbacks:{label:c=>' '+rp(c.raw)}
        }
      },
      scales:{
        x:{grid:{display:false},border:{display:false},ticks:{font:{size:9,weight:'600'},color:'rgba(160,157,192,.7)',maxRotation:0}},
        y:{display:false,grid:{display:false}}
      }
    };
    const dyn=yScaleDynamic(datasets);if(dyn.suggestedMin!==undefined){opts.scales.y.suggestedMin=dyn.suggestedMin;opts.scales.y.suggestedMax=dyn.suggestedMax;}
    try{charts[id]=new Chart(el,{type:'line',data:{labels:months,datasets},options:opts});}catch(e){console.error(e);}
  }
  mkMini('chartT6Inc',[{label:'Pemasukan',data:incD,borderColor:'#10B981',_gradTop:'rgba(16,185,129,.35)',_gradBot:'rgba(16,185,129,.02)',borderWidth:3,fill:true,tension:0.45,pointRadius:4,pointBackgroundColor:'#10B981',pointBorderColor:'#fff',pointBorderWidth:2.5,pointHoverRadius:8,pointHoverBackgroundColor:'#10B981',pointHoverBorderWidth:3}]);
  mkMini('chartT6Exp',[{label:'Pengeluaran',data:expD,borderColor:'#EF4444',_gradTop:'rgba(239,68,68,.3)',_gradBot:'rgba(239,68,68,.02)',borderWidth:3,fill:true,tension:0.45,pointRadius:4,pointBackgroundColor:'#EF4444',pointBorderColor:'#fff',pointBorderWidth:2.5,pointHoverRadius:8,pointHoverBackgroundColor:'#EF4444',pointHoverBorderWidth:3}]);
  mkMini('chartT6All',[
    {label:'Masuk',data:incD,borderColor:'#10B981',_gradTop:'rgba(16,185,129,.25)',_gradBot:'rgba(16,185,129,.01)',borderWidth:2.5,fill:true,tension:0.45,pointRadius:3,pointBackgroundColor:'#10B981',pointBorderColor:'#fff',pointBorderWidth:2,pointHoverRadius:7},
    {label:'Keluar',data:expD,borderColor:'#EF4444',_gradTop:'rgba(239,68,68,.2)',_gradBot:'rgba(239,68,68,.01)',borderWidth:2.5,fill:true,tension:0.45,pointRadius:3,pointBackgroundColor:'#EF4444',pointBorderColor:'#fff',pointBorderWidth:2,pointHoverRadius:7},
    {label:'Net',data:netD,borderColor:netD.map(v=>v>=0?'#10B981':'#EF4444'),backgroundColor:'transparent',borderWidth:2.5,borderDash:[6,3],pointRadius:5,pointBackgroundColor:netD.map(v=>v>=0?'#10B981':'#EF4444'),pointBorderColor:'#fff',pointBorderWidth:2.5,tension:0.35,pointHoverRadius:9},
  ],100);
}

function renderChartPeriod(){
  if(dChart('chartPeriod'))return;
  const ctx=document.getElementById('chartPeriod');if(!ctx)return;
  const curTxs=txMonth(vM,vY);
  const cr=getCycleRange(vM,vY);
  const curCy=getCurrentCycleMY();
  const opts=chartDefaults();
  const CC=getChartColors();
  const view=lapPeriodView||'gabungan';
  try{
    if(lapPeriodChart==='harian'){
      const dim=cr.dim;
      const incD=[],expD=[],tabD=[],netD=[],tickLabels=[];
      for(let i=1;i<=dim;i++){
        const dt=curTxs.filter(t=>cycleDayIndex(t.tgl,cr)===i-1);
        const s=calcS(dt);incD.push(s.inc);expD.push(s.exp);tabD.push(s.tab||0);netD.push(netOf(s));
        if(getStartDay()>1){
          const dObj=new Date(cr.startDate);dObj.setDate(dObj.getDate()+i-1);
          tickLabels.push((i===1||i%5===0||i===dim)?(dObj.getDate()+'/'+(dObj.getMonth()+1)):'');
        }else{
          tickLabels.push((i===1||i%5===0||i===dim)?String(i):'');
        }
      }
      const todayIdx=(vY===curCy.y&&vM===curCy.m)?Math.floor((new Date(today()+'T00:00:00')-cr.startDate)/86400000):-1;
      if(todayIdx>=0&&todayIdx<dim){opts.plugins.annotation={annotations:{todayLine:{type:'line',xMin:todayIdx,xMax:todayIdx,borderColor:'rgba(99,102,241,0.4)',borderWidth:1.5,borderDash:[4,4],label:{content:'Hari ini',display:true,font:{size:9,weight:'700'},color:'rgba(99,102,241,.9)',backgroundColor:'transparent',padding:0,position:'start'}}}};}
      let datasets;
      if(view==='pemasukan'){
        const dyn=yScaleDynamic([{data:incD}]);if(dyn.suggestedMin!==undefined){opts.scales.y.suggestedMin=dyn.suggestedMin;opts.scales.y.suggestedMax=dyn.suggestedMax;delete opts.scales.y.beginAtZero;}
        datasets=[{...mkBarDS('Pemasukan',incD,CC.inc,ctx,4),order:2}];
      }else if(view==='pengeluaran'){
        const dyn=yScaleDynamic([{data:expD}]);if(dyn.suggestedMin!==undefined){opts.scales.y.suggestedMin=dyn.suggestedMin;opts.scales.y.suggestedMax=dyn.suggestedMax;delete opts.scales.y.beginAtZero;}
        datasets=[{...mkBarDS('Pengeluaran',expD,CC.exp,ctx,4),order:2}];
      }else{
        const dyn=yScaleDynamic([{data:incD},{data:expD},{data:tabD}]);if(dyn.suggestedMin!==undefined){opts.scales.y.suggestedMin=dyn.suggestedMin;opts.scales.y.suggestedMax=dyn.suggestedMax;delete opts.scales.y.beginAtZero;}
        datasets=[{...mkBarDS('Pemasukan',incD,CC.inc,ctx,4),order:2},{...mkBarDS('Pengeluaran',expD,CC.exp,ctx,4),order:3},{...mkBarDS('Tabungan',tabD,CC.tab,ctx,4),order:4}];
      }
      charts['chartPeriod']=new Chart(ctx,{data:{labels:tickLabels,datasets},type:'bar',options:opts});
    }else{
      const wks=cycleWeekBuckets(cr.dim);
      const incD=[],expD=[],tabD=[],netD=[];
      wks.forEach(([s,e])=>{const wt=curTxs.filter(t=>{const d=cycleDayIndex(t.tgl,cr)+1;return d>=s&&d<=e;});const cs=calcS(wt);incD.push(cs.inc);expD.push(cs.exp);tabD.push(cs.tab||0);netD.push(netOf(cs));});
      let datasets;
      if(view==='pemasukan'){
        const dyn=yScaleDynamic([{data:incD}]);if(dyn.suggestedMin!==undefined){opts.scales.y.suggestedMin=dyn.suggestedMin;opts.scales.y.suggestedMax=dyn.suggestedMax;delete opts.scales.y.beginAtZero;}
        datasets=[{...mkBarDS('Pemasukan',incD,CC.inc,ctx,10),order:2},{label:'Net',data:netD,type:'line',borderColor:'#10B981',backgroundColor:'transparent',borderWidth:2,pointRadius:4,pointBackgroundColor:'#10B981',pointBorderColor:'#fff',pointBorderWidth:2,tension:0.35,order:1}];
      }else if(view==='pengeluaran'){
        const dyn=yScaleDynamic([{data:expD}]);if(dyn.suggestedMin!==undefined){opts.scales.y.suggestedMin=dyn.suggestedMin;opts.scales.y.suggestedMax=dyn.suggestedMax;delete opts.scales.y.beginAtZero;}
        datasets=[{...mkBarDS('Pengeluaran',expD,CC.exp,ctx,10),order:2},{label:'Tren',data:expD,type:'line',borderColor:'rgba(239,68,68,.55)',backgroundColor:'transparent',borderWidth:2,borderDash:[4,3],pointRadius:0,tension:0.4,order:1}];
      }else{
        const dyn=yScaleDynamic([{data:incD},{data:expD},{data:tabD}]);if(dyn.suggestedMin!==undefined){opts.scales.y.suggestedMin=dyn.suggestedMin;opts.scales.y.suggestedMax=dyn.suggestedMax;delete opts.scales.y.beginAtZero;}
        datasets=[{...mkBarDS('Pemasukan',incD,CC.inc,ctx,10),order:2},{...mkBarDS('Pengeluaran',expD,CC.exp,ctx,10),order:3},{...mkBarDS('Tabungan',tabD,CC.tab,ctx,10),order:4},{label:'Net',data:netD,type:'line',borderColor:netD.map(v=>v>=0?'#10B981':'#EF4444'),backgroundColor:'transparent',borderWidth:2.5,pointRadius:5,pointBackgroundColor:netD.map(v=>v>=0?'#10B981':'#EF4444'),pointBorderColor:'#fff',pointBorderWidth:2,pointHoverRadius:8,tension:0.3,order:1}];
      }
      charts['chartPeriod']=new Chart(ctx,{data:{labels:['Mg 1','Mg 2','Mg 3','Mg 4','Mg 5'],datasets},type:'bar',options:opts});
    }
  }catch(e){console.error(e);}
}

// ══════════════════════════════════════════
// CHART NEW: renderChartDonutKat
// IDE #05: Donut + Animated Center KPI
// ══════════════════════════════════════════
function renderChartDonutKat(canvasId,katMap){
  if(dChart(canvasId))return;
  const ctx=document.getElementById(canvasId);if(!ctx)return;
  const entries=Object.entries(katMap).sort((a,b)=>b[1]-a[1]).slice(0,8);
  if(!entries.length)return;
  const total=entries.reduce((s,[,v])=>s+v,0);
  const labels=entries.map(([k])=>kn(_idVal(k))||'Lainnya');
  const data=entries.map(([,v])=>v);
  const colors=entries.map((_,i)=>DONUT_PALETTE[i%DONUT_PALETTE.length]);
  const isDark=document.body.classList.contains('dk');

  // IDE #05: Custom center-text plugin
  const centerTextPlugin={
    id:'centerText_'+canvasId,
    afterDraw(chart){
      const {ctx:c,data:d,_active}=chart;
      const meta=chart.getDatasetMeta(0);
      if(!meta.data.length)return;
      const cx=meta.data[0].x, cy=meta.data[0].y;
      c.save();
      c.textAlign='center';c.textBaseline='middle';
      if(_active&&_active.length){
        const i=_active[0].index;
        const clr=d.datasets[0].backgroundColor[i];
        c.fillStyle=clr;
        c.font='700 11px -apple-system,system-ui,sans-serif';
        c.fillText(d.labels[i]||'', cx, cy-13);
        c.fillStyle=isDark?'#F4F4F5':'#202331';
        c.font='900 15px -apple-system,system-ui,sans-serif';
        c.fillText(rps(d.datasets[0].data[i]), cx, cy+7);
        const pct=total>0?Math.round((d.datasets[0].data[i]/total)*100):0;
        c.fillStyle=isDark?'#9C99C0':'#6B6F88';
        c.font='600 10px -apple-system,system-ui,sans-serif';
        c.fillText(pct+'%', cx, cy+22);
      } else {
        c.fillStyle=isDark?'#9C99C0':'#6B6F88';
        c.font='700 9px -apple-system,system-ui,sans-serif';
        c.fillText('TOTAL KELUAR', cx, cy-13);
        c.fillStyle=isDark?'#F4F4F5':'#202331';
        c.font='900 14px -apple-system,system-ui,sans-serif';
        c.fillText(rps(total), cx, cy+6);
      }
      c.restore();
    }
  };

  try{
    charts[canvasId]=new Chart(ctx,{
      type:'doughnut',
      plugins:[centerTextPlugin],
      data:{labels,datasets:[{data,backgroundColor:colors,borderWidth:isDark?1.5:2.5,borderColor:isDark?'#0F0E1A':'#FFFFFF',hoverOffset:16,borderRadius:6,hoverBorderWidth:isDark?2:3}]},
      options:{
        responsive:true,maintainAspectRatio:true,
        cutout:'72%',
        animation:{duration:900,easing:'easeOutQuart'},
        plugins:{
          legend:{display:false},
          tooltip:{
            backgroundColor:'rgba(17,24,39,0.92)',
            titleColor:'#F9FAFB',bodyColor:'#D1D5DB',
            titleFont:{size:12,weight:'800'},bodyFont:{size:12},
            padding:12,cornerRadius:12,
            borderColor:'rgba(255,255,255,0.1)',borderWidth:1,
            callbacks:{
              label:c=>{
                const pct=total>0?Math.round((c.raw/total)*100):0;
                return ' '+rp(c.raw)+' ('+pct+'%)';
              }
            }
          }
        }
      }
    });
    // Render legend di samping
    const legendEl=document.getElementById(canvasId+'_legend');
    if(legendEl){
      legendEl.innerHTML=entries.map(([k,v],i)=>{
        const pct=total>0?Math.round((v/total)*100):0;
        return`<div class="donut-legend-item" onclick="_highlightDonutSegment('${canvasId}',${i})" style="cursor:pointer">
          <div class="donut-legend-dot" style="background:${colors[i]}"></div>
          <div class="donut-legend-name">${ki(_idVal(k))} ${esc(kn(_idVal(k))||'Lainnya')}</div>
          <div class="donut-legend-val">${rps(v)}</div>
          <div class="donut-legend-pct">${pct}%</div>
        </div>`;
      }).join('');
    }
    // Center label (fallback jika ada el)
    const centerEl=document.getElementById(canvasId+'_center');
    if(centerEl){
      centerEl.innerHTML=''; /* teks tengah sudah digambar plugin kanvas; hindari dobel */
    }
  }catch(e){console.error(e);}
}
// Helper highlight donut segment dari legend click
function _highlightDonutSegment(canvasId,idx){
  const ch=charts[canvasId];if(!ch)return;
  ch.setActiveElements([{datasetIndex:0,index:idx}]);
  ch.tooltip.setActiveElements([{datasetIndex:0,index:idx}]);
  ch.update();
  setTimeout(()=>{ch.setActiveElements([]);ch.tooltip.setActiveElements([]);ch.update();},2000);
}
// FIX #7 & #22: Tren bisa tampilkan tabungan, gabungan, dan warna mengikuti tema
function renderChartTrend(){
  if(dChart('chartTrend'))return;
  const ctx=document.getElementById('chartTrend');if(!ctx)return;
  const h=ctx.parentElement?.offsetHeight||190;
  const opts=chartDefaults();
  const CC=getChartColors();
  opts.plugins.legend.display=lapTrend==='gabungan';
  // Smooth tension for area charts
  // Modern gradient fill
  function mkTrendGrad(color,alpha1=0.35,alpha2=0.02){
    try{const g=ctx.getContext('2d').createLinearGradient(0,0,0,h||200);const c1=color.replace('rgb','rgba').replace(')',','+alpha1+')');const c2=color.replace('rgb','rgba').replace(')',','+(alpha1*0.45)+')');const c3=color.replace('rgb','rgba').replace(')',','+alpha2+')');g.addColorStop(0,c1||'rgba(99,102,241,.35)');g.addColorStop(0.4,c2||'rgba(99,102,241,.12)');g.addColorStop(1,c3||'rgba(99,102,241,.01)');return g;}catch(e){return 'transparent';}
  }
  const gradInc=mkTrendGrad('#10B981');
  const gradExp=mkTrendGrad('#EF4444');
  const gradTab=mkTrendGrad('#8B5CF6');
  const mkTrendDS=(label,data,cc)=>{
    const grad=label==='Masuk'||label==='pemasukan'?gradInc:label==='Keluar'||label==='pengeluaran'?gradExp:label==='Nabung'||label==='tabungan'?gradTab:gradInc;
    return mkLineDS(label,data,cc,ctx,h,{tension:0.5,borderWidth:3.2,fill:true,backgroundColor:grad,pointRadius:lapPeriod==='bulanan'?5:lapPeriod==='mingguan'?4:0,pointHoverRadius:10,pointBackgroundColor:cc?.line||cc,pointBorderColor:'#fff',pointBorderWidth:2.5,pointHoverBorderWidth:3,pointHoverBackgroundColor:cc?.line||cc});
  };
  try{
    let labels=[],datasets=[];
    const cr=getCycleRange(vM,vY);
    if(lapPeriod==='harian'){
      const dim=cr.dim;
      labels=Array.from({length:dim},(_,i)=>{
        if(i%7!==0)return '';
        if(getStartDay()>1){const dt=new Date(cr.startDate);dt.setDate(dt.getDate()+i);return dt.getDate()+'/'+(dt.getMonth()+1);}
        return String(i+1);
      });
      const curTxs=txMonth(vM,vY);
      const getDay=field=>Array.from({length:dim},(_,i)=>calcS(curTxs.filter(t=>cycleDayIndex(t.tgl,cr)===i))[field]||0);
      if(lapTrend==='gabungan'){datasets=[mkTrendDS('Masuk',getDay('inc'),CC.inc),mkTrendDS('Keluar',getDay('exp'),CC.exp),mkTrendDS('Nabung',getDay('tab'),CC.tab)];}
      else{const f=lapTrend==='pemasukan'?'inc':lapTrend==='pengeluaran'?'exp':'tab';const cc=lapTrend==='pemasukan'?CC.inc:lapTrend==='pengeluaran'?CC.exp:CC.tab;datasets=[mkTrendDS(lapTrend,getDay(f),cc)];}
    }else if(lapPeriod==='mingguan'){
      labels=['Mg1','Mg2','Mg3','Mg4','Mg5'];
      const curTxs=txMonth(vM,vY);
      const wks=cycleWeekBuckets(cr.dim);
      const getWk=field=>wks.map(([s,e])=>calcS(curTxs.filter(t=>{const d=cycleDayIndex(t.tgl,cr)+1;return d>=s&&d<=e;}))[field]||0);
      if(lapTrend==='gabungan'){datasets=[mkTrendDS('Masuk',getWk('inc'),CC.inc),mkTrendDS('Keluar',getWk('exp'),CC.exp),mkTrendDS('Nabung',getWk('tab'),CC.tab)];}
      else{const f=lapTrend==='pemasukan'?'inc':lapTrend==='pengeluaran'?'exp':'tab';const cc=lapTrend==='pemasukan'?CC.inc:lapTrend==='pengeluaran'?CC.exp:CC.tab;datasets=[mkTrendDS(lapTrend,getWk(f),cc)];}
    }else if(lapPeriod==='bulanan'){
      for(let i=5;i>=0;i--){let m=vM-i,y=vY;while(m<0){m+=12;y--;}labels.push(cycleMonthLabel(m,y,'short'));}
      const getM=field=>{const arr=[];for(let i=5;i>=0;i--){let m=vM-i,y=vY;while(m<0){m+=12;y--;}arr.push(calcS(txMonth(m,y))[field]||0);}return arr;};
      if(lapTrend==='gabungan'){datasets=[mkTrendDS('Masuk',getM('inc'),CC.inc),mkTrendDS('Keluar',getM('exp'),CC.exp),mkTrendDS('Nabung',getM('tab'),CC.tab)];}
      else{const f=lapTrend==='pemasukan'?'inc':lapTrend==='pengeluaran'?'exp':'tab';const cc=lapTrend==='pemasukan'?CC.inc:lapTrend==='pengeluaran'?CC.exp:CC.tab;datasets=[mkTrendDS(lapTrend,getM(f),cc)];}
    }else{
      lapPeriod='harian';
      const dim2=cr.dim;
      labels=Array.from({length:dim2},(_,i)=>{
        if(i%7!==0)return '';
        if(getStartDay()>1){const dt=new Date(cr.startDate);dt.setDate(dt.getDate()+i);return dt.getDate()+'/'+(dt.getMonth()+1);}
        return String(i+1);
      });
      const curTxsFb=txMonth(vM,vY);
      const getDayFb=field=>Array.from({length:dim2},(_,i)=>calcS(curTxsFb.filter(t=>cycleDayIndex(t.tgl,cr)===i))[field]||0);
      if(lapTrend==='gabungan'){datasets=[mkTrendDS('Masuk',getDayFb('inc'),CC.inc),mkTrendDS('Keluar',getDayFb('exp'),CC.exp),mkTrendDS('Nabung',getDayFb('tab'),CC.tab)];}
      else{const f=lapTrend==='pemasukan'?'inc':lapTrend==='pengeluaran'?'exp':'tab';const cc=lapTrend==='pemasukan'?CC.inc:lapTrend==='pengeluaran'?CC.exp:CC.tab;datasets=[mkTrendDS(lapTrend,getDayFb(f),cc)];}
    }
    charts['chartTrend']=new Chart(ctx,{type:'line',data:{labels,datasets},options:(()=>{
      // Terapkan skala Y dinamis supaya nilai kecil tetap terlihat
      const dyn=yScaleDynamic(datasets);
      if(dyn.suggestedMin!==undefined){opts.scales.y.suggestedMin=dyn.suggestedMin;opts.scales.y.suggestedMax=dyn.suggestedMax;delete opts.scales.y.beginAtZero;}
      return opts;
    })()});
  }catch(e){console.error(e);}
}
// FIX #4: Tren mingguan dengan tabungan juga
function renderChartMingguan(){
  if(dChart('chartMingguan'))return;
  const CC=getChartColors();
  const curTxs=txMonth(vM,vY);
  const cr=getCycleRange(vM,vY);
  const tabKatId=S.kat.find(k=>k.nama.toLowerCase()==='tabungan')?.id;
  const weeks=cycleWeekBuckets(cr.dim);
  const incData=[],expData=[],tabData=[],netData=[];
  weeks.forEach(([start,end])=>{
    const wt=curTxs.filter(t=>{const d=cycleDayIndex(t.tgl,cr)+1;return d>=start&&d<=end;});
    const s=calcS(wt);
    incData.push(s.inc);expData.push(s.exp);
    tabData.push(s.tab||0);
    netData.push(netOf(s));
  });
  const ctx=document.getElementById('chartMingguan');if(!ctx)return;
  const opts=chartDefaults();
  // Add net line overlay
  try{
    charts['chartMingguan']=new Chart(ctx,{
      data:{
        labels:['Mg 1','Mg 2','Mg 3','Mg 4','Mg 5'],
        datasets:[
          {...mkBarDS('Pemasukan',incData,CC.inc,ctx,10),order:2},
          {...mkBarDS('Pengeluaran',expData,CC.exp,ctx,10),order:3},
          {...mkBarDS('Tabungan',tabData,CC.tab,ctx,10),order:4},
          {label:'Net',data:netData,type:'line',borderColor:netData.map(v=>v>=0?'#10B981':'#EF4444'),backgroundColor:'transparent',borderWidth:2,pointRadius:5,pointHoverRadius:8,pointBackgroundColor:netData.map(v=>v>=0?'#10B981':'#EF4444'),pointBorderColor:'#fff',pointBorderWidth:2,tension:0.3,order:1},
        ]
      },
      type:'bar',
      options:opts
    });
  }catch(e){console.error(e);}
}
// ── TABUNGAN / GOALS ──
// FIX #5: Kategori tabungan bisa dipilih (SOS, Rumah, Liburan, dll)
function renderTab(){
  const totalGoal=S.tabungan.reduce((a,b)=>a+(+b.saldo||0),0);
  const totalAkum=totalTabunganAkumulasi();
  const total=totalAkum;
  const target=S.tabungan.reduce((a,b)=>a+(+b.target||0),0);
  const pctTotal=target>0?Math.min(100,Math.round((totalGoal/target)*100)):0;
  const curCy=getCurrentCycleMY();
  const curTabMonth=calcS(txMonth(curCy.m,curCy.y)).tab||0;
  const prevTabAll=Math.max(0,totalAkum-curTabMonth);
  const TIPE_ICO={darurat:'&#x1F3E5;',rumah:'&#x1F3E0;',pendidikan:'&#x1F4DA;',pensiun:'&#x1F474;',liburan:'&#x2708;&#xFE0F;',kendaraan:'&#x1F697;',pernikahan:'&#x1F48D;',sos:'&#x1F198;',lainnya:'&#x1F3AF;'};
  const TIPE_CLR={darurat:'#F0455A',rumah:'#5B4FE8',pendidikan:'#00B87A',pensiun:'#9B59B6',liburan:'#3498DB',kendaraan:'#F5A623',pernikahan:'#E91E8C',sos:'#E74C3C',lainnya:'#6B6D88'};

  let h=`<div class="hdr" style="padding-bottom:32px">
    <div class="hdr-bubble1"></div><div class="hdr-bubble2"></div>
    <div class="htop">
      <div class="htitle"><button type="button" class="hbtn" onclick="_backFromSubPane()" aria-label="Kembali" title="Kembali" style="font-size:20px">‹</button><div><span class="hname">Goals & Tabungan</span><div style="font-size:12px;opacity:.75;font-weight:600;color:var(--txt2)">Akumulasi lintas bulan</div></div></div>
      <div style="display:flex;gap:6px">
        <button class="hbtn" onclick="openAddGoal()" title="Tambah Goal">＋</button>
        <button class="hbtn" onclick="openAddWithType('tabung')" title="Setor Tabungan">💰</button>
      </div>
    </div>
    <div class="bal">
      <div class="bal-lbl">💰 Total Semua Tabungan</div>
      <div class="bal-num">${rp(total)}</div>
      <div class="bal-sub">${target>0?`Goal: ${rps(totalGoal)} / ${rps(target)} (<strong style="color:${pctTotal>=80?'#86EFAC':pctTotal>=50?'#FCD34D':'#FCA5A5'}">${pctTotal}%</strong>)`:'Akumulasi semua bulan (termasuk tabungan di ATM)'}</div>
      ${totalAkum>0?`<div style="font-size:12px;color:rgba(255,255,255,.78);margin-top:4px">Bulan ini: <strong>${rps(curTabMonth)}</strong> · Bulan sebelumnya: <strong>${rps(prevTabAll)}</strong></div>`:''}
      <div style="height:10px;background:rgba(255,255,255,.2);border-radius:10px;overflow:hidden;margin-top:12px">
        <div style="height:100%;width:${target>0?pctTotal:(totalAkum>0?100:0)}%;background:linear-gradient(90deg,rgba(255,255,255,.6),#fff);border-radius:10px;transition:width 1s cubic-bezier(.4,0,.2,1)"></div>
      </div>
    </div>
  </div>`;

  // ── TABUNGAN DI REKENING / ATM (akumulasi lintas bulan per akun) ──
  const akunTabList=S.akun.map(a=>({
    a,
    saldo:hitungSaldoEfektif(a.id),
    tabDalam:hitungTabunganDiAkun(a.id),
    tabLegacy:hitungLegacyTabunganAkun(a.id)
  })).filter(x=>x.tabDalam>0||x.tabLegacy>0);
  if(akunTabList.length){
    h+=`<div class="sec-hdr"><div class="sec-hdr-left"><div class="sec-hdr-dot p"></div><span class="sec-title"><svg class="sec-ico" aria-hidden="true" viewBox="0 0 24 24"><use href="#sc-bank"/></svg>Tabungan di Rekening / ATM</span></div><button class="sec-see-all" onclick="openAddWithType('tabung')">+ Nabung</button></div>`;
    akunTabList.forEach(({a,saldo,tabDalam,tabLegacy})=>{
      h+=`<div class="akun-card" style="flex-wrap:wrap">
        ${ai(a.tipe,a.id)}
        <div class="akun-inf">
          <div class="akun-name">${esc(a.nama)}</div>
          <div class="akun-tipe">${a.tipe} · Saldo akun: <strong style="color:${saldo>=0?'var(--inc)':'var(--exp)'}">${rps(saldo)}</strong></div>
          ${tabDalam>0?`<div style="font-size:12px;color:var(--p);font-weight:700;margin-top:2px">🎯 Terkumpul di ATM ini: ${rps(tabDalam)}</div>`:''}
        </div>
        <button type="button" onclick="openAddWithType('tabung',${_jsArg(a.id)})" style="background:rgba(var(--prgb),.1);color:var(--p);border:1px solid var(--bdr2);border-radius:10px;padding:6px 10px;font-size:12px;font-weight:800;cursor:pointer;font-family:inherit;white-space:nowrap">+ Nabung</button>
        ${tabLegacy>0?`<div style="flex-basis:100%;margin-top:6px;padding:8px 10px;border-radius:10px;background:rgba(245,158,11,.12);border:1px solid rgba(245,158,11,.3);display:flex;align-items:center;justify-content:space-between;gap:8px"><span style="font-size:11px;font-weight:700;color:var(--gold2)">⚠️ ${rps(tabLegacy)} tabungan bulan lalu memotong saldo ${esc(a.nama)}</span><button type="button" onclick="_convertLegacyTabungToDalam(${_jsArg(a.id)})" style="background:var(--p);color:#fff;border:none;border-radius:8px;padding:5px 10px;font-size:11px;font-weight:800;cursor:pointer;white-space:nowrap;font-family:inherit">Pulihkan ke ATM</button></div>`:''}
      </div>`;
    });
  }

  const tipeList=['darurat','rumah','pendidikan','pensiun','liburan','kendaraan','pernikahan','sos'];
  const steps=tipeList.map(tipe=>{
    // B8 FIX: gabungkan semua goal dengan tipe yang sama (bukan hanya yang pertama)
    const gs=S.tabungan.filter(t=>t.tipe===tipe);
    const totalSaldo=gs.reduce((s,g)=>s+(+g.saldo||0),0);
    const totalTarget=gs.reduce((s,g)=>s+(+g.target||0),0);
    return{nama:tipe.charAt(0).toUpperCase()+tipe.slice(1),pct:totalTarget>0?Math.min(100,Math.round((totalSaldo/totalTarget)*100)):0,ico:TIPE_ICO[tipe]||'&#x1F3AF;'};
  });
  h+=`<div class="sec-hdr"><div class="sec-hdr-left"><div class="sec-hdr-dot p"></div><span class="sec-title"><svg class="sec-ico" aria-hidden="true" viewBox="0 0 24 24"><use href="#sc-steps"/></svg>Tangga Keuangan</span></div></div><div class="tangga-grid">`;
  steps.forEach(s=>{h+=`<div class="t-step ${s.pct>=100?'done':''}"><div class="t-ico">${s.ico}</div><div class="t-name">${s.nama}</div><div class="t-pct">${s.pct}%</div></div>`;});
  h+=`</div>`;

  // FIX #7: Grafik tabungan sendiri
  if(S.tabungan.length){
    h+=`<div class="sec-hdr"><div class="sec-hdr-left"><div class="sec-hdr-dot p"></div><span class="sec-title"><svg class="sec-ico" aria-hidden="true" viewBox="0 0 24 24"><use href="#sc-up"/></svg>Perkembangan Tabungan</span></div><select id="goalChartSelect" onchange="renderGoalChart()" style="padding:5px 10px;border-radius:10px;border:1.5px solid var(--bdr);background:var(--surf);color:var(--txt);font-size:12px;font-weight:700">`;
    S.tabungan.forEach(g=>{h+=`<option value="${esc(String(g.id))}">${esc(g.nama)}</option>`;});
    h+=`</select></div>
    <div class="chart-card-premium">
      <div class="chart-wrap-prem-sm"><canvas id="chartGoal"></canvas></div>
      <div class="chart-insight-strip" id="chartGoal_insight_wrap">
        <span class="chart-insight-ico">🎯</span>
        <span class="chart-insight-txt" id="chartGoal_insight">Pilih goal untuk melihat perkembangan</span>
      </div>
    </div>`;
  }

  if(!S.tabungan.length){
    h+=`<div class="empty"><div class="empty-ico">🎯</div><div class="empty-txt">Belum ada goal tabungan</div><div class="empty-sub">Buat goal untuk rumah, liburan, atau pendidikan anak — atau catat tabungan langsung di rekening/ATM kamu.</div><button class="empty-cta" onclick="openAddGoal()">+ Buat Goal Pertama</button></div>`;
  }else{
    h+=`<div class="sec-hdr"><div class="sec-hdr-left"><div class="sec-hdr-dot gold"></div><span class="sec-title"><svg class="sec-ico" aria-hidden="true" viewBox="0 0 24 24"><use href="#sc-star"/></svg>Semua Goal</span></div><button class="sec-see-all" onclick="openAddGoal()">+ Tambah</button></div>`;
    S.tabungan.forEach(g=>{
      const pct=g.target>0?Math.min(100,Math.round((g.saldo/g.target)*100)):0;
      const clr=TIPE_CLR[g.tipe]||'#5B4FE8';
      const ico=TIPE_ICO[g.tipe]||'&#x1F3AF;';
      const sisa=Math.max(0,(+g.target||0)-(+g.saldo||0));
      const dayLeft=g.deadline?Math.max(0,Math.round((new Date(g.deadline)-new Date())/(1000*60*60*24))):-1;
      // Hitung estimasi bulan tercapai berdasarkan rata-rata nabung/bulan
      const relatedTxs=S.txs.filter(t=>_sameId(t.goalId,g.id)&&t.subTipe==='tabungan');
      let estimasiHtml='';
      if(sisa>0&&relatedTxs.length>=2){
        // Hitung bulan unik yang ada transaksi
        const bulanSet=new Set(relatedTxs.map(t=>t.tgl?t.tgl.slice(0,7):''));
        const avgPerBulan=g.saldo/bulanSet.size;
        if(avgPerBulan>0){
          const bulanSisa=Math.ceil(sisa/avgPerBulan);
          const tglEst=addMonthSafe(new Date(),bulanSisa); // FIX Bug#6: estimasi bulan aman
          const estStr=tglEst.toLocaleDateString('id-ID',{month:'short',year:'numeric'});
          estimasiHtml=`<div style="background:${clr}11;border:1px solid ${clr}33;border-radius:9px;padding:8px 10px;margin-top:8px;font-size:12px;color:${clr};display:flex;align-items:center;gap:6px">
            <span style="font-size:14px">⏱️</span>
            <span>Rata-rata <b>${rps(avgPerBulan)}/bln</b> → tercapai ±${bulanSisa} bulan lagi <b>(${estStr})</b></span>
          </div>`;
        }
      } else if(sisa>0&&relatedTxs.length===0){
        estimasiHtml=`<div style="background:var(--surf2);border-radius:9px;padding:7px 10px;margin-top:8px;font-size:12px;color:var(--txt3)">💡 Mulai nabung ke goal ini untuk melihat estimasi waktu tercapai</div>`;
      } else if(sisa<=0){
        estimasiHtml=`<div class="ukp-box-inc" style="border-radius:9px;padding:7px 10px;margin-top:8px;font-size:12px;font-weight:700">🎉 Goal Tercapai!</div>`;
      }
      h+=`<div class="goal-card"><div class="goal-hdr"><div class="goal-ico" style="background:${clr}22">${ico}</div><div style="min-width:0;flex:1"><div class="goal-tit">${esc(g.nama)}</div><div class="goal-typ">${g.tipe}${dayLeft>=0?' &middot; '+dayLeft+' hari lagi':''}</div></div></div>
        <div class="goal-body">
          <div class="goal-nums">
            <div class="gn"><div class="gn-lbl">Terkumpul</div><div class="gn-val">${rps(g.saldo)}</div></div>
            <div class="gn"><div class="gn-lbl">Target</div><div class="gn-val">${rps(g.target)}</div></div>
            <div class="gn"><div class="gn-lbl">Sisa</div><div class="gn-val">${rps(sisa)}</div></div>
            <div class="gn"><div class="gn-lbl">Progress</div><div class="gn-val" style="color:${clr}">${pct}%</div></div>
          </div>
          <div class="gp-bg"><div class="gp-fill" style="width:${pct}%;background:${clr}"></div></div>
          ${estimasiHtml}
          <div class="goal-acts">
            <button class="gbtn gb-p" onclick="updateGoalSaldo(${_jsArg(g.id)})">+ Tabung</button>
            <button class="gbtn gb-d" onclick="delGoal(${_jsArg(g.id)})">Hapus</button>
          </div>
        </div>
      </div>`;
    });
  }

  document.getElementById('tabBody').innerHTML=h;
  if(S.tabungan.length)setTimeout(()=>renderGoalChart(),50);
}

// FIX #5: openAddGoal dengan pilihan tipe yang lebih lengkap termasuk SOS
function openAddGoal(){
  const sh=document.getElementById('genSheet');
  sh.innerHTML=`<div class="sheet-handle"></div>
    <div class="sheet-title">&#x1F3AF; Tambah Goal Tabungan</div>
    <div class="fld"><label>Nama Goal</label><input id="gNama" placeholder="cth: Beli Rumah 2026..." style="width:100%;padding:12px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div>
    <div class="fld" style="margin-top:12px"><label>Kategori / Tipe</label><select id="gTipe" style="width:100%;padding:12px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit;-webkit-appearance:none">
      <option value="sos">&#x1F198; SOS / Dana Darurat</option>
      <option value="rumah">&#x1F3E0; Rumah</option>
      <option value="liburan">&#x2708;&#xFE0F; Liburan</option>
      <option value="kendaraan">&#x1F697; Kendaraan</option>
      <option value="pendidikan">&#x1F4DA; Pendidikan</option>
      <option value="pernikahan">&#x1F48D; Pernikahan</option>
      <option value="pensiun">&#x1F474; Pensiun</option>
      <option value="darurat">&#x1F3E5; Dana Darurat Medis</option>
      <option value="lainnya">&#x1F3AF; Lainnya</option>
    </select></div>
    <div class="r2" style="display:grid;grid-template-columns:1fr 1fr;gap:10px;margin-top:12px">
      <div class="fld"><label>Target (${getCurrencyCfg().sym})</label><input id="gTarget" type="text" placeholder="0" inputmode="decimal" oninput="formatRupiahInput(this)" style="width:100%;padding:12px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div>
      <div class="fld"><label>Deadline (ops.)</label><input id="gDead" type="date" style="width:100%;padding:12px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div>
    </div>
    <div style="display:grid;grid-template-columns:1fr 2fr;gap:9px;margin-top:16px">
      <button class="btn btn-g" onclick="closeSheet('ovGen')">Batal</button>
      <button class="btn btn-p" onclick="saveGoal()">&#x2713; Simpan Goal</button>
    </div>`;
  openSheet('ovGen');
}
function saveGoal(){
  const nama=document.getElementById('gNama').value.trim();
  const tipe=document.getElementById('gTipe').value;
  const target=parseRupiahInput(document.getElementById('gTarget'));
  const deadline=document.getElementById('gDead').value||'';
  if(!nama||!target){toast('Lengkapi nama dan target');return;}
  S.tabungan.push({id:luid(),nama,tipe,target,saldo:0,deadline,updatedAt:Date.now()});
  LS.s('tabungan',S.tabungan);
  closeSheet('ovGen');
  renderTab();
  toast('Goal berhasil dibuat &#x2713;');
}
function updateGoalSaldo(id){
  const goal=S.tabungan.find(g=>_sameId(g.id,id));if(!goal)return;
  const sh=document.getElementById('genSheet');
  sh.innerHTML=`<div class="sheet-handle"></div>
    <div class="sheet-title">&#x1F4B0; Tambah Tabungan</div>
    <div style="text-align:center;padding:10px 0 14px"><div style="font-size:13px;color:var(--txt2)">Goal: <strong>${esc(goal.nama)}</strong></div><div style="font-size:12px;color:var(--txt3);margin-top:3px">Terkumpul: ${rps(goal.saldo)} / ${rps(goal.target)}</div></div>
    <div class="fld"><label>Jumlah Tabungan (${getCurrencyCfg().sym})</label><input id="gSaldoAmt" type="text" placeholder="0" inputmode="decimal" oninput="formatRupiahInput(this)" style="width:100%;padding:12px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div>
    <div style="display:grid;grid-template-columns:1fr 2fr;gap:9px;margin-top:16px">
      <button class="btn btn-g" onclick="closeSheet('ovGen')">Batal</button>
      <button class="btn btn-p" onclick="doUpdateGoalSaldo(${_jsArg(id)})">&#x2713; Tambah</button>
    </div>`;
  openSheet('ovGen');
}
function doUpdateGoalSaldo(id){
  const amt=parseRupiahInput(document.getElementById('gSaldoAmt'));
  if(!amt){toast('Masukkan jumlah');return;}
  const goal=S.tabungan.find(g=>_sameId(g.id,id));
  if(!goal)return;
  goal.saldo=(+goal.saldo||0)+amt;goal.updatedAt=Date.now();
  LS.s('tabungan',S.tabungan);
  closeSheet('ovGen');
  renderTab();
  toast('Tabungan berhasil ditambahkan &#x2713;');
}
function delGoal(id){
  _confirm('Hapus goal ini?', ()=>{
  S.tabungan=S.tabungan.filter(g=>!_sameId(g.id,id));
  LS.s('tabungan',S.tabungan);
  // B2 FIX: bersihkan goalId pada transaksi yang mengacu ke goal yang dihapus
  S.txs.forEach(t=>{if(_sameId(t.goalId,id))delete t.goalId;});
  LS.s('txs',S.txs);
  renderTab();
  toast('Goal dihapus');
  },{},{ icon:'🎯', okLabel:'Hapus Goal', danger:true });
}

// FIX BUG5: openAddTabunganTx tidak lagi bergantung pada kategori bernama 'Tabungan'
function openAddTabunganTx(){
  if(!S.tabungan.length){toast('Buat goal tabungan dulu!');openAddGoal();return;}
  openAdd();
  setType('tabung');
}

function renderGoalChart(){
  if(dChart('chartGoal'))return;
  const sel=document.getElementById('goalChartSelect');
  if(!sel)return;
  const goalId=_idVal(sel.value);
  const goal=S.tabungan.find(g=>_sameId(g.id,goalId));
  if(!goal)return;
  const relatedTxs=S.txs.filter(t=>_sameId(t.goalId,goalId)).sort((a,b)=>_parseLocalDate(a.tgl)-_parseLocalDate(b.tgl));
  const CC=getChartColors();
  const txSum=relatedTxs.reduce((s,t)=>s+(+t.jumlah||0),0);
  const manualBase=Math.max(0,(+goal.saldo||0)-txSum);
  let cumulative=manualBase;
  const labels=[],data=[];
  if(relatedTxs.length===0){
    const ctx=document.getElementById('chartGoal');if(!ctx)return;
    const curVal=+goal.saldo||0;
    try{
      const h=ctx.parentElement?.offsetHeight||160;
      charts['chartGoal']=new Chart(ctx,{type:'line',data:{labels:['Mulai',curVal>0?'Saat Ini':'Target'],datasets:[
        {...mkLineDS('Terkumpul',[0,curVal],CC.tab,ctx,h),borderDash:curVal>0?[]:[6,5]},
        {label:'Target',data:[goal.target,goal.target],borderColor:'#F59E0B',borderDash:[5,5],fill:false,pointRadius:0,borderWidth:2,backgroundColor:'transparent',tension:0},
      ]},options:{responsive:true,maintainAspectRatio:false,animation:{duration:600},plugins:{legend:{labels:{font:{size:10},color:CC.txtColor}},tooltip:{callbacks:{label:c=>' '+c.dataset.label+': '+rp(c.raw)}}},scales:{y:{ticks:{callback:yFmtDef},grid:{color:CC.gridColor}}}}});
    }catch(e){console.error(e);}
    return;
  }
  // Add starting point (sertakan saldo awal/manual bila ada)
  const firstTgl=relatedTxs[0].tgl;
  const startDate=_parseLocalDate(firstTgl);startDate.setDate(startDate.getDate()-1);
  labels.push(startDate.toLocaleDateString('id-ID',{day:'numeric',month:'short'}));data.push(manualBase);
  relatedTxs.forEach(tx=>{
    cumulative+=+tx.jumlah||0;
    labels.push(_parseLocalDate(tx.tgl).toLocaleDateString('id-ID',{day:'numeric',month:'short'}));
    data.push(cumulative);
  });
  const ctx=document.getElementById('chartGoal');if(!ctx)return;
  const pct=goal.target>0?Math.min(100,Math.round((cumulative/goal.target)*100)):0;
  const remaining=Math.max(0,goal.target-cumulative);
  try{
    const h=ctx.parentElement?.offsetHeight||160;
    const targetData=labels.map(()=>goal.target);
    charts['chartGoal']=new Chart(ctx,{
      type:'line',
      data:{labels,datasets:[
        {...mkLineDS('Terkumpul',data,CC.tab,ctx,h),tension:0.3,pointRadius:data.map((_,i)=>i===0||i===data.length-1?5:2),pointBackgroundColor:CC.tab.line,pointBorderColor:'#fff',pointBorderWidth:2},
        {label:'Target',data:targetData,borderColor:'#F59E0B',backgroundColor:'transparent',borderDash:[6,4],fill:false,pointRadius:0,borderWidth:2,tension:0},
      ]},
      options:{
        responsive:true,maintainAspectRatio:false,
        animation:{duration:800,easing:'easeOutCubic'},
        interaction:{mode:'index',intersect:false},
        plugins:{
          legend:{labels:{font:{size:10,weight:'700'},color:CC.txtColor,boxWidth:8,usePointStyle:true,pointStyle:'circle',padding:12}},
          tooltip:{
            backgroundColor:'rgba(17,24,39,0.92)',titleColor:'#F9FAFB',bodyColor:'#D1D5DB',
            padding:12,cornerRadius:12,
            callbacks:{label:c=>' '+c.dataset.label+': '+rp(c.raw)+(c.dataset.label==='Terkumpul'?' ('+Math.min(100,Math.round((c.raw/goal.target)*100))+'%)':'')}
          }
        },
        scales:{
          y:{grid:{color:CC.gridColor},ticks:{callback:yFmtDef,color:CC.txtColor,font:{size:10}},border:{display:false}},
          x:{grid:{display:false},ticks:{color:CC.txtColor,font:{size:9,weight:'600'}},border:{display:false}}
        }
      }
    });
  }catch(e){console.error(e);}
  // Update insight badge di bawah chart (jika ada)
  const insightEl=document.getElementById('chartGoal_insight');
  if(insightEl){
    const txt=pct>=100?'🎉 Goal tercapai!':remaining>0?`Sisa ${rps(remaining)} lagi (${100-pct}%)`:' ';
    const color=pct>=100?'var(--inc)':pct>=70?'var(--p)':'var(--txt2)';
    insightEl.innerHTML=`<span style="color:${color};font-weight:700">${txt}</span>`;
  }
}

// ── MORE (lihat renderMore lengkap di bawah) ──

// ══════════════════════════════════════════════════════
// ── INPUT QUEUE GUARD v40 ─────────────────────────────
// Mencegah input ganda saat sync sedang berjalan.
// Jika user tap Simpan saat transaksi sebelumnya belum
// selesai di-sync, tampilkan notifikasi "Tunggu dulu".
// Setelah sync selesai, tampilkan notifikasi "Silakan
// input berikutnya".
// ══════════════════════════════════════════════════════

let _inputGuardBusy = false;      // true = transaksi sebelumnya masih dalam proses sync
let _inputGuardTimer = null;       // timer untuk auto-reset guard
let _inputGuardCallbacks = [];     // fungsi yang menunggu guard selesai
let _guardToastEl = null;          // referensi elemen notif guard

// Tampilkan notifikasi antrean — lebih informatif dari toast biasa
function _showGuardToast(msg, type){
  // type: 'wait' | 'ready'
  let el = document.getElementById('inputGuardToast');
  if(!el){
    el = document.createElement('div');
    el.id = 'inputGuardToast';
    el.style.cssText = [
      'position:fixed','top:env(safe-area-inset-top,0px)','left:50%',
      'transform:translateX(-50%) translateY(-120px)',
      'z-index:9999','padding:11px 16px','border-radius:14px',
      'font-size:13px','font-weight:700','color:#fff',
      'display:flex','align-items:center','gap:10px',
      'box-shadow:0 8px 28px rgba(0,0,0,.22)',
      'transition:transform .32s cubic-bezier(.34,1.4,.64,1)',
      'width:max-content','min-width:220px','max-width:calc(100vw - 24px)',
      'box-sizing:border-box','pointer-events:none',
      'margin-top:12px','white-space:normal','line-height:1.35',
      'overflow-wrap:anywhere'
    ].join(';');
    document.body.appendChild(el);
  }
  _guardToastEl = el;
  clearTimeout(el._hideTimer);
  if(type === 'wait'){
    el.style.background = 'linear-gradient(135deg,#F59E0B,#D97706)';
    el.innerHTML = `<span style="font-size:18px;flex-shrink:0">⏳</span><div style="flex:1;min-width:0;overflow-wrap:anywhere"><div>${msg}</div><div style="font-size:12px;font-weight:500;opacity:.85;margin-top:2px">Sync sedang berjalan...</div></div>`;
  } else {
    el.style.background = 'linear-gradient(135deg,#059669,#047857)';
    el.innerHTML = `<span style="font-size:18px;flex-shrink:0">✅</span><div style="flex:1;min-width:0;overflow-wrap:anywhere"><div>${msg}</div><div style="font-size:12px;font-weight:500;opacity:.85;margin-top:2px">Tap Simpan untuk input berikutnya</div></div>`;
  }
  el.style.top = document.getElementById('offlineIndicatorBanner')
    ? 'calc(env(safe-area-inset-top,0px) + 52px)'
    : 'env(safe-area-inset-top,0px)';
  el.style.transform = 'translateX(-50%) translateY(12px)';
  // v43 FIX: sembunyikan syncSuccessBadge supaya tidak bertabrakan
  const badge = document.getElementById('syncSuccessBadge');
  if(badge){ clearTimeout(window._syncBadgeTimer); badge.classList.remove('show'); }
  if(type === 'ready'){
    el._hideTimer = setTimeout(()=>{
      el.style.transform = 'translateX(-50%) translateY(-120px)';
    }, 3500);
  }
}

function _hideGuardToast(){
  const el = document.getElementById('inputGuardToast');
  if(el) el.style.transform = 'translateX(-50%) translateY(-120px)';
}

// #10: push berjalan di latar belakang; hanya kabari jika gagal (data sudah aman di lokal)
function _onPushDone(ok){ if(!ok) toast('Tersimpan di HP — sync akan dicoba ulang'); }
// (lama) dipanggil saat sync transaksi selesai
function _onSyncComplete(success, label){
  _inputGuardBusy = false;
  clearTimeout(_inputGuardTimer);
  // Unlock tombol Simpan
  _setSimapnBtnState(false);
  if(success){
    _showGuardToast('Tersimpan! Silakan input transaksi berikutnya 🎉', 'ready');
  } else {
    _showGuardToast('Tersimpan lokal — sync akan dicoba ulang', 'ready');
  }
  // Jalankan callback yang menunggu (jika ada)
  while(_inputGuardCallbacks.length){
    try{ _inputGuardCallbacks.shift()(); }catch(e){}
  }
}

// Lock/unlock tombol Simpan di form transaksi
function _setSimapnBtnState(busy){
  const btn = document.querySelector('#ovTx .btn-row .btn-p');
  if(!btn) return;
  if(busy){
    btn.disabled = true;
    btn.style.opacity = '0.55';
    btn.style.cursor = 'not-allowed';
    btn.innerHTML = `<span style="display:inline-flex;gap:4px;align-items:center"><span class="ai-dot" style="background:#fff!important"></span><span class="ai-dot" style="background:#fff!important"></span><span class="ai-dot" style="background:#fff!important"></span></span> Menyimpan...`;
  } else {
    btn.disabled = false;
    btn.style.opacity = '';
    btn.style.cursor = '';
    btn.innerHTML = '✓ Simpan';
  }
}

// Override cloudPush agar ada callback setelah selesai
// const _origCloudPush = cloudPush; // REMOVED Bug#5: dead code — tidak dipakai
async function cloudPushWithCallback(reason, onDone){
  try{
    await _doPush(reason);
    if(onDone) onDone(true);
  }catch(e){
    if(onDone) onDone(false);
  }
}

// ── SAVE TX (FIX #1 total saldo, FIX #2 validasi saldo, FIX #3 rupiah) ──
// A-01: nominal transaksi lama (yang sedang diedit) yang sudah memengaruhi saldo akun ini.
function _editRefund(akunId){
  if(!editId)return 0;
  const old=S.txs.find(t=>_sameId(t.id,editId));if(!old)return 0;
  const lk=old.linkedId?S.txs.find(t=>_sameId(t.id,old.linkedId)):null;
  return [old,lk].filter(Boolean).reduce((s,t)=>{
    const amt=+t.jumlah||0;
    if(_sameId(t.akun,akunId)){
      if(t.tipe==='pengeluaran'){
        if(!(t.subTipe==='tabungan'&&t.tabungMode==='dalam')) s+=amt;
      } else if(t.tipe==='pemasukan'){
        s-=amt;
      }
    }
    if(t.subTipe==='tabungan'&&t.tabungMode==='pindah'&&t.akunTo&&_sameId(t.akunTo,akunId)){
      s-=amt;
    }
    return s;
  },0);
}
function saveTx(){
  // ── INPUT GUARD: cegah input ganda saat sync berjalan ──
  if(_inputGuardBusy && syncEnabled && DB && ROOM_ID){
    _showGuardToast('Tunggu sebentar — transaksi sebelumnya sedang di-sync', 'wait');
    // Hapus guard toast setelah 3 detik jika user tidak menutup form
    clearTimeout(_inputGuardTimer);
    _inputGuardTimer = setTimeout(()=>{
      // Jika masih busy setelah 5 detik, auto-release guard (fallback)
      if(_inputGuardBusy){ _inputGuardBusy=false; _setSimapnBtnState(false); _hideGuardToast(); }
    }, 5000);
    return;
  }

  const tglEl=document.getElementById('fTgl');
  const jmlEl=document.getElementById('fJml');
  const deskEl=document.getElementById('fDesk');
  const tgl=tglEl.value;
  const jumlah=parseRupiahInput(jmlEl);
  const desk=deskEl.value.trim();
  const kat=_idVal(document.getElementById('fKat').value);
  const akun=_idVal(document.getElementById('fAkun').value);
  const note=document.getElementById('fNote')?.value?.trim()||'';
  const fotoUrl=curFotoB64||document.getElementById('fFotoUrl').value||'';
  const fotoId=fotoUrl?(curFotoB64?'':(document.getElementById('fFotoId').value||'')):'';
  const anggotaEl=document.getElementById('fAnggota');
  const anggotaId=(anggotaEl&&anggotaEl.value?_idVal(anggotaEl.value):null);
  // v42: recurring fields
  const swRec=document.getElementById('swRecurring');
  const isRecurring=swRec&&swRec.classList.contains('on');
  const recurringPeriod=isRecurring?(document.getElementById('fRecurringPeriod')?.value||'bulanan'):null;
  [tglEl,jmlEl,deskEl].forEach(el=>el&&el.classList.remove('fld-err'));
  if(!tgl||!jumlah||!desk){
    const missing=[];
    let firstErr=null;
    if(!jumlah){missing.push('jumlah');jmlEl.classList.add('fld-err');firstErr=firstErr||jmlEl;}
    if(!desk){missing.push('deskripsi');deskEl.classList.add('fld-err');firstErr=firstErr||deskEl;}
    if(!tgl){missing.push('tanggal');tglEl.classList.add('fld-err');firstErr=firstErr||tglEl;}
    [jmlEl,deskEl,tglEl].forEach(el=>{if(el)el.addEventListener('input',()=>el.classList.remove('fld-err'),{once:true});});
    if(firstErr){firstErr.scrollIntoView({block:'center',behavior:'smooth'});setTimeout(()=>{try{firstErr.focus({preventScroll:true});}catch(e){}},120);}
    toast('Lengkapi: '+missing.join(', '));
    return;
  }

  const _finishCloud=(reason,offlineReadyToast)=>{
    if(syncEnabled && DB && ROOM_ID){
      _inputGuardBusy=true;
      _setSimapnBtnState(true);
      clearTimeout(_inputGuardTimer);
      _inputGuardTimer=setTimeout(()=>{
        if(_inputGuardBusy){_inputGuardBusy=false;_setSimapnBtnState(false);_hideGuardToast();}
      },5000);
      cloudPushWithCallback(reason,(ok)=>{_onSyncComplete(ok,reason);_onPushDone(ok);});
    }else{
      showSyncSuccessBadge('✓ Tersimpan');
      if(offlineReadyToast){
        setTimeout(()=>_showGuardToast('Tersimpan! Silakan input transaksi berikutnya 🎉','ready'),200);
      }
    }
  };

  // ── PINDAH AKUN ──
  if(curType==='pindah'){
    const akunTo=_idVal(document.getElementById('fAkunTo')?.value);
    if(!akun||!akunTo||_sameId(akun,akunTo)){toast('Pilih akun asal dan tujuan yang berbeda');return;}
    if(editId){
      const sfE=hitungSaldoEfektif(akun)+_editRefund(akun);
      if(jumlah>sfE){toast('Saldo '+an(akun)+' tidak cukup! Saldo: '+rp(sfE));return;}
      const i1=S.txs.findIndex(t=>_sameId(t.id,editId));
      const oldTx=i1>=0?S.txs[i1]:null;
      if(!oldTx){editId=null;return;}
      const wasPindah=(oldTx.subTipe==='pindah'||oldTx.subTipe==='mutasi');
      const linkedId=wasPindah?oldTx.linkedId:null;
      const i2=linkedId?S.txs.findIndex(t=>_sameId(t.id,linkedId)):-1;
      const nowIso=new Date().toISOString();
      if(wasPindah){
        // Tentukan indeks leg keluar & leg masuk walaupun user mengedit dari sisi masuk
        let outIdx=i1,inIdx=i2;
        if(oldTx.tipe==='pemasukan'&&i2>=0&&S.txs[i2].tipe==='pengeluaran'){
          outIdx=i2;inIdx=i1;
        }
        const outId=S.txs[outIdx].id;
        let inId=inIdx>=0?S.txs[inIdx].id:luid();
        S.txs[outIdx]={...S.txs[outIdx],tgl,jumlah,desk:desk||'Pindah ke '+an(akunTo),kat,akun,note,tipe:'pengeluaran',subTipe:'pindah',tabungMode:'',akunTo:null,linkedId:inId,goalId:null,updatedAt:nowIso};
        if(inIdx>=0){
          S.txs[inIdx]={...S.txs[inIdx],tgl,jumlah,desk:desk||'Pindah dari '+an(akun),kat,akun:akunTo,note,tipe:'pemasukan',subTipe:'pindah',tabungMode:'',akunTo:null,linkedId:outId,goalId:null,updatedAt:nowIso};
        }else{
          S.txs.push({id:inId,tgl,jumlah,desk:desk||'Pindah dari '+an(akun),kat,akun:akunTo,note,tipe:'pemasukan',subTipe:'pindah',linkedId:outId,fotoUrl:'',fotoId:'',updatedAt:nowIso,createdAt:Date.now()});
        }
      }else{
        // Konversi transaksi biasa / tabungan -> pindah (buat pasangan leg masuk)
        if(oldTx.subTipe==='tabungan'&&oldTx.goalId){
          const og=S.tabungan.find(x=>_sameId(x.id,oldTx.goalId));
          if(og){og.saldo=Math.max(0,(+og.saldo||0)-(+oldTx.jumlah||0));LS.s('tabungan',S.tabungan);}
        }
        const idIn=luid();
        S.txs[i1]={...oldTx,tgl,jumlah,desk:desk||'Pindah ke '+an(akunTo),kat,akun,note,tipe:'pengeluaran',subTipe:'pindah',tabungMode:'',akunTo:null,linkedId:idIn,goalId:null,updatedAt:nowIso};
        S.txs.push({id:idIn,tgl,jumlah,desk:desk||'Pindah dari '+an(akun),kat,akun:akunTo,note,tipe:'pemasukan',subTipe:'pindah',linkedId:oldTx.id,fotoUrl:'',fotoId:'',updatedAt:nowIso,createdAt:Date.now()});
      }
      LS.s('txs',S.txs);_clearSaldoCache();closeSheet('ovTx');renderAll();
      toast('✏️ Transfer diperbarui: '+an(akun)+' → '+an(akunTo));editId=null;
    }else{
      const sf=hitungSaldoEfektif(akun);
      if(jumlah>sf){toast('Saldo '+an(akun)+' tidak cukup! Saldo: '+rp(sf));return;}
      const idOut=luid(),idIn=luid();
      S.txs.push({id:idOut,tgl,jumlah,desk:desk||'Pindah ke '+an(akunTo),kat,akun,note,tipe:'pengeluaran',subTipe:'pindah',linkedId:idIn,fotoUrl:'',fotoId:'',updatedAt:new Date().toISOString(),createdAt:Date.now()});
      S.txs.push({id:idIn,tgl,jumlah,desk:desk||'Pindah dari '+an(akun),kat,akun:akunTo,note,tipe:'pemasukan',subTipe:'pindah',linkedId:idOut,fotoUrl:'',fotoId:'',updatedAt:new Date().toISOString(),createdAt:Date.now()});
      LS.s('txs',S.txs);_clearSaldoCache();closeSheet('ovTx');renderAll();
      toast('Pindah berhasil: '+an(akun)+' ke '+an(akunTo));editId=null;
    }
    _finishCloud('pindah',false);
    return;
  }

  // ── NABUNG ──
  if(curType==='tabung'){
    const tMode=window._tabungMode||'dalam';
    const akunTo=tMode==='pindah'?_idVal(document.getElementById('fAkunTo')?.value):null;
    if(tMode==='pindah'){
      if(S.akun.length<2){toast('Tambah minimal 2 akun untuk pindah ke ATM tabungan');return;}
      if(!akun||!akunTo||_sameId(akun,akunTo)){toast('Pilih akun sumber dan akun ATM tabungan tujuan yang berbeda');return;}
    }
    const sf2=hitungSaldoEfektif(akun)+_editRefund(akun);
    if(jumlah>sf2){
      toast(tMode==='dalam'?'Saldo '+an(akun)+' kurang dari '+rp(jumlah)+'! Saldo saat ini: '+rp(sf2):'Saldo '+an(akun)+' tidak cukup! Saldo: '+rp(sf2));
      return;
    }
    const goalSel=document.getElementById('fGoal');
    const goalId=goalSel&&goalSel.value?_idVal(goalSel.value):null;
    const txTab={tgl,jumlah,desk:desk||'Tabungan',kat,akun,akunTo:tMode==='pindah'?akunTo:null,tabungMode:tMode,note,tipe:'pengeluaran',subTipe:'tabungan',tags:getTagsFromForm(),goalId,fotoUrl,fotoId,updatedAt:new Date().toISOString(),createdAt:Date.now()};
    if(editId){
      const i=S.txs.findIndex(t=>_sameId(t.id,editId));
      if(i>=0){
        const oldTx=S.txs[i];
        if(oldTx.goalId){
          const oldGoal=S.tabungan.find(x=>_sameId(x.id,oldTx.goalId));
          if(oldGoal){oldGoal.saldo=Math.max(0,(+oldGoal.saldo||0)-(+oldTx.jumlah||0));LS.s('tabungan',S.tabungan);}
        }
        const orphanId=(oldTx.subTipe==='pindah'||oldTx.subTipe==='mutasi')?oldTx.linkedId:null;
        S.txs[i]={...oldTx,...txTab,linkedId:null,createdAt:oldTx.createdAt||txTab.createdAt};
        if(orphanId){
          LS.delFoto(orphanId);
          S.txs=S.txs.filter(x=>!_sameId(x.id,orphanId));
        }
        if(goalId){const g=S.tabungan.find(x=>_sameId(x.id,goalId));if(g){g.saldo=(+g.saldo||0)+jumlah;LS.s('tabungan',S.tabungan);}}
      }
    }else{
      txTab.id=luid();S.txs.push(txTab);
      if(goalId){const g=S.tabungan.find(x=>_sameId(x.id,goalId));if(g){g.saldo=(+g.saldo||0)+jumlah;LS.s('tabungan',S.tabungan);}}
    }
    LS.s('txs',S.txs);_clearSaldoCache();closeSheet('ovTx');
    renderAll();if(window.NativeBridge&&typeof window.NativeBridge.vibrate==='function')window.NativeBridge.vibrate('success');
    const tabToast=editId?'Tabungan diperbarui':(tMode==='pindah'?'Tabungan dipindahkan ke '+an(akunTo)+' ('+rp(jumlah)+')':tMode==='dalam'?'Tabungan dicatat di '+an(akun)+' ('+rp(jumlah)+')':'Tabungan dicatat '+rp(jumlah));
    toast(tabToast);editId=null;
    _finishCloud('tabung',false);
    return;
  }

  // ── MASUK / KELUAR ──
  if(curType==='keluar'){
    const sf3=hitungSaldoEfektif(akun)+_editRefund(akun);
    if(jumlah>sf3){
      toast('Saldo '+an(akun)+' tidak cukup!');
      const fj=document.getElementById('fJml');fj.style.borderColor='var(--exp)';fj.style.animation='shake .3s';
      setTimeout(()=>{fj.style.borderColor='';fj.style.animation='';},500);return;
    }
  }
  const tipeVal=curType==='masuk'?'pemasukan':curType==='keluar'?'pengeluaran':curType;
  const now = Date.now();
  const tx={tgl,jumlah,desk,kat,akun,note,anggotaId,tipe:tipeVal,tags:getTagsFromForm(),fotoUrl,fotoId,updatedAt:new Date().toISOString(),createdAt:now};
  if(isRecurring){ tx.isRecurring=true; tx.recurringPeriod=recurringPeriod; }
  if(editId){const i=S.txs.findIndex(t=>_sameId(t.id,editId));if(i>=0){
    const old=S.txs[i];
    const extra={};
    if(old.subTipe==='tabungan'&&tx.subTipe!=='tabungan'){
      if(old.goalId){const og=S.tabungan.find(x=>_sameId(x.id,old.goalId));if(og){og.saldo=Math.max(0,(+og.saldo||0)-(+old.jumlah||0));LS.s('tabungan',S.tabungan);}}
      extra.subTipe='';extra.goalId=null;extra.tabungMode='';extra.akunTo=null;
    }
    let orphanId=null;
    if(old.subTipe==='pindah'||old.subTipe==='mutasi'){
      orphanId=old.linkedId||null;
      extra.subTipe='';extra.linkedId=null;
    }
    S.txs[i]={...old,...tx,...extra,createdAt:old.createdAt||tx.createdAt,updatedAt:new Date().toISOString()};
    if(orphanId){
      LS.delFoto(orphanId);
      S.txs=S.txs.filter(x=>!_sameId(x.id,orphanId));
    }
  }}
  else{
    if(!editId&&checkDuplicate(desk,jumlah,tgl)){
      // v44: duplicate warning via toast only — tidak blokir dengan confirm()
    }
    tx.id=luid();S.txs.push(tx);if(typeof ukpPushNotify==='function'){try{ukpPushNotify(tx);}catch(e){}}
  }
  LS.s('txs',S.txs);closeSheet('ovTx');
  haptic(editId?'light':'medium');
  const _wasEdit=!!editId;
  renderAll();
  if(_wasEdit){toast('✏️ Transaksi diperbarui');}
  else{toast('✅ Tersimpan '+rps(jumlah));}
  if(typeof checkBudgetToast==='function')checkBudgetToast(kat,tipeVal);
  if(typeof checkBudgetNotif==='function')checkBudgetNotif();
  editId=null;
  if(!_wasEdit && window.NativeBridge && typeof window.NativeBridge.showNotification === 'function'){
    try{
      const _sign = curType==='masuk' ? '+' : '-';
      NativeBridge.showNotification(
        '✅ Transaksi Dicatat',
        _sign + rps(jumlah) + ' — ' + (desk||'Tanpa deskripsi'),
        'new_transaction',
        false
      );
    }catch(e){ console.warn('[v84] showNotification lokal gagal:', e); }
  }
  _finishCloud('saveTx',true);
}

// ── FORM TX ──
// ═══════════════════════════════════════
// v31 UPGRADES — dari feedback 5 pengguna
// ═══════════════════════════════════════

// [Sari] Filter transaksi per kategori
function showTxKatFilter(chipEl){
  const sh=document.getElementById('genSheet');
  const filterTipeMap={masuk:'pemasukan',keluar:'pengeluaran',tabungan:'tabungan'};
  let katsPool=[...S.kat];
  if(txFilter==='pindah') katsPool=katsPool.filter(k=>k.tipe==='mutasi'||k.tipe==='pindah');
  else if(filterTipeMap[txFilter]) katsPool=katsPool.filter(k=>k.tipe===filterTipeMap[txFilter]);
  const katsSorted=katsPool.sort((a,b)=>a.tipe.localeCompare(b.tipe)||a.nama.localeCompare(b.nama));
  let h=`<div class="sheet-handle"></div>
  <div class="sheet-title">📂 Filter per Kategori</div>
  <div style="display:grid;grid-template-columns:1fr 1fr;gap:8px;max-height:65vh;max-height:65dvh;overflow-y:auto;padding-bottom:8px">
    <div onclick="clearTxKatFilter()" style="padding:11px 14px;border-radius:12px;border:2px solid ${!txKatFilter?'var(--p)':'var(--bdr)'};background:${!txKatFilter?'rgba(49,88,212,.08)':'var(--surf2)'};cursor:pointer;display:flex;align-items:center;gap:8px;font-size:13px;font-weight:700;color:${!txKatFilter?'var(--p)':'var(--txt2)'}">
      <span>🔍</span><span>Semua</span>${!txKatFilter?'<span style="margin-left:auto;color:var(--p)">✓</span>':''}
    </div>`;
  katsSorted.forEach(k=>{
    const isActive=_sameId(txKatFilter,k.id);
    const txCount=S.txs.filter(t=>_sameId(t.kat,k.id)).length;
    if(!txCount)return;
    h+=`<div onclick="applyTxKatFilter(${_jsArg(k.id)})" style="padding:11px 14px;border-radius:12px;border:2px solid ${isActive?'var(--p)':'var(--bdr)'};background:${isActive?'rgba(49,88,212,.08)':'var(--surf2)'};cursor:pointer">
      <div style="display:flex;align-items:center;gap:6px;font-size:13px;font-weight:700;color:${isActive?'var(--p)':'var(--txt)'}">
        <span>${k.ico||'📌'}</span><span style="flex:1">${esc(k.nama)}</span>${isActive?'<span style="color:var(--p)">✓</span>':''}
      </div>
      <div style="font-size:12px;color:var(--txt3);margin-top:3px">${txCount} transaksi</div>
    </div>`;
  });
  h+=`</div>`;
  sh.innerHTML=h;openSheet('ovGen');
}
function applyTxKatFilter(katId){
  txKatFilter=_idVal(katId);
  const chip=document.getElementById('chipKatFilter');
  if(chip){chip.classList.add('on');chip.textContent='📂 '+kn(txKatFilter);}
  closeSheet('ovGen');renderTxList();
}
function clearTxKatFilter(){
  txKatFilter=null;
  const chip=document.getElementById('chipKatFilter');
  if(chip){chip.classList.remove('on');chip.textContent='📂 Kategori';}
  closeSheet('ovGen');renderTxList();
}

// v63: Filter per Akun
function showTxAkunFilter(chipEl){
  const sh=document.getElementById('genSheet');
  const akunList=S.akun||[];
  let h=`<div class="sheet-handle"></div>
  <div class="sheet-title">🏦 Filter per Akun</div>
  <div style="display:grid;grid-template-columns:1fr 1fr;gap:8px;max-height:65vh;max-height:65dvh;overflow-y:auto;padding-bottom:8px">
    <div onclick="clearTxAkunFilter()" style="padding:11px 14px;border-radius:12px;border:2px solid ${!txAkunFilter?'var(--p)':'var(--bdr)'};background:${!txAkunFilter?'rgba(49,88,212,.08)':'var(--surf2)'};cursor:pointer;display:flex;align-items:center;gap:8px;font-size:13px;font-weight:700;color:${!txAkunFilter?'var(--p)':'var(--txt2)'}">
      <span>🔍</span><span>Semua Akun</span>${!txAkunFilter?'<span style="margin-left:auto;color:var(--p)">✓</span>':''}
    </div>`;
  akunList.forEach(a=>{
    const isActive=_sameId(txAkunFilter,a.id);
    const txCount=S.txs.filter(t=>_sameId(t.akun,a.id)||_sameId(t.akunTo,a.id)).length;
    if(!txCount)return;
    const ico=a.ico||'🏦';
    const saldo=hitungSaldoEfektif(a.id);
    h+=`<div onclick="applyTxAkunFilter(${_jsArg(a.id)})" style="padding:11px 14px;border-radius:12px;border:2px solid ${isActive?'var(--p)':'var(--bdr)'};background:${isActive?'rgba(49,88,212,.08)':'var(--surf2)'};cursor:pointer">
      <div style="display:flex;align-items:center;gap:6px;font-size:13px;font-weight:700;color:${isActive?'var(--p)':'var(--txt)'}">
        <span>${ico}</span><span style="flex:1;overflow:hidden;text-overflow:ellipsis;white-space:nowrap">${esc(a.nama)}</span>${isActive?'<span style="color:var(--p)">✓</span>':''}
      </div>
      <div style="font-size:12px;color:var(--txt3);margin-top:3px">${txCount} transaksi · ${rp(saldo)}</div>
    </div>`;
  });
  h+=`</div>`;
  sh.innerHTML=h;openSheet('ovGen');
}
function applyTxAkunFilter(akunId){
  txAkunFilter=_idVal(akunId);
  const chip=document.getElementById('chipAkunFilter');
  const a=S.akun.find(x=>_sameId(x.id,txAkunFilter));
  if(chip){chip.classList.add('on');chip.textContent=(a?((a.ico||'🏦')+' '+a.nama):'🏦 Akun');}
  closeSheet('ovGen');renderTxList();
}
function clearTxAkunFilter(){
  txAkunFilter=null;
  const chip=document.getElementById('chipAkunFilter');
  if(chip){chip.classList.remove('on');chip.textContent='🏦 Akun';}
  closeSheet('ovGen');renderTxList();
}

// Pemetaan kategori otomatis berdasarkan kata kunci deskripsi, aturan pengguna & riwayat
const _KAT_KW_RULES={
  pengeluaran:[
    [/\b(parkir|tol|e-?toll|etoll|flazz parkir)\b/,/parkir|tol/],
    [/\b(servis|service|bengkel|ganti oli|\boli\b|tambal ban|cuci motor|cuci mobil|sparepart|tukang|perbaikan|reparasi)\b/,/perbaikan|servis/],
    [/\b(bensin|pertalite|pertamax|solar|shell|spbu|ojek|ojol|gojek|goride|gocar|grab(?!food)|maxim|indrive|taksi|taxi|busway|transjakarta|mrt|lrt|krl|commuter|kereta|kai|pesawat|angkot|transport)\b/,/transport|bensin/],
    [/\b(pulsa|kuota|paket data|isi ulang|telkomsel|indosat|axis|smartfren|by\.u)\b/,/pulsa|data/],
    [/\b(wifi|internet|indihome|biznet|myrepublic|firstmedia|tv kabel)\b/,/internet|tv/],
    [/\b(netflix|spotify|youtube|disney|vidio|viu|apple one|icloud|chatgpt|canva|prime|langganan|subscription)\b/,/streaming|langganan/],
    [/\b(listrik|pln|token|pdam|air pam|lpg|elpiji|tagihan|bpjs|pajak|pbb|stnk|samsat|iuran|ipl|retribusi)\b/,/tagihan|utilitas/],
    [/\b(obat|dokter|apotek|kimia farma|k24|halodoc|klinik|rumah sakit|puskesmas|vitamin|suplemen|berobat|periksa|checkup)\b/,/kesehatan|obat/],
    [/\b(asuransi|premi|allianz|prudential|manulife|axa)\b/,/asuransi/],
    [/\b(cicilan|kpr|angsuran|kredit|paylater|spaylater|kredivo|akulaku|leasing|tenor)\b/,/cicilan|kpr/],
    [/\b(sedekah|zakat|infaq|infak|donasi|wakaf|yatim|amal|sumbangan|kitabisa)\b/,/sedekah|zakat/],
    [/\b(masjid|mushola|gereja|ibadah|kajian|umroh|haji|qurban|kurban|pengajian)\b/,/ibadah/],
    [/\b(popok|diapers|pampers|susu anak|susu bayi|mainan|bayi|balita)\b/,/keluarga|anak/],
    [/\b(sekolah|spp|kuliah|ukt|uang gedung|buku|\bles\b|kursus|bimbel|ruangguru|alat tulis|atk|seragam)\b/,/pendidikan/],
    [/\b(salon|barber|potong rambut|cukur|skincare|facial|spa|pijat|massage|sabun|sampo|shampoo|deodorant|parfum|kosmetik|makeup|perawatan)\b/,/perawatan/],
    [/\b(baju|kaos|kemeja|celana|jeans|sepatu|sandal|jaket|hoodie|topi|hijab|kerudung|gamis|fashion|uniqlo|pakaian)\b/,/pakaian|fashion/],
    [/\b(gym|fitness|olahraga|futsal|badminton|bulutangkis|renang|lari|yoga|pilates|sepeda|padel|tenis)\b/,/olahraga|fitness/],
    [/\b(bioskop|xxi|cgv|cinepolis|nonton|game|steam|mlbb|valorant|topup game|wisata|liburan|hotel|staycation|karaoke|konser|hiburan)\b/,/hiburan/],
    [/\b(shopee|tokopedia|tokped|lazada|blibli|bukalapak|tiktok shop|zalora|ongkir|belanja online)\b/,/online/],
    [/\b(kopi|coffee|kenangan|janji jiwa|fore|starbucks|tuku|point coffee|\bteh\b|boba|mixue|chatime|makan|minum|nasi|bakso|\bmie\b|soto|sate|ayam|geprek|warteg|padang|pecel|sarapan|makan siang|makan malam|lunch|dinner|jajan|snack|cemilan|kue|roti|martabak|seblak|gofood|grabfood|shopeefood|resto|warung|cafe|kafe|kantin|es krim|gelato|minuman)\b/,/makan|minum/],
    [/\b(indomaret|alfamart|alfamidi|superindo|hypermart|lottemart|transmart|pasar|sembako|beras|minyak goreng|telur|sayur|buah|galon|aqua|minimarket|supermarket|toko|kelontong|belanja)\b/,/offline|belanja/],
  ],
  pemasukan:[
    [/\b(gaji|gajian|upah|payroll|slip gaji)\b/,/gaji|upah/],
    [/\b(bonus|thr|rapel|insentif|tunjangan|lembur)\b/,/bonus|thr/],
    [/\b(freelance|proyek|project|jasa|desain|coding|konsultasi|klien|client)\b/,/freelance|jasa/],
    [/\b(dividen|bunga|kupon|reksadana|saham|obligasi|deposito|profit|cuan|investasi)\b/,/investasi|dividen/],
    [/\b(sewa|kontrakan|\bkos\b|kost|rent)\b/,/sewa/],
    [/\b(jual|terjual|laku|penjualan|pembeli|preloved)\b/,/penjualan/],
    [/\b(komisi|referral|affiliate|cashback)\b/,/komisi|referral/],
    [/\b(hadiah|kiriman|dikasih|diberi|angpao|transfer masuk|rejeki|gift)\b/,/hadiah|kiriman/],
    [/\b(ngajar|mengajar|\bles\b|privat|tutor|mentor|honor)\b/,/mengajar|les/],
    [/\b(usaha|dagang|omzet|orderan|pelanggan)\b/,/bisnis|usaha/],
    [/\b(subsidi|bansos|bantuan|blt|beasiswa|klaim|reimburse)\b/,/subsidi|bansos/],
    [/\b(panen|pertanian|kebun|sawah|hasil bumi)\b/,/pertanian/],
  ],
  tabungan:[
    [/\b(darurat|emergency|cadangan|jaga-jaga)\b/,/darurat/],
    [/\b(rumah|dp|properti|tanah|renovasi|apartemen)\b/,/rumah/],
    [/\b(liburan|travel|wisata|jalan-jalan|trip|umroh)\b/,/liburan/],
    [/\b(pendidikan|sekolah|kuliah|beasiswa|uang pangkal)\b/,/pendidikan/],
    [/\b(kendaraan|mobil|motor|vespa)\b/,/kendaraan/],
    [/\b(nikah|pernikahan|wedding|lamaran|mahar)\b/,/nikah/],
    [/\b(lebaran|hari raya|idul fitri|idul adha|qurban|kurban|natal)\b/,/hari raya/],
    [/\b(modal|usaha|bisnis)\b/,/modal/],
    [/\b(pensiun|hari tua|dana tua)\b/,/pensiun/],
    [/\b(investasi|reksadana|saham|emas|antam|obligasi|bibit|pluang|ajaib)\b/,/investasi/],
  ]
};
function _autoKatHasKw(lowText,kw){
  const k=String(kw||'').trim().toLowerCase();
  if(k.length<2)return false;
  if(k.length<=3){
    const re=new RegExp('(?:^|[^a-z0-9])'+k.replace(/[.*+?^${}()|[\]\\]/g,'\\$&')+'(?:$|[^a-z0-9])');
    return re.test(lowText);
  }
  return lowText.includes(k);
}
function matchKatByDesk(desk,formTipe){
  if(S.config&&S.config.autoKat===false)return null;
  const raw=String(desk||'').trim();
  if(raw.length<2)return null;
  const low=raw.toLowerCase().replace(/\s+/g,' ');
  const katTipe=formTipe==='tabung'?'tabungan':formTipe==='masuk'?'pemasukan':'pengeluaran';
  const pool=(S.kat||[]).filter(k=>k.tipe===katTipe||(!k.tipe&&katTipe==='pengeluaran'));
  if(!pool.length)return null;

  // 1. Aturan kata kunci buatan pengguna (prioritas tertinggi)
  const rules=(S.config&&Array.isArray(S.config.katRules))?S.config.katRules:[];
  for(const r of rules){
    const target=pool.find(k=>_sameId(k.id,r.katId));
    if(!target)continue;
    const kws=String(r.keywords||'').split(/[,;\n]+/).map(s=>s.trim()).filter(s=>s.length>=2);
    const hitKw=kws.find(kw=>_autoKatHasKw(low,kw));
    if(hitKw)return{katId:target.id,kat:target,source:'rule',label:'Aturan "'+hitKw+'"'};
  }

  // 2. Belajar dari riwayat transaksi yang sudah pernah dicatat
  const lowWords=low.split(/[^a-z0-9]+/).filter(w=>w.length>=4);
  const scores={};
  (S.txs||[]).forEach(t=>{
    if(!t||!t.desk||!t.kat)return;
    const isTab=t.subTipe==='tabungan';
    const isMut=t.subTipe==='pindah'||t.subTipe==='mutasi';
    if(katTipe==='tabungan'&&!isTab)return;
    if(katTipe==='pemasukan'&&(isTab||isMut||t.tipe!=='pemasukan'))return;
    if(katTipe==='pengeluaran'&&(isTab||isMut||t.tipe!=='pengeluaran'))return;
    const target=pool.find(k=>_sameId(k.id,t.kat));
    if(!target)return;
    const td=String(t.desk).trim().toLowerCase().replace(/\s+/g,' ');
    let pts=0;
    if(td===low)pts=10;
    else if(low.length>=3&&td.length>=3&&(td.includes(low)||low.includes(td)))pts=4;
    else if(lowWords.length){
      const tdWords=td.split(/[^a-z0-9]+/).filter(w=>w.length>=4);
      const overlap=lowWords.filter(w=>tdWords.includes(w)).length;
      if(overlap>0)pts=overlap*2;
    }
    if(pts>0){
      const key=String(target.id);
      scores[key]=(scores[key]||0)+pts;
    }
  });
  const bestHist=Object.entries(scores).sort((a,b)=>b[1]-a[1])[0];
  if(bestHist&&bestHist[1]>=4){
    const target=pool.find(k=>String(k.id)===bestHist[0]);
    if(target)return{katId:target.id,kat:target,source:'history',label:'Riwayat transaksi'};
  }

  // 3. Kamus kata kunci bawaan
  const dict=_KAT_KW_RULES[katTipe]||[];
  for(const [kwRe,nmRe] of dict){
    if(!kwRe.test(low))continue;
    const hit=pool.find(k=>nmRe.test(String(k.nama||'').toLowerCase()));
    if(hit)return{katId:hit.id,kat:hit,source:'keyword',label:'Kata kunci otomatis'};
  }

  // 4. Cocokkan langsung dengan nama kategori
  const toks=low.split(/[^a-z0-9]+/).filter(w=>w.length>=3);
  for(const k of pool){
    const nm=String(k.nama||'').toLowerCase();
    if(toks.some(w=>nm.includes(w)))return{katId:k.id,kat:k,source:'name',label:'Sesuai nama kategori'};
  }
  return null;
}
function _hideAutoKatHint(){
  const h=document.getElementById('autoKatHint');
  if(h)h.style.display='none';
}
function autoMatchFormKat(deskVal){
  if(editId||window._katManualPicked||curType==='pindah'){
    if(!deskVal||String(deskVal).trim().length<2)_hideAutoKatHint();
    return null;
  }
  const m=matchKatByDesk(deskVal,curType);
  if(!m){_hideAutoKatHint();return null;}
  const katSel=document.getElementById('fKat');
  if(katSel&&[...katSel.options].some(o=>_sameId(o.value,m.katId))){
    katSel.value=String(m.katId);
    const h=document.getElementById('autoKatHint');
    if(h){
      h.style.display='block';
      h.innerHTML=`✨ Otomatis: ${esc(ki(m.katId))} ${esc(m.kat.nama)} <span style="color:var(--txt3);font-weight:500">· ${esc(m.label)}</span>`;
    }
    showBudgetHint();
    return m;
  }
  _hideAutoKatHint();
  return null;
}

// [Sari] Autocomplete deskripsi dari histori transaksi
function _closeDeskSuggest(){
  const list=document.getElementById('deskSuggestList');
  const inp=document.getElementById('fDesk');
  if(list)list.style.display='none';
  if(inp)inp.setAttribute('aria-expanded','false');
  window._deskSugIdx=-1;
}
function _deskSuggestKey(e){
  const list=document.getElementById('deskSuggestList');
  if(!list||list.style.display==='none')return true;
  const opts=[...list.querySelectorAll('.sug-opt')];
  if(!opts.length)return true;
  if(e.key==='ArrowDown'){
    e.preventDefault();
    window._deskSugIdx=((window._deskSugIdx??-1)+1)%opts.length;
    opts.forEach((o,i)=>o.classList.toggle('on',i===window._deskSugIdx));
    opts[window._deskSugIdx].scrollIntoView({block:'nearest'});
    return false;
  }
  if(e.key==='ArrowUp'){
    e.preventDefault();
    window._deskSugIdx=((window._deskSugIdx??0)-1+opts.length)%opts.length;
    opts.forEach((o,i)=>o.classList.toggle('on',i===window._deskSugIdx));
    opts[window._deskSugIdx].scrollIntoView({block:'nearest'});
    return false;
  }
  if(e.key==='Enter'&&window._deskSugIdx>=0&&window._deskSugIdx<opts.length){
    e.preventDefault();
    _pickSuggest(window._deskSugIdx);
    return false;
  }
  if(e.key==='Escape'){
    e.preventDefault();
    e.stopPropagation();
    _closeDeskSuggest();
    return false;
  }
  return true;
}
function showDeskSuggest(inp){
  autoMatchFormKat(inp?inp.value:'');
  const q=inp.value.trim().toLowerCase();
  const list=document.getElementById('deskSuggestList');
  if(!list)return;
  if(q.length<2){_closeDeskSuggest();return;}
  // Kumpulkan deskripsi unik dari histori, urutkan by frekuensi
  const freq={};
  S.txs.forEach(t=>{if(t.desk&&t.desk.toLowerCase().includes(q))freq[t.desk]=(freq[t.desk]||0)+1;});
  const matches=Object.entries(freq).sort((a,b)=>b[1]-a[1]).slice(0,6).map(([d])=>d);
  if(!matches.length){_closeDeskSuggest();return;}
  list.style.display='block';
  inp.setAttribute('aria-expanded','true');
  window._deskSuggestions=matches;
  window._deskSugIdx=-1;
  list.innerHTML=matches.map((d,i)=>`<div class="sug-opt" role="option" onclick="_pickSuggest(${i})" style="padding:10px 14px;font-size:13px;color:var(--txt);cursor:pointer;border-bottom:1px solid var(--bdr);display:flex;align-items:center;gap:8px"><span style="color:var(--txt3);font-size:12px">🕐</span>${esc(d)}</div>`).join('');
  // Tap outside to close
  if(!window._deskSugBound){
    window._deskSugBound=true;
    document.addEventListener('click',function(e){
      const l=document.getElementById('deskSuggestList'),f=document.getElementById('fDesk');
      if(l&&l.style.display!=='none'&&!l.contains(e.target)&&e.target!==f)_closeDeskSuggest();
    });
  }
}
function _pickSuggest(idx){
  const desk=(window._deskSuggestions||[])[idx];
  if(!desk)return;
  const inp=document.getElementById('fDesk');
  if(inp)inp.value=desk;
  _closeDeskSuggest();
  autoMatchFormKat(desk);
  showBudgetHint();
}
function pickDeskSuggest(desk,el){
  const inp=document.getElementById('fDesk');
  if(inp)inp.value=desk;
  _closeDeskSuggest();
  autoMatchFormKat(desk);
  showBudgetHint();
}

// [Sari] Tampilkan sisa budget saat kategori dipilih
function showBudgetHint(){
  const hint=document.getElementById('budgetHint');
  if(!hint)return;
  if(curType==='pindah'){hint.style.display='none';return;}
  const katId=_idVal(document.getElementById('fKat')?.value);
  if(!katId){hint.style.display='none';return;}
  // v31 fix: budget disimpan sebagai bud.amount (bukan bud.limit)
  const bud=(S.budget||[]).find(b=>_sameId(b.katId,katId));
  if(!bud||!bud.amount){hint.style.display='none';return;}
  const cur=getCurrentCycleMY();
  const mn=txMonth(cur.m,cur.y);
  const terpakai=mn.filter(t=>_sameId(t.kat,katId)&&isRealExpense(t)).reduce((s,t)=>s+(+t.jumlah),0);
  const sisa=bud.amount-terpakai;
  const pct=bud.amount>0?Math.round((terpakai/bud.amount)*100):0;
  const ok=sisa>0;
  hint.style.display='block';
  hint.className=ok?'dk-hint-ok':'dk-hint-err';
  hint.style.background='';hint.style.color='';
  hint.innerHTML=ok
    ? `💚 Sisa budget: <strong>${rps(sisa)}</strong> (${pct}% terpakai)`
    : `⚠️ Budget <strong>${esc(kn(katId))}</strong> sudah habis! Lebih ${rps(Math.abs(sisa))}`;
}

// [Maya] UNDO/EDIT cepat 6 detik setelah simpan transaksi


// [Budi] Warning saldo minus di home
function renderSaldoMinusWarning(){
  if(S.config&&S.config.saldoWarning===false)return'';
  // v31 fix: akun kredit boleh minus (sifat kartu kredit)
  const minus=S.akun.filter(a=>a.tipe!=='kredit'&&hitungSaldoEfektif(a.id)<0);
  if(!minus.length)return'';
  const firstId=minus[0].id;
  return`<div class="saldo-minus-warn" style="margin:12px 14px 10px;background:linear-gradient(135deg,#FFF0F0,#FFE0E3);border:1.5px solid #F0455A;border-radius:14px;padding:12px 14px;display:flex;align-items:center;flex-wrap:wrap;gap:10px;box-sizing:border-box;overflow:hidden">
    <div style="font-size:24px;flex-shrink:0">🚨</div>
    <div style="flex:1 1 160px;min-width:0;overflow-wrap:anywhere">
      <div style="font-size:12px;font-weight:800;color:#C0203A">Saldo Minus!</div>
      <div style="font-size:12px;color:#C0203A;margin-top:2px;line-height:1.4">${minus.map(a=>`<span>${esc(a.nama)}: ${rps(hitungSaldoEfektif(a.id))}</span>`).join(' · ')}</div>
    </div>
    <button class="tgt44" onclick="event.stopPropagation();showAkun();setTimeout(()=>showRekonSaldo(${_jsArg(firstId)}),300)" style="background:#F0455A;border:none;border-radius:10px;color:#fff;font-size:12px;font-weight:800;padding:7px 10px;cursor:pointer;font-family:inherit;white-space:nowrap;flex-shrink:0">⚖️ Sesuaikan</button>
  </div>`;
}

// [Maya] Reminder belum catat hari ini
function renderHariIniReminder(mn){
  const todayTxs=mn.filter(t=>t.tgl===today());
  if(todayTxs.length>0)return'';
  const hour=new Date().getHours();
  if(hour<8)return''; // Pagi buta tidak perlu reminder
  return`<div class="dk-warn-box" style="margin:0 14px 10px;border-radius:14px;padding:11px 14px;display:flex;align-items:center;gap:10px;cursor:pointer;box-sizing:border-box;overflow:hidden" onclick="openAdd()">
    <div style="font-size:22px;flex-shrink:0">📝</div>
    <div style="flex:1;min-width:0;overflow-wrap:anywhere">
      <div style="font-size:12px;font-weight:800">Belum ada catatan hari ini</div>
      <div class="dk-warn-box-sub" style="font-size:12px;margin-top:1px">Tap untuk catat transaksi sekarang</div>
    </div>
    <div style="background:#F59E0B;color:#fff;border-radius:8px;padding:5px 10px;font-size:12px;font-weight:800;white-space:nowrap;flex-shrink:0">+ Catat</div>
  </div>`;
}

function setTabungMode(mode){
  const m=(mode==='pindah'||mode==='keluar')?mode:'dalam';
  window._tabungMode=m;
  const d=document.getElementById('tmDalam'),p=document.getElementById('tmPindah'),k=document.getElementById('tmKeluar');
  if(d)d.className='tt-btn'+(m==='dalam'?' tt-t':'');
  if(p)p.className='tt-btn'+(m==='pindah'?' tt-t':'');
  if(k)k.className='tt-btn'+(m==='keluar'?' tt-t':'');
  const hint=document.getElementById('tabungModeHint');
  if(hint){
    hint.textContent=m==='dalam'
      ?'💡 Uang tetap tersimpan di dalam rekening/ATM ini (saldo akun tidak berkurang).'
      :m==='pindah'
      ?'💡 Pindahkan dana dari akun sumber ke rekening/ATM tabungan lain.'
      :'💡 Catat uang keluar ke celengan/tabungan di luar aplikasi (saldo akun berkurang).';
  }
  if(curType==='tabung'){
    const mutRow=document.getElementById('mutasiToRow');
    if(mutRow)mutRow.style.display=m==='pindah'?'block':'none';
    const mutLbl=document.getElementById('mutasiToLbl');
    if(mutLbl)mutLbl.innerHTML=m==='pindah'
      ?'Ke Akun Tabungan Tujuan <span style="font-size:12px;color:var(--txt3);font-weight:500">💡 Contoh: Neo Bank / SeaBank / Rekening Tabungan</span>'
      :'Ke Akun Tujuan <span style="font-size:12px;color:var(--txt3);font-weight:500">💡 Misal: tarik tunai BCA → pilih Kas Tunai</span>';
    const akunLabel=document.querySelector('#fAkun')?.closest('.fld')?.querySelector('label');
    if(akunLabel)akunLabel.textContent=m==='pindah'?'Dari Akun (Sumber)':m==='dalam'?'Simpan di Akun / ATM':'Ambil dari Akun';
    if(m==='pindah'){
      const curSrc=_idVal(document.getElementById('fAkun')?.value);
      populateTxAkunTo(null,curSrc);
    }
  }
}
function setType(t){
  curType=t;
  const bi=document.getElementById('btnI'),be=document.getElementById('btnE'),bt=document.getElementById('btnT'),bm=document.getElementById('btnM');
  if(bi)bi.className='tt-btn'+(t==='masuk'?' tt-i':'');
  if(be)be.className='tt-btn'+(t==='keluar'?' tt-e':'');
  if(bt)bt.className='tt-btn'+(t==='tabung'?' tt-t':'');
  if(bm)bm.className='tt-btn'+(t==='pindah'?' tt-m':'');
  const tmRow=document.getElementById('tabungModeRow');
  if(tmRow)tmRow.style.display=t==='tabung'?'block':'none';
  const curTMode=t==='tabung'?(window._tabungMode||'dalam'):'';
  const showToRow=(t==='pindah')||(t==='tabung'&&curTMode==='pindah');
  const mutRow=document.getElementById('mutasiToRow');if(mutRow)mutRow.style.display=showToRow?'block':'none';
  const mutLbl=document.getElementById('mutasiToLbl');
  if(mutLbl){
    mutLbl.innerHTML=(t==='tabung'&&curTMode==='pindah')
      ?'Ke Akun Tabungan Tujuan <span style="font-size:12px;color:var(--txt3);font-weight:500">💡 Contoh: Neo Bank / SeaBank / Rekening Tabungan</span>'
      :'Ke Akun Tujuan <span style="font-size:12px;color:var(--txt3);font-weight:500">💡 Misal: tarik tunai BCA → pilih Kas Tunai</span>';
  }
  // v30: ubah label "Akun" menjadi "Dari Akun" saat mode pindah
  const akunLabel=document.querySelector('#fAkun')?.closest('.fld')?.querySelector('label');
  if(akunLabel){
    akunLabel.textContent=t==='pindah'?'Dari Akun (Sumber)':t==='tabung'?(curTMode==='pindah'?'Dari Akun (Sumber)':curTMode==='dalam'?'Simpan di Akun / ATM':'Ambil dari Akun'):'Akun';
  }
  if(t==='tabung')setTabungMode(curTMode);
  populateTxSelects(t);
  if(!editId&&t!=='pindah'){
    window._katManualPicked=false;
    const dVal=document.getElementById('fDesk')?.value||'';
    autoMatchFormKat(dVal);
  }else if(t==='pindah'){
    _hideAutoKatHint();
  }
  // Refresh anggotaRow: hanya tampil saat tipe keluar
  const ar=document.getElementById('anggotaRow');
  if(ar){
    const curSelId=document.getElementById('fAnggota')?.value||null;
    ar.innerHTML=getAnggotaOptions(curSelId?_idVal(curSelId):null);
  }
}
function populateTxAkunTo(selTo,exId){
  const s=document.getElementById('fAkunTo');if(!s)return;
  const availableAkun=S.akun.filter(a=>!_sameId(a.id,exId));
  // v30: Default ke Kas Tunai saat pindah biasa, atau bank/rekening saat nabung pindah
  let defaultId=selTo;
  if(!defaultId){
    if(curType==='tabung'){
      const tabAkun=availableAkun.find(a=>a.tipe==='bank'||a.nama.toLowerCase().includes('tabung')||a.nama.toLowerCase().includes('neo')||a.nama.toLowerCase().includes('bank'));
      defaultId=(tabAkun||availableAkun[0])?.id;
    }else{
      const kasAkun=availableAkun.find(a=>a.tipe==='kas'||a.nama.toLowerCase().includes('kas')||a.nama.toLowerCase().includes('tunai'));
      if(kasAkun)defaultId=kasAkun.id;
      else defaultId=availableAkun[0]?.id;
    }
  }
  s.innerHTML=availableAkun.map(a=>{
    const isKas=a.tipe==='kas'||a.nama.toLowerCase().includes('kas')||a.nama.toLowerCase().includes('tunai');
    const label=isKas?'💵 '+esc(a.nama):esc(a.nama);
    return '<option value="'+esc(String(a.id))+'"'+(_sameId(a.id,defaultId)?' selected':'')+'>'+label+' ('+rps(hitungSaldoEfektif(a.id))+')</option>';
  }).join('');
}
function populateTxSelects(tipe,selKat,selAkun,selAkunTo){
  // BUG1 FIX: tipe 'tabung' sekarang pakai kategori tipe:'tabungan' tersendiri
  const katTipe=tipe==='tabung'?'tabungan':tipe==='pindah'?'pengeluaran':tipe==='masuk'?'pemasukan':'pengeluaran';
  const kats=S.kat.filter(k=>k.tipe===katTipe);
  const katSel=document.getElementById('fKat');
  // Rebuild options, then select matching id or default to first item
  katSel.innerHTML=kats.map(k=>`<option value="${esc(String(k.id))}">${ki(k.id)} ${esc(k.nama)}</option>`).join('');
  // Only apply selKat if it belongs to the correct tipe; otherwise default to first
  const validKat=selKat&&kats.find(k=>_sameId(k.id,selKat));
  katSel.value=validKat?String(validKat.id):(kats[0]?.id!==undefined?String(kats[0].id):'');

  // Jika tipe tabungan: tampilkan goal selector
  if(tipe==='tabung'){
    document.getElementById('goalSelectionRow').style.display='block';
    if(!S.tabungan.length){
      // Belum ada goal — arahkan buat goal dulu
      document.getElementById('fGoal').innerHTML=`<option value="">-- Belum ada goal --</option>`;
      // Tampilkan hint buat goal
      const goalRow=document.getElementById('goalSelectionRow');
      if(goalRow&&!goalRow.querySelector('.goal-hint-cta')){
        const hint=document.createElement('div');
        hint.className='goal-hint-cta';
        hint.style.cssText='margin-top:8px;padding:10px 14px;background:rgba(var(--prgb),.08);border-radius:10px;border:1px solid var(--bdr2);display:flex;align-items:center;gap:10px;cursor:pointer';
        hint.innerHTML=`<span style="font-size:18px">🎯</span><div style="flex:1"><div style="font-size:12px;font-weight:800;color:var(--p)">Buat Goal Dulu</div><div style="font-size:12px;color:var(--txt3);margin-top:1px">Nabung perlu tujuan — buat goal tabungan sekarang</div></div><span style="color:var(--p);font-size:16px">›</span>`;
        hint.onclick=()=>{closeSheet('ovTx');setTimeout(()=>{goTab('tab');setTimeout(()=>openAddGoal(),200);},100);};
        goalRow.appendChild(hint);
      }
    } else {
      document.getElementById('fGoal').innerHTML='<option value="">(Tanpa goal)</option>'+S.tabungan.map(g=>`<option value="${esc(String(g.id))}">${esc(g.nama)} (${rps(g.saldo)}/${rps(g.target)})</option>`).join('');
      // Hapus hint kalau ada
      document.getElementById('goalSelectionRow').querySelector('.goal-hint-cta')?.remove();
    }
    const onKatManualChange=()=>{window._katManualPicked=true;_hideAutoKatHint();showBudgetHint();};
    katSel.onchange=onKatManualChange;
  } else {
    document.getElementById('goalSelectionRow').style.display='none';
    katSel.onchange=()=>{window._katManualPicked=true;_hideAutoKatHint();showBudgetHint();};
  }
  const akunSel=document.getElementById('fAkun');
  // v30: Saat mode pindah, default akun ASAL ke bank/e-wallet (bukan kas tunai)
  // supaya Kas Tunai otomatis tersedia di dropdown TUJUAN
  let defaultAkunAsal=selAkun;
  if((tipe==='pindah'||(tipe==='tabung'&&window._tabungMode==='pindah'))&&!selAkun){
    const bankAkun=S.akun.find(a=>a.tipe==='bank'||a.tipe==='e-wallet'||a.tipe==='kredit');
    if(bankAkun)defaultAkunAsal=bankAkun.id;
    else defaultAkunAsal=S.akun[0]?.id;
  }
  akunSel.innerHTML=S.akun.map(a=>{const rs=hitungSaldoEfektif(a.id);return`<option value="${esc(String(a.id))}" ${_sameId(a.id,defaultAkunAsal||selAkun)?'selected':''}>${esc(a.nama)} (${rps(rs)})</option>`;}).join('');
  akunSel.onchange=()=>{if(curType==='pindah'||(curType==='tabung'&&window._tabungMode==='pindah'))populateTxAkunTo(null,_idVal(akunSel.value));};
  if(tipe==='pindah'||(tipe==='tabung'&&window._tabungMode==='pindah'))populateTxAkunTo(selAkunTo,defaultAkunAsal||selAkun||S.akun[0]?.id);
  // v31: tampilkan sisa budget sesuai kat terpilih
  setTimeout(showBudgetHint,50);
}
function openAddWithType(type,prefillAkunId){
  openAdd();
  setTimeout(()=>{
    setType(type);
    if(prefillAkunId!==undefined&&prefillAkunId!==null){
      const akEl=document.getElementById('fAkun');
      if(akEl){
        akEl.value=String(prefillAkunId);
        if(curType==='pindah'||(curType==='tabung'&&window._tabungMode==='pindah')){
          populateTxAkunTo(null,_idVal(akEl.value));
        }
      }
    }
  },50);
}

function _collapseAdvFields(){
  const af=document.getElementById('advFields');
  const btn=document.getElementById('advToggleBtn');
  const ico=document.getElementById('advToggleIco');
  const lbl=document.getElementById('advToggleLbl');
  if(af) af.style.display='none';
  if(ico) ico.textContent='＋';
  if(lbl) lbl.textContent='Catatan, Tag, Berulang, Foto';
  if(btn){btn.style.borderStyle='dashed';btn.style.color='var(--txt3)';}
}
function _expandAdvFields(){
  const af=document.getElementById('advFields');
  const btn=document.getElementById('advToggleBtn');
  const ico=document.getElementById('advToggleIco');
  const lbl=document.getElementById('advToggleLbl');
  if(af) af.style.display='block';
  if(ico) ico.textContent='－';
  if(lbl) lbl.textContent='Sembunyikan opsi lanjutan';
  if(btn){btn.style.borderStyle='solid';btn.style.color='var(--p)';}
}
function toggleAdvancedFields(){
  const af=document.getElementById('advFields');
  if(!af) return;
  if(af.style.display==='none') _expandAdvFields();
  else _collapseAdvFields();
}
function openAdd(prefillTgl){
  editId=null;
  window._tabungMode='dalam';
  window._katManualPicked=false;
  _hideAutoKatHint();
  document.getElementById('txShTitle').textContent='Catat Transaksi';
  const jmlLbl=document.getElementById('fJmlLbl');if(jmlLbl)jmlLbl.textContent='Jumlah ('+getCurrencyCfg().sym+')';
  const bh=document.getElementById('budgetHint');if(bh)bh.style.display='none';
  document.getElementById('fTgl').value=(typeof prefillTgl==='string'&&/^\d{4}-\d{2}-\d{2}$/.test(prefillTgl))?prefillTgl:today();
  document.getElementById('fJml').value='';
  document.getElementById('fDesk').value='';
  if(document.getElementById('fNote'))document.getElementById('fNote').value='';
  document.getElementById('fId').value='';
  document.getElementById('goalSelectionRow').style.display='none';
  const swRec=document.getElementById('swRecurring');
  if(swRec){swRec.classList.remove('on');document.getElementById('swRecurringLbl').textContent='Nonaktif';document.getElementById('recurringPeriodRow').style.display='none';}
  // T3-15: Tambah hint bahwa berulang adalah reminder, bukan otomatis
  const recNote=document.getElementById('recurringNote');
  if(recNote)recNote.style.display='none';
  clearFoto();
  // Reset scan AI row
  const _scanRow=document.getElementById('scanAiRow');if(_scanRow)_scanRow.style.display='none';
  // Reset quick scan button
  const _qIco=document.getElementById('scanQuickIco');if(_qIco)_qIco.textContent='📷';
  const _qTxt=document.getElementById('scanQuickTxt');if(_qTxt)_qTxt.textContent='Scan Struk';
  setType('keluar');
  const ar=document.getElementById('anggotaRow');if(ar)ar.innerHTML=getAnggotaOptions(null);
  initTagUI();
  // Collapse advanced fields & refresh smart amounts
  _collapseAdvFields();
  refreshSmartAmts();
  openSheet('ovTx');
}
function openEdit(id){
  const t=S.txs.find(x=>_sameId(x.id,id));if(!t)return;
  editId=t.id;
  window._katManualPicked=true;
  _hideAutoKatHint();
  curFotoB64='';curFotoMime='';curFotoName='';
  document.getElementById('txShTitle').textContent='Edit Transaksi';
  const jmlLbl=document.getElementById('fJmlLbl');if(jmlLbl)jmlLbl.textContent='Jumlah ('+getCurrencyCfg().sym+')';
  document.getElementById('fTgl').value=t.tgl||today();
  document.getElementById('fJml').value=t.jumlah?formatMoneyVal(+t.jumlah):'';
  document.getElementById('fDesk').value=t.desk||'';
  if(document.getElementById('fNote'))document.getElementById('fNote').value=t.note||'';
  document.getElementById('fId').value=t.id;
  document.getElementById('fFotoUrl').value=t.fotoUrl||'';
  document.getElementById('fFotoId').value=t.fotoId||'';
  if(t.fotoUrl)showFotoPreview(t.fotoUrl);else resetFotoZone();
  const ar=document.getElementById('anggotaRow');if(ar)ar.innerHTML=getAnggotaOptions(t.anggotaId||null);
  const etype=t.subTipe==='tabungan'?'tabung':(t.subTipe==='pindah'||t.subTipe==='mutasi')?'pindah':t.tipe==='pemasukan'?'masuk':'keluar';
  window._tabungMode=etype==='tabung'?(t.tabungMode||'keluar'):'dalam';
  setType(etype);
  const linkedTx=t.linkedId?S.txs.find(x=>_sameId(x.id,t.linkedId)):null;
  const selAkunSrc=(etype==='pindah'&&t.tipe==='pemasukan'&&linkedTx)?linkedTx.akun:t.akun;
  const selAkunTo=(etype==='pindah'&&t.tipe==='pemasukan'&&linkedTx)?t.akun:(etype==='tabung'?t.akunTo:(linkedTx?linkedTx.akun:null));
  populateTxSelects(etype,t.kat,selAkunSrc,selAkunTo);
  // BUG1 FIX: goal row hanya ditampilkan jika tipe tabung (berdasarkan subTipe, bukan nama kat)
  if(t.subTipe==='tabungan'){
    document.getElementById('goalSelectionRow').style.display='block';
    document.getElementById('fGoal').innerHTML=`<option value="" ${!t.goalId?'selected':''}>(Tanpa goal)</option>`+S.tabungan.map(g=>`<option value="${esc(String(g.id))}" ${_sameId(g.id,t.goalId)?'selected':''}>${esc(g.nama)} (${rps(g.saldo)}/${rps(g.target)})</option>`).join('');
  }else{
    document.getElementById('goalSelectionRow').style.display='none';
  }
  loadTagsForEdit(t);
  // v42: restore recurring fields
  const swRec=document.getElementById('swRecurring');
  if(swRec){
    const hasRec=!!t.isRecurring;
    swRec.classList.toggle('on',hasRec);
    document.getElementById('swRecurringLbl').textContent=hasRec?'Aktif':'Nonaktif';
    document.getElementById('recurringPeriodRow').style.display=hasRec?'block':'none';
    const recNote=document.getElementById('recurringNote');
    if(recNote)recNote.style.display=hasRec?'block':'none';
    if(hasRec&&t.recurringPeriod){const sel=document.getElementById('fRecurringPeriod');if(sel)sel.value=t.recurringPeriod;}
  }
  // Expand advanced fields if there's existing data
  const hasAdv=!!(t.note||(t.tags&&t.tags.length)||t.isRecurring||t.fotoUrl);
  if(hasAdv) _expandAdvFields(); else _collapseAdvFields();
  refreshSmartAmts();
  openSheet('ovTx');
}
function delTx(id){
  const t=S.txs.find(x=>_sameId(x.id,id));if(!t)return;
  _confirm('Hapus transaksi ini?', ()=>{
  // C2 FIX: rollback goal.saldo jika tx tabungan punya goalId
  if(t.subTipe==='tabungan'&&t.goalId){const g=S.tabungan.find(x=>_sameId(x.id,t.goalId));if(g){g.saldo=Math.max(0,(+g.saldo||0)-(+t.jumlah||0));LS.s('tabungan',S.tabungan);}}
  // C2 FIX: hapus juga linked tx pasangan jika tx pindah
  if((t.subTipe==='pindah'||t.subTipe==='mutasi')&&t.linkedId){
    LS.delFoto(t.id);LS.delFoto(t.linkedId);
    S.txs=S.txs.filter(x=>!_sameId(x.id,t.id)&&!_sameId(x.id,t.linkedId));
  }else{
    LS.delFoto(t.id);
    S.txs=S.txs.filter(x=>!_sameId(x.id,t.id));
  }
  LS.s('txs',S.txs);
  renderAll();
  toast('Transaksi dihapus');
  },{},{ icon:'🗑️', okLabel:'Hapus', danger:true });
}

function _resetMoreScroll(){
  const pm=document.getElementById('pMore');
  if(pm)pm.scrollTop=0;
}

// ── AKUN ──
function showAkun(focusId){
  if(curTab!=='more')goTab('more');
  _resetMoreScroll();
  let h=`<div class="inner"><div class="inner-hdr"><button type="button" class="inner-back" onclick="renderMore()">&lsaquo; Kembali</button><div class="inner-tit"><svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round"><use href="#ico-akun"/></svg>Akun Keuangan</div></div>`;
  // FIX #1: Total saldo semua akun dari hitungSaldoEfektif
  const total=totalSaldoEfektif();
  h+=`<div class="sh"><span class="st">Total Saldo: ${rp(total)}</span><button type="button" class="slink tgt-act" onclick="openAddAkun()">+ Tambah</button></div>`;
  S.akun.forEach(a=>{
    const rs=hitungSaldoEfektif(a.id);
    const txA=S.txs.filter(t=>_sameId(t.akun,a.id)||(_sameId(t.akunTo,a.id)&&t.subTipe==='tabungan'));
    const tabDalam=hitungTabunganDiAkun(a.id);
    const tabLegacy=hitungLegacyTabunganAkun(a.id);
    h+=`<div class="akun-card" style="flex-wrap:wrap">${ai(a.tipe,a.id)}
      <div class="akun-inf"><div class="akun-name">${esc(a.nama)}</div><div class="akun-tipe">${a.tipe} &middot; ${txA.length} transaksi</div>${tabDalam>0?`<div style="font-size:12px;color:var(--p);font-weight:700;margin-top:2px">Termasuk tabungan ${rps(tabDalam)}</div>`:''}</div>
      <div style="text-align:right">
        <div class="akun-saldo ${rs>=0?'ai':'ae'}">${rps(rs)}</div>
        <div style="display:flex;gap:6px;justify-content:flex-end;margin-top:4px;align-items:center">
          <button type="button" class="tgt44" onclick="showRekonSaldo(${_jsArg(a.id)})" style="background:linear-gradient(135deg,rgba(49,88,212,.12),rgba(124,58,237,.12));border:1px solid rgba(49,88,212,.25);border-radius:8px;color:var(--p);cursor:pointer;font-size:12px;font-weight:800;padding:3px 10px;font-family:inherit">Sesuaikan</button>
          <button type="button" class="tgt-act" onclick="editAkun(${_jsArg(a.id)})" style="background:var(--surf2);border:1px solid var(--bdr);color:var(--txt2);font-size:12px;font-weight:700;font-family:inherit" aria-label="Edit akun ${esc(a.nama)}">Edit</button>
          <button type="button" class="tgt-act" onclick="delAkun(${_jsArg(a.id)})" style="background:none;border:none;color:var(--txt3);font-size:12px;font-weight:600;font-family:inherit" aria-label="Hapus akun ${esc(a.nama)}">Hapus</button>
        </div>
      </div>${tabLegacy>0?`<div style="flex-basis:100%;margin-top:6px;padding:8px 10px;border-radius:10px;background:rgba(245,158,11,.12);border:1px solid rgba(245,158,11,.3);display:flex;align-items:center;justify-content:space-between;gap:8px"><span style="font-size:12px;font-weight:700;color:var(--gold2)">⚠️ ${rps(tabLegacy)} transaksi Nabung lama mengurangi saldo akun ini</span><button type="button" onclick="_convertLegacyTabungToDalam(${_jsArg(a.id)},'akun')" style="background:var(--p);color:#fff;border:none;border-radius:8px;padding:5px 10px;font-size:12px;font-weight:800;cursor:pointer;white-space:nowrap;font-family:inherit">Pulihkan ke ATM</button></div>`:''}</div>`;
  });
  h+=`</div>`;
  document.getElementById('moreBody').innerHTML=h;
  if(focusId) setTimeout(()=>showRekonSaldo(focusId),100);
}
function editAkun(id){
  const akun=S.akun.find(a=>_sameId(a.id,id));
  if(!akun)return;
  const sh=document.getElementById('genSheet');
  const eg=EMOJI_LIST.map(e=>'<button type="button" onclick="selEditAkunIco(\''+e+'\')" style="font-size:22px;padding:4px;border:none;background:none;cursor:pointer;border-radius:8px">'+e+'</button>').join('');
  sh.innerHTML='<div class="sheet-handle"></div>'
    +'<div class="sheet-title">✏️ Edit Akun</div>'
    +'<div style="display:grid;grid-template-columns:64px 1fr;gap:10px;align-items:end;margin-bottom:14px">'
    +'<div class="fld" style="margin-bottom:0"><label>Logo</label>'
    +'<div id="eaIcoPreview" onclick="const ep=document.getElementById(\'eAkunEP\');ep.style.display=ep.style.display===\'none\'?\'flex\':\'none\'" style="width:56px;height:56px;border:2px solid var(--bdr);border-radius:14px;font-size:26px;display:flex;align-items:center;justify-content:center;cursor:pointer;background:var(--surf2)">'+esc(akun.ico||'🏦')+'</div></div>'
    +'<div class="fld" style="margin-bottom:0"><label>Nama Akun</label>'
    +'<input id="eaNama" value="'+esc(akun.nama)+'" placeholder="Nama akun..." style="width:100%;padding:12px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div></div>'
    +'<div id="eAkunEP" style="display:none;border:1px solid var(--bdr);border-radius:14px;padding:10px;background:var(--surf2);max-height:160px;overflow-y:auto;margin-bottom:14px;flex-wrap:wrap;gap:2px">'+eg+'</div>'
    +'<div style="display:grid;grid-template-columns:1fr 1fr;gap:10px;margin-bottom:14px">'
    +'<div class="fld" style="margin-bottom:0"><label>Tipe</label>'
    +'<select id="eaTipe" style="width:100%;padding:12px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit;-webkit-appearance:none">'
    +'<option value="kas"'+(akun.tipe==='kas'?' selected':'')+'>💵 Kas Tunai</option>'
    +'<option value="bank"'+(akun.tipe==='bank'?' selected':'')+'>🏦 Bank</option>'
    +'<option value="e-wallet"'+(akun.tipe==='e-wallet'?' selected':'')+'>📱 E-Wallet</option>'
    +'<option value="investasi"'+(akun.tipe==='investasi'?' selected':'')+'>📈 Investasi</option>'
    +'<option value="lainnya"'+(akun.tipe==='lainnya'?' selected':'')+'>💳 Lainnya</option>'
    +'</select></div>'
    +'<div class="fld" style="margin-bottom:0"><label>Saldo Awal ('+esc(getCurrencyCfg().sym)+')</label>'
    +'<input id="eaSaldo" type="text" value="'+esc(formatMoneyVal(+akun.saldo||0))+'" inputmode="decimal" oninput="formatRupiahInput(this)" style="width:100%;padding:12px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div></div>'
    +'<div style="display:grid;grid-template-columns:1fr 2fr;gap:9px">'
    +'<button class="btn btn-g" onclick="closeSheet(\'ovGen\')">Batal</button>'
    +'<button class="btn btn-p" onclick="saveEditAkun('+_jsArg(akun.id)+')">✓ Simpan Perubahan</button></div>';
  window._editAkunIco=akun.ico||'🏦';
  openSheet('ovGen');
}
function selEditAkunIco(e){window._editAkunIco=e;const p=document.getElementById('eaIcoPreview');if(p)p.textContent=e;const ep=document.getElementById('eAkunEP');if(ep)ep.style.display='none';}
function saveEditAkun(id){
  const akun=S.akun.find(a=>_sameId(a.id,id));
  if(!akun)return;
  const nama=(document.getElementById('eaNama')?.value||'').trim();
  const tipe=document.getElementById('eaTipe')?.value||akun.tipe;
  const saldo=parseRupiahInput(document.getElementById('eaSaldo'));
  if(!nama){toast('Masukkan nama akun');return;}
  if(S.akun.some(a=>!_sameId(a.id,id)&&a.nama.toLowerCase()===nama.toLowerCase())){toast('❌ Nama akun "'+nama+'" sudah ada');return;}
  akun.nama=nama;
  akun.tipe=tipe;
  akun.saldo=saldo;
  akun.ico=window._editAkunIco||akun.ico||'🏦';
  akun.updatedAt=new Date().toISOString();
  window._editAkunIco=undefined;
  LS.s('akun',S.akun);
  _clearSaldoCache();
  closeSheet('ovGen');
  renderAll();
  showAkun();
  toast('Akun diperbarui ✓');
}
function openAddAkun(){
  const sh=document.getElementById('genSheet');
  const eg=EMOJI_LIST.map(e=>'<button onclick="selAkunIco(\''+e+'\')" style="font-size:22px;padding:4px;border:none;background:none;cursor:pointer;border-radius:8px">'+e+'</button>').join('');
  sh.innerHTML='<div class="sheet-handle"></div>'
    +'<div class="sheet-title">&#x1F3E6; Tambah Akun</div>'
    +'<div style="display:grid;grid-template-columns:64px 1fr;gap:10px;align-items:end;margin-bottom:14px">'
    +'<div class="fld" style="margin-bottom:0"><label>Logo</label>'
    +'<div id="aIcoPreview" onclick="document.getElementById(\'akunEP\').style.display=document.getElementById(\'akunEP\').style.display===\'none\'?\'flex\':\'none\'" style="width:56px;height:56px;border:2px solid var(--bdr);border-radius:14px;font-size:26px;display:flex;align-items:center;justify-content:center;cursor:pointer;background:var(--surf2)">&#x1F3E6;</div></div>'
    +'<div class="fld" style="margin-bottom:0"><label>Nama Akun</label>'
    +'<input id="aNama" placeholder="cth: ShopeePay, BCA..." style="width:100%;padding:12px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div></div>'
    +'<div id="akunEP" style="display:none;border:1px solid var(--bdr);border-radius:14px;padding:10px;background:var(--surf2);max-height:160px;overflow-y:auto;margin-bottom:14px;flex-wrap:wrap;gap:2px">'+eg+'</div>'
    +'<div style="display:grid;grid-template-columns:1fr 1fr;gap:10px;margin-bottom:14px">'
    +'<div class="fld" style="margin-bottom:0"><label>Tipe</label>'
    +'<select id="aTipe" style="width:100%;padding:12px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit;-webkit-appearance:none">'
    +'<option value="kas">&#x1F4B5; Kas Tunai</option>'
    +'<option value="bank">&#x1F3E6; Bank</option>'
    +'<option value="e-wallet">&#x1F4F1; E-Wallet</option>'
    +'<option value="investasi">&#x1F4C8; Investasi</option>'
    +'<option value="lainnya">&#x1F4B3; Lainnya</option>'
    +'</select></div>'
    +'<div class="fld" style="margin-bottom:0"><label>Saldo Awal ('+getCurrencyCfg().sym+') <span style="font-size:12px;font-weight:500;color:var(--gold)">★ Wajib diisi</span></label>'
    +'<input id="aSaldo" type="text" placeholder="Masukkan saldo saat ini, cth: '+formatMoneyVal(getCurrencyCfg().dec>0?1500:1500000)+'" inputmode="decimal" oninput="formatRupiahInput(this)" style="width:100%;padding:12px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit">'
    +'<div style="font-size:12px;color:var(--txt3);margin-top:5px;display:flex;align-items:center;gap:4px">💡 Isi sesuai saldo rekening/dompet kamu sekarang agar perhitungan akurat</div></div></div>'
    +'<div style="display:grid;grid-template-columns:1fr 2fr;gap:9px">'
    +'<button class="btn btn-g" onclick="closeSheet(\'ovGen\')">Batal</button>'
    +'<button class="btn btn-p" onclick="saveAkun()">&#x2713; Simpan</button></div>';
  window._akunIco='🏦';
  openSheet('ovGen');
}
function selAkunIco(e){window._akunIco=e;const p=document.getElementById('aIcoPreview');if(p)p.textContent=e;const ep=document.getElementById('akunEP');if(ep)ep.style.display='none';}

function saveAkun(){
  const nama=document.getElementById('aNama').value.trim();
  const tipe=document.getElementById('aTipe').value;
  const saldo=parseRupiahInput(document.getElementById('aSaldo'));
  if(!nama){toast('Masukkan nama akun');return;}
  // S2-08 FIX: cegah duplikat nama akun (case-insensitive)
  if(S.akun.some(a=>a.nama.toLowerCase()===nama.toLowerCase())){toast('❌ Nama akun "'+nama+'" sudah ada');return;}
  S.akun.push({id:luid(),nama,tipe,saldo,ico:window._akunIco||'🏦',updatedAt:Date.now()});
  window._akunIco=undefined;
  LS.s('akun',S.akun);
  closeSheet('ovGen');
  showAkun();
  toast('Akun berhasil ditambahkan');
}
function delAkun(id){
  const akun=S.akun.find(a=>_sameId(a.id,id));
  if(!akun)return;
  const txPakai=S.txs.filter(t=>_sameId(t.akun,id)||_sameId(t.akunTo,id));
  if(txPakai.length){
    const altAkun=S.akun.filter(a=>!_sameId(a.id,id));
    if(altAkun.length){
      const opts=altAkun.map(a=>`<option value="${esc(String(a.id))}">${esc(a.ico||'🏦')} ${esc(a.nama)}</option>`).join('')
        +'<option value="__unlinked__">Biarkan tanpa akun (Tanpa Akun)</option>';
      const sh=document.getElementById('genSheet');
      sh.innerHTML=`<div class="sheet-handle"></div>
      <div class="sheet-title">🗑️ Hapus Akun</div>
      <div style="padding:0 2px 16px">
        <div style="background:rgba(232,68,90,.08);border:1.5px solid var(--exp);border-radius:12px;padding:12px 14px;margin-bottom:16px;font-size:12px;color:var(--exp);font-weight:700">
          ⚠️ Akun <strong>${esc(akun.nama)}</strong> dipakai oleh <strong>${txPakai.length} transaksi</strong>.
        </div>
        <div class="fld">
          <label>Pindahkan transaksi ke akun</label>
          <select id="akunGantiSel" style="width:100%;padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;background:var(--surf2);color:var(--txt);font-family:inherit;font-size:13px">${opts}</select>
        </div>
      </div>
      <div style="display:grid;grid-template-columns:1fr 1fr;gap:9px">
        <button class="btn btn-g" onclick="closeSheet('ovGen')">Batal</button>
        <button class="btn btn-p" style="background:var(--exp)!important" onclick="_confirmDelAkun(${_jsArg(id)})">Hapus &amp; Pindahkan</button>
      </div>`;
      openSheet('ovGen');
      return;
    }
    _confirm(
      `Akun "${esc(akun.nama)}" memiliki ${txPakai.length} transaksi.\n\nHapus akun akan membuat transaksi-transaksi ini ditandai "Tanpa Akun". Lanjutkan?`,
      ()=>{
        const nowIso=new Date().toISOString();
        S.txs.forEach(t=>{if(_sameId(t.akun,id)){t.akun=0;t.updatedAt=nowIso;}if(_sameId(t.akunTo,id)){t.akunTo=0;t.updatedAt=nowIso;}});
        S.akun=S.akun.filter(a=>!_sameId(a.id,id));
        LS.s('txs',S.txs);LS.s('akun',S.akun);
        _clearSaldoCache();showAkun();renderAll();
        toast('Akun dihapus · '+txPakai.length+' transaksi ditandai Tanpa Akun');
      },
      {},{ icon:'🏦', okLabel:'Hapus Akun', danger:true }
    );
    return;
  }
  const saldoEff=hitungSaldoEfektif(id);
  if(saldoEff!==0){
    _confirm(
      `Akun "${esc(akun.nama)}" masih memiliki saldo ${rps(saldoEff)}.\nYakin ingin menghapus?`,
      ()=>{
        S.akun=S.akun.filter(a=>!_sameId(a.id,id));
        LS.s('akun',S.akun);_clearSaldoCache();showAkun();
        toast('Akun dihapus');
      },
      {},{ icon:'🏦', okLabel:'Hapus Akun', danger:true }
    );
    return;
  }
  _confirm(`Hapus akun "${esc(akun.nama)}"? Aksi ini tidak dapat dibatalkan.`, ()=>{
    S.akun=S.akun.filter(a=>!_sameId(a.id,id));
    LS.s('akun',S.akun);_clearSaldoCache();showAkun();
    toast('Akun dihapus');
  },{},{ icon:'🏦', okLabel:'Hapus Akun', danger:true });
}
function _confirmDelAkun(oldId){
  const selEl=document.getElementById('akunGantiSel');
  const rawVal=selEl?selEl.value:'';
  const targetId=rawVal==='__unlinked__'?0:_idVal(rawVal);
  if(targetId===null){toast('Pilih akun pengganti');return;}
  const nowIso=new Date().toISOString();
  let moved=0;
  S.txs.forEach(t=>{
    let chg=false;
    if(_sameId(t.akun,oldId)){t.akun=targetId;chg=true;}
    if(_sameId(t.akunTo,oldId)){t.akunTo=targetId;chg=true;}
    if(chg){t.updatedAt=nowIso;moved++;}
  });
  S.akun=S.akun.filter(a=>!_sameId(a.id,oldId));
  LS.s('txs',S.txs);LS.s('akun',S.akun);
  _clearSaldoCache();
  closeSheet('ovGen');showAkun();renderAll();
  toast(targetId===0?('✅ Akun dihapus · '+moved+' transaksi ditandai Tanpa Akun'):('✅ Akun dihapus · '+moved+' transaksi dipindahkan'));
}

// ── REKONSILIASI SALDO ────────────────────────────────────────
function showRekonSaldo(akunId){
  const akun=S.akun.find(a=>_sameId(a.id,akunId));
  if(!akun)return;
  const saldoApp=hitungSaldoEfektif(akunId);
  const sh=document.getElementById('genSheet');

  sh.innerHTML=`<div class="sheet-handle"></div>
  <div class="sheet-title">⚖️ Sesuaikan Saldo</div>

  <!-- Akun info -->
  <div style="display:flex;align-items:center;gap:12px;padding:12px 14px;background:var(--surf2);border-radius:14px;margin-bottom:18px;border:1px solid var(--bdr)">
    ${ai(akun.tipe,akun.id)}
    <div>
      <div style="font-size:14px;font-weight:800;color:var(--txt)">${esc(akun.nama)}</div>
      <div style="font-size:12px;color:var(--txt3);margin-top:2px">${akun.tipe}</div>
    </div>
  </div>

  <!-- Saldo di app (read only) -->
  <div style="margin-bottom:14px">
    <div style="font-size:12px;font-weight:700;color:var(--txt3);text-transform:uppercase;letter-spacing:.6px;margin-bottom:6px">Saldo di Aplikasi</div>
    <div style="padding:12px 16px;background:var(--surf2);border-radius:12px;border:1px solid var(--bdr);font-size:18px;font-weight:800;color:${saldoApp>=0?'var(--inc)':'var(--exp)'}">${rps(saldoApp)}</div>
  </div>

  <!-- Input saldo aktual -->
  <div class="fld" style="margin-bottom:6px">
    <label>Saldo Aktual (${getCurrencyCfg().sym}) <span style="font-size:12px;color:var(--gold);font-weight:600">★ Cek rekening/dompet kamu</span></label>
    <input type="text" id="rekonSaldoInput" inputmode="decimal" placeholder="0"
      oninput="formatRupiahInput(this);_hitungSelisihRekon(${saldoApp})"
      style="width:100%;padding:13px 16px;border:2px solid var(--bdr);border-radius:12px;font-size:18px;font-weight:800;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit">
  </div>

  <!-- Preview selisih — muncul saat user mulai ketik -->
  <div id="rekonSelisihPreview" style="display:none;margin-bottom:16px;padding:12px 14px;border-radius:12px;border:1.5px solid var(--bdr2)">
    <div style="display:flex;align-items:center;justify-content:space-between">
      <span style="font-size:12px;font-weight:700;color:var(--txt2)">Selisih</span>
      <span id="rekonSelisihNilai" style="font-size:16px;font-weight:800"></span>
    </div>
    <div id="rekonSelisihDesc" style="font-size:12px;color:var(--txt3);margin-top:5px;line-height:1.5"></div>
  </div>

  <!-- Keterangan koreksi -->
  <div class="fld" style="margin-bottom:18px">
    <label>Keterangan Koreksi <span style="font-size:12px;font-weight:500;color:var(--txt3)">(opsional)</span></label>
    <input type="text" id="rekonKetInput" placeholder="cth: Koreksi saldo akhir bulan Mei"
      style="width:100%;padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:13px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit">
  </div>

  <div style="display:grid;grid-template-columns:1fr 2fr;gap:9px">
    <button class="btn btn-g" onclick="closeSheet('ovGen')">Batal</button>
    <button class="btn btn-p" id="rekonSimpanBtn" onclick="simpanRekonSaldo(${_jsArg(akunId)},${saldoApp})" disabled
      style="opacity:.5">✓ Buat Koreksi</button>
  </div>`;

  openSheet('ovGen');
}

function _hitungSelisihRekon(saldoApp){
  const el=document.getElementById('rekonSaldoInput');
  const raw=el?.value||'';
  const aktual=parseRupiahInput(el);
  const res=hitungSelisihRekonPure(raw, aktual, saldoApp);
  const selisih=res.selisih;
  const preview=document.getElementById('rekonSelisihPreview');
  const nilaiEl=document.getElementById('rekonSelisihNilai');
  const descEl=document.getElementById('rekonSelisihDesc');
  const btn=document.getElementById('rekonSimpanBtn');

  if(res.state==='empty'){
    if(preview)preview.style.display='none';
    if(btn){btn.disabled=true;btn.style.opacity='.5';}
    return;
  }

  if(preview)preview.style.display='block';

  if(res.state==='matched'){
    if(nilaiEl)nilaiEl.innerHTML=`<span style="color:var(--inc)">${rp(0)} — Saldo sudah sesuai ✅</span>`;
    if(descEl)descEl.textContent='Tidak ada perbedaan. Tidak perlu koreksi.';
    if(preview)preview.style.background='rgba(5,150,105,.06)';
    if(btn){btn.disabled=true;btn.style.opacity='.5';}
    return;
  }

  const abs=Math.abs(selisih);
  const isPlus=selisih>0;
  const color=isPlus?'var(--inc)':'var(--exp)';
  const bg=isPlus?'rgba(5,150,105,.06)':'rgba(232,68,90,.06)';
  if(nilaiEl)nilaiEl.innerHTML=`<span style="color:${color}">${isPlus?'+':''}${rps(selisih)}</span>`;
  if(descEl)descEl.innerHTML=isPlus
    ?`💡 Aktual lebih <strong>besar</strong> dari catatan. Akan dibuat transaksi <strong>Pemasukan Koreksi</strong> sebesar <strong>${rps(abs)}</strong>.`
    :`💡 Aktual lebih <strong>kecil</strong> dari catatan. Akan dibuat transaksi <strong>Pengeluaran Koreksi</strong> sebesar <strong>${rps(abs)}</strong>.`;
  if(preview)preview.style.background=bg;
  if(btn){btn.disabled=false;btn.style.opacity='1';}
}

function simpanRekonSaldo(akunId,saldoApp){
  const el=document.getElementById('rekonSaldoInput');
  const aktual=parseRupiahInput(el);
  const selisih=aktual-saldoApp;
  if(selisih===0){toast('Tidak ada selisih, koreksi tidak diperlukan');return;}

  const ket=(document.getElementById('rekonKetInput')?.value||'').trim()
    || `Koreksi saldo ${new Date().toLocaleDateString('id-ID',{day:'numeric',month:'long',year:'numeric'})}`;

  const abs=Math.abs(selisih);
  const isPlus=selisih>0;
  const tipe=isPlus?'pemasukan':'pengeluaran';

  // Cari kategori "Koreksi" atau "Lainnya" yang sesuai
  const katKoreksi=S.kat.find(k=>k.tipe===tipe&&(k.nama.toLowerCase().includes('koreksi')||k.nama.toLowerCase().includes('penyesuaian')))
    || S.kat.find(k=>k.tipe===tipe&&k.nama.toLowerCase().includes('lainnya'))
    || S.kat.filter(k=>k.tipe===tipe)[0];

  const tx={
    id:luid(),
    tgl:today(),
    jumlah:abs,
    desk:ket,
    kat:katKoreksi?.id||0,
    akun:akunId,
    note:`Rekonsiliasi saldo. Saldo aplikasi: ${rps(saldoApp)} | Saldo aktual: ${rps(aktual)} | Selisih: ${rps(selisih)}`,
    tipe,
    subTipe:'koreksi',
    tags:[],
    fotoUrl:'',fotoId:'',
    updatedAt:new Date().toISOString(),
    createdAt:Date.now()
  };

  S.txs.push(tx);
  LS.s('txs',S.txs);
  _clearSaldoCache();
  closeSheet('ovGen');
  renderAll();
  showAkun();

  // Sync cloud jika aktif
  if(syncEnabled&&DB&&ROOM_ID) cloudPushWithCallback('rekonSaldo',()=>{});

  const newSaldo=hitungSaldoEfektif(akunId);
  toast(`✅ Koreksi berhasil!\nSaldo baru: ${rps(newSaldo)}`);
}
// ── END REKONSILIASI SALDO ────────────────────────────────────
// T2-9: Advanced filter transaksi (nominal + tanggal)
function showTxAdvFilter(){
  const sh=document.getElementById('genSheet');
  const todayIso=new Date().toLocalISODate();
  const curCy=getCurrentCycleMY();
  const firstDayCycle=getCycleRange(curCy.m,curCy.y).startISO;
  const sym=getCurrencyCfg().sym;
  sh.innerHTML=`<div class="sheet-handle"></div>
  <div class="sheet-title">⚙️ Filter Lanjutan</div>
  <div class="fld" style="margin-bottom:12px">
    <label>Nominal Minimum (${sym})</label>
    <input type="text" id="fAdvMin" inputmode="decimal" placeholder="cth: ${formatMoneyVal(getCurrencyCfg().dec>0?10:100000)}" value="${txMinNominal!==null?formatMoneyVal(txMinNominal):''}" oninput="formatRupiahInput(this)"
      style="width:100%;padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);font-family:inherit">
  </div>
  <div class="fld" style="margin-bottom:16px">
    <label>Nominal Maksimum (${sym})</label>
    <input type="text" id="fAdvMax" inputmode="decimal" placeholder="cth: ${formatMoneyVal(getCurrencyCfg().dec>0?100:500000)}" value="${txMaxNominal!==null?formatMoneyVal(txMaxNominal):''}" oninput="formatRupiahInput(this)"
      style="width:100%;padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);font-family:inherit">
  </div>
  <div style="display:grid;grid-template-columns:1fr 1fr;gap:10px;margin-bottom:16px">
    <div class="fld" style="margin-bottom:0">
      <label>Tanggal Dari</label>
      <input type="date" id="fAdvDari" value="${txTglDari||''}" max="${todayIso}"
        style="width:100%;padding:10px 12px;border:2px solid var(--bdr);border-radius:12px;font-size:13px;background:var(--surf2);color:var(--txt);font-family:inherit">
    </div>
    <div class="fld" style="margin-bottom:0">
      <label>Sampai</label>
      <input type="date" id="fAdvSampai" value="${txTglSampai||''}" max="${todayIso}"
        style="width:100%;padding:10px 12px;border:2px solid var(--bdr);border-radius:12px;font-size:13px;background:var(--surf2);color:var(--txt);font-family:inherit">
    </div>
  </div>
  <div style="display:flex;gap:6px;flex-wrap:wrap;margin-bottom:18px">
    ${[
      {l:'Hari ini',d:todayIso,s:todayIso},
      {l:'Minggu ini',d:new Date(new Date().setDate(new Date().getDate()-new Date().getDay())).toLocalISODate(),s:todayIso},
      {l:getStartDay()>1?'Siklus ini':'Bulan ini',d:firstDayCycle,s:todayIso},
      {l:'30 hari',d:new Date(Date.now()-30*864e5).toLocalISODate(),s:todayIso},
    ].map(p=>`<div class="tag-filter-chip" onclick="document.getElementById('fAdvDari').value='${p.d}';document.getElementById('fAdvSampai').value='${p.s}'">${p.l}</div>`).join('')}
  </div>
  <div style="display:grid;grid-template-columns:1fr 1fr;gap:9px">
    <button class="btn btn-g" onclick="txMinNominal=null;txMaxNominal=null;txTglDari=null;txTglSampai=null;closeSheet('ovGen');renderTxList()">Reset Filter</button>
    <button class="btn btn-p" onclick="
      txMinNominal=document.getElementById('fAdvMin').value.trim()?parseRupiahInput(document.getElementById('fAdvMin')):null;
      txMaxNominal=document.getElementById('fAdvMax').value.trim()?parseRupiahInput(document.getElementById('fAdvMax')):null;
      txTglDari=document.getElementById('fAdvDari').value||null;
      txTglSampai=document.getElementById('fAdvSampai').value||null;
      closeSheet('ovGen');renderTxList()">✓ Terapkan</button>
  </div>`;
  openSheet('ovGen');
}

function showKat(){
  _resetMoreScroll();
  const autoOn=!S.config||S.config.autoKat!==false;
  const rules=(S.config&&Array.isArray(S.config.katRules))?S.config.katRules:[];
  const katRow=(k,lbl,col='var(--txt3)')=>`<div class="rank-item"><div style="font-size:18px">${ki(k.id)}</div><div class="rk-inf"><div class="rk-name">${esc(k.nama)}</div><div style="font-size:12px;color:${col}">${lbl}</div></div><button type="button" class="tgt-act" onclick="editKat(${_jsArg(k.id)})" style="background:var(--surf2);border:1px solid var(--bdr);color:var(--txt2);font-size:12px;font-weight:700;margin-right:6px" aria-label="Edit kategori ${esc(k.nama)}">Edit</button><button type="button" class="tgt-act" onclick="delKat(${_jsArg(k.id)})" style="background:none;border:none;color:var(--txt3);font-size:12px;font-weight:600" aria-label="Hapus kategori ${esc(k.nama)}">Hapus</button></div>`;
  let h=`<div class="inner"><div class="inner-hdr"><button type="button" class="inner-back" onclick="renderMore()">‹ Kembali</button><div class="inner-tit"><svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round"><use href="#ico-kategori"/></svg>Kategori</div></div>`;
  h+=`<div class="sh"><span class="st">Pemetaan Kata Kunci</span><button type="button" class="slink tgt-act" onclick="openAddKatRule()">+ Tambah Aturan</button></div>`;
  h+=`<div class="card" style="margin-bottom:14px">
    <div class="rank-item" style="justify-content:space-between;gap:10px">
      <div class="rk-inf">
        <div class="rk-name">Deteksi Kategori Otomatis</div>
        <div style="font-size:12px;color:var(--txt3)">Cocokkan kata kunci deskripsi &amp; riwayat saat mencatat</div>
      </div>
      <div class="sw${autoOn?' on':''}" onclick="toggleAutoKat()" role="switch" aria-checked="${autoOn?'true':'false'}" aria-label="Aktifkan pemetaan kategori otomatis" style="cursor:pointer;flex-shrink:0"><div class="sw-k"></div></div>
    </div>`;
  if(!rules.length){
    h+=`<div style="padding:12px 14px;font-size:12px;color:var(--txt3);border-top:1px solid var(--bdr)">Belum ada aturan khusus — kamus kata kunci &amp; riwayat tetap aktif${autoOn?'':' (sedang nonaktif)'}.</div>`;
  }else{
    rules.forEach(r=>{
      const target=(S.kat||[]).find(k=>_sameId(k.id,r.katId));
      const katLbl=target?`${ki(target.id)} ${esc(target.nama)}`:'Kategori tidak ditemukan';
      h+=`<div class="rank-item" style="border-top:1px solid var(--bdr)">
        <div class="rk-inf">
          <div class="rk-name" style="font-size:13px">${esc(r.keywords)}</div>
          <div style="font-size:12px;color:var(--p);font-weight:700;margin-top:2px">→ ${katLbl}</div>
        </div>
        <button type="button" class="tgt-act" onclick="openAddKatRule(${_jsArg(r.id)})" style="background:var(--surf2);border:1px solid var(--bdr);color:var(--txt2);font-size:12px;font-weight:700;margin-right:6px" aria-label="Edit aturan">Edit</button>
        <button type="button" class="tgt-act" onclick="delKatRule(${_jsArg(r.id)})" style="background:none;border:none;color:var(--txt3);font-size:12px;font-weight:600" aria-label="Hapus aturan">Hapus</button>
      </div>`;
    });
  }
  h+=`</div>`;
  h+=`<div class="sh"><span class="st">Pemasukan</span><button class="slink" onclick="openAddKat('pemasukan')">+ Tambah</button></div><div class="card">`;
  S.kat.filter(k=>k.tipe==='pemasukan').forEach(k=>{h+=katRow(k,'Pemasukan');});
  h+=`</div><div class="sh"><span class="st">Pengeluaran</span><button class="slink" onclick="openAddKat('pengeluaran')">+ Tambah</button></div><div class="card">`;
  S.kat.filter(k=>k.tipe==='pengeluaran').forEach(k=>{h+=katRow(k,'Pengeluaran');});
  // BUG1 FIX: Tampilkan kategori Tabungan tersendiri
  h+=`</div><div class="sh"><span class="st"><svg class="sec-ico" aria-hidden="true" viewBox="0 0 24 24"><use href="#sc-target"/></svg>Nabung / Tabungan</span><button class="slink" onclick="openAddKat('tabungan')">+ Tambah</button></div><div class="card">`;
  const tabKats=S.kat.filter(k=>k.tipe==='tabungan');
  if(!tabKats.length){
    h+=`<div style="padding:16px 14px;font-size:13px;color:var(--txt3);text-align:center"><div style="font-size:22px;margin-bottom:6px">🎯</div>Belum ada kategori tabungan</div>`;
  }else{
    tabKats.forEach(k=>{h+=katRow(k,'Tabungan','var(--p)');});
  }
  h+=`</div><div class="sh"><span class="st">Pindah / Mutasi</span><button class="slink" onclick="openAddKat('mutasi')">+ Tambah</button></div><div class="card">`;
  const mutasiKats=S.kat.filter(k=>k.tipe==='mutasi');
  if(!mutasiKats.length){
    h+=`<div style="padding:16px 14px;font-size:13px;color:var(--txt3);text-align:center">
      <div style="font-size:22px;margin-bottom:6px">🔄</div>
      Belum ada kategori mutasi.<br><span style="font-size:12px">Kategori ini digunakan untuk transfer antar akun</span>
    </div>`;
  }else{
    mutasiKats.forEach(k=>{h+=katRow(k,'Mutasi/Pindah','var(--gold)');});
  }
  h+=`</div></div>`;
  document.getElementById('moreBody').innerHTML=h;
}
function toggleAutoKat(){
  if(!S.config)S.config={};
  const next=S.config.autoKat===false;
  S.config.autoKat=next;
  LS.s('cfg',S.config);
  showKat();
  toast(next?'Pemetaan kategori otomatis aktif ✓':'Pemetaan kategori otomatis dinonaktifkan');
}
function openAddKatRule(ruleId){
  const sh=document.getElementById('genSheet');
  if(!sh)return;
  const rules=(S.config&&Array.isArray(S.config.katRules))?S.config.katRules:[];
  const existing=ruleId?rules.find(r=>_sameId(r.id,ruleId)):null;
  const groups=[
    ['Pengeluaran',(S.kat||[]).filter(k=>k.tipe==='pengeluaran'||!k.tipe)],
    ['Pemasukan',(S.kat||[]).filter(k=>k.tipe==='pemasukan')],
    ['Tabungan',(S.kat||[]).filter(k=>k.tipe==='tabungan')]
  ];
  const opts=groups.map(([lbl,list])=>list.length?`<optgroup label="${lbl}">${list.map(k=>`<option value="${esc(String(k.id))}"${existing&&_sameId(existing.katId,k.id)?' selected':''}>${ki(k.id)} ${esc(k.nama)}</option>`).join('')}</optgroup>`:'').join('');
  sh.innerHTML=`<div class="sheet-handle"></div>
    <div class="sheet-title">✨ ${existing?'Edit':'Tambah'} Aturan Kata Kunci</div>
    <div class="fld">
      <label>Kata Kunci (pisahkan dengan koma)</label>
      <input id="krKeywords" value="${esc(existing?existing.keywords:'')}" placeholder="cth: kopi, starbucks, fore" autocomplete="off">
      <div style="font-size:11px;color:var(--txt3);margin-top:4px">Jika deskripsi mengandung salah satu kata kunci di atas, kategori di bawah akan dipilih otomatis.</div>
    </div>
    <div class="fld">
      <label>Kategori Tujuan</label>
      <select id="krKatId">${opts}</select>
    </div>
    <div style="display:grid;grid-template-columns:1fr 2fr;gap:9px;margin-top:8px">
      <button class="btn btn-g" onclick="closeSheet('ovGen')">Batal</button>
      <button class="btn btn-p" onclick="saveKatRule(${existing?_jsArg(existing.id):'null'})">✓ Simpan Aturan</button>
    </div>`;
  openSheet('ovGen');
  setTimeout(()=>document.getElementById('krKeywords')?.focus(),180);
}
function saveKatRule(ruleId){
  const raw=(document.getElementById('krKeywords')?.value||'').trim();
  const kws=raw.split(/[,;\n]+/).map(s=>s.trim()).filter(s=>s.length>=2);
  if(!kws.length){toast('Masukkan minimal satu kata kunci (min. 2 huruf)');return;}
  const katId=_idVal(document.getElementById('krKatId')?.value);
  if(!katId){toast('Pilih kategori tujuan');return;}
  if(!S.config)S.config={};
  if(!Array.isArray(S.config.katRules))S.config.katRules=[];
  const cleanKw=kws.join(', ');
  const nowIso=new Date().toISOString();
  if(ruleId){
    const ex=S.config.katRules.find(r=>_sameId(r.id,ruleId));
    if(ex){ex.keywords=cleanKw;ex.katId=katId;ex.updatedAt=nowIso;}
    else S.config.katRules.unshift({id:ruleId,keywords:cleanKw,katId,updatedAt:nowIso});
  }else{
    S.config.katRules.unshift({id:luid(),keywords:cleanKw,katId,updatedAt:nowIso});
  }
  S.config.autoKat=true;
  LS.s('cfg',S.config);
  closeSheet('ovGen');
  showKat();
  toast('Aturan kata kunci disimpan ✓');
}
function delKatRule(ruleId){
  if(!S.config||!Array.isArray(S.config.katRules))return;
  S.config.katRules=S.config.katRules.filter(r=>!_sameId(r.id,ruleId));
  LS.s('cfg',S.config);
  showKat();
  toast('Aturan dihapus');
}
function editKat(id){
  const k=S.kat.find(x=>_sameId(x.id,id));
  if(!k)return;
  const sh=document.getElementById('genSheet');
  const emojiGrid=EMOJI_LIST.map(e=>`<button type="button" onclick="selEditKatIco('${e}')" style="font-size:22px;padding:4px;border:none;background:none;cursor:pointer;border-radius:8px">${e}</button>`).join('');
  sh.innerHTML=`<div class="sheet-handle"></div>
    <div class="sheet-title">✏️ Edit Kategori</div>
    <div class="r2" style="display:grid;grid-template-columns:64px 1fr;gap:10px;align-items:end;margin-bottom:14px">
      <div class="fld" style="margin-bottom:0"><label>Ikon</label><div id="ekIcoPreview" onclick="const p=document.getElementById('editEmojiPicker');p.style.display=p.style.display==='none'?'flex':'none'" style="width:56px;height:56px;border:2px solid var(--bdr);border-radius:14px;font-size:26px;display:flex;align-items:center;justify-content:center;cursor:pointer;background:var(--surf2)">${esc(k.ico||'🏷️')}</div></div>
      <div class="fld" style="margin-bottom:0"><label>Nama Kategori</label><input id="ekNama" value="${esc(k.nama)}" placeholder="Nama kategori..." style="width:100%;padding:12px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div>
    </div>
    <div id="editEmojiPicker" style="display:none;border:1px solid var(--bdr);border-radius:14px;padding:10px;background:var(--surf2);max-height:180px;overflow-y:auto;margin-bottom:14px;flex-wrap:wrap;gap:2px">${emojiGrid}</div>
    <div style="display:grid;grid-template-columns:1fr 2fr;gap:9px;margin-top:8px">
      <button class="btn btn-g" onclick="closeSheet('ovGen')">Batal</button>
      <button class="btn btn-p" onclick="saveEditKat(${_jsArg(k.id)})">✓ Simpan Perubahan</button>
    </div>`;
  window._editKatIco=k.ico||'🏷️';
  openSheet('ovGen');
}
function selEditKatIco(e){
  window._editKatIco=e;
  const p=document.getElementById('ekIcoPreview');if(p)p.textContent=e;
  const ep=document.getElementById('editEmojiPicker');if(ep)ep.style.display='none';
}
function saveEditKat(id){
  const k=S.kat.find(x=>_sameId(x.id,id));
  if(!k)return;
  const nama=(document.getElementById('ekNama')?.value||'').trim();
  if(!nama){toast('Masukkan nama kategori');return;}
  k.nama=nama;
  k.ico=window._editKatIco||k.ico||'🏷️';
  k.updatedAt=new Date().toISOString();
  window._editKatIco=undefined;
  LS.s('kat',S.kat);
  closeSheet('ovGen');
  renderAll();
  showKat();
  toast('Kategori diperbarui ✓');
}
const EMOJI_LIST=[
  // 💰 Uang & Keuangan
  '💰','💳','💵','💴','💶','💷','🏦','📈','📉','💹','💸','🤑','💲','🏧','🪙','📊','🏪','🏬',
  // 🏆 Reward & Prestasi
  '🎁','🎀','🎊','🎉','🏆','🥇','🥈','🥉','🌟','⭐','✨','🔥','💎','👑','🎖️','🏅','🎗️',
  // 🏠 Properti & Tempat
  '🏠','🏡','🏘','🏗','🏢','🏨','🏪','🏫','🔑','🛋️','🪑','🛏️','🚪','🪞','🧹','🔒','🏰',
  // 🚗 Transport
  '🚗','🚕','🚙','🛵','🏍️','🚲','🛴','✈️','🚢','🚂','🚌','🚎','⛽','🅿️','🛣️','🚦','🚁',
  // 🍜 Makanan & Minuman
  '🍜','🍱','🍔','🍕','🍣','🍛','🍝','🥗','🥘','🍲','🫕','☕','🧃','🥤','🍵','🧋','🥛','🍺','🥂',
  // 👗 Fashion & Gaya
  '🛍','👗','👔','👠','👟','💄','👜','🎒','👒','🕶️','⌚','💍','💎','🧴','🪮','🧣','🧤',
  // 🛒 Belanja & Rumah
  '🛒','🧺','🧻','🧼','🪣','🛁','🚿','🪥','🧽','💡','🔋','🔌','📺','❄️','🫧','🪴','🧯',
  // 💊 Kesehatan
  '💊','🏥','🩺','🧬','🩹','💉','🩻','🧪','🏋️','🧘','🏊','🚴','🥦','🥕','🫀','🫁','🧠',
  // 📚 Pendidikan & Ilmu
  '📚','🎓','✏️','📖','📝','🖊️','📐','📏','🔬','🔭','🎨','🖌️','📐','🗂️','📌','📎','🖇️',
  // 💻 Teknologi
  '💻','📱','⌚','🖥','🖨️','⌨️','🖱️','📷','🎥','📡','🔌','🖲️','💾','📀','🎮','🕹️','🤖',
  // 🎵 Hiburan & Seni
  '🎬','🎵','🎤','🎭','🎸','🎹','🥁','🎺','🎻','🎧','🎪','🎡','🎢','🎠','🎟️','🍿','🎭',
  // ⚽ Olahraga
  '⚽','🏀','🏈','⚾','🎾','🏐','🏉','🎱','🏓','🏸','🥊','🤸','🏄','⛷️','🎯','🏆','🥅',
  // 👨‍👩‍👧 Keluarga & Sosial
  '👨‍👩‍👧','👪','🤱','🧒','👦','👧','👴','👵','💑','💍','❤️','🤝','👶','🧑','🧓','🫂','🎈',
  // 🙏 Ibadah & Amal
  '🙏','🤲','🕌','⛪','🕍','🛕','📿','☪️','✡️','☯️','🌙','🕯️','📖','🫶','💝','🌺',
  // 🌱 Alam & Lingkungan
  '🌱','🌿','🌊','🌙','☀️','🌈','🌸','🌻','🍀','🌴','🌾','🏔️','🌅','🌄','⛅','❄️','🌍',
  // 🔧 Pekerjaan & Alat
  '🔧','🔨','⚙️','🪛','🔩','🪚','⛏️','🏗️','👷','🧑‍💼','👨‍💻','🧑‍🍳','👨‍🔧','🧑‍🌾','👮','🎩','🪪',
  // 📦 Lain-lain
  '📦','📋','📌','🗓','🗑️','📬','🎯','🏹','🎲','🧩','🃏','🧲','🔐','🗝️','⏰','📅','🚀'
];
function openAddKat(tipe){
  const sh=document.getElementById('genSheet');
  const tipeLabel=tipe==='pemasukan'?'Pemasukan':tipe==='pengeluaran'?'Pengeluaran':tipe==='tabungan'?'Tabungan':'Pindah / Mutasi';
  const tipeCls=tipe==='pemasukan'?'ukp-chip-inc':tipe==='pengeluaran'?'ukp-chip-exp':tipe==='tabungan'?'ukp-chip-purp':'ukp-chip-warn';
  const emojiGrid=EMOJI_LIST.map(e=>`<button onclick="selKatIco('${e}')" style="font-size:22px;padding:4px;border:none;background:none;cursor:pointer;border-radius:8px;transition:background .1s" onmouseover="this.style.background='var(--surf3)'" onmouseout="this.style.background='none'">${e}</button>`).join('');
  sh.innerHTML=`<div class="sheet-handle"></div>
    <div class="sheet-title">🗂️ Tambah Kategori <span class="${tipeCls}" style="padding:2px 8px;border-radius:8px;font-size:12px">${tipeLabel}</span></div>
    <div class="r2" style="display:grid;grid-template-columns:64px 1fr;gap:10px;align-items:end;margin-bottom:14px">
      <div class="fld" style="margin-bottom:0"><label>Ikon</label><div id="kIcoPreview" onclick="toggleEmojiPicker()" style="width:56px;height:56px;border:2px solid var(--bdr);border-radius:14px;font-size:26px;display:flex;align-items:center;justify-content:center;cursor:pointer;background:var(--surf2)">🏷️</div></div>
      <div class="fld" style="margin-bottom:0"><label>Nama Kategori</label><input id="kNama" placeholder="cth: Olahraga..." style="width:100%;padding:12px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div>
    </div>
    <div id="emojiPicker" style="display:none;border:1px solid var(--bdr);border-radius:14px;padding:10px;background:var(--surf2);max-height:180px;overflow-y:auto;margin-bottom:14px;flex-wrap:wrap;gap:2px">${emojiGrid}</div>
    <div style="display:grid;grid-template-columns:1fr 2fr;gap:9px;margin-top:8px">
      <button class="btn btn-g" onclick="closeSheet('ovGen')">Batal</button>
      <button class="btn btn-p" onclick="saveKat('${tipe}')">✓ Simpan</button>
    </div>`;
  document.getElementById('emojiPicker').style.display='none';
  window._katIco='🏷️';
  openSheet('ovGen');
}
function toggleEmojiPicker(){
  const p=document.getElementById('emojiPicker');
  p.style.display=p.style.display==='none'?'flex':'none';
}
function selKatIco(e){
  window._katIco=e;
  document.getElementById('kIcoPreview').textContent=e;
  document.getElementById('emojiPicker').style.display='none';
}
function saveKat(tipe){
  const nama=document.getElementById('kNama').value.trim();
  if(!nama){toast('Masukkan nama kategori');return;}
  S.kat.push({id:luid(),nama,tipe,ico:window._katIco||'🏷️'});
  LS.s('kat',S.kat);
  closeSheet('ovGen');
  showKat();
  toast('Kategori ditambahkan &#x2713;');
}
function delKat(id){
  const kat=S.kat.find(k=>_sameId(k.id,id));
  if(!kat)return;
  const txPakai=S.txs.filter(t=>_sameId(t.kat,id));
  const budgetPakai=S.budget.filter(b=>_sameId(b.katId,id));

  if(txPakai.length){
    // Ada transaksi — tawarkan ganti kategori
    const altKat=S.kat.filter(k=>!_sameId(k.id,id)&&k.tipe===kat.tipe);
    if(!altKat.length){toast('❌ Tidak bisa hapus — tidak ada kategori pengganti tersedia.');return;}
    const opts=altKat.map(k=>`<option value="${esc(String(k.id))}">${ki(k.id)} ${esc(k.nama)}</option>`).join('');
    const sh=document.getElementById('genSheet');
    sh.innerHTML=`<div class="sheet-handle"></div>
    <div class="sheet-title">🗑️ Hapus Kategori</div>
    <div style="padding:0 2px 16px">
      <div style="background:rgba(232,68,90,.08);border:1.5px solid var(--exp);border-radius:12px;padding:12px 14px;margin-bottom:16px;font-size:12px;color:var(--exp);font-weight:700">
        ⚠️ Kategori <strong>${esc(kat.nama)}</strong> dipakai oleh <strong>${txPakai.length} transaksi</strong>${budgetPakai.length?' dan '+budgetPakai.length+' budget':''}.
      </div>
      <div class="fld">
        <label>Pindahkan transaksi ke kategori</label>
        <select id="katGantiSel" style="width:100%;padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;background:var(--surf2);color:var(--txt);font-family:inherit;font-size:13px">${opts}</select>
      </div>
    </div>
    <div style="display:grid;grid-template-columns:1fr 1fr;gap:9px">
      <button class="btn btn-g" onclick="closeSheet('ovGen')">Batal</button>
      <button class="btn btn-p" style="background:var(--exp)!important" onclick="_confirmDelKat(${_jsArg(id)})">Hapus & Pindahkan</button>
    </div>`;
    openSheet('ovGen');
    return;
  }

  // Tidak ada transaksi — hapus langsung dengan konfirmasi
  _confirm(`Hapus kategori "${esc(kat.nama)}"?`, ()=>{
    S.kat=S.kat.filter(k=>!_sameId(k.id,id));
    S.budget=S.budget.filter(b=>!_sameId(b.katId,id));
    LS.s('kat',S.kat);LS.s('budget',S.budget);
    showKat();
    toast('Kategori dihapus');
  },{},{ icon:'🏷️', okLabel:'Hapus', danger:true });
}
function _confirmDelKat(oldId){
  const selEl=document.getElementById('katGantiSel');
  const gantiId=_idVal(selEl?selEl.value:null);
  if(gantiId===null){toast('Pilih kategori pengganti');return;}
  const nowIso=new Date().toISOString();
  let moved=0;
  S.txs.forEach(t=>{if(_sameId(t.kat,oldId)){t.kat=gantiId;t.updatedAt=nowIso;moved++;}});
  S.budget=S.budget.filter(b=>!_sameId(b.katId,oldId));
  S.kat=S.kat.filter(k=>!_sameId(k.id,oldId));
  LS.s('txs',S.txs);LS.s('budget',S.budget);LS.s('kat',S.kat);
  closeSheet('ovGen');showKat();renderAll();
  toast('✅ Kategori dihapus · '+moved+' transaksi dipindahkan');
}

// ── BUDGET ──
// ══════════════════════════════════════════
// BUDGET BULANAN — UPGRADE LENGKAP
// ══════════════════════════════════════════

// ── v19: BUDGET UPGRADE — Navigasi Bulan, Grafik Tren, Template, Copy Budget ──

// Helper: navigasi ke tab More lalu buka Budget
function goToBudget(){
  window._budgetFromTab=(['home','tx','lap','more'].includes(curTab)?curTab:'more');
  goTab('more');
  setTimeout(()=>showBudget(),80);
}
function _backFromBudget(){
  const from=window._budgetFromTab;
  window._budgetFromTab=null;
  if(from&&from!=='more')goTab(from);
  else renderMore();
}

// Navigasi bulan budget
function chBudgetM(d){
  budgetM+=d;
  if(budgetM<0){budgetM=11;budgetY--;}
  if(budgetM>11){budgetM=0;budgetY++;}
  showBudget();
}

// Render grafik tren 6 bulan untuk satu kategori budget
function renderBudgetTrendChart(katId){
  const canvasId='chartBudgetTrend';
  if(dChart(canvasId))return;
  const cur=getCurrentCycleMY();
  const labels=[],dataExp=[],dataBudget=[],dataPct=[];
  for(let i=5;i>=0;i--){
    let m=cur.m-i,y=cur.y;
    if(m<0){m+=12;y--;}
    const mn=txMonth(m,y);
    const exp=mn.filter(t=>isRealExpense(t)&&_sameId(t.kat,katId)).reduce((s,t)=>s+(+t.jumlah),0);
    const b=S.budget.find(x=>_sameId(x.katId,katId));
    labels.push(cycleMonthLabel(m,y,'short'));
    dataExp.push(exp);
    dataBudget.push(b?b.amount:0);
    dataPct.push(b&&b.amount>0?Math.round((exp/b.amount)*100):0);
  }
  const ctx=document.getElementById(canvasId);if(!ctx)return;
  const CC=getChartColors();
  const isDark=document.body.classList.contains('dk');
  try{
    charts[canvasId]=new Chart(ctx,{
      data:{
        labels,
        datasets:[
          {
            label:'Pengeluaran',
            data:dataExp,
            backgroundColor:dataExp.map((v,i)=>v>(dataBudget[i]||0)?'rgba(239,68,68,.85)':'rgba(99,102,241,.75)'),
            borderRadius:8,borderSkipped:false,order:2,type:'bar'
          },
          {
            label:'Budget',
            data:dataBudget,
            type:'line',
            borderColor:'rgba(245,158,11,.9)',
            backgroundColor:'rgba(245,158,11,.08)',
            fill:true,
            borderWidth:2,
            borderDash:[6,4],
            pointRadius:4,
            pointBackgroundColor:'#F59E0B',
            pointBorderColor:'#fff',
            pointBorderWidth:2,
            tension:0.3,
            order:1
          }
        ]
      },
      type:'bar',
      options:{
        responsive:true,maintainAspectRatio:false,
        animation:{duration:750,easing:'easeOutCubic'},
        interaction:{mode:'index',intersect:false},
        plugins:{
          legend:{labels:{font:{size:10,weight:'700'},color:CC.txtColor,boxWidth:8,usePointStyle:true,pointStyle:'circle',padding:12}},
          tooltip:{
            backgroundColor:'rgba(17,24,39,0.92)',titleColor:'#F9FAFB',bodyColor:'#D1D5DB',
            padding:12,cornerRadius:12,
            callbacks:{
              label:c=>' '+c.dataset.label+': '+rps(c.raw),
              afterBody:(items)=>{
                if(!items.length)return[];
                const i=items[0].dataIndex;
                const pct=dataPct[i];
                const color=pct>=100?'🔴':pct>=80?'🟡':'🟢';
                return[color+' '+pct+'% terpakai'];
              }
            }
          }
        },
        scales:{
          y:{grid:{color:CC.gridColor},border:{display:false},ticks:{callback:yFmtDef,color:CC.txtColor,font:{size:10},maxTicksLimit:5},beginAtZero:true},
          x:{grid:{display:false},border:{display:false},ticks:{color:CC.txtColor,font:{size:10,weight:'600'}}}
        }
      }
    });
  }catch(e){console.error(e);}
}

// Buka chart detail satu kategori budget
function openBudgetDetail(katId){
  const b=S.budget.find(x=>_sameId(x.katId,katId));
  if(!b)return;
  const sh=document.getElementById('genSheet');
  sh.innerHTML=`<div class="sheet-handle"></div>
    <div class="sheet-title">${ki(katId)} Tren Budget — ${esc(kn(katId))}</div>
    <div style="background:var(--surf2);border-radius:13px;padding:13px;margin-bottom:14px">
      <div style="font-size:12px;color:var(--txt3);font-weight:700;text-transform:uppercase;letter-spacing:.5px;margin-bottom:4px">Budget per Bulan</div>
      <div style="font-size:22px;font-weight:800;color:var(--txt)">${rps(b.amount)}</div>
    </div>
    <div style="height:180px;position:relative;margin-bottom:14px">
      <canvas id="chartBudgetTrend"></canvas>
    </div>
    <div style="display:grid;grid-template-columns:1fr 1fr;gap:9px;margin-bottom:14px">
      <button class="btn btn-g" onclick="editBudget(${_jsArg(b.id)})" style="font-size:12px">✏️ Edit Budget</button>
      <button class="btn btn-p" onclick="closeSheet('ovGen')" style="font-size:12px">Tutup</button>
    </div>`;
  openSheet('ovGen');
  setTimeout(()=>renderBudgetTrendChart(katId),120);
}

function _budgetYmKey(m,y){return `${y}_${String(m).padStart(2,'0')}`;}
function _budgetNotifPeriodKey(){
  const cur=getCurrentCycleMY();
  return `${cur.y}-${String(cur.m+1).padStart(2,'0')}-sd${getStartDay()}`;
}
function _resetBudgetNotifCache(katId){
  const cur=getCurrentCycleMY();
  const legacyKey=cur.y+'-'+String(cur.m+1).padStart(2,'0');
  const periodKey=_budgetNotifPeriodKey();
  try{
    localStorage.removeItem('ukp_bnotif80_'+katId+'_'+legacyKey);
    localStorage.removeItem('ukp_bnotif100_'+katId+'_'+legacyKey);
    localStorage.removeItem('ukp_bnotif80_'+katId+'_'+periodKey);
    localStorage.removeItem('ukp_bnotif100_'+katId+'_'+periodKey);
  }catch(e){}
}

// Copy seluruh budget ke bulan berikutnya
function copyBudgetToNextMonth(){
  const nextM=budgetM===11?0:budgetM+1;
  const nextY=budgetM===11?budgetY+1:budgetY;
  const label=cycleMonthLabel(nextM,nextY,'long');
  const curCy=getCurrentCycleMY();
  const curKey=_budgetYmKey(budgetM,budgetY);
  const nextKey=_budgetYmKey(nextM,nextY);
  const isCurPeriod=(budgetM===curCy.m&&budgetY===curCy.y);
  const sourceList=(!isCurPeriod&&S.budgetHistory&&Array.isArray(S.budgetHistory[curKey]))?S.budgetHistory[curKey]:S.budget;
  _confirm(`Salin ${sourceList.length} budget ke periode ${label}?`, ()=>{
    const mn=txMonth(budgetM,budgetY);
    const snap=sourceList.map(b=>{
      const exp=mn.filter(t=>isRealExpense(t)&&_sameId(t.kat,b.katId)).reduce((s,t)=>s+(+t.jumlah),0);
      return{katId:b.katId,amount:b.amount,exp};
    });
    S.budgetHistory=S.budgetHistory||{};
    if(isCurPeriod||!Array.isArray(S.budgetHistory[curKey]))S.budgetHistory[curKey]=snap;
    const nextMn=txMonth(nextM,nextY);
    const nextSnap=sourceList.map(b=>{
      const exp=nextMn.filter(t=>isRealExpense(t)&&_sameId(t.kat,b.katId)).reduce((s,t)=>s+(+t.jumlah),0);
      return{katId:b.katId,amount:b.amount,exp};
    });
    if(nextM===curCy.m&&nextY===curCy.y){
      sourceList.forEach(src=>{
        const ex=S.budget.find(b=>_sameId(b.katId,src.katId));
        if(ex){ex.amount=src.amount;ex.notif80=false;ex.notif100=false;}
        else S.budget.push({id:luid(),katId:src.katId,amount:src.amount,notif80:false,notif100:false});
        _resetBudgetNotifCache(src.katId);
      });
      LS.s('budget',S.budget);
    }else{
      S.budgetHistory[nextKey]=nextSnap;
    }
    LS.s('budgetHistory',S.budgetHistory);
    toast(`✅ Budget disalin ke ${label}`);
    budgetM=nextM;budgetY=nextY;
    showBudget();
  },{},{ icon:'📋', okLabel:'Ya, Salin' });
}

// Apply template budget (50/30/20, dll)
function applyBudgetTemplate(templateId){
  const cur=getCurrentCycleMY();
  const mn=txMonth(cur.m,cur.y);
  const totalInc=mn.filter(t=>t.tipe==='pemasukan'&&t.subTipe!=='pindah'&&t.subTipe!=='mutasi').reduce((s,t)=>s+(+t.jumlah),0);
  const katExp=S.kat.filter(k=>k.tipe==='pengeluaran');
  const minAmt=getCurrencyCfg().minBudget;

  let templates={};

  if(templateId==='502030'){
    if(!totalInc){toast('Catat pemasukan periode ini dahulu untuk kalkulasi otomatis');return;}
    const kebutuhan=Math.round(totalInc*0.5);
    const keinginan=Math.round(totalInc*0.3);
    // Mapping kategori ke tipe
    const needKats=[10,11,13,14,18,30,31]; // makanan, transport, tagihan, kesehatan, cicilan, sedekah
    const wantKats=[12,15,16,17,32]; // belanja, hiburan, pendidikan, keluarga, perawatan
    const needKatObjs=katExp.filter(k=>needKats.some(id=>_sameId(id,k.id)));
    const wantKatObjs=katExp.filter(k=>wantKats.some(id=>_sameId(id,k.id)));
    const otherKatObjs=katExp.filter(k=>!needKats.some(id=>_sameId(id,k.id))&&!wantKats.some(id=>_sameId(id,k.id)));
    templates['kebutuhan']={kats:needKatObjs,total:kebutuhan,label:'Kebutuhan (50%)'};
    templates['keinginan']={kats:wantKatObjs,total:keinginan,label:'Keinginan (30%)'};
    if(otherKatObjs.length){templates['lainnya']={kats:otherKatObjs,total:Math.round(kebutuhan/(needKatObjs.length||1)),label:'Lainnya'};}
    let count=0;
    Object.values(templates).forEach(grp=>{
      if(!grp.kats.length)return;
      const perKat=Math.round(grp.total/grp.kats.length);
      grp.kats.forEach(k=>{
        const existing=S.budget.find(b=>_sameId(b.katId,k.id));
        if(existing){existing.amount=perKat;existing.notif80=false;existing.notif100=false;}
        else{S.budget.push({id:luid(),katId:k.id,amount:perKat,notif80:false,notif100:false});}
        _resetBudgetNotifCache(k.id);
        count++;
      });
    });
    LS.s('budget',S.budget);
    toast(`✅ Template 50/30/20 diterapkan ke ${count} kategori berdasarkan pemasukan ${rps(totalInc)}`);
  }else if(templateId==='hemat'){
    // Rata-rata 3 bulan dikurangi 20%
    const avgs={};
    for(let i=1;i<=3;i++){
      let m=cur.m-i,y=cur.y;
      if(m<0){m+=12;y--;}
      const mxn=txMonth(m,y);
      katExp.forEach(k=>{
        const exp=mxn.filter(t=>isRealExpense(t)&&_sameId(t.kat,k.id)).reduce((s,t)=>s+(+t.jumlah),0);
        if(exp>0){avgs[k.id]=(avgs[k.id]||0)+exp;}
      });
    }
    let count=0;
    katExp.forEach(k=>{
      if(!avgs[k.id])return;
      const amount=Math.round((avgs[k.id]/3)*0.8);
      if(amount<minAmt)return;
      const existing=S.budget.find(b=>_sameId(b.katId,k.id));
      if(existing){existing.amount=amount;existing.notif80=false;existing.notif100=false;}
      else{S.budget.push({id:luid(),katId:k.id,amount,notif80:false,notif100:false});}
      _resetBudgetNotifCache(k.id);
      count++;
    });
    LS.s('budget',S.budget);
    toast(`✅ Template Hemat diterapkan ke ${count} kategori (rata-rata 3bln × 80%)`);
  }else if(templateId==='ratarata'){
    let count=0;
    katExp.forEach(k=>{
      const exps=[];
      for(let i=1;i<=3;i++){
        let m=cur.m-i,y=cur.y;
        if(m<0){m+=12;y--;}
        const mxn=txMonth(m,y);
        const exp=mxn.filter(t=>isRealExpense(t)&&_sameId(t.kat,k.id)).reduce((s,t)=>s+(+t.jumlah),0);
        if(exp>0)exps.push(exp);
      }
      if(!exps.length)return;
      const amount=Math.round(exps.reduce((s,v)=>s+v,0)/exps.length);
      if(amount<minAmt)return;
      const existing=S.budget.find(b=>_sameId(b.katId,k.id));
      if(existing){existing.amount=amount;existing.notif80=false;existing.notif100=false;}
      else{S.budget.push({id:luid(),katId:k.id,amount,notif80:false,notif100:false});}
      _resetBudgetNotifCache(k.id);
      count++;
    });
    LS.s('budget',S.budget);
    toast(`✅ Budget disesuaikan dengan rata-rata ${count} kategori dari 3 bulan lalu`);
  }
  showBudget();
}

function openBudgetTemplates(){
  const sh=document.getElementById('genSheet');
  sh.innerHTML=`<div class="sheet-handle"></div>
    <div class="sheet-title">⚡ Template Budget Cepat</div>
    <div style="display:flex;flex-direction:column;gap:10px;margin-top:4px">
      <div onclick="closeSheet('ovGen');applyBudgetTemplate('502030')" class="ukp-grad-purp" style="border-color:var(--p);border-radius:15px;padding:15px;cursor:pointer">
        <div style="font-size:16px;font-weight:800;color:var(--p);margin-bottom:4px">🎯 Metode 50/30/20</div>
        <div style="font-size:12px;color:var(--txt2);line-height:1.6">50% Kebutuhan · 30% Keinginan · 20% Tabungan<br>Dihitung otomatis dari pemasukan bulan ini</div>
      </div>
      <div onclick="closeSheet('ovGen');applyBudgetTemplate('hemat')" class="ukp-grad-inc" style="border-color:var(--inc);border-radius:15px;padding:15px;cursor:pointer">
        <div style="font-size:16px;font-weight:800;color:var(--inc2);margin-bottom:4px">💚 Mode Hemat</div>
        <div style="font-size:12px;color:var(--txt2);line-height:1.6">Budget = 80% dari rata-rata 3 bulan lalu<br>Bantu kurangi pengeluaran secara bertahap</div>
      </div>
      <div onclick="closeSheet('ovGen');applyBudgetTemplate('ratarata')" class="ukp-grad-warn" style="border-color:var(--gold);border-radius:15px;padding:15px;cursor:pointer">
        <div style="font-size:16px;font-weight:800;color:var(--gold2);margin-bottom:4px">📊 Ikuti Pola Lama</div>
        <div style="font-size:12px;color:var(--txt2);line-height:1.6">Budget = rata-rata pengeluaran 3 bulan terakhir<br>Cocok untuk yang ingin melanjutkan kebiasaan</div>
      </div>
      <button class="btn btn-g" onclick="closeSheet('ovGen')" style="margin-top:4px">Batal</button>
    </div>`;
  openSheet('ovGen');
}

function showBudget(){
  _resetMoreScroll();
  const mn=txMonth(budgetM,budgetY);
  const curCy=getCurrentCycleMY();
  const rng=getCycleRange(budgetM,budgetY);
  const isCurrentMonth=(budgetM===curCy.m&&budgetY===curCy.y);
  const isFutureMonth=(budgetY>curCy.y||(budgetY===curCy.y&&budgetM>curCy.m));
  const daysInMonth=rng.dim;
  const today=new Date(); today.setHours(0,0,0,0);
  const daysPassed=isCurrentMonth?Math.max(1,Math.min(daysInMonth,Math.floor((today-rng.startDate)/86400000)+1)):isFutureMonth?0:daysInMonth;
  const dayPct=Math.round((daysPassed/daysInMonth)*100);
  const monthLabel=cycleMonthLabel(budgetM,budgetY,'long');

  let hArr=null;
  const ymKey=_budgetYmKey(budgetM,budgetY);
  if(!isCurrentMonth){
    try{
      hArr=(S.budgetHistory&&Array.isArray(S.budgetHistory[ymKey]))?S.budgetHistory[ymKey]:null;
      if(!hArr){
        const leg=JSON.parse(localStorage.getItem('ukp_bhistory_'+ymKey)||'null');
        if(Array.isArray(leg)){
          hArr=leg;
          S.budgetHistory=S.budgetHistory||{};
          S.budgetHistory[ymKey]=hArr;
          LS.s('budgetHistory',S.budgetHistory);
          localStorage.removeItem('ukp_bhistory_'+ymKey);
        }
      }
    }catch(e){}
  }

  let totalBudget=0,totalSpent=0;
  let budgetData=[];
  if(!isCurrentMonth&&Array.isArray(hArr)){
    budgetData=hArr.filter(x=>x&&x.katId!=null).map(x=>{
      const amt=+x.amount||0;
      const exp=mn.filter(t=>isRealExpense(t)&&_sameId(t.kat,x.katId)).reduce((s,t)=>s+(+t.jumlah),0);
      const pct=amt>0?Math.round((exp/amt)*100):0;
      totalBudget+=amt; totalSpent+=exp;
      return{id:null,katId:_idVal(x.katId),amount:amt,exp,pct,over:exp>amt,sisa:amt-exp,fromHist:true};
    });
  }else{
    budgetData=S.budget.map(b=>{
      const amt=b.amount;
      const exp=mn.filter(t=>isRealExpense(t)&&_sameId(t.kat,b.katId)).reduce((s,t)=>s+(+t.jumlah),0);
      const pct=amt>0?Math.round((exp/amt)*100):0;
      totalBudget+=amt; totalSpent+=exp;
      return{...b,amount:amt,exp,pct,over:exp>amt,sisa:amt-exp};
    });
  }
  const overList=budgetData.filter(b=>b.over);
  const nearList=budgetData.filter(b=>!b.over&&b.pct>=80);

  let h=`<div class="inner">
  <div class="inner-hdr">
    <button type="button" class="inner-back" onclick="_backFromBudget()">&lsaquo; Kembali</button>
    <div class="inner-tit"><svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round"><use href="#ico-budget"/></svg>Budget</div>
    <div style="display:flex;gap:6px;margin-left:auto">
      <button type="button" class="tgt-act" onclick="openBudgetTemplates()" style="background:var(--surf2);color:var(--p);border:1px solid var(--bdr);font-size:12px;font-weight:700">Template</button>
      <button type="button" class="tgt-act" onclick="openAddBudget()" style="background:var(--p);color:#fff;border:none;font-size:12px;font-weight:700">+ Tambah</button>
    </div>
  </div>

  <!-- NAVIGASI BULAN -->
  <div style="display:flex;align-items:center;justify-content:space-between;padding:8px 14px 14px">
    <button onclick="chBudgetM(-1)" style="background:var(--surf2);border:1px solid var(--bdr);color:var(--txt);width:38px;height:38px;border-radius:12px;cursor:pointer;display:flex;align-items:center;justify-content:center;font-size:18px">‹</button>
    <div style="text-align:center">
      <div style="font-size:15px;font-weight:800;color:var(--txt)">${monthLabel}</div>
      ${isCurrentMonth?`<div style="font-size:12px;color:var(--p);font-weight:700;margin-top:2px">● Periode Ini</div>`:''}
    </div>
    <button onclick="chBudgetM(1)" style="background:var(--surf2);border:1px solid var(--bdr);color:var(--txt);width:38px;height:38px;border-radius:12px;cursor:pointer;display:flex;align-items:center;justify-content:center;font-size:18px">›</button>
  </div>`;

  if(!budgetData.length){
    h+=`<div style="padding:20px 20px 30px;text-align:center">
      <div style="font-size:52px;margin-bottom:14px">🎯</div>
      <div style="font-size:17px;font-weight:800;color:var(--txt);margin-bottom:8px">Belum Ada Budget</div>
      <div style="font-size:13px;color:var(--txt2);line-height:1.7;margin-bottom:20px">Atur batas pengeluaran per kategori agar keuangan lebih terkontrol. Kamu akan dapat notifikasi otomatis saat budget hampir habis atau terlampaui.</div>
      <div style="display:grid;grid-template-columns:1fr 1fr;gap:10px;margin-bottom:16px">
        <button onclick="openBudgetTemplates()" style="background:linear-gradient(135deg,var(--surf3),var(--surf2));color:var(--p);border:1.5px solid var(--p);border-radius:14px;padding:13px 10px;font-size:13px;font-weight:800;cursor:pointer">⚡ Template Cepat</button>
        <button onclick="openAddBudget()" style="background:linear-gradient(135deg,var(--p),var(--p2));color:#fff;border:none;border-radius:14px;padding:13px 10px;font-size:13px;font-weight:800;cursor:pointer">🎯 Tambah Manual</button>
      </div>
      <div style="background:var(--surf2);border-radius:13px;padding:14px;border:1px solid var(--bdr);text-align:left">
        <div style="font-size:12px;font-weight:800;color:var(--txt);margin-bottom:8px">💡 Tips Budget 50/30/20:</div>
        <div style="font-size:12px;color:var(--txt2);line-height:1.8">
          <b style="color:var(--inc)">50%</b> untuk kebutuhan pokok (makan, transport, cicilan)<br>
          <b style="color:var(--p)">30%</b> untuk keinginan (hiburan, belanja, makan di luar)<br>
          <b style="color:var(--gold2)">20%</b> untuk tabungan & investasi
        </div>
      </div>
    </div>`;
  }else{
    // ── RINGKASAN ATAS ──
    const totalPct=totalBudget>0?Math.round((totalSpent/totalBudget)*100):0;
    const summColor=totalPct>=100?'var(--exp)':totalPct>=80?'var(--gold)':'var(--inc)';
    const sisaBudget=totalBudget-totalSpent;

    h+=`<div style="background:linear-gradient(145deg,var(--p),var(--p2));margin:0 14px 14px;border-radius:20px;padding:18px;color:#fff;position:relative;overflow:hidden">
      <div style="position:absolute;top:-20px;right:-20px;width:120px;height:120px;background:rgba(255,255,255,.07);border-radius:50%"></div>
      <div style="position:absolute;bottom:-40px;left:-20px;width:100px;height:100px;background:rgba(255,255,255,.04);border-radius:50%"></div>
      <div style="font-size:12px;font-weight:700;letter-spacing:.8px;opacity:.7;text-transform:uppercase;margin-bottom:6px;position:relative">📊 Ringkasan ${monthLabel}</div>
      <div style="display:grid;grid-template-columns:1fr 1fr 1fr;gap:10px;margin-bottom:14px;position:relative">
        <div>
          <div style="font-size:12px;opacity:.65;font-weight:600">Terpakai</div>
          <div style="font-size:18px;font-weight:800;letter-spacing:-.5px;margin-top:2px">${rps(totalSpent)}</div>
        </div>
        <div>
          <div style="font-size:12px;opacity:.65;font-weight:600">${sisaBudget>=0?'Sisa':'Lebih'}</div>
          <div style="font-size:18px;font-weight:800;letter-spacing:-.5px;margin-top:2px;color:${sisaBudget>=0?'#7FFFDC':'#FFBDAA'}">${rps(Math.abs(sisaBudget))}</div>
        </div>
        <div>
          <div style="font-size:12px;opacity:.65;font-weight:600">Total Budget</div>
          <div style="font-size:18px;font-weight:800;letter-spacing:-.5px;margin-top:2px">${rps(totalBudget)}</div>
        </div>
      </div>
      <!-- Progress bar keseluruhan -->
      <div style="position:relative">
        <div style="height:10px;background:rgba(255,255,255,.2);border-radius:10px;overflow:hidden;margin-bottom:6px">
          <div style="height:100%;width:${Math.min(100,totalPct)}%;background:${totalPct>=100?'#FF8A78':totalPct>=80?'#FDE68A':'#7FFFDC'};border-radius:10px;transition:width .8s"></div>
          ${isCurrentMonth&&dayPct>0?`<div style="position:absolute;top:0;bottom:0;left:${dayPct}%;width:2px;background:rgba(255,255,255,.5)"></div>`:''}
        </div>
        <div style="display:flex;justify-content:space-between;font-size:12px;opacity:.75">
          <span>${totalPct}% terpakai${isCurrentMonth?' · Hari '+daysPassed+'/'+daysInMonth:''}</span>
          <span>${totalSpent<=totalBudget?'✅ Dalam batas':'🚨 Melampaui'}</span>
        </div>
      </div>
    </div>`;

    // ── MINI CHART BAR ──
    if(budgetData.length>0){
      const maxVal=Math.max(...budgetData.map(b=>Math.max(b.exp,b.amount)),1);
      h+=`<div style="margin:0 14px 14px;background:var(--surf);border:1px solid var(--bdr);border-radius:16px;padding:15px;box-shadow:var(--sh)">
        <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:12px">
          <div style="font-size:12px;font-weight:800;color:var(--txt)">📊 Perbandingan per Kategori</div>
        </div>
        <div style="display:flex;flex-direction:column;gap:8px">`;
      budgetData.slice().sort((a,b)=>b.pct-a.pct).forEach(b=>{
        const color=b.pct>=100?'var(--exp)':b.pct>=80?'var(--gold)':'var(--inc)';
        const barW=Math.min(100,(b.exp/maxVal)*100);
        const budgetBarW=Math.min(100,(b.amount/maxVal)*100);
        h+=`<div onclick="openBudgetDetail(${_jsArg(b.katId)})" style="cursor:pointer">
          <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:4px">
            <div style="font-size:12px;font-weight:700;color:var(--txt)">${ki(b.katId)} ${esc(kn(b.katId))}</div>
            <div style="font-size:12px;font-weight:800;color:${color}">${b.pct}%</div>
          </div>
          <div style="position:relative;height:7px;background:var(--bdr);border-radius:10px;overflow:hidden">
            <div style="position:absolute;left:0;top:0;height:100%;width:${budgetBarW}%;background:var(--bdr2);border-radius:10px"></div>
            <div style="position:absolute;left:0;top:0;height:100%;width:${barW}%;background:${color};border-radius:10px;transition:width .7s"></div>
          </div>
        </div>`;
      });
      h+=`</div><div style="font-size:12px;color:var(--txt3);margin-top:10px;text-align:center">Tap kategori untuk lihat tren 6 bulan</div></div>`;
    }

    // ── ALERT BANNER ──
    if(overList.length){
      h+=`<div class="ukp-box-exp" style="border-radius:13px;padding:12px 14px;margin:0 14px 12px;display:flex;align-items:center;gap:10px">
        <span style="font-size:22px">🚨</span>
        <div style="flex:1">
          <div style="font-size:13px;font-weight:800;color:var(--exp)">${overList.length} budget terlampaui!</div>
          <div style="font-size:12px;color:var(--txt2);margin-top:2px">${overList.map(b=>esc(kn(b.katId))).join(', ')}</div>
        </div>
      </div>`;
    }else if(nearList.length){
      h+=`<div class="ukp-box-warn" style="border-radius:13px;padding:12px 14px;margin:0 14px 12px;display:flex;align-items:center;gap:10px">
        <span style="font-size:22px">⚠️</span>
        <div style="flex:1">
          <div style="font-size:13px;font-weight:800;color:var(--gold2)">${nearList.length} budget hampir habis</div>
          <div style="font-size:12px;color:var(--txt2);margin-top:2px">${nearList.map(b=>esc(kn(b.katId))).join(', ')}</div>
        </div>
      </div>`;
    }

    // ── LIST BUDGET DETAIL ──
    h+=`<div style="padding:0 14px">
      <div style="font-size:12px;font-weight:800;color:var(--txt3);text-transform:uppercase;letter-spacing:.8px;margin-bottom:10px">Detail Budget</div>`;
    budgetData.sort((a,b)=>b.pct-a.pct).forEach(b=>{
      const color=b.pct>=100?'var(--exp)':b.pct>=80?'var(--gold)':'var(--inc)';
      const cardCls=b.pct>=100?'ukp-box-exp':b.pct>=80?'ukp-box-warn':'';
      const icoCls=b.pct>=100?'ukp-chip-exp':b.pct>=80?'ukp-chip-warn':'';
      const projected=daysPassed>0?Math.round((b.exp/daysPassed)*daysInMonth):b.exp;
      const projOver=projected>b.amount;

      h+=`<div class="${cardCls}" style="${cardCls?'':'background:var(--surf);border:1.5px solid var(--bdr);'}border-radius:16px;padding:15px;margin-bottom:11px">
        <div style="display:flex;align-items:center;gap:10px;margin-bottom:10px">
          <div class="${icoCls}" style="width:44px;height:44px;border-radius:14px;${icoCls?'':'background:var(--surf3);'}display:flex;align-items:center;justify-content:center;font-size:22px;flex-shrink:0">${ki(b.katId)}</div>
          <div style="flex:1;min-width:0">
            <div style="font-size:14px;font-weight:800;color:var(--txt)">${esc(kn(b.katId))}</div>
            <div style="font-size:12px;color:var(--txt3);margin-top:1px">Budget: ${rps(b.amount)}/bln</div>
          </div>
          <div style="text-align:right;flex-shrink:0">
            <div style="font-size:16px;font-weight:800;color:${color}">${rps(b.exp)}</div>
            <div style="font-size:12px;color:var(--txt3);margin-top:1px">${b.pct}% terpakai</div>
          </div>
        </div>
        <!-- Progress bar dengan marker hari ini -->
        <div style="height:10px;background:var(--bdr);border-radius:10px;overflow:hidden;margin-bottom:8px;position:relative">
          <div style="height:100%;width:${Math.min(100,b.pct)}%;background:linear-gradient(90deg,${color},${color}dd);border-radius:10px;transition:width .7s;position:relative">
            <div style="position:absolute;right:0;top:0;height:100%;width:6px;background:rgba(255,255,255,.35);border-radius:0 10px 10px 0"></div>
          </div>
          ${isCurrentMonth&&dayPct>0?`<div style="position:absolute;top:-1px;bottom:-1px;left:${dayPct}%;width:2px;background:rgba(0,0,0,.25);border-radius:2px"></div>`:''}
        </div>
        <!-- Footer -->
        <div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:4px">
          <div style="font-size:12px;font-weight:700;color:${b.over?'var(--exp)':b.pct>=80?'var(--gold2)':'var(--inc)'}">
            ${b.over?'🚨 Melebihi '+rps(b.exp-b.amount):b.pct>=80?'⚠️ Sisa '+rps(b.sisa):'✅ Sisa '+rps(b.sisa)}
          </div>
          ${isCurrentMonth&&!b.over&&daysPassed>0?`<div style="font-size:12px;color:${projOver?'var(--exp)':'var(--txt3)'}">
            Proyeksi: ${rps(projected)}${projOver?' ⚠️':''}
          </div>`:''}
          <div style="display:flex;gap:6px;margin-left:auto">
            ${b.id!=null?`<button onclick="openBudgetDetail(${_jsArg(b.katId)})" style="background:var(--surf3);border:none;color:var(--p);border-radius:8px;padding:5px 10px;font-size:12px;font-weight:700;cursor:pointer">📊 Tren</button>
            <button onclick="editBudget(${_jsArg(b.id)})" style="background:var(--surf2);border:1px solid var(--bdr);color:var(--txt2);border-radius:8px;padding:5px 10px;font-size:12px;font-weight:700;cursor:pointer">✏️</button>
            <button onclick="delBudget(${_jsArg(b.id)})" style="background:none;border:none;color:var(--txt3);cursor:pointer;font-size:13px;padding:5px 7px">✕</button>`:`<span style="font-size:11px;color:var(--txt3);padding:4px 8px;background:var(--surf2);border-radius:8px">${isFutureMonth?'Tersalin':'Riwayat'}</span>`}
          </div>
        </div>
      </div>`;
    });
    h+=`</div>`;

    // ── COPY BUDGET KE BULAN BERIKUTNYA ──
    const nextM=budgetM===11?0:budgetM+1;
    const nextY=budgetM===11?budgetY+1:budgetY;
    const nextLabel=cycleMonthLabel(nextM,nextY,'long');
    h+=`<div style="margin:4px 14px 12px;padding:13px 14px;background:var(--surf2);border:1px solid var(--bdr);border-radius:14px;display:flex;align-items:center;flex-wrap:wrap;gap:10px;box-sizing:border-box;overflow:hidden">
      <div style="font-size:22px;flex-shrink:0">📋</div>
      <div style="flex:1 1 160px;min-width:0;overflow-wrap:anywhere">
        <div style="font-size:13px;font-weight:700;color:var(--txt)">Salin ke Periode Berikutnya</div>
        <div style="font-size:12px;color:var(--txt3);margin-top:1px">Copy semua budget ke ${nextLabel}</div>
      </div>
      <button onclick="copyBudgetToNextMonth()" style="background:var(--p);color:#fff;border:none;border-radius:10px;padding:8px 12px;font-size:12px;font-weight:700;cursor:pointer;white-space:nowrap;flex-shrink:0">Salin →</button>
    </div>`;

    // ── TOMBOL NOTIF ──
    const notifOk='Notification' in window && Notification.permission==='granted';
    h+=`<div class="${notifOk?'ukp-box-inc':''}" style="margin:0 14px 16px;${notifOk?'':'background:var(--surf2);border:1.5px solid var(--bdr);'}border-radius:13px;padding:13px 14px;display:flex;align-items:center;flex-wrap:wrap;gap:10px;box-sizing:border-box;overflow:hidden">
      <span style="font-size:20px;flex-shrink:0">${notifOk?'🔔':'🔕'}</span>
      <div style="flex:1 1 160px;min-width:0;overflow-wrap:anywhere">
        <div style="font-size:13px;font-weight:700;color:var(--txt)">${notifOk?'Notifikasi Budget Aktif':'Aktifkan Notifikasi Budget'}</div>
        <div style="font-size:12px;color:var(--txt2);margin-top:2px">${notifOk?'Kamu dapat notif saat budget hampir habis':'Dapat peringatan otomatis saat mendekati atau melewati budget'}</div>
      </div>
      ${notifOk?'':`<button onclick="setupBudgetNotif()" style="background:var(--p);color:#fff;border:none;border-radius:10px;padding:8px 12px;font-size:12px;font-weight:700;cursor:pointer;white-space:nowrap;flex-shrink:0">Aktifkan</button>`}
    </div>`;
  }
  h+=`</div>`;
  document.getElementById('moreBody').innerHTML=h;
}

function openAddBudget(){
  const katExp=S.kat.filter(k=>k.tipe==='pengeluaran');
  const usedKatIds=S.budget.map(b=>String(b.katId));
  const availKat=katExp.filter(k=>!usedKatIds.includes(String(k.id)));
  if(!availKat.length){toast('Semua kategori pengeluaran sudah punya budget');return;}
  const sym=getCurrencyCfg().sym;
  const sh=document.getElementById('genSheet');
  sh.innerHTML=`<div class="sheet-handle"></div>
    <div class="sheet-title">🎯 Atur Budget Baru</div>
    <div style="background:var(--surf2);border-radius:12px;padding:11px 13px;margin-bottom:14px;font-size:12px;color:var(--txt2);line-height:1.6;border:1px solid var(--bdr)">
      💡 Budget adalah batas pengeluaran maksimal per periode untuk satu kategori. Kamu akan dapat notifikasi saat pengeluaran mencapai 80% dan 100% dari budget.
    </div>
    <div class="fld"><label>Kategori Pengeluaran</label>
      <select id="bKat" onchange="previewBudgetSaran()" style="width:100%;padding:12px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit;-webkit-appearance:none">
        ${availKat.map(k=>`<option value="${esc(String(k.id))}">${k.ico||''} ${esc(k.nama)}</option>`).join('')}
      </select>
    </div>
    <div class="fld" style="margin-top:12px">
      <label>Batas Budget per Bulan (${esc(sym)})</label>
      <input id="bAmt" type="text" placeholder="0" inputmode="decimal" oninput="formatRupiahInput(this);previewBudgetSaran()" style="width:100%;padding:12px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit">
      <div id="budgetSaran" style="margin-top:8px;display:flex;gap:6px;flex-wrap:wrap"></div>
    </div>
    <div id="budgetPreview" style="display:none;margin-top:4px;background:var(--surf3);border-radius:11px;padding:11px 13px;font-size:12px;color:var(--txt2)"></div>
    <div style="display:grid;grid-template-columns:1fr 2fr;gap:9px;margin-top:16px">
      <button class="btn btn-g" onclick="closeSheet('ovGen')">Batal</button>
      <button class="btn btn-p" onclick="saveBudget()">✓ Simpan Budget</button>
    </div>`;
  openSheet('ovGen');
  // Tampilkan saran nominal berdasarkan histori
  setTimeout(()=>previewBudgetSaran(),100);
}

function previewBudgetSaran(){
  const katId=_idVal(document.getElementById('bKat')?.value);
  if(katId===null)return;
  // Rata-rata 3 bulan terakhir untuk kategori ini
  const cur=getCurrentCycleMY();
  const avgs=[];
  for(let i=1;i<=3;i++){
    let m=cur.m-i,y=cur.y;
    if(m<0){m+=12;y--;}
    const exp=txMonth(m,y).filter(t=>isRealExpense(t)&&_sameId(t.kat,katId)).reduce((s,t)=>s+(+t.jumlah),0);
    if(exp>0)avgs.push(exp);
  }
  const saranEl=document.getElementById('budgetSaran');
  const previewEl=document.getElementById('budgetPreview');
  if(!saranEl)return;
  if(avgs.length){
    const avg=Math.round(avgs.reduce((s,v)=>s+v,0)/avgs.length);
    const sarans=[
      {lbl:'Rata-rata',val:avg},
      {lbl:'Hemat 20%',val:Math.round(avg*0.8)},
      {lbl:'Longgar 20%',val:Math.round(avg*1.2)},
    ];
    saranEl.innerHTML=sarans.map(s=>`<button onclick="document.getElementById('bAmt').value=${_jsArg(formatMoneyVal(s.val))};previewBudgetSaran()" style="background:var(--surf3);border:1.5px solid var(--bdr);border-radius:10px;padding:5px 12px;font-size:12px;font-weight:700;color:var(--p);cursor:pointer">${s.lbl}: ${rps(s.val)}</button>`).join('');
    if(previewEl){
      previewEl.style.display='block';
      previewEl.innerHTML=`📊 Rata-rata pengeluaran kategori ini 3 bulan terakhir: <b>${rps(avg)}</b>`;
    }
  }else{
    saranEl.innerHTML=`<span style="font-size:12px;color:var(--txt3)">Belum ada histori pengeluaran untuk kategori ini</span>`;
    if(previewEl)previewEl.style.display='none';
  }
  // Update preview saat input amount
  const amtEl=document.getElementById('bAmt');
  if(!amtEl)return;
  const amt=parseRupiahInput(amtEl);
  if(amt>0&&avgs.length){
    const avg2=Math.round(avgs.reduce((s,v)=>s+v,0)/avgs.length);
    const diff=amt-avg2;
    if(previewEl){
      previewEl.style.display='block';
      previewEl.innerHTML=`📊 Rata-rata 3 bln lalu: ${rps(avg2)} · Budget ini ${diff>=0?`<b style="color:var(--inc)">lebih longgar ${rps(diff)}</b>`:`<b style="color:var(--exp)">lebih ketat ${rps(Math.abs(diff))}</b>`} dari kebiasaan`;
    }
  }
}

function editBudget(id){
  const b=S.budget.find(x=>_sameId(x.id,id));
  if(!b)return;
  const sym=getCurrencyCfg().sym;
  const sh=document.getElementById('genSheet');
  sh.innerHTML=`<div class="sheet-handle"></div>
    <div class="sheet-title">✏️ Edit Budget — ${ki(b.katId)} ${esc(kn(b.katId))}</div>
    <div class="fld"><label>Batas Budget per Bulan (${esc(sym)})</label>
      <input id="bAmt" type="text" value="${esc(formatMoneyVal(b.amount))}" inputmode="decimal" oninput="formatRupiahInput(this)" style="width:100%;padding:12px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit">
    </div>
    <input type="hidden" id="bEditId" value="${esc(String(b.id))}">
    <input type="hidden" id="bKat" value="${esc(String(b.katId))}">
    <div style="display:grid;grid-template-columns:1fr 2fr;gap:9px;margin-top:16px">
      <button class="btn btn-g" onclick="closeSheet('ovGen')">Batal</button>
      <button class="btn btn-p" onclick="saveBudget()">✓ Simpan</button>
    </div>`;
  openSheet('ovGen');
}

function saveBudget(){
  const katId=_idVal(document.getElementById('bKat').value);
  const amount=parseRupiahInput(document.getElementById('bAmt'));
  const minAmt=getCurrencyCfg().minBudget;
  if(!amount){toast('Masukkan jumlah budget');return;}
  if(amount<minAmt){toast('Budget minimal '+rp(minAmt));return;}
  const editId=_idVal(document.getElementById('bEditId')?.value);
  if(editId!==null){
    const b=S.budget.find(x=>_sameId(x.id,editId));
    if(b){b.amount=amount;b.notif80=false;b.notif100=false;b.updatedAt=Date.now();_resetBudgetNotifCache(b.katId);}
  }else{
    const existing=S.budget.find(b=>_sameId(b.katId,katId));
    if(existing){existing.amount=amount;existing.notif80=false;existing.notif100=false;existing.updatedAt=Date.now();}
    else{S.budget.push({id:luid(),katId,amount,notif80:false,notif100:false,updatedAt:Date.now()});}
    _resetBudgetNotifCache(katId);
  }
  LS.s('budget',S.budget);
  closeSheet('ovGen');
  showBudget();
  toast('✅ Budget disimpan');
  // Minta izin notif jika belum
  if('Notification' in window && Notification.permission==='default'){
    setTimeout(()=>setupBudgetNotif(),600);
  }
}

function delBudget(id){
  const b=S.budget.find(x=>_sameId(x.id,id));
  if(!b)return;
  _confirm(`Hapus budget untuk "${esc(kn(b.katId))}"?`, ()=>{
  _resetBudgetNotifCache(b.katId);
  S.budget=S.budget.filter(x=>!_sameId(x.id,id));
  LS.s('budget',S.budget);
  showBudget();
  toast('Budget dihapus');
  },{},{ icon:'📊', okLabel:'Hapus Budget', danger:true });
}

// ── NOTIFIKASI BUDGET ──
function setupBudgetNotif(){
  if(!('Notification' in window)){toast('Browser tidak mendukung notifikasi');return;}
  if(Notification.permission==='granted'){
    toast('🔔 Notifikasi sudah aktif!');
    showBudget();
    return;
  }
  requestNotifPermission().then(ok=>{
    if(ok){
      toast('🔔 Notifikasi budget aktif! Kamu akan dapat peringatan otomatis.');
      checkBudgetNotif();
      showBudget();
    }else{
      toast('⚠️ Izin notifikasi ditolak. Aktifkan di pengaturan browser.');
    }
  });
}

// Cek budget dan kirim notif — dipanggil saat saveTx() dan saat boot
function checkBudgetNotif(){
  if(S.config&&S.config.budgetAlert===false)return;
  if(!('Notification' in window)||Notification.permission!=='granted')return;
  if(!S.budget.length)return;
  const cur=getCurrentCycleMY();
  const mn=txMonth(cur.m,cur.y);
  const periodKey=_budgetNotifPeriodKey();

  // Bersihkan key notifikasi budget periode lama agar localStorage tetap bersih
  try{
    const suffix='_'+periodKey;
    for(let i=localStorage.length-1;i>=0;i--){
      const k=localStorage.key(i);
      if(k&&(k.startsWith('ukp_bnotif80_')||k.startsWith('ukp_bnotif100_'))&&!k.endsWith(suffix)){
        localStorage.removeItem(k);
      }
    }
  }catch(e){}

  S.budget.forEach(b=>{
    const exp=mn.filter(t=>isRealExpense(t)&&_sameId(t.kat,b.katId)).reduce((s,t)=>s+(+t.jumlah),0);
    const pct=b.amount>0?(exp/b.amount)*100:0;
    const katName=kn(b.katId);

    // Notif 100% — terlampaui
    const key100='ukp_bnotif100_'+b.katId+'_'+periodKey;
    if(pct>=100&&!localStorage.getItem(key100)){
      sendLocalNotif(
        '🚨 Budget '+katName+' Terlampaui!',
        'Pengeluaran '+rps(exp)+' sudah melewati budget '+rps(b.amount)+' ('+Math.round(pct)+'%)',
      );
      localStorage.setItem(key100,'1');
    }

    // Notif 80% — hampir habis (hanya jika belum notif 100%)
    const key80='ukp_bnotif80_'+b.katId+'_'+periodKey;
    if(pct>=80&&pct<100&&!localStorage.getItem(key80)){
      sendLocalNotif(
        '⚠️ Budget '+katName+' Hampir Habis',
        'Sudah '+rps(exp)+' dari budget '+rps(b.amount)+' ('+Math.round(pct)+'%). Sisa '+rps(b.amount-exp),
      );
      localStorage.setItem(key80,'1');
    }
  });
}

// Toast peringatan in-app saat catat transaksi (lebih ringan dari notif OS)
function checkBudgetToast(katId, tipeTransaksi){
  if(S.config&&S.config.budgetAlert===false)return;
  if(tipeTransaksi!=='pengeluaran')return;
  if(!S.budget.length)return;
  const b=S.budget.find(x=>_sameId(x.katId,katId));
  if(!b)return;
  const cur=getCurrentCycleMY();
  const mn=txMonth(cur.m,cur.y);
  const exp=mn.filter(t=>isRealExpense(t)&&_sameId(t.kat,katId)).reduce((s,t)=>s+(+t.jumlah),0);
  const pct=b.amount>0?(exp/b.amount)*100:0;
  if(pct>=100){
    toast('🚨 Budget '+kn(katId)+' terlampaui! ('+Math.round(pct)+'%)');
  }else if(pct>=80){
    toast('⚠️ Budget '+kn(katId)+' hampir habis — sisa '+rps(b.amount-exp),3500);
  }
}

function testBrowserNotif(){
  if(!('Notification' in window)){toast('Browser tidak mendukung notifikasi');return;}
  if(Notification.permission!=='granted'){
    toast('⚠️ Izin notifikasi belum aktif di browser');
    return;
  }
  const sent=sendLocalNotif(
    '🔔 Test Notifikasi UangKu Pro',
    'Notifikasi browser aktif dan siap memberi pengingat budget & tagihan.'
  );
  checkBudgetNotif();
  checkTagihanNotif();
  closeSheet('ovGen');
  toast(sent?'🔔 Notifikasi uji dikirim ke browser kamu!':'⚠️ Browser memblokir pembuatan notifikasi. Cek pengaturan izin situs.');
}

// ── SETTING ──
function showNotifSetupSheet(){
  const sh=document.getElementById('genSheet');
  const perm='Notification' in window?Notification.permission:'unsupported';
  const isGranted=perm==='granted';
  const isDenied=perm==='denied';
  const isUnsupported=perm==='unsupported';
  sh.innerHTML=`<div class="sheet-handle"></div>
    <div class="sheet-title">🔔 Notifikasi Browser</div>
    ${isUnsupported?`
    <div class="ukp-box-warn" style="border-radius:12px;padding:14px;margin-bottom:16px;font-size:13px;line-height:1.6">
      ⚠️ <strong>Browser ini tidak mendukung Web Notification.</strong><br>
      Pengingat budget &amp; tagihan tetap tampil di Pusat Notifikasi dalam aplikasi.
    </div>`:isDenied?`
    <div class="ukp-box-exp" style="border-radius:12px;padding:14px;margin-bottom:16px;font-size:13px;line-height:1.6">
      🚫 <strong>Notifikasi diblokir oleh browser.</strong><br>
      Untuk mengaktifkan:<br>
      1. Klik ikon 🔒 di address bar browser<br>
      2. Cari "Notifikasi" → set ke "Izinkan"<br>
      3. Refresh halaman ini
    </div>`:isGranted?`
    <div class="ukp-box-inc" style="border-radius:12px;padding:14px;margin-bottom:16px;font-size:13px;line-height:1.6">
      ✅ <strong>Notifikasi sudah aktif!</strong><br>
      Kamu akan mendapat peringatan untuk budget, tagihan, dan pengingat lainnya.
    </div>`:`
    <div style="background:var(--surf2);border:1.5px solid var(--bdr2);border-radius:12px;padding:14px;margin-bottom:16px;font-size:13px;color:var(--txt2);line-height:1.6">
      🔕 Notifikasi belum diizinkan.<br>
      Aktifkan agar dapat peringatan budget & tagihan otomatis.
    </div>`}
    <div style="display:flex;flex-direction:column;gap:10px">
      ${!isUnsupported&&!isGranted&&!isDenied?`<button class="btn btn-p" onclick="requestNotifPermission().then(ok=>{if(ok){if(typeof _ensureTagihanNotifScheduler==='function')_ensureTagihanNotifScheduler();checkBudgetNotif();checkTagihanNotif();toast('🔔 Notifikasi berhasil diaktifkan!');showNotifSetupSheet();}else{toast('Izin ditolak. Aktifkan manual di setting browser.');showNotifSetupSheet();}})">🔔 Aktifkan Notifikasi Sekarang</button>`:''}
      ${isGranted?`<button class="btn btn-g" onclick="testBrowserNotif()">📤 Test Kirim Notifikasi</button>`:''}
      <button class="btn btn-g" onclick="closeSheet('ovGen');showSetting()">← Kembali</button>
    </div>
    <div style="margin-top:16px;padding:12px;background:var(--surf2);border-radius:10px;font-size:12px;color:var(--txt3);line-height:1.6">
      ℹ️ <strong>Catatan:</strong> Notifikasi browser bersifat lokal — hanya muncul saat halaman ini terbuka/aktif di browser. Untuk notifikasi penuh saat app tertutup, gunakan versi Android/APK.
    </div>`;
  openSheet('ovGen');
}
function showSetting(){
  _resetMoreScroll();
  const cfg=S.config;
  const thms=[
    {id:'',        label:'Deep Indigo',  clr:'#4F46E5', grad:'linear-gradient(135deg,#4F46E5,#173B7A)',  tag:'Default'},
    {id:'th-midnight', label:'Midnight Blue', clr:'#1D4ED8', grad:'linear-gradient(135deg,#1D4ED8,#1E3A8A)', tag:'Eksekutif'},
    {id:'th-emerald',  label:'Emerald',       clr:'#059669', grad:'linear-gradient(135deg,#059669,#047857)', tag:'Growth'},
    {id:'th-crimson',  label:'Crimson',       clr:'#B91C1C', grad:'linear-gradient(135deg,#B91C1C,#991B1B)', tag:'Bold'},
    {id:'th-rosegold', label:'Rose Gold',     clr:'#BE185D', grad:'linear-gradient(135deg,#BE185D,#9D174D)', tag:'Luxury'},
    {id:'th-slate',    label:'Slate',         clr:'#334155', grad:'linear-gradient(135deg,#334155,#1E293B)', tag:'Minimal'},
    {id:'th-amber',    label:'Amber Gold',    clr:'#B45309', grad:'linear-gradient(135deg,#B45309,#92400E)', tag:'Prestige'},
    {id:'th-violet',   label:'Violet',        clr:'#7C3AED', grad:'linear-gradient(135deg,#7C3AED,#6D28D9)', tag:'Creative'},
    {id:'th-tealink',  label:'Teal Ink',      clr:'#0D9488', grad:'linear-gradient(135deg,#0D9488,#0F766E)', tag:'Fintech'},
  ];
  const curTheme=cfg.theme||'';
  const curAccent=cfg.accent||'';
  const patterns=[
    {id:'',label:'Polos',ico:'⬜'},
    {id:'pat-dots',label:'Titik-titik',ico:'🔵'},
    {id:'pat-waves',label:'Gelombang',ico:'〰️'},
    {id:'pat-geo',label:'Geometri',ico:'🔷'},
    {id:'pat-mesh',label:'Mesh',ico:'#️⃣'},
    {id:'pat-circuit',label:'Sirkuit',ico:'⚡'},
  ];
  const curPat=cfg.pattern||'';
  const curFontSize=cfg.fontSize||'normal';
  const curCurrency=cfg.currency||'IDR';
  const curStartDay=cfg.startDay||'1';

  const _cloudCfg=LS.g('cloudCfg');
  const cloudStatusTxt=_cloudCfg&&_cloudCfg.roomId?('Aktif · Room: '+esc(_cloudCfg.roomId)):'Belum dikonfigurasi';
  const autoLockTxt=S.config.autoLock==='off'?'Nonaktif':S.config.autoLock?(S.config.autoLock+' menit'):'5 menit';
  // SVG helper untuk set-ico
  const sico=(id,clr)=>`<svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="${clr}" style="color:${clr}" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round"><use href="#ico-${id}"/></svg>`;
  let h=`<div class="inner"><div class="inner-hdr"><button type="button" class="inner-back" onclick="renderMore()">‹ Kembali</button><div class="inner-tit"><svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="round"><use href="#ico-settings"/></svg>Pengaturan</div></div>

  <div class="set-sec"><div class="set-tit">Profil</div>
    <div class="set-item" onclick="editNama()"><div class="set-ico ic-p">${sico('user','#4338CA')}</div><div class="set-inf"><div class="set-name">Nama Pengguna</div><div class="set-sub">${esc(cfg.nama)}</div></div><span class="set-arrow">›</span></div>
    <div class="set-item" onclick="changeLogo()"><div class="set-ico ic-t">${sico('wallet','#0D9488')}</div><div class="set-inf"><div class="set-name">Logo & Nama Aplikasi</div><div class="set-sub">${esc(cfg.appNama||'UangKu Pro')}</div></div><span class="set-arrow">›</span></div>
  </div>

  <div class="set-sec"><div class="set-tit">Tema Visual</div>
    <div style="display:flex;flex-direction:column;gap:10px;padding:4px 0 14px">
      ${[
        {id:'',            label:'Default',        sub:'Indigo Modern · Bersih & profesional',   preview:'linear-gradient(135deg,#3158D4 0%,#173B7A 50%,#6F8BE8 100%)',  ico:'💼', dark:false},
        {id:'th-aesthetic',label:'Aesthetic Home',  sub:'Terracotta · Sage · Warm cream',         preview:'linear-gradient(135deg,#C17C5A 0%,#D4956F 50%,#8B9E7E 100%)',  ico:'🏠', dark:false},
        {id:'th-neondark', label:'Neon Dark',       sub:'Hitam pekat · Cyan glow · Tech vibes',  preview:'linear-gradient(135deg,#080808 0%,#111111 40%,#00F5D4 100%)',   ico:'⚡', dark:true},
        {id:'th-nature',   label:'Nature & Calm',   sub:'Forest green · Linen · Earth tone',     preview:'linear-gradient(135deg,#5C7A5F 0%,#7A9E7E 50%,#A0845C 100%)',  ico:'🌿', dark:false},
      ].map(t=>{
        const isActive=curTheme===(t.id);
        return`<div onclick="setTheme('${t.id}')" style="cursor:pointer;border-radius:16px;overflow:hidden;border:2.5px solid ${isActive?'var(--p)':'var(--bdr2)'};box-shadow:${isActive?'0 4px 20px rgba(var(--prgb),.25)':'none'};transition:all .2s;display:flex;align-items:stretch">
          <!-- Preview strip -->
          <div style="width:72px;flex-shrink:0;background:${t.preview};display:flex;align-items:center;justify-content:center;font-size:22px;position:relative">
            ${isActive?`<div style="position:absolute;inset:0;display:flex;align-items:center;justify-content:center;background:rgba(0,0,0,.25)"><div style="width:22px;height:22px;background:#fff;border-radius:50%;display:flex;align-items:center;justify-content:center;font-size:13px">✓</div></div>`:t.ico}
            ${t.dark?`<div style="position:absolute;top:4px;right:4px;background:#00F5D4;border-radius:4px;padding:1px 4px;font-size:7px;font-weight:800;color:#080808">DARK</div>`:''}
          </div>
          <!-- Info -->
          <div style="flex:1;padding:11px 14px;background:var(--surf2)">
            <div style="font-size:13px;font-weight:800;color:${isActive?'var(--p)':'var(--txt)'}">${t.label}</div>
            <div style="font-size:12px;color:var(--txt3);margin-top:2px;line-height:1.4">${t.sub}</div>
          </div>
          <div style="display:flex;align-items:center;padding-right:12px;background:var(--surf2)">
            <div style="width:20px;height:20px;border-radius:50%;border:2px solid ${isActive?'var(--p)':'var(--bdr2)'};background:${isActive?'var(--p)':'transparent'};display:flex;align-items:center;justify-content:center">
              ${isActive?'<div style="width:8px;height:8px;border-radius:50%;background:#fff"></div>':''}
            </div>
          </div>
        </div>`;
      }).join('')}
    </div>
  </div>

  <div class="set-sec"><div class="set-tit">Warna Aksen</div>
    <div style="display:grid;grid-template-columns:repeat(3,1fr);gap:9px;padding:4px 0 12px">
      ${thms.map(t=>`<div onclick="setAccent('${t.id}')" style="cursor:pointer;border-radius:14px;overflow:hidden;border:2.5px solid ${t.id===curAccent?t.clr:'var(--bdr2)'};transition:all .2s;box-shadow:${t.id===curAccent?'0 4px 16px '+t.clr+'44':'none'}">
        <div style="height:50px;background:${t.grad};display:flex;align-items:center;justify-content:center;position:relative">
          ${t.id===curAccent?'<div style="width:20px;height:20px;background:rgba(255,255,255,.92);border-radius:50%;display:flex;align-items:center;justify-content:center;font-size:12px;font-weight:800;color:'+t.clr+'">✓</div>':''}
          <div style="position:absolute;top:5px;right:5px;background:rgba(0,0,0,.25);border-radius:20px;padding:1px 5px;font-size:8px;font-weight:700;color:#fff">${t.tag||''}</div>
        </div>
        <div style="background:var(--surf2);padding:5px 4px;text-align:center;font-size:12px;font-weight:700;color:${t.id===curAccent?t.clr:'var(--txt2)'}">${t.label}</div>
      </div>`).join('')}
    </div>
  </div>

  <div class="set-sec"><div class="set-tit">Motif / Pattern Header</div>
    <div style="display:grid;grid-template-columns:repeat(3,1fr);gap:8px;padding:4px 0 12px">
      ${patterns.map(p=>`<div onclick="setPattern('${p.id}')" style="cursor:pointer;border-radius:12px;padding:10px 6px;background:var(--surf2);border:2.5px solid ${p.id===curPat?'var(--p)':'transparent'};transition:all .2s;text-align:center">
        <div style="font-size:18px;margin-bottom:4px">${p.ico}</div>
        <div style="font-size:12px;font-weight:700;color:${p.id===curPat?'var(--p)':'var(--txt2)'}">${p.label}</div>
      </div>`).join('')}
    </div>
  </div>

  <div class="set-sec"><div class="set-tit">Tampilan</div>
    <div class="set-item" onclick="toggleDark()"><div class="set-ico ic-o">${dark?sico('sun','#D97706'):sico('moon','#D97706')}</div><div class="set-inf"><div class="set-name">Mode Gelap</div><div class="set-sub">${dark?'Aktif':'Nonaktif'}</div></div><div class="sw ${dark?'on':''}"></div></div>
    <div class="set-item" onclick="changeFontSize()"><div class="set-ico ic-p"><svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="#4338CA" stroke-width="1.9" stroke-linecap="round"><path d="M4 20l4-12 4 12M6.5 14.5h5M15 8v12M13 8h4"/></svg></div><div class="set-inf"><div class="set-name">Ukuran Font</div><div class="set-sub">${curFontSize==='small'?'Kecil':curFontSize==='large'?'Besar':'Normal'}</div></div><span class="set-arrow">›</span></div>
  </div>

  <div class="set-sec"><div class="set-tit">Aksesibilitas</div>
    <div class="set-item" onclick="toggleHighContrast();showSetting()"><div class="set-ico ic-b"><svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="#1E3A8A" stroke-width="1.9" stroke-linecap="round"><circle cx="12" cy="12" r="9"/><path d="M12 3v18M3 12h9"/><path fill="#1E3A8A" d="M12 3a9 9 0 0 1 0 18z" opacity=".25"/></svg></div><div class="set-inf"><div class="set-name">Kontras Tinggi</div><div class="set-sub">${cfg.highContrast?'Aktif · Teks lebih tebal & kontras':'Nonaktif'}</div></div><div class="sw ${cfg.highContrast?'on':''}"></div></div>
    <div class="set-item" onclick="toggleReduceMotion();showSetting()"><div class="set-ico ic-g"><svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="#059669" stroke-width="1.9" stroke-linecap="round"><path d="M5 3l14 9-14 9V3z"/></svg></div><div class="set-inf"><div class="set-name">Kurangi Animasi</div><div class="set-sub">${cfg.reduceMotion?'Aktif · Animasi diminimalkan':'Nonaktif'}</div></div><div class="sw ${cfg.reduceMotion?'on':''}"></div></div>
  </div>

  <div class="set-sec"><div class="set-tit">Preferensi</div>
    <div class="set-item" onclick="changeStartDay()"><div class="set-ico ic-y">${sico('kalender','#B45309')}</div><div class="set-inf"><div class="set-name">Awal Bulan Laporan</div><div class="set-sub">Tanggal ${esc(String(curStartDay))} setiap bulan</div></div><span class="set-arrow">›</span></div>
    <div class="set-item" onclick="changeCurrency()"><div class="set-ico ic-g"><svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="#059669" stroke-width="1.9" stroke-linecap="round"><circle cx="12" cy="12" r="9"/><path d="M9 9h6M9 12h6M9 15h6"/><path d="M12 7v10" stroke-width="1.4" opacity=".5"/></svg></div><div class="set-inf"><div class="set-name">Mata Uang</div><div class="set-sub">${esc(curCurrency)} (${esc(getCurrencyCfg().sym)})</div></div><span class="set-arrow">›</span></div>
    <div class="set-item" onclick="changeEmergencyKey()"><div class="set-ico ic-o">${sico('shield','#D97706')}</div><div class="set-inf"><div class="set-name">Kata Kunci Darurat</div><div class="set-sub">Untuk akses jika lupa PIN</div></div><span class="set-arrow">›</span></div>
    <div class="set-item" onclick="toggleBudgetAlert();showSetting()"><div class="set-ico ic-r">${sico('bell','#DC2626')}</div><div class="set-inf"><div class="set-name">Notifikasi Budget</div><div class="set-sub">${cfg.budgetAlert!==false?'Aktif':'Nonaktif'}</div></div><div class="sw ${cfg.budgetAlert!==false?'on':''}"></div></div>
    ${(()=>{
      const np='Notification' in window?Notification.permission:'unsupported';
      const npLabel=np==='granted'?'✅ Aktif':np==='denied'?'🚫 Diblokir browser':'🔕 Belum diizinkan';
      const npColor=np==='granted'?'var(--inc)':np==='denied'?'var(--exp)':'var(--txt2)';
      return '<div class="set-item" onclick="showNotifSetupSheet()"><div class="set-ico ic-o">'+sico('bell','#D97706')+'</div><div class="set-inf"><div class="set-name">Izin Notifikasi Browser</div><div class="set-sub" style="color:'+npColor+'">'+npLabel+' — Tap untuk kelola</div></div><span class="set-arrow">›</span></div>';
    })()}
    <div class="set-item" onclick="toggleSaldoWarning();showSetting()"><div class="set-ico ic-b"><svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="#1E3A8A" stroke-width="1.9" stroke-linecap="round"><path d="M10.29 3.86L1.82 18a2 2 0 0 0 1.71 3h16.94a2 2 0 0 0 1.71-3L13.71 3.86a2 2 0 0 0-3.42 0z"/><line x1="12" y1="9" x2="12" y2="13"/><line x1="12" y1="17" x2="12.01" y2="17"/></svg></div><div class="set-inf"><div class="set-name">Peringatan Saldo Minus</div><div class="set-sub">${cfg.saldoWarning!==false?'Aktif':'Nonaktif'}</div></div><div class="sw ${cfg.saldoWarning!==false?'on':''}"></div></div>
    <div class="set-item" onclick="togglePrediksi();showSetting()">
      <div class="set-ico ic-y"><svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="#B45309" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round"><path d="M2 12s3-7 10-7 10 7 10 7-3 7-10 7-10-7-10-7z"/><circle cx="12" cy="12" r="3"/><path d="M12 2v2M12 20v2M4.22 4.22l1.42 1.42M18.36 18.36l1.42 1.42"/></svg></div>
      <div class="set-inf"><div class="set-name">Prediksi Akhir Bulan</div><div class="set-sub">${cfg.showPrediksi!==false?'Aktif · Tampil di halaman Laporan':'Nonaktif · Disembunyikan'}</div></div>
      <div class="sw ${cfg.showPrediksi!==false?'on':''}"></div>
    </div>
    <div class="set-item" onclick="toggleBudgetHarian();showSetting()">
      <div class="set-ico ic-g"><svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="#059669" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round"><rect x="3" y="4" width="18" height="18" rx="2"/><path d="M16 2v4M8 2v4M3 10h18"/><path d="M8 14h.01M12 14h.01M16 14h.01M8 18h.01M12 18h.01"/></svg></div>
      <div class="set-inf"><div class="set-name">Budget Harian</div><div class="set-sub">${cfg.showBudgetHarian!==false?'Aktif · Tampil di halaman Laporan':'Nonaktif · Disembunyikan'}</div></div>
      <div class="sw ${cfg.showBudgetHarian!==false?'on':''}"></div>
    </div>
  </div>

  <div class="set-sec"><div class="set-tit">Keamanan</div>
    <div class="set-item" onclick="editPin()"><div class="set-ico ic-b">${sico('lock','#1E3A8A')}</div><div class="set-inf"><div class="set-name">PIN</div><div class="set-sub">${cfg.pin?'PIN aktif · terenkripsi PBKDF2':'Belum diatur'}</div></div><span class="set-arrow">›</span></div>
    ${cfg.pin?'<div class="set-item" onclick="disPin()"><div class="set-ico ic-r">'+sico('lock','#DC2626')+'</div><div class="set-inf"><div class="set-name">Nonaktifkan PIN</div></div><span class="set-arrow">›</span></div>':''}
    <div class="set-item" onclick="editPw()"><div class="set-ico ic-g">${sico('lock','#059669')}</div><div class="set-inf"><div class="set-name">Kata Sandi</div><div class="set-sub">${cfg.password?'Aktif':'Belum diatur'}</div></div><span class="set-arrow">›</span></div>
    ${cfg.password?'<div class="set-item" onclick="disPw()"><div class="set-ico ic-r">'+sico('lock','#DC2626')+'</div><div class="set-inf"><div class="set-name">Nonaktifkan Kata Sandi</div></div><span class="set-arrow">›</span></div>':''}
    <div class="set-item" onclick="showBiometricSettings()"><div class="set-ico ic-p">${sico('shield','#4338CA')}</div><div class="set-inf"><div class="set-name">Biometrik (Sidik Jari / Face ID)</div><div class="set-sub">${localStorage.getItem('ukp_bioCredId')?'✅ Terdaftar · tap untuk kelola':'Belum didaftarkan · tap untuk setup'}</div></div><span class="set-arrow">›</span></div>
    <div class="set-item" onclick="changeAutoLock()"><div class="set-ico ic-b"><svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="#1E3A8A" stroke-width="1.9" stroke-linecap="round"><circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 3"/></svg></div><div class="set-inf"><div class="set-name">Auto-Lock</div><div class="set-sub">${autoLockTxt}</div></div><span class="set-arrow">›</span></div>
    <div class="set-item" onclick="showCloudSetup()"><div class="set-ico ic-p">${sico('cloud','#4338CA')}</div><div class="set-inf"><div class="set-name">Sinkronisasi Cloud</div><div class="set-sub">${cloudStatusTxt}</div></div><span class="set-arrow">›</span></div>
    <div class="set-item" onclick="showFirebaseDataChecker()"><div class="set-ico ic-g"><svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="#059669" stroke-width="1.9" stroke-linecap="round"><circle cx="11" cy="11" r="7"/><path d="m21 21-4.35-4.35"/></svg></div><div class="set-inf"><div class="set-name">Cek Data di Firebase</div><div class="set-sub">${_cloudCfg&&_cloudCfg.roomId?'Tap untuk lihat data & status sync di cloud':'Firebase belum dikonfigurasi — tap Sinkronisasi Cloud dulu'}</div></div><span class="set-arrow">›</span></div>
  </div>

  <div class="set-sec"><div class="set-tit">Export & Backup</div>
    <div class="set-item" onclick="showExportOptions()"><div class="set-ico ic-g">${sico('laporan','#059669')}</div><div class="set-inf"><div class="set-name">Export Excel</div><div class="set-sub">Export dengan filter rentang tanggal</div></div><span class="set-arrow">›</span></div>
    <div class="set-item" onclick="exportJSON();toast('✅ Backup tersimpan!')"><div class="set-ico ic-p">${sico('backup','#4338CA')}</div><div class="set-inf"><div class="set-name">Backup Sekarang (.json)</div><div class="set-sub">${(()=>{const lb=localStorage.getItem('ukp_lastManualBackup');return lb?'Terakhir: '+new Date(+lb).toLocaleDateString('id-ID',{day:'numeric',month:'long',year:'numeric'}):'Simpan salinan file cadangan lokal';})()}</div></div><span class="set-arrow">›</span></div>
    <div class="set-item" onclick="toggleAutoBackup();showSetting()"><div class="set-ico ic-o">${sico('bell','#D97706')}</div><div class="set-inf"><div class="set-name">Backup Otomatis Harian</div><div class="set-sub">${cfg.autoBackup!==false?'Aktif · Pengingat backup harian':'Nonaktif'}</div></div><div class="sw ${cfg.autoBackup!==false?'on':''}"></div></div>
    ${!_isStandaloneMode()?'<div class="set-item" onclick="triggerInstall()"><div class="set-ico ic-p">'+sico('install','#4338CA')+'</div><div class="set-inf"><div class="set-name">Pasang Aplikasi (PWA)</div><div class="set-sub">Pasang di layar utama untuk akses offline penuh</div></div><span class="set-arrow">›</span></div>':''}
  </div>

  <div class="set-sec"><div class="set-tit" style="color:var(--exp)">Zona Berbahaya</div>
    <div class="set-item" onclick="doReset()" style="border-color:#FFCDD2">
      <div class="set-ico ic-r"><svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="#DC2626" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round"><polyline points="3 6 5 6 21 6"/><path d="M19 6l-1 14a2 2 0 0 1-2 2H8a2 2 0 0 1-2-2L5 6"/><path d="M10 11v6M14 11v6"/><path d="M9 6V4a1 1 0 0 1 1-1h4a1 1 0 0 1 1 1v2"/></svg></div>
      <div class="set-inf"><div class="set-name" style="color:var(--exp)">Reset Semua Transaksi</div><div class="set-sub">Memerlukan PIN / Kata Sandi · Tidak dapat dibatalkan</div></div>
      <span class="set-arrow" style="color:var(--exp)">›</span>
    </div>
  </div>

  </div>`;
  document.getElementById('moreBody').innerHTML=h;
}

function setPattern(id){
  S.config.pattern=id;LS.s('cfg',S.config);
  applyPattern();showSetting();toast('Motif diperbarui ✓');
}
function applyPattern(){
  const p=S.config.pattern||'';
  ['pat-dots','pat-waves','pat-geo','pat-mesh','pat-circuit'].forEach(x=>document.body.classList.remove(x));
  if(p)document.body.classList.add(p);
}
function toggleBudgetAlert(){S.config.budgetAlert=S.config.budgetAlert===false?true:false;LS.s('cfg',S.config);if(typeof renderNotifBadge==='function')renderNotifBadge();}
function toggleSaldoWarning(){S.config.saldoWarning=S.config.saldoWarning===false?true:false;LS.s('cfg',S.config);if(typeof renderNotifBadge==='function')renderNotifBadge();}
function togglePrediksi(){S.config.showPrediksi=S.config.showPrediksi===false?true:false;LS.s('cfg',S.config);}
function toggleBudgetHarian(){S.config.showBudgetHarian=S.config.showBudgetHarian===false?true:false;LS.s('cfg',S.config);}
function toggleHighContrast(){
  S.config.highContrast=!S.config.highContrast;
  LS.s('cfg',S.config);
  document.body.classList.toggle('high-contrast',!!S.config.highContrast);
}
function toggleReduceMotion(){
  S.config.reduceMotion=!S.config.reduceMotion;
  LS.s('cfg',S.config);
  document.body.classList.toggle('reduce-motion',!!S.config.reduceMotion);
}
function changeFontSize(){
  const sh=document.getElementById('genSheet');
  const cur=S.config.fontSize||'normal';
  sh.innerHTML=`<div class="sheet-handle"></div><div class="sheet-title">🔤 Ukuran Font</div>
    <div style="display:flex;flex-direction:column;gap:9px;margin-top:8px">
      ${[{v:'small',l:'Kecil (13px)'},{v:'normal',l:'Normal (15px)'},{v:'large',l:'Besar (17px)'}].map(f=>`
      <div onclick="setFontSize('${f.v}')" style="display:flex;align-items:center;justify-content:space-between;padding:14px 16px;border-radius:12px;border:2px solid ${f.v===cur?'var(--p)':'var(--bdr)'};background:${f.v===cur?'var(--surf3)':'var(--surf2)'};cursor:pointer">
        <span style="font-size:${f.v==='small'?13:f.v==='large'?17:15}px;font-weight:600;color:var(--txt)">${f.l}</span>
        ${f.v===cur?'<span style="color:var(--p);font-weight:800">✓</span>':''}
      </div>`).join('')}
    </div>
    <button class="btn btn-g" style="margin-top:14px" onclick="closeSheet('ovGen')">Tutup</button>`;
  openSheet('ovGen');
}
function setFontSize(v){
  S.config.fontSize=v;LS.s('cfg',S.config);
  document.documentElement.style.fontSize=v==='small'?'13px':v==='large'?'17px':'15px';
  closeSheet('ovGen');showSetting();toast('Ukuran font diperbarui ✓');
}
function changeStartDay(){
  const sh=document.getElementById('genSheet');
  const cur=getStartDay();
  sh.innerHTML=`<div class="sheet-handle"></div><div class="sheet-title">📅 Awal Bulan Laporan (Siklus Gajian)</div>
    <div style="font-size:12px;color:var(--txt2);margin-bottom:10px;line-height:1.5">Periode laporan, beranda, dan budget dihitung mulai tanggal ini tiap bulan.</div>
    <div style="display:grid;grid-template-columns:repeat(4,1fr);gap:8px;margin-top:8px;margin-bottom:12px">
      ${[1,5,10,15,20,25,28].map(d=>`<div onclick="setStartDay(${d})" style="padding:11px 6px;border-radius:12px;border:2px solid ${d===cur?'var(--p)':'var(--bdr)'};background:${d===cur?'var(--surf3)':'var(--surf2)'};cursor:pointer;text-align:center;font-weight:700;font-size:13px;color:${d===cur?'var(--p)':'var(--txt)'}">Tgl ${d}</div>`).join('')}
    </div>
    <div class="fld" style="margin-bottom:14px"><label>Atau masukkan tanggal (1 – 28)</label>
      <div style="display:flex;gap:8px">
        <input id="customStartDay" type="number" min="1" max="28" value="${cur}" style="flex:1;padding:10px 12px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit">
        <button class="btn btn-p" style="width:auto;padding:0 18px" onclick="setStartDay(document.getElementById('customStartDay').value)">Terapkan</button>
      </div>
    </div>
    <button class="btn btn-g" onclick="closeSheet('ovGen')">Batal</button>`;
  openSheet('ovGen');
}
function setStartDay(d){
  const day=Math.max(1,Math.min(28,parseInt(d,10)||1));
  S.config.startDay=String(day);
  LS.s('cfg',S.config);
  _cycleTxCache.invalidate();
  if(typeof syncCycleViews==='function') syncCycleViews();
  closeSheet('ovGen');
  if(typeof renderAll==='function') renderAll();
  showSetting();
  toast('Hari awal siklus: tgl '+day+' ✓');
}
function changeCurrency(){
  const sh=document.getElementById('genSheet');
  const cur=getCurrencyCfg().code;
  const opts=[{v:'IDR',l:'🇮🇩 Rupiah (IDR)'},{v:'USD',l:'🇺🇸 Dollar (USD)'},{v:'SGD',l:'🇸🇬 Dollar Singapura (SGD)'},{v:'MYR',l:'🇲🇾 Ringgit (MYR)'}];
  sh.innerHTML=`<div class="sheet-handle"></div><div class="sheet-title">💱 Mata Uang</div>
    <div style="display:flex;flex-direction:column;gap:9px;margin-top:8px">
      ${opts.map(o=>`<div onclick="${o.v===cur?"closeSheet('ovGen')":`promptConvertCurrency('${o.v}')`}" style="padding:14px 16px;border-radius:12px;border:2px solid ${o.v===cur?'var(--p)':'var(--bdr)'};background:${o.v===cur?'var(--surf3)':'var(--surf2)'};cursor:pointer;display:flex;justify-content:space-between;align-items:center">
        <span style="font-size:14px;font-weight:600;color:var(--txt)">${o.l}</span>
        ${o.v===cur?'<span style="color:var(--p);font-weight:800">✓</span>':''}
      </div>`).join('')}
    </div>
    <button class="btn btn-g" style="margin-top:14px" onclick="closeSheet('ovGen')">Tutup</button>`;
  openSheet('ovGen');
}
function promptConvertCurrency(newCode){
  const oldCfg=getCurrencyCfg();
  const newCfg=CURRENCY_CFG[newCode];
  if(!newCfg||oldCfg.code===newCfg.code){setCurrency(newCode,0);return;}
  const defaultRate=(oldCfg.rateToIDR||1)/(newCfg.rateToIDR||1);
  const sh=document.getElementById('genSheet');
  sh.innerHTML=`<div class="sheet-handle"></div>
    <div class="sheet-title">💱 Ganti ke ${esc(newCfg.code)} (${esc(newCfg.sym)})</div>
    <div style="background:var(--surf2);border-radius:12px;padding:12px 14px;margin-bottom:14px;font-size:12px;color:var(--txt2);line-height:1.6">
      Apakah nominal transaksi, saldo akun, budget, goal, hutang, dan aset yang sudah ada ikut dikonversi dari <strong>${esc(oldCfg.code)}</strong> ke <strong>${esc(newCfg.code)}</strong>?
    </div>
    <div class="fld">
      <label>Kurs Konversi (1 ${esc(oldCfg.code)} = ? ${esc(newCfg.code)})</label>
      <input id="curConvRate" type="number" step="any" min="0.000001" value="${Number(defaultRate.toPrecision(6))}" style="width:100%;padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit">
    </div>
    <div style="display:flex;flex-direction:column;gap:8px;margin-top:6px">
      <button class="btn btn-p" onclick="const r=parseFloat(document.getElementById('curConvRate').value);if(!(r>0)){toast('Masukkan kurs yang valid');return;}setCurrency('${newCfg.code}',r)">✓ Konversi Nominal & Ganti</button>
      <button class="btn btn-g" onclick="setCurrency('${newCfg.code}',0)">Ganti Simbol Saja (Tanpa Konversi)</button>
      <button class="btn btn-g" onclick="changeCurrency()">← Kembali</button>
    </div>`;
  openSheet('ovGen');
}
function setCurrency(code,convRate){
  const oldCfg=getCurrencyCfg();
  const nextCode=CURRENCY_CFG[code]?code:'IDR';
  const newCfg=CURRENCY_CFG[nextCode];
  let factor=0;
  if(nextCode!==oldCfg.code){
    if(typeof convRate==='number'&&convRate>0)factor=convRate;
    else if(convRate===true)factor=(oldCfg.rateToIDR||1)/(newCfg.rateToIDR||1);
  }
  const roundAmt=(v)=>{
    const n=(+v||0)*factor;
    return newCfg.dec>0?Math.round(n*100)/100:Math.round(n);
  };
  if(factor>0){
    (S.txs||[]).forEach(t=>{if(t.jumlah!=null)t.jumlah=roundAmt(t.jumlah);});
    (S.akun||[]).forEach(a=>{if(a.saldo!=null)a.saldo=roundAmt(a.saldo);});
    (S.budget||[]).forEach(b=>{if(b.amount!=null)b.amount=roundAmt(b.amount);});
    (S.tabungan||[]).forEach(g=>{if(g.saldo!=null)g.saldo=roundAmt(g.saldo);if(g.target!=null)g.target=roundAmt(g.target);});
    (S.hutang||[]).forEach(h=>{
      if(h.jumlah!=null)h.jumlah=roundAmt(h.jumlah);
      if(h.sisa!=null)h.sisa=roundAmt(h.sisa);
      if(h.cicilan!=null)h.cicilan=roundAmt(h.cicilan);
      if(Array.isArray(h.bayar))h.bayar.forEach(by=>{if(by&&by.amt!=null)by.amt=roundAmt(by.amt);});
    });
    (S.belanja||[]).forEach(bl=>{if(Array.isArray(bl.items))bl.items.forEach(it=>{if(it&&it.harga!=null)it.harga=roundAmt(it.harga);});});
    (S.tagihan||[]).forEach(tg=>{if(tg.jumlah!=null)tg.jumlah=roundAmt(tg.jumlah);});
    (S.aset||[]).forEach(a=>{if(a.harga_unit!=null)a.harga_unit=roundAmt(a.harga_unit);});
    if(S.budgetHistory&&typeof S.budgetHistory==='object'){
      Object.values(S.budgetHistory).forEach(arr=>{if(Array.isArray(arr))arr.forEach(x=>{if(x&&x.amount!=null)x.amount=roundAmt(x.amount);if(x&&x.exp!=null)x.exp=roundAmt(x.exp);});});
    }
    if(S.config&&S.config.budgetHarian>0)S.config.budgetHarian=roundAmt(S.config.budgetHarian);
    ['txs','akun','budget','budgetHistory','tabungan','hutang','belanja','tagihan','aset'].forEach(k=>LS.s(k,S[k]));
    if(typeof _clearSaldoCache==='function')_clearSaldoCache();
  }
  S.config.currency=nextCode;
  LS.s('cfg',S.config);
  const lblEl=document.getElementById('fJmlLbl');
  if(lblEl) lblEl.textContent='Jumlah ('+getCurrencyCfg().sym+') *';
  closeSheet('ovGen');
  if(typeof renderAll==='function') renderAll();
  showSetting();
  toast('Mata uang: '+S.config.currency+(factor>0?' (nominal dikonversi)':'')+' ✓');
}
function changeEmergencyKey(){
  const sh=document.getElementById('genSheet');
  const ek=S.config.emergencyKey||'';
  const isHashed=ek.startsWith('pbkdf2:')||ek.startsWith('sha256:');
  sh.innerHTML=`<div class="sheet-handle"></div><div class="sheet-title">🛡️ Kata Kunci Darurat</div>
    <div style="font-size:13px;color:var(--txt2);margin-bottom:12px;line-height:1.6">Kata kunci ini digunakan untuk mengakses aplikasi jika Anda lupa PIN. Simpan di tempat yang aman.</div>
    ${isHashed?`<div class="ukp-box-inc" style="border-radius:10px;padding:9px 12px;margin-bottom:12px;font-size:12px">🔒 Kata kunci sudah diamankan (PBKDF2/SHA-256). Isi field di bawah untuk menggantinya.</div>`:''}
    <div class="fld"><label>Kata Kunci Baru</label><input id="newEmKey" type="password" placeholder="${isHashed?'Isi untuk ganti kata kunci…':'Buat kata kunci darurat…'}" style="width:100%;padding:12px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div>
    <div style="font-size:12px;color:var(--txt3);margin-bottom:14px">Gunakan kata/kalimat yang mudah diingat tapi sulit ditebak.</div>
    <div style="display:grid;grid-template-columns:1fr 2fr;gap:9px;margin-top:6px">
      <button class="btn btn-g" onclick="closeSheet('ovGen')">Batal</button>
      <button class="btn btn-p" onclick="saveEmergencyKey()">🔒 Simpan & Amankan</button>
    </div>`;
  openSheet('ovGen');
}
async function saveEmergencyKey(){
  const k=(document.getElementById('newEmKey')?.value||'').trim();
  if(k.length<4){toast('Kata kunci darurat minimal 4 karakter');return;}
  const salt=generateSalt();
  const h=await pbkdf2Hash(k,salt);
  S.config.emergencyKey='pbkdf2:'+salt+':'+h;
  LS.s('cfg',S.config);
  closeSheet('ovGen');
  showSetting();
  toast('🔒 Kata kunci darurat diamankan!');
}
function editNama(){
  const sh=document.getElementById('genSheet');
  sh.innerHTML=`<div class="sheet-handle"></div><div class="sheet-title">Edit Nama</div>
    <div class="fld"><label>Nama</label><input id="cfgNama" value="${esc(S.config.nama)}" style="width:100%;padding:12px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div>
    <div style="display:grid;grid-template-columns:1fr 2fr;gap:9px;margin-top:16px">
      <button class="btn btn-g" onclick="closeSheet('ovGen')">Batal</button>
      <button class="btn btn-p" onclick="S.config.nama=document.getElementById('cfgNama').value.trim()||'Pengguna';LS.s('cfg',S.config);closeSheet('ovGen');showSetting();toast('Nama disimpan &#x2713;')">&#x2713; Simpan</button>
    </div>`;
  openSheet('ovGen');
}
function editPin(){
  const sh=document.getElementById('genSheet');
  sh.innerHTML=`<div class="sheet-handle"></div><div class="sheet-title">&#x1F511; Atur PIN</div>
    <div class="fld"><label>PIN Baru (4 digit)</label><input id="cfgPin" type="password" maxlength="4" inputmode="numeric" pattern="[0-9]*" placeholder="****" style="width:100%;padding:12px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:24px;letter-spacing:8px;text-align:center;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div>
    <div style="display:grid;grid-template-columns:1fr 2fr;gap:9px;margin-top:16px">
      <button class="btn btn-g" onclick="closeSheet('ovGen')">Batal</button>
      <button class="btn btn-p" onclick="savePin()">&#x2713; Simpan</button>
    </div>`;
  openSheet('ovGen');
}
async function savePin(){const v=document.getElementById('cfgPin').value;if(v.length!==4||!/^\d+$/.test(v)){toast('PIN harus 4 digit angka');return;}const salt=generateSalt();const hash=await pbkdf2Hash(v,salt);S.config.pin='pbkdf2:'+salt+':'+hash;LS.s('cfg',S.config);closeSheet('ovGen');showSetting();toast('PIN berhasil diatur &#x2713;');}
function disPin(){_confirm('Nonaktifkan PIN?', ()=>{S.config.pin='';LS.s('cfg',S.config);showSetting();toast('PIN dinonaktifkan');},{},{icon:'🔓',okLabel:'Nonaktifkan'});}
function editPw(){
  const sh=document.getElementById('genSheet');
  sh.innerHTML=`<div class="sheet-handle"></div><div class="sheet-title">&#x1F5DD;&#xFE0F; Atur Kata Sandi</div>
    <div class="fld"><label>Kata Sandi Baru</label><input id="cfgPw" type="password" placeholder="Min. 4 karakter..." style="width:100%;padding:12px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div>
    <div style="display:grid;grid-template-columns:1fr 2fr;gap:9px;margin-top:16px">
      <button class="btn btn-g" onclick="closeSheet('ovGen')">Batal</button>
      <button class="btn btn-p" onclick="savePw()">&#x2713; Simpan</button>
    </div>`;
  openSheet('ovGen');
}
async function savePw(){const v=document.getElementById('cfgPw').value;if(v.length<4){toast('Minimal 4 karakter');return;}const salt=generateSalt();const hash=await pbkdf2Hash(v,salt);S.config.password='pbkdf2:'+salt+':'+hash;LS.s('cfg',S.config);closeSheet('ovGen');showSetting();toast('Kata sandi diatur &#x2713;');}
function disPw(){_confirm('Nonaktifkan kata sandi?', ()=>{S.config.password='';LS.s('cfg',S.config);showSetting();toast('Kata sandi dinonaktifkan');},{},{icon:'🔓',okLabel:'Nonaktifkan'});}

// ── EXPORT / IMPORT ──
function openExportMenu(){
  const sh=document.getElementById('genSheet');
  sh.innerHTML=`<div class="sheet-handle"></div>
    <div style="display:flex;align-items:center;gap:10px;margin-bottom:10px">
      <button type="button" class="sheet-back-btn" aria-label="Tutup" onclick="closeSheet('ovGen')">‹</button>
      <div class="sheet-title" style="margin-bottom:0;display:flex;align-items:center;gap:8px"><svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="var(--p)" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round"><use href="#ico-export"/></svg>Export Excel</div>
    </div>
    <div style="font-size:12px;color:var(--txt3);margin:0 0 14px;font-weight:600">Unduh laporan transaksi dalam format spreadsheet (.xlsx)</div>

    <div style="display:flex;flex-direction:column;gap:8px;margin-bottom:14px">
      <button type="button" onclick="exportExcel('semua');closeSheet('ovGen')" style="display:flex;align-items:center;gap:12px;padding:13px 16px;min-height:58px;background:linear-gradient(135deg,#217346,#1a5c38);color:#fff;border:none;border-radius:14px;font-family:inherit;cursor:pointer;text-align:left;width:100%">
        <svg viewBox="0 0 24 24" width="22" height="22" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" style="flex-shrink:0"><use href="#ico-laporan"/></svg>
        <div><div style="font-size:13px;font-weight:800">Semua Transaksi</div><div style="font-size:12px;opacity:.82;margin-top:1px">Seluruh data + ringkasan bulanan &amp; per kategori</div></div>
      </button>
      <button type="button" onclick="exportExcel('bulan');closeSheet('ovGen')" style="display:flex;align-items:center;gap:12px;padding:13px 16px;min-height:58px;background:linear-gradient(135deg,#388e3c,#2e7d32);color:#fff;border:none;border-radius:14px;font-family:inherit;cursor:pointer;text-align:left;width:100%">
        <svg viewBox="0 0 24 24" width="22" height="22" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" style="flex-shrink:0"><use href="#ico-kalender"/></svg>
        <div><div style="font-size:13px;font-weight:800">Bulan Ini Saja</div><div style="font-size:12px;opacity:.82;margin-top:1px">Hanya transaksi bulan berjalan</div></div>
      </button>
      <button type="button" onclick="exportExcel('pilih')" style="display:flex;align-items:center;gap:12px;padding:13px 16px;min-height:58px;background:linear-gradient(135deg,#1B5E20,#2E7D32);color:#fff;border:none;border-radius:14px;font-family:inherit;cursor:pointer;text-align:left;width:100%">
        <svg viewBox="0 0 24 24" width="22" height="22" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" style="flex-shrink:0"><use href="#ico-tx"/></svg>
        <div><div style="font-size:13px;font-weight:800">Pilih Periode</div><div style="font-size:12px;opacity:.82;margin-top:1px">Tentukan rentang tanggal sendiri</div></div>
      </button>
    </div>

    <button type="button" onclick="closeSheet('ovGen');setTimeout(showBackupCenter,100)" style="width:100%;min-height:44px;padding:10px 14px;background:var(--surf2);border:1px solid var(--bdr);border-radius:12px;font-family:inherit;font-size:12px;font-weight:700;color:var(--txt2);cursor:pointer;display:flex;align-items:center;justify-content:space-between">
      <span>Butuh salinan cadangan penuh (.json / Google Sheets)?</span>
      <span style="color:var(--p)">Backup &amp; Restore ›</span>
    </button>`;
  openSheet('ovGen');
}
function _xlsxStyleHeader(ws, ncols){
  // Beri warna header biru tua + teks putih bold
  if(!ws['!ref']) return;
  for(let c=0;c<ncols;c++){
    const addr=XLSX.utils.encode_cell({r:0,c});
    if(!ws[addr])continue;
    ws[addr].s={font:{bold:true,color:{rgb:'FFFFFF'},sz:11},fill:{patternType:'solid',fgColor:{rgb:'2E4DA7'}},alignment:{horizontal:'center',vertical:'center',wrapText:true}};
  }
}
function _xlsxFmtNum(ws, col, startRow, endRow){
  const dec = getCurrencyCfg().dec;
  const z = dec > 0 ? '#,##0.00' : '#,##0';
  for(let r=startRow;r<=endRow;r++){
    const addr=XLSX.utils.encode_cell({r,c:col});
    if(ws[addr]&&typeof ws[addr].v==='number') ws[addr].z=z;
  }
}
async function exportExcel(mode,tglDari,tglSampai){
  // T3-14: Mode 'pilih' — tampilkan sheet pilih periode dulu
  if(mode==='pilih'){
    const sh=document.getElementById('genSheet');
    const today2=new Date().toLocalISODate();
    const curCy=getCurrentCycleMY();
    const firstMonth=getCycleRange(curCy.m,curCy.y).startISO;
    sh.innerHTML=`<div class="sheet-handle"></div>
    <div class="sheet-title">📅 Export Excel — Pilih Periode</div>
    <div style="display:flex;flex-direction:column;gap:8px;margin-bottom:16px">
      ${[
        {l:'Siklus / Bulan ini',d:firstMonth,s:today2},
        {l:'3 bulan terakhir',d:new Date(new Date().setMonth(new Date().getMonth()-2)).toLocalISODate().slice(0,8)+'01',s:today2},
        {l:'6 bulan terakhir',d:new Date(new Date().setMonth(new Date().getMonth()-5)).toLocalISODate().slice(0,8)+'01',s:today2},
        {l:'Tahun ini',d:new Date().getFullYear()+'-01-01',s:today2},
        {l:'Semua data',d:'',s:''},
      ].map(p=>`<div onclick="document.getElementById('fExDari').value='${p.d}';document.getElementById('fExSampai').value='${p.s}'" class="tag-filter-chip" style="padding:10px 14px;border-radius:12px;font-size:13px;font-weight:700">${p.l}</div>`).join('')}
    </div>
    <div style="display:grid;grid-template-columns:1fr 1fr;gap:10px;margin-bottom:18px">
      <div class="fld" style="margin-bottom:0"><label>Dari Tanggal</label>
        <input type="date" id="fExDari" value="${firstMonth}" max="${today2}" style="width:100%;padding:10px 12px;border:2px solid var(--bdr);border-radius:12px;font-size:13px;background:var(--surf2);color:var(--txt);font-family:inherit"></div>
      <div class="fld" style="margin-bottom:0"><label>Sampai</label>
        <input type="date" id="fExSampai" value="${today2}" max="${today2}" style="width:100%;padding:10px 12px;border:2px solid var(--bdr);border-radius:12px;font-size:13px;background:var(--surf2);color:var(--txt);font-family:inherit"></div>
    </div>
    <div style="display:grid;grid-template-columns:1fr 2fr;gap:9px">
      <button class="btn btn-g" onclick="closeSheet('ovGen')">Batal</button>
      <button class="btn btn-p" onclick="
        const d=document.getElementById('fExDari').value;
        const s=document.getElementById('fExSampai').value;
        closeSheet('ovGen');
        setTimeout(()=>exportExcel('periode',d,s),200)">
        📊 Export Excel
      </button>
    </div>`;
    openSheet('ovGen');
    return;
  }

  if(!window.XLSX){toast('⏳ Memuat library Excel...');if(!(await _loadLib('xlsx'))){toast('❌ Library Excel gagal dimuat. Cek koneksi internet.');return;}}
  // FIX v64b: cegah export jika tidak ada transaksi
  let txsList;
  if(mode==='bulan') txsList=txMonth(vM,vY);
  else if(mode==='periode'&&(tglDari||tglSampai)) txsList=S.txs.filter(t=>(!tglDari||t.tgl>=tglDari)&&(!tglSampai||t.tgl<=tglSampai));
  else txsList=S.txs;
  if(!txsList||txsList.length===0){
    toast('⚠️ Tidak ada data transaksi untuk di-export'+(mode==='bulan'?' di periode ini':''));
    return;
  }
  try{
    const cc=getCurrencyCfg();
    const curCol='Jumlah ('+cc.code+')';
    const txs=[...txsList].sort((a,b)=>(b.tgl||'').localeCompare(a.tgl||''));
    const fmtTgl=t=>{if(!t)return'';if(/^\d{4}-\d{2}-\d{2}/.test(t))return t.slice(8,10)+'/'+t.slice(5,7)+'/'+t.slice(0,4);const d=new Date(t);return isNaN(d)?'':d.getDate().toString().padStart(2,'0')+'/'+(d.getMonth()+1).toString().padStart(2,'0')+'/'+d.getFullYear();};
    const fmtRp=n=>rp(n||0);
    const tipeLabel=t=>t.subTipe==='tabungan'?'Tabungan':t.subTipe==='pindah'||t.subTipe==='mutasi'?(t.tipe==='pengeluaran'?'Pindah Keluar':'Pindah Masuk'):(t.tipe==='pemasukan'?'Pemasukan':'Pengeluaran');
    const rows=txs.map((t,i)=>({
      'No':i+1,
      'Tanggal':fmtTgl(t.tgl),
      'Tipe':tipeLabel(t),
      'Deskripsi':t.desk||'',
      'Kategori':kn(t.kat),
      'Akun':an(t.akun),
      'Jumlah':+t.jumlah,
      [curCol]:fmtRp(t.jumlah),
      'Anggota':t.anggotaId==='bersama'?'Bersama':(S.anggota.find(a=>_sameId(a.id,t.anggotaId))?.nama||'-'),
      'Goal':t.goalId?(S.tabungan.find(g=>_sameId(g.id,t.goalId))?.nama||''):'',
      'Tag':(t.tags||[]).join(', '),
      'Catatan':t.note||''
    }));
    const wb=XLSX.utils.book_new();
    const ws=XLSX.utils.json_to_sheet(rows);
    ws['!cols']=[{wch:5},{wch:13},{wch:14},{wch:30},{wch:18},{wch:18},{wch:14},{wch:18},{wch:14},{wch:20},{wch:18},{wch:24}];
    ws['!autofilter']={ref:ws['!ref']};
    ws['!freeze']={xSplit:0,ySplit:1};
    const rng=XLSX.utils.decode_range(ws['!ref']||'A1');
    _xlsxFmtNum(ws,6,rng.s.r+1,rng.e.r);
    _xlsxStyleHeader(ws,12);
    XLSX.utils.book_append_sheet(wb,ws,'Transaksi');

    // ── Sheet 2: Ringkasan Bulanan ──
    const sumMap={};
    txs.forEach(t=>{
      const k=t.tgl?t.tgl.slice(0,7):''; if(!k)return;
      if(!sumMap[k])sumMap[k]={Bulan:k,Pemasukan:0,Pengeluaran:0,Tabungan:0,'Saldo Bersih':0};
      if(t.tipe==='pemasukan'&&t.subTipe!=='pindah'&&t.subTipe!=='mutasi') sumMap[k].Pemasukan+=+t.jumlah;
      else if(t.subTipe==='tabungan') sumMap[k].Tabungan+=+t.jumlah;
      else if(isRealExpense(t)) sumMap[k].Pengeluaran+=+t.jumlah;
    });
    Object.values(sumMap).forEach(r=>{r['Saldo Bersih']=r.Pemasukan-r.Pengeluaran-r.Tabungan;});
    const sumRows=Object.values(sumMap).sort((a,b)=>a.Bulan<b.Bulan?1:-1).map(r=>({
      'Bulan':r.Bulan,
      'Pemasukan':r.Pemasukan,['Pemasukan ('+cc.code+')']:fmtRp(r.Pemasukan),
      'Pengeluaran':r.Pengeluaran,['Pengeluaran ('+cc.code+')']:fmtRp(r.Pengeluaran),
      'Tabungan':r.Tabungan,['Tabungan ('+cc.code+')']:fmtRp(r.Tabungan),
      'Saldo Bersih':r['Saldo Bersih'],['Saldo Bersih ('+cc.code+')']:fmtRp(r['Saldo Bersih'])
    }));
    const ws2=XLSX.utils.json_to_sheet(sumRows);
    ws2['!cols']=[{wch:10},{wch:14},{wch:18},{wch:14},{wch:18},{wch:12},{wch:16},{wch:14},{wch:18}];
    ws2['!autofilter']={ref:ws2['!ref']};
    ws2['!freeze']={xSplit:0,ySplit:1};
    [1,3,5,7].forEach(c=>{
      const r2=XLSX.utils.decode_range(ws2['!ref']||'A1');
      _xlsxFmtNum(ws2,c,r2.s.r+1,r2.e.r);
    });
    _xlsxStyleHeader(ws2,9);
    XLSX.utils.book_append_sheet(wb,ws2,'Ringkasan Bulanan');

    // ── Sheet 3: Saldo Akun ──
    const ws3=XLSX.utils.json_to_sheet(S.akun.map(a=>({'Nama Akun':a.nama,'Tipe':a.tipe,'Saldo Awal':+a.saldo,'Saldo Efektif':hitungSaldoEfektif(a.id),['Saldo Awal ('+cc.code+')']:fmtRp(a.saldo),['Saldo Efektif ('+cc.code+')']:fmtRp(hitungSaldoEfektif(a.id))})));
    ws3['!cols']=[{wch:22},{wch:12},{wch:14},{wch:16},{wch:20},{wch:22}];
    _xlsxFmtNum(ws3,2,1,S.akun.length);_xlsxFmtNum(ws3,3,1,S.akun.length);
    _xlsxStyleHeader(ws3,6);
    XLSX.utils.book_append_sheet(wb,ws3,'Saldo Akun');

    // ── Sheet 4: Ringkasan per Kategori (BARU v54) ──
    const katMap={};
    txs.forEach(t=>{
      if(t.subTipe==='pindah'||t.subTipe==='mutasi') return;
      const k=kn(t.kat)||'Tanpa Kategori';
      if(!katMap[k])katMap[k]={Kategori:k,Pemasukan:0,Pengeluaran:0,Tabungan:0,Jumlah_TX:0};
      katMap[k].Jumlah_TX++;
      if(t.tipe==='pemasukan') katMap[k].Pemasukan+=+t.jumlah;
      else if(t.subTipe==='tabungan') katMap[k].Tabungan+=+t.jumlah;
      else katMap[k].Pengeluaran+=+t.jumlah;
    });
    const katRows=Object.values(katMap).sort((a,b)=>b.Pengeluaran-a.Pengeluaran).map(r=>({
      'Kategori':r.Kategori,
      'Jml Transaksi':r.Jumlah_TX,
      'Pemasukan':r.Pemasukan,['Pemasukan ('+cc.code+')']:fmtRp(r.Pemasukan),
      'Pengeluaran':r.Pengeluaran,['Pengeluaran ('+cc.code+')']:fmtRp(r.Pengeluaran),
      'Tabungan':r.Tabungan,['Tabungan ('+cc.code+')']:fmtRp(r.Tabungan)
    }));
    if(katRows.length>0){
      const ws4=XLSX.utils.json_to_sheet(katRows);
      ws4['!cols']=[{wch:22},{wch:14},{wch:14},{wch:18},{wch:14},{wch:18},{wch:12},{wch:16}];
      ws4['!autofilter']={ref:ws4['!ref']};
      _xlsxFmtNum(ws4,2,1,katRows.length);_xlsxFmtNum(ws4,4,1,katRows.length);_xlsxFmtNum(ws4,6,1,katRows.length);
      _xlsxStyleHeader(ws4,8);
      XLSX.utils.book_append_sheet(wb,ws4,'Per Kategori');
    }

    const pTag=mode==='bulan'?(getStartDay()>1?getCycleRange(vM,vY).startISO+'_'+getCycleRange(vM,vY).endISO:(vY+'-'+(vM+1).toString().padStart(2,'0'))):'Semua';
    const fname='UangKu_'+pTag+'_'+new Date().toLocalISODate()+'.xlsx';
    const sheetCount=katRows&&katRows.length>0?4:3;
    toast('⏳ Menyimpan file Excel...');
    await _xlsxSave(wb,fname);
    setTimeout(()=>{toast('✅ Excel ('+txs.length+' transaksi, '+sheetCount+' sheet) tersimpan di Downloads');},600);
  }catch(e){toast('Gagal export: '+e.message);console.error(e);}
}
async function exportJSON(){
  // FIX v64b: cari semua tombol exportJSON, disable semuanya agar tidak double-click
  const allBtns = [...document.querySelectorAll('[onclick*="exportJSON"]')];
  allBtns.forEach(b=>{ b.disabled=true; if(!b._orig) b._orig=b.textContent; b.textContent='⏳ Menyimpan...'; });
  const btn = allBtns[0] || null;
  try{
    const payload={_version:5,_exported:new Date().toISOString(),_app:'UangKu Pro '+APP_VERSION,txs:S.txs,akun:S.akun,kat:S.kat,budget:S.budget,budgetHistory:S.budgetHistory||{},tabungan:S.tabungan,aset:S.aset,hutang:S.hutang,belanja:S.belanja,tagihan:S.tagihan,anggota:S.anggota,config:{...S.config,pin:'',password:'',emergencyKey:''}};
    const nTx=S.txs.length, nAkun=S.akun.length;
    await _saveBackupToSpreadsheet(payload, 'manual');
    localStorage.setItem('ukp_lastManualBackup', Date.now().toString());
    const fname='UangKuBackup_'+new Date().toLocalISODate()+'_'+nTx+'tx.json';
    const blob=new Blob([JSON.stringify(payload,null,2)],{type:'application/json'});
    const saved=await _saveFileNative(blob,fname,'application/json');
    if(saved){
      setTimeout(()=>{ toast('✅ Backup tersimpan! '+nTx+' transaksi · File: '+fname); },300);
    } else {
      setTimeout(()=>{ toast('✅ Backup lokal tersimpan! '+nTx+' transaksi, '+nAkun+' akun.'); },300);
    }
  }catch(e){toast('❌ Gagal backup: '+e.message);console.error(e);}
  finally{ allBtns.forEach(b=>{ b.disabled=false; b.textContent=b._orig||'💾 Backup Sekarang'; }); }
}

// ── BACKUP SPREADSHEET (localStorage-based) ──────────────────
async function _saveBackupToSpreadsheet(payload, type){
  const MAX_BACKUPS = 30; // turunkan dari 50 agar tidak cepat penuh
  let list = [];
  try{ list = JSON.parse(localStorage.getItem('ukp_backup_list')||'[]'); }catch(e){}

  const jsonStr = JSON.stringify(payload);
  const dataSizeKB = Math.round(jsonStr.length / 1024);

  const entry = {
    id: Date.now(),
    label: new Date().toLocaleString('id-ID',{day:'numeric',month:'short',year:'numeric',hour:'2-digit',minute:'2-digit'}),
    type: type,
    txCount: (payload.txs||[]).length,
    appVersion: payload._app || APP_VERSION,
    dataSize: dataSizeKB,
    data: payload   // full data tersimpan untuk restore lokal
  };

  list.unshift(entry);
  if(list.length > MAX_BACKUPS) list = list.slice(0, MAX_BACKUPS);

  // Coba simpan — jika quota exceeded, pangkas data lama dulu
  const _tryStore = (lst) => {
    try{
      localStorage.setItem('ukp_backup_list', JSON.stringify(lst));
      return true;
    }catch(e){ return false; }
  };

  if(!_tryStore(list)){
    // Langkah 1: hapus data (bukan metadata) dari entry lama
    const stripped = list.map((e,i)=> i===0 ? e : {...e, data: null});
    if(!_tryStore(stripped)){
      // Langkah 2: hanya simpan 5 entry terakhir dengan data
      const minimal = stripped.slice(0, 5);
      _tryStore(minimal);
      toast('⚠️ Penyimpanan hampir penuh. Backup lama dihapus otomatis.');
    }
  }

  // Kirim ke Google Sheets jika dikonfigurasi
  const gscfg = getGSheetCfg();
  if(gscfg.scriptUrl){
    try{
      const res = await _sendToGSheet({...payload, _sheetName: gscfg.sheetName||'UangKu Backup'}, type);
      if(res.ok){
        localStorage.setItem('ukp_gsheet_lastSync', Date.now().toString());
        if(type==='manual') setTimeout(()=>toast('☁️ Backup juga tersimpan di Google Sheets!'),1800);
      } else if(res.reason !== 'no_url'){
        console.warn('[UangKu] GSheet backup gagal:', res.reason);
        if(type==='manual') setTimeout(()=>toast('⚠️ Backup lokal OK, tapi Google Sheets gagal: '+res.reason),1800);
      }
    }catch(err){
      console.warn('[UangKu] GSheet error:', err);
    }
  }
}

function _getBackupList(){
  try{ return JSON.parse(localStorage.getItem('ukp_backup_list')||'[]'); }catch(e){ return []; }
}

// ══════════════════════════════════════════════════════════════
// GOOGLE SHEETS BACKUP v73 — Incremental Daily + Full Restore
// ══════════════════════════════════════════════════════════════

function getGSheetCfg(){
  try{ return JSON.parse(localStorage.getItem('ukp_gsheet_cfg')||'{}'); }catch(e){ return {}; }
}
function saveGSheetCfg(cfg){
  localStorage.setItem('ukp_gsheet_cfg', JSON.stringify(cfg));
}

// Timestamp backup terakhir ke GSheet (untuk incremental)
function _getGSheetLastBackupTs(){
  return parseInt(localStorage.getItem('ukp_gsheet_last_ts')||'0');
}
function _setGSheetLastBackupTs(ts){
  localStorage.setItem('ukp_gsheet_last_ts', ts.toString());
}

// ── Kirim ke GSheet (incremental untuk transaksi, full untuk master) ──
async function _sendToGSheet(payload, type, _retry=0){
  const cfg = getGSheetCfg();
  if(!cfg.scriptUrl) return { ok:false, reason:'no_url' };

  const lastTs = _getGSheetLastBackupTs();

  // Pisahkan transaksi baru vs diedit vs lama
  const txAll = payload.txs||[];
  const txNew     = txAll.filter(t => (t.createdAt||0) > lastTs);
  const txUpdated = txAll.filter(t => (t.createdAt||0) <= lastTs &&
                                      t.updatedAt && new Date(t.updatedAt).getTime() > lastTs);

  // Full JSON snapshot (chunked) untuk restore
  const fullJson = JSON.stringify({
    _version:5, _exported:new Date().toISOString(),
    _app:'UangKu Pro '+APP_VERSION,
    txs:txAll, akun:payload.akun||[], kat:payload.kat||[],
    budget:payload.budget||[], tabungan:payload.tabungan||[],
    aset:payload.aset||[], hutang:payload.hutang||[],
    belanja:payload.belanja||[], tagihan:payload.tagihan||[],
    anggota:payload.anggota||[], config:payload.config||{}
  });

  const body = {
    action:      'backup',
    token:       cfg.token||'',
    type,
    timestamp:   new Date().toISOString(),
    label:       new Date().toLocaleString('id-ID',{day:'numeric',month:'short',year:'numeric',hour:'2-digit',minute:'2-digit'}),
    appVersion:  APP_VERSION,
    sheetName:   cfg.sheetName||'UangKu Backup',
    lastBackupTs: lastTs,
    // Transaksi: incremental
    txNew,
    txUpdated,
    txTotalCount: txAll.length,
    // Master data: selalu full (kecil ukurannya)
    akun:     payload.akun||[],
    kat:      payload.kat||[],
    budget:   payload.budget||[],
    tabungan: payload.tabungan||[],
    aset:     payload.aset||[],
    hutang:   payload.hutang||[],
    belanja:  payload.belanja||[],
    tagihan:  payload.tagihan||[],
    anggota:  payload.anggota||[],
    // Snapshot penuh (chunked di Apps Script)
    snapshotJson: fullJson,
  };

  try{
    const ctrl = new AbortController();
    const tid = setTimeout(()=>ctrl.abort(), 40000);
    let res;
    try{
      res = await fetch(cfg.scriptUrl, {
        method:'POST', headers:{'Content-Type':'text/plain'},
        body: JSON.stringify(body), signal: ctrl.signal
      });
    } finally { clearTimeout(tid); }

    const txt = await res.text();
    let json = {};
    try{ json = JSON.parse(txt); }catch(e){}

    if(json.status==='ok'){
      const nowTs = Date.now();
      _setGSheetLastBackupTs(nowTs);
      localStorage.setItem('ukp_gsheet_lastSync', nowTs.toString());
      return { ok:true, txNew:json.txNew||0, txUpdated:json.txUpdated||0, total:json.total };
    }
    if(_retry < 1 && (res.status>=500||!res.ok)){
      await new Promise(r=>setTimeout(r,2000));
      return _sendToGSheet(payload, type, 1);
    }
    return { ok:false, reason: json.error||'server_error' };
  }catch(err){
    if(_retry < 1 && err.name!=='AbortError'){
      await new Promise(r=>setTimeout(r,2000));
      return _sendToGSheet(payload, type, 1);
    }
    return { ok:false, reason: err.name==='AbortError'?'timeout (40s)':err.message };
  }
}

async function testGSheetConnection(url, token){
  try{
    const res = await fetch(url,{method:'POST',headers:{'Content-Type':'text/plain'},
      body:JSON.stringify({action:'ping', token: token||''})});
    const txt = await res.text();
    let json={};
    try{json=JSON.parse(txt);}catch(e){}
    return json.status==='ok';
  }catch(e){ return false; }
}

function showGSheetSetup(){
  const sh = document.getElementById('genSheet');
  const cfg = getGSheetCfg();
  const lastSync = localStorage.getItem('ukp_gsheet_lastSync');
  const isActive = !!(cfg.scriptUrl);

  sh.innerHTML = `<div class="sheet-handle"></div>
  <div style="display:flex;align-items:center;gap:10px;margin-bottom:14px">
    <button onclick="showBackupSpreadsheet()" style="background:var(--surf2);border:1px solid var(--bdr);border-radius:10px;width:34px;height:34px;font-size:16px;cursor:pointer;color:var(--txt2);display:flex;align-items:center;justify-content:center">‹</button>
    <div class="sheet-title" style="margin-bottom:0">📊 Backup ke Google Sheets</div>
  </div>

  <!-- Status card -->
  <div class="${isActive?'ukp-grad-inc':'ukp-grad-purp'}" style="border-radius:14px;padding:14px;margin-bottom:14px">
    <div style="display:flex;align-items:center;gap:10px">
      <div style="font-size:28px">${isActive?'✅':'☁️'}</div>
      <div>
        <div style="font-size:13px;font-weight:800;color:var(--txt)">${isActive?'Terhubung ke Google Sheets':'Belum Terhubung'}</div>
        <div style="font-size:12px;color:var(--txt2);margin-top:2px">${isActive?(lastSync?'Sinkron terakhir: '+new Date(+lastSync).toLocaleDateString('id-ID',{day:'numeric',month:'short',hour:'2-digit',minute:'2-digit'}):'Belum pernah backup'):'Backup lokal aktif. Hubungkan ke Google Sheets untuk backup cloud.'}</div>
      </div>
    </div>
  </div>

  <!-- Cara pakai -->
  <div style="background:var(--surf2);border:1px solid var(--bdr);border-radius:13px;padding:13px 14px;margin-bottom:14px">
    <div style="font-size:12px;font-weight:800;color:var(--txt);margin-bottom:8px">📋 Cara Setup (sekali saja)</div>
    <div style="font-size:12px;color:var(--txt2);line-height:1.8">
      <div style="margin-bottom:4px">1️⃣  Buka <strong>script.google.com</strong> → Project baru</div>
      <div style="margin-bottom:4px">2️⃣  Paste kode Apps Script (tombol di bawah)</div>
      <div style="margin-bottom:4px">3️⃣  Di <strong>Project Settings → Script Properties</strong>, tambah key <code style="background:var(--surf3);padding:1px 4px;border-radius:4px">UKP_TOKEN</code> dengan token rahasia Anda</div>
      <div style="margin-bottom:4px">4️⃣  Klik <strong>Deploy → New deployment → Web app</strong> (<em>Anyone</em>)</div>
      <div style="margin-bottom:4px">5️⃣  Paste URL &amp; Token Rahasia di kolom bawah</div>
      <div>6️⃣  Tekan <strong>Test &amp; Simpan</strong> ✅</div>
    </div>
    <button onclick="copyAppsScriptCode()" style="width:100%;margin-top:10px;padding:9px;background:linear-gradient(135deg,#4285F4,#0F9D58);color:#fff;border:none;border-radius:9px;font-size:12px;font-weight:700;cursor:pointer;font-family:inherit">📋 Copy Kode Apps Script</button>
  </div>

  <!-- URL input -->
  <div style="margin-bottom:12px">
    <label style="font-size:12px;font-weight:700;color:var(--txt2);display:block;margin-bottom:6px">URL Web App Google Apps Script</label>
    <input id="gsheetUrl" placeholder="https://script.google.com/macros/s/.../exec" value="${esc(cfg.scriptUrl||'')}"
      style="width:100%;padding:12px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:12px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit;box-sizing:border-box">
    <div style="font-size:12px;color:var(--txt3);margin-top:4px">Pastikan URL berakhiran <code style="background:var(--surf3);padding:1px 4px;border-radius:4px">/exec</code></div>
  </div>

  <!-- Token input -->
  <div style="margin-bottom:12px">
    <label style="font-size:12px;font-weight:700;color:var(--txt2);display:block;margin-bottom:6px">Token Rahasia (UKP_TOKEN)</label>
    <input id="gsheetToken" type="password" autocomplete="off" placeholder="Samakan dengan Script Property UKP_TOKEN" value="${esc(cfg.token||'')}"
      style="width:100%;padding:12px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:12px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit;box-sizing:border-box">
    <div style="font-size:12px;color:var(--txt3);margin-top:4px">Wajib diisi agar endpoint Apps Script tidak bisa diakses pihak lain</div>
  </div>

  <!-- Sheet name (opsional) -->
  <div style="margin-bottom:14px">
    <label style="font-size:12px;font-weight:700;color:var(--txt2);display:block;margin-bottom:6px">Nama Sheet (opsional)</label>
    <input id="gsheetName" placeholder="UangKu Backup" value="${esc(cfg.sheetName||'UangKu Backup')}"
      style="width:100%;padding:12px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:12px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit;box-sizing:border-box">
  </div>

  <!-- Buttons -->
  <div style="display:grid;grid-template-columns:1fr 2fr;gap:9px">
    <button class="btn btn-g" onclick="showBackupSpreadsheet()">Batal</button>
    <button class="btn btn-p" onclick="saveAndTestGSheet()">🔌 Test & Simpan</button>
  </div>
  ${isActive?'<button onclick="disconnectGSheet()" class="btn-danger-soft" style="width:100%;margin-top:8px;padding:11px;border:1.5px solid rgba(240,131,146,.38);border-radius:12px;font-size:13px;font-weight:700;cursor:pointer;font-family:inherit">🔌 Putuskan Koneksi</button>':''}`;

  openSheet('ovGen');
}

async function saveAndTestGSheet(){
  const url = (document.getElementById('gsheetUrl')?.value||'').trim();
  const token = (document.getElementById('gsheetToken')?.value||'').trim();
  const name = (document.getElementById('gsheetName')?.value||'').trim() || 'UangKu Backup';
  if(!url){ toast('⚠️ Masukkan URL Apps Script dulu'); return; }
  if(!url.includes('script.google.com')){ toast('❌ URL tidak valid. Harus dari script.google.com'); return; }
  if(!token){ toast('⚠️ Masukkan Token Rahasia (UKP_TOKEN) dulu'); return; }

  const btn = document.querySelector('#genSheet .btn-p');
  if(btn){ btn.textContent = '⏳ Testing...'; btn.disabled = true; }

  toast('⏳ Menguji koneksi ke Google Sheets...');
  const ok = await testGSheetConnection(url, token);

  if(btn){ btn.textContent = '🔌 Test & Simpan'; btn.disabled = false; }

  if(ok){
    saveGSheetCfg({ scriptUrl: url, sheetName: name, token, connectedAt: Date.now() });
    toast('✅ Berhasil! Backup sekarang akan masuk ke Google Sheets.');
    setTimeout(()=> showBackupSpreadsheet(), 1200);
  } else {
    toast('❌ Gagal konek. Cek:\n• URL sudah /exec?\n• UKP_TOKEN di Script Properties sudah sama?\n• Sudah di-Deploy ulang?');
  }
}

function disconnectGSheet(){
  _confirm('Putuskan koneksi Google Sheets? Backup lokal tetap aktif.', ()=>{
    localStorage.removeItem('ukp_gsheet_cfg');
    toast('🔌 Koneksi Google Sheets dilepas');
    showBackupSpreadsheet();
  },{},{icon:'🔌',okLabel:'Putuskan',danger:true});
}

// ── Backup manual ke GSheet ──
async function backupToGSheetNow(){
  const cfg=getGSheetCfg();
  if(!cfg.scriptUrl){toast('⚠️ Google Sheets belum terhubung.');showGSheetSetup();return;}
  const btn=document.querySelector('[onclick*="backupToGSheetNow"]');
  if(btn){btn.disabled=true;btn.textContent='⏳ Mengirim...';}
  try{
    const payload={_version:5,_exported:new Date().toISOString(),_app:'UangKu Pro '+APP_VERSION,
      txs:S.txs,akun:S.akun,kat:S.kat,budget:S.budget,budgetHistory:S.budgetHistory||{},tabungan:S.tabungan,aset:S.aset,
      hutang:S.hutang,belanja:S.belanja,tagihan:S.tagihan,anggota:S.anggota,
      config:{...S.config,pin:'',password:'',emergencyKey:''}};
    const res=await _sendToGSheet(payload,'manual');
    if(res.ok){
      const info=(res.txNew>0||res.txUpdated>0)?`+${res.txNew} baru, ${res.txUpdated} diupdate`:'Tidak ada transaksi baru';
      toast(`✅ Backup berhasil! ${info} · Total ${S.txs.length} transaksi.`);
      showBackupSpreadsheet();
    } else { toast('❌ Gagal: '+(res.reason||'error')); }
  }catch(e){ toast('❌ Error: '+e.message); }
  finally{ if(btn){btn.disabled=false;btn.textContent='☁️ Kirim ke Sheets';} }
}

// ── Tampilkan daftar snapshot GSheet untuk restore ──
async function showRestoreFromGSheet(){
  const cfg=getGSheetCfg();
  if(!cfg.scriptUrl){toast('⚠️ Google Sheets belum terhubung');return;}
  const sh=document.getElementById('genSheet');
  sh.innerHTML=`<div class="sheet-handle"></div>
  <div style="display:flex;align-items:center;gap:10px;margin-bottom:14px">
    <button onclick="showBackupSpreadsheet()" style="background:var(--surf2);border:1px solid var(--bdr);border-radius:10px;width:34px;height:34px;font-size:16px;cursor:pointer;color:var(--txt2)">‹</button>
    <div class="sheet-title" style="margin-bottom:0">⬇️ Restore dari Google Sheets</div>
  </div>
  <div style="background:rgba(99,102,241,.08);border:1px solid rgba(99,102,241,.2);border-radius:11px;padding:10px 13px;margin-bottom:12px;font-size:12px;color:var(--txt2);line-height:1.5">
    💡 Pilih snapshot harian. Data akan dipulihkan penuh ke kondisi saat backup dibuat.
  </div>
  <div id="gsheetRestoreList" style="text-align:center;padding:32px 0;color:var(--txt3)">
    <div style="font-size:28px;margin-bottom:10px">⏳</div>Memuat daftar snapshot...
  </div>`;
  openSheet('ovGen');
  try{
    const ctrl=new AbortController(),tid=setTimeout(()=>ctrl.abort(),20000);
    let res;
    try{
      res=await fetch(cfg.scriptUrl,{method:'POST',headers:{'Content-Type':'text/plain'},
        body:JSON.stringify({action:'list',sheetName:cfg.sheetName||'UangKu Backup',token:cfg.token||''}),signal:ctrl.signal});
    }finally{clearTimeout(tid);}
    const txt=await res.text();
    let json={};try{json=JSON.parse(txt);}catch(e){}
    const listEl=document.getElementById('gsheetRestoreList');
    if(!listEl)return;
    if(json.status==='error'){
      listEl.innerHTML=`<div style="color:var(--exp);font-size:13px;text-align:center">❌ ${esc(json.error)}<br><br><small>Pastikan Apps Script v74 &amp; UKP_TOKEN sudah di-deploy ulang</small></div>`;
      return;
    }
    if(!json.list||json.list.length===0){
      listEl.innerHTML=`<div style="font-size:32px;margin-bottom:8px">📭</div><div style="font-size:13px">Belum ada snapshot.<br>Lakukan backup pertama dulu.</div>`;
      return;
    }
    window._gsRestoreList=json.list;
    listEl.innerHTML=`<div style="font-size:12px;color:var(--txt3);font-weight:700;margin-bottom:8px">${json.list.length} snapshot tersedia</div>`+
    json.list.map((e,idx)=>`
      <div style="background:var(--surf);border:1.5px solid var(--bdr2);border-radius:13px;padding:12px 14px;margin-bottom:8px;display:flex;align-items:center;gap:10px">
        <div style="font-size:22px">${e.type==='auto'?'🔄':'💾'}</div>
        <div style="flex:1;min-width:0">
          <div style="font-size:13px;font-weight:800;color:var(--txt)">${esc(e.label)}</div>
          <div style="font-size:12px;color:var(--txt2);margin-top:2px">
            ${e.type==='auto'?'Auto':'Manual'} · ${esc(String(e.txTotal||'?'))} transaksi
            ${e.txNew!=null?` · <span style="color:#10B981;font-weight:700">+${Number(e.txNew)||0} baru</span>`:''}
            ${e.appVersion?' · '+esc(String(e.appVersion)):''}
          </div>
        </div>
        <button onclick="restoreFromGSheetSnapshot(${idx})"
          style="background:linear-gradient(135deg,var(--p),var(--p2));color:#fff;border:none;border-radius:9px;padding:7px 13px;font-size:12px;font-weight:700;cursor:pointer;font-family:inherit;flex-shrink:0">
          ↺ Pulihkan
        </button>
      </div>`).join('');
  }catch(err){
    const listEl=document.getElementById('gsheetRestoreList');
    if(listEl)listEl.innerHTML=`<div style="color:var(--exp);font-size:13px;text-align:center">❌ ${esc(err.name==='AbortError'?'Timeout (20s)':err.message)}</div>`;
  }
}

// ── Restore dari snapshot GSheet ──
async function restoreFromGSheetSnapshot(entry){
  const cfg=getGSheetCfg();
  if(!cfg.scriptUrl)return;
  const item=typeof entry==='number'?(window._gsRestoreList||[])[entry]:(typeof entry==='string'?JSON.parse(entry):entry);
  if(!item||!item.chunkId){toast('❌ Snapshot tidak ditemukan');return;}
  const chunkId=item.chunkId, label=item.label||'Snapshot', txCount=item.txTotal||item.txCount;
  _confirm(`Pulihkan dari Google Sheets?\n\n📦 ${label}\n📊 ${txCount||'?'} transaksi\n\n⚠️ Data saat ini (${S.txs.length} transaksi) akan ditimpa.`,async()=>{
    toast('⏳ Mengambil snapshot...');
    try{
      const ctrl=new AbortController(),tid=setTimeout(()=>ctrl.abort(),40000);
      let res;
      try{
        res=await fetch(cfg.scriptUrl,{method:'POST',headers:{'Content-Type':'text/plain'},
          body:JSON.stringify({action:'getData',chunkId,sheetName:cfg.sheetName||'UangKu Backup',token:cfg.token||''}),signal:ctrl.signal});
      }finally{clearTimeout(tid);}
      const txt=await res.text();
      let json={};try{json=JSON.parse(txt);}catch(e){toast('❌ Response tidak valid');return;}
      if(json.status!=='ok'||!json.data){toast('❌ '+(json.error||'Gagal ambil snapshot'));return;}
      let d;try{d=JSON.parse(json.data);}catch(e){toast('❌ Data rusak. Coba snapshot lain.');return;}
      if(!d||(!Array.isArray(d.txs)&&!Array.isArray(d.akun))){toast('❌ Format tidak dikenali');return;}
      // Safety backup lokal sebelum timpa
      try{
        await _saveBackupToSpreadsheet({_version:5,_exported:new Date().toISOString(),
          _app:'UangKu Pro '+APP_VERSION,_preGSheetRestore:true,
          txs:S.txs,akun:S.akun,kat:S.kat,budget:S.budget,budgetHistory:S.budgetHistory||{},tabungan:S.tabungan,
          aset:S.aset,hutang:S.hutang,belanja:S.belanja,tagihan:S.tagihan,
          anggota:S.anggota,config:{...S.config,pin:'',password:'',emergencyKey:''}},'auto');
      }catch(e){}
      const arrKeys=['txs','aset','akun','kat','budget','tabungan','hutang','belanja','tagihan','anggota'];
      for(const k of arrKeys){if(Array.isArray(d[k])){try{S[k]=d[k];LS.s(k,d[k]);}catch(e){}}}
      if(d.budgetHistory&&typeof d.budgetHistory==='object'&&!Array.isArray(d.budgetHistory)){try{S.budgetHistory=d.budgetHistory;LS.s('budgetHistory',d.budgetHistory);}catch(e){}}
      if(d.config&&typeof d.config==='object'&&!Array.isArray(d.config)){
        const cp=S.config.pin,cw=S.config.password,ce=S.config.emergencyKey;
        const cleanCfg={...d.config};delete cleanCfg.__proto__;delete cleanCfg.constructor;delete cleanCfg.prototype;
        if(cleanCfg.logoUrl&&!String(cleanCfg.logoUrl).startsWith('emoji:'))cleanCfg.logoUrl=_safeImgUrl(cleanCfg.logoUrl);
        S.config={...S.config,...cleanCfg,pin:cp,password:cw,emergencyKey:ce};
        LS.s('cfg',S.config);dark=S.config.dark==='true';applyDark();
        if(typeof syncCycleViews==='function') syncCycleViews();
        if(typeof applyTheme==='function')applyTheme();
      }
      closeSheet('ovGen');
      setTimeout(()=>{try{renderAll();}catch(e){}toast('✅ Restore berhasil! '+S.txs.length+' transaksi dimuat.');},300);
    }catch(err){toast('❌ Gagal: '+(err.name==='AbortError'?'Timeout (40s)':err.message));}
  },{},{icon:'⬇️',okLabel:'Restore Sekarang',danger:true});
}


function copyAppsScriptCode(){
  const code = `// ════════════════════════════════════════════════════════════
// UangKu Pro — Google Apps Script v74 (Token Auth + Chunk Cleanup)
// Deploy: script.google.com → Project Settings → Script Properties:
//         Tambahkan key UKP_TOKEN dengan token rahasia Anda.
//         Lalu Deploy → Web App → Execute as Me → Anyone
// ════════════════════════════════════════════════════════════

const LOG_SHEET    = 'Log Backup';
const CHUNKS_SHEET = 'Restore Chunks';
const MAX_SNAPSHOTS = 60;       // maks snapshot harian tersimpan
const CHUNK_SIZE    = 44000;    // < 50K limit Sheets per sel

function verifyToken(body) {
  const expected = PropertiesService.getScriptProperties().getProperty('UKP_TOKEN');
  if (!expected) return { ok: false, reason: 'UKP_TOKEN belum diset di Script Properties Apps Script' };
  if (!body || String(body.token || '') !== String(expected)) {
    return { ok: false, reason: 'Token rahasia tidak valid (UKP_TOKEN)' };
  }
  return { ok: true };
}

// ─── ENTRY POINT ────────────────────────────────────────────
function doPost(e) {
  try {
    const body = JSON.parse(e.postData.contents);
    const auth = verifyToken(body);
    if (!auth.ok) return err(auth.reason);
    if (body.action === 'ping')    return ok({ message: 'UangKu Pro v74 aktif ✅' });
    if (body.action === 'backup')  return handleBackup(body);
    if (body.action === 'list')    return handleList(body);
    if (body.action === 'getData') return handleGetData(body);
    return err('Unknown action');
  } catch(ex) { return err(ex.message); }
}
function doGet(e) { return ok({ message: 'UangKu Pro v74 aktif (gunakan POST dengan UKP_TOKEN)' }); }

// ─── BACKUP ─────────────────────────────────────────────────
function handleBackup(body) {
  const ss       = SpreadsheetApp.getActiveSpreadsheet();
  const sn       = body.sheetName || 'UangKu Backup';
  const now      = new Date();
  const dateKey  = Utilities.formatDate(now, ss.getSpreadsheetTimeZone(), 'yyyy-MM-dd');
  const timeStr  = Utilities.formatDate(now, ss.getSpreadsheetTimeZone(), 'dd MMM yyyy, HH.mm');

  // 1. Snapshot JSON (chunked) ─ untuk restore
  const chunkId  = 'CK_' + now.getTime();
  const fullJson = body.snapshotJson || JSON.stringify({
    _version:5, _exported:now.toISOString(), _app:body.appVersion||'',
    txs:body.txNew||[], akun:body.akun||[], kat:body.kat||[],
    budget:body.budget||[], tabungan:body.tabungan||[], aset:body.aset||[],
    hutang:body.hutang||[], belanja:body.belanja||[], tagihan:body.tagihan||[],
    anggota:body.anggota||[]
  });
  const chunks = [];
  for (let i = 0; i < fullJson.length; i += CHUNK_SIZE)
    chunks.push(fullJson.slice(i, i + CHUNK_SIZE));

  const chunkSheet = getOrCreate(ss, CHUNKS_SHEET, ['Chunk ID','Urutan','Data']);
  if (chunks.length > 0)
    chunkSheet.getRange(chunkSheet.getLastRow()+1, 1, chunks.length, 3)
      .setValues(chunks.map((c,i) => [chunkId, i+1, c]));

  // 2. Log Backup (satu baris per backup) + bersihkan chunk lama yang terpangkas
  const logSheet = getOrCreate(ss, LOG_SHEET,
    ['Tanggal','Waktu','Tipe','Total TX','TX Baru','TX Update','Versi App','Chunk ID','Jumlah Chunk']);
  trimSheet(logSheet, MAX_SNAPSHOTS, chunkSheet);
  logSheet.insertRowAfter(1);
  logSheet.getRange(2,1,1,9).setValues([[
    dateKey, timeStr, body.type||'manual',
    body.txTotalCount||0, (body.txNew||[]).length, (body.txUpdated||[]).length,
    body.appVersion||'', chunkId, chunks.length
  ]]);

  // 3. Sheet TRANSAKSI — append baru + update yg diedit (incremental)
  upsertTransaksi(ss, sn, body.txNew||[], body.txUpdated||[], body.kat||[], body.akun||[], body.anggota||[]);

  // 4. Sheet master — overwrite (data kecil, selalu terkini)
  writeTable(ss, sn+' - Akun',     body.akun||[],
    ['ID','Nama Akun','Tipe','Saldo Awal','Ikon'],
    r => [r.id||'', r.nama||'', r.tipe||'', r.saldo||0, r.ico||r.ikon||'']);
  writeTable(ss, sn+' - Kategori', body.kat||[],
    ['ID','Nama','Tipe','Ikon'],
    r => [r.id||'', r.nama||'', r.tipe||'', r.ico||'']);
  writeTable(ss, sn+' - Budget',   body.budget||[],
    ['ID','Kategori','Jumlah','Periode'],
    r=>[r.id||'', katName(body.kat,r.katId||r.kat), r.amount||r.jumlah||0, r.period||'bulanan']);
  writeTable(ss, sn+' - Tabungan', body.tabungan||[],
    ['ID','Nama Goal','Target','Terkumpul','Sisa','Progress','Deadline','Ikon'],
    r=>{
      const tkm=r.terkumpul||r.saldo||0, tgt=r.target||r.jumlah||1;
      return [r.id||'',r.nama||'',tgt,tkm,Math.max(0,tgt-tkm),Math.round(tkm/tgt*100)+'%',r.deadline||'',r.ico||r.ikon||''];
    });
  writeTable(ss, sn+' - Hutang',   body.hutang||[],
    ['ID','Nama','Tipe','Jumlah','Sisa','Jatuh Tempo','Status','Catatan'],
    r=>[r.id||'',r.nama||'',r.tipe||'',r.jumlah||0,r.sisa||r.jumlah||0,
        r.jatuhTempo||r.tgl||'',r.lunas?'✅ Lunas':'⏳ Belum',r.catatan||r.note||'']);
  writeTable(ss, sn+' - Tagihan',  body.tagihan||[],
    ['ID','Nama','Jumlah','Tgl Bayar','Kategori','Status'],
    r=>[r.id||'',r.nama||'',r.jumlah||0,r.tglBayar||r.tgl||'',katName(body.kat,r.kat),r.lunas?'⭕ Nonaktif':'✅ Aktif']);
  writeTable(ss, sn+' - Aset',     body.aset||[],
    ['ID','Nama Aset','Nilai','Kategori','Tgl Beli','Catatan'],
    r=>[r.id||'',r.nama||'',r.nilai||r.jumlah||0,r.kat||r.kategori||'',r.tglBeli||r.tgl||'',r.catatan||r.note||'']);
  writeTable(ss, sn+' - Anggota',  body.anggota||[],
    ['ID','Nama','Peran','Ikon'],
    r=>[r.id||'',r.nama||'',r.peran||r.role||'',r.ico||r.ikon||'']);

  return ok({ status:'ok', chunkId, chunks:chunks.length, txNew:(body.txNew||[]).length, txUpdated:(body.txUpdated||[]).length });
}

// ─── UPSERT TRANSAKSI (incremental) ─────────────────────────
function upsertTransaksi(ss, sn, txNew, txUpdated, katArr, akunArr, anggotaArr) {
  const shName = sn + ' - Transaksi';
  const headers = ['ID','Tanggal','Keterangan','Nama Kategori','Tipe','Jumlah','Nama Akun','Anggota','Catatan','Tags','Dibuat','Diupdate'];
  let sheet = ss.getSheetByName(shName);
  if (!sheet) {
    sheet = ss.insertSheet(shName);
    sheet.appendRow(headers);
    styleHdr(sheet, headers.length, '#1A237E');
    sheet.setFrozenRows(1);
  }

  const katMap = {}, akunMap = {}, anggotaMap = {};
  katArr.forEach(k => katMap[k.id]   = (k.ico?k.ico+' ':'')+k.nama);
  akunArr.forEach(a => akunMap[a.id] = a.nama);
  anggotaArr.forEach(m => anggotaMap[m.id] = m.nama);

  const toRow = r => [
    r.id||'', r.tgl||'', r.desk||'',
    katMap[r.kat]||r.kat||'', r.tipe||'', r.jumlah||0,
    akunMap[r.akun]||r.akun||'', anggotaMap[r.anggotaId||r.anggota]||r.namaAnggota||'',
    r.catatan||r.note||'', Array.isArray(r.tags)?r.tags.join(', '):'',
    r.createdAt?new Date(r.createdAt).toLocaleString('id'):'',
    r.updatedAt?new Date(r.updatedAt).toLocaleString('id'):''
  ];

  // Update transaksi yang diedit (cari di baris yang ada)
  if (txUpdated.length > 0 && sheet.getLastRow() > 1) {
    const idCol = sheet.getRange(2, 1, sheet.getLastRow()-1, 1).getValues().flat();
    txUpdated.forEach(tx => {
      const idx = idCol.findIndex(id => String(id) === String(tx.id));
      if (idx >= 0)
        sheet.getRange(idx+2, 1, 1, headers.length).setValues([toRow(tx)]);
    });
  }

  // Append transaksi baru
  if (txNew.length > 0) {
    const rows = txNew.map(toRow);
    sheet.getRange(sheet.getLastRow()+1, 1, rows.length, headers.length).setValues(rows);
  }

  sheet.autoResizeColumns(1, headers.length);
}

// ─── LIST SNAPSHOTS ──────────────────────────────────────────
function handleList(body) {
  const ss    = SpreadsheetApp.getActiveSpreadsheet();
  const sheet = ss.getSheetByName(LOG_SHEET);
  if (!sheet || sheet.getLastRow() < 2) return ok({ list:[] });

  const nRows = Math.min(sheet.getLastRow()-1, 30);
  const rows  = sheet.getRange(2,1,nRows,9).getValues();
  const list  = rows.filter(r=>r[0]).map((r,i)=>({
    rowNum:    i+2,
    label:     r[1], // waktu
    type:      r[2],
    txTotal:   r[3],
    txNew:     r[4],
    txUpdated: r[5],
    appVersion:r[6],
    chunkId:   r[7],
    chunkCount:r[8]
  }));
  return ok({ list });
}

// ─── GET DATA (restore) ──────────────────────────────────────
function handleGetData(body) {
  const ss         = SpreadsheetApp.getActiveSpreadsheet();
  const chunkSheet = ss.getSheetByName(CHUNKS_SHEET);
  if (!chunkSheet) return err('Sheet chunks tidak ditemukan. Backup dulu dengan v74.');

  const cid    = body.chunkId;
  if (!cid)    return err('chunkId wajib diisi');

  const lastRow = chunkSheet.getLastRow();
  if (lastRow < 2) return err('Tidak ada chunk tersimpan');

  const all    = chunkSheet.getRange(2,1,lastRow-1,3).getValues();
  const mine   = all.filter(r=>String(r[0])===String(cid)).sort((a,b)=>a[1]-b[1]);
  if (mine.length === 0) return err('Chunk ID tidak ditemukan: '+cid);

  return ok({ data: mine.map(r=>r[2]).join('') });
}

// ─── HELPERS ─────────────────────────────────────────────────
function getOrCreate(ss, name, headers) {
  let sheet = ss.getSheetByName(name);
  if (!sheet) {
    sheet = ss.insertSheet(name);
    sheet.appendRow(headers);
    styleHdr(sheet, headers.length, name===CHUNKS_SHEET?'#37474F':'#1A237E');
    sheet.setFrozenRows(1);
  }
  return sheet;
}
function writeTable(ss, name, rows, headers, mapFn) {
  if (!rows||rows.length===0) return;
  let sheet = ss.getSheetByName(name);
  if (!sheet) { sheet = ss.insertSheet(name); }
  else        { sheet.clearContents(); }
  sheet.appendRow(headers);
  styleHdr(sheet, headers.length, '#1B5E20');
  sheet.setFrozenRows(1);
  const data = rows.map(mapFn);
  sheet.getRange(2,1,data.length,headers.length).setValues(data);
  sheet.autoResizeColumns(1,headers.length);
}
function styleHdr(sheet, n, bg) {
  sheet.getRange(1,1,1,n).setFontWeight('bold').setBackground(bg).setFontColor('#fff').setFontSize(10);
}
function trimSheet(sheet, max, chunkSheet) {
  const last = sheet.getLastRow();
  if (last > max+1) {
    const droppedIds = new Set(
      sheet.getRange(max+2, 8, last-max-1, 1).getValues().flat().filter(Boolean).map(String)
    );
    sheet.deleteRows(max+2, last-max-1);
    if (chunkSheet && droppedIds.size > 0 && chunkSheet.getLastRow() > 1) {
      const cVals = chunkSheet.getRange(2, 1, chunkSheet.getLastRow()-1, 1).getValues().flat();
      for (let r = cVals.length - 1; r >= 0; r--) {
        if (droppedIds.has(String(cVals[r]))) chunkSheet.deleteRow(r + 2);
      }
    }
  }
}
function katName(katArr, id) {
  const k = (katArr||[]).find(x=>String(x.id)===String(id));
  return k ? (k.ico?k.ico+' ':'')+k.nama : (id||'');
}
function ok(obj)  { return resp({status:'ok',...obj}); }
function err(msg) { return resp({status:'error',error:msg}); }
function resp(obj){
  return ContentService.createTextOutput(JSON.stringify(obj))
    .setMimeType(ContentService.MimeType.JSON);
}`;

  navigator.clipboard.writeText(code).then(()=>{
    toast('✅ Kode Apps Script v74 disalin! Set UKP_TOKEN di Script Properties → Deploy ulang.');
  }).catch(()=>{
    const ta=document.createElement('textarea');
    ta.value=code;
    document.body.appendChild(ta);ta.select();
    document.execCommand('copy');ta.remove();
    toast('✅ Kode Apps Script v74 disalin!');
  });
}

function deleteBackupEntry(id){
  _confirm('Hapus backup ini?',()=>{
    let list = _getBackupList().filter(e=>e.id!==id);
    localStorage.setItem('ukp_backup_list', JSON.stringify(list));
    showBackupSpreadsheet();
  },{},{icon:'🗑️',okLabel:'Hapus',danger:true});
}

function restoreFromSpreadsheet(id){
  const list = _getBackupList();
  const entry = list.find(e=>e.id===id);
  if(!entry){ toast('❌ Backup tidak ditemukan'); return; }

  if(!entry.data){
    // Data dipangkas karena storage penuh — arahkan user ke restore file
    const sh=document.getElementById('genSheet');
    sh.innerHTML=`<div class="sheet-handle"></div>
    <div style="display:flex;align-items:center;gap:10px;margin-bottom:14px">
      <button onclick="showBackupSpreadsheet()" style="background:var(--surf2);border:1px solid var(--bdr);border-radius:10px;width:34px;height:34px;font-size:16px;cursor:pointer;color:var(--txt2);display:flex;align-items:center;justify-content:center">‹</button>
      <div class="sheet-title" style="margin-bottom:0">⚠️ Data Tidak Tersedia</div>
    </div>
    <div style="background:rgba(239,68,68,.08);border:1.5px solid rgba(239,68,68,.25);border-radius:14px;padding:16px;margin-bottom:14px;font-size:13px;color:var(--txt);line-height:1.6">
      <div style="font-weight:800;font-size:14px;margin-bottom:8px">📦 ${esc(entry.label)}</div>
      Data backup ini tidak tersedia secara lokal — penyimpanan penuh dan data lama dihapus otomatis untuk menjaga performa.<br><br>
      <strong>Solusi:</strong> Restore dari file <code>.json</code> yang pernah kamu unduh, atau dari Google Sheets jika sudah terhubung.
    </div>
    <div style="display:flex;flex-direction:column;gap:8px">
      <button onclick="showImport()" style="padding:13px 16px;background:linear-gradient(135deg,var(--p),var(--p2));color:#fff;border:none;border-radius:13px;font-family:inherit;cursor:pointer;font-size:13px;font-weight:700">📂 Restore dari File .json</button>
      ${getGSheetCfg().scriptUrl?`<button onclick="showRestoreFromGSheet()" style="padding:13px 16px;background:linear-gradient(135deg,#4285F4,#2966c8);color:#fff;border:none;border-radius:13px;font-family:inherit;cursor:pointer;font-size:13px;font-weight:700">☁️ Restore dari Google Sheets</button>`:''}
    </div>`;
    openSheet('ovGen');
    return;
  }

  const d = entry.data;
  const currentTx = S.txs.length;
  const backupTx = (d.txs||[]).length;
  const backupAkun = (d.akun||[]).length;
  _confirm(`Pulihkan dari backup?\n\n📦 ${esc(entry.label)}\n📊 ${backupTx} transaksi, ${backupAkun} akun\n⚠️ Data saat ini (${currentTx} transaksi) akan ditimpa.`,()=>{

  // Safety backup data saat ini sebelum ditimpa
  try{
    const safePayload={_version:5,_exported:new Date().toISOString(),_app:'UangKu Pro '+APP_VERSION,_preRestoreBackup:true,
      txs:S.txs,akun:S.akun,kat:S.kat,budget:S.budget,budgetHistory:S.budgetHistory||{},tabungan:S.tabungan,aset:S.aset,
      hutang:S.hutang,belanja:S.belanja,tagihan:S.tagihan,anggota:S.anggota,
      config:{...S.config,pin:'',password:'',emergencyKey:''}};
    _saveBackupToSpreadsheet(safePayload, 'auto');
  }catch(e){ console.warn('[Restore] Safety backup gagal:', e); }

  toast('⏳ Memulihkan data...');

  try{
    const keys = ['txs','aset','akun','kat','budget','budgetHistory','tabungan','hutang','belanja','tagihan','anggota','aksiCepatAktif']; // S2-02 FIX: aksiCepatAktif harus ikut ter-restore
    for(const k of keys){
      if(d[k] !== undefined){
        try{ S[k]=d[k]; LS.s(k,d[k]); }
        catch(e){ console.warn('[Restore] Gagal restore key:',k,e); }
      }
    }
    if(d.config){
      try{
        const cp=S.config.pin, cw=S.config.password, ck=S.config.emergencyKey; // S7-06 FIX: preserve auth keys lokal
        S.config={...S.config,...d.config,pin:cp,password:cw,emergencyKey:ck};
        LS.s('cfg',S.config);
        dark=S.config.dark==='true';
        applyDark();
        if(typeof applyTheme==='function') applyTheme();
      }catch(e){ console.warn('[Restore] Gagal restore config:', e); }
    }
    closeSheet('ovGen');
    setTimeout(()=>{
      try{ renderAll(); }catch(e){ console.warn('[Restore] renderAll error:', e); }
      toast('✅ Restore berhasil! '+S.txs.length+' transaksi & '+S.akun.length+' akun dimuat.');
    }, 300);
  }catch(err){
    toast('❌ Gagal restore: '+err.message);
    console.error('[Restore] Error:', err);
  }
  },{},{icon:'📦',okLabel:'Restore Sekarang',danger:true});
}

function showBackupSpreadsheet(){
  const sh=document.getElementById('genSheet');
  const list = _getBackupList();
  const lastAuto = localStorage.getItem('ukp_lastAutoBackup');
  const lastManual = localStorage.getItem('ukp_lastManualBackup');
  const autoOn = S.config.autoBackup !== false;

  const rowsHtml = list.length === 0
    ? `<div style="text-align:center;padding:32px 0;color:var(--txt3);font-size:13px">
        <div style="font-size:36px;margin-bottom:10px">📭</div>
        Belum ada backup tersimpan.<br>Tekan <strong>Backup Sekarang</strong> untuk mulai.
      </div>`
    : list.map(e=>{
        const hasData = !!e.data;
        return `
        <div style="background:var(--surf);border:1.5px solid ${hasData?'var(--bdr2)':'rgba(239,68,68,.25)'};border-radius:13px;padding:13px 14px;display:flex;align-items:center;gap:10px">
          <div style="font-size:22px">${e.type==='auto'?'🔄':'💾'}</div>
          <div style="flex:1;min-width:0">
            <div style="font-size:13px;font-weight:800;color:var(--txt)">${esc(e.label)}</div>
            <div style="font-size:12px;color:var(--txt2);margin-top:1px">
              ${e.type==='auto'?'Auto-backup':'Backup manual'} · ${e.txCount||0} transaksi
              ${e.appVersion?' · '+e.appVersion:''}
              ${e.dataSize?' · '+e.dataSize+'KB':''}
            </div>
            ${!hasData?`<div style="font-size:12px;color:var(--exp);margin-top:3px;font-weight:700">⚠️ Data tidak tersedia (storage penuh)</div>`:''}
          </div>
          <div style="display:flex;gap:6px;flex-shrink:0">
            <button onclick="restoreFromSpreadsheet(${e.id})" style="background:${hasData?'linear-gradient(135deg,var(--p),var(--p2))':'var(--surf2)'};color:${hasData?'#fff':'var(--txt3)'};border:${hasData?'none':'1px solid var(--bdr2)'};border-radius:9px;padding:6px 12px;font-size:12px;font-weight:700;cursor:pointer;font-family:inherit">↺ Pulihkan</button>
            <button onclick="deleteBackupEntry(${e.id})" style="background:var(--surf2);color:var(--exp);border:1px solid var(--bdr2);border-radius:9px;padding:6px 10px;font-size:12px;cursor:pointer;font-family:inherit">🗑</button>
          </div>
        </div>`;
      }).join('');

  sh.innerHTML=`<div class="sheet-handle"></div>
  <div style="display:flex;align-items:center;gap:10px;margin-bottom:14px">
    <button type="button" class="sheet-back-btn" aria-label="Tutup" onclick="closeSheet('ovGen')">‹</button>
    <div class="sheet-title" style="margin-bottom:0;display:flex;align-items:center;gap:8px"><svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="var(--p)" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round"><use href="#ico-backup"/></svg>Backup &amp; Restore</div>
  </div>

  <!-- Status Info -->
  <div style="background:var(--surf2);border-radius:12px;padding:11px 13px;margin-bottom:12px;border:1px solid var(--bdr);display:flex;gap:16px;font-size:12px">
    <div><div style="color:var(--txt3);margin-bottom:1px">🔄 Auto terakhir</div><div style="font-weight:700;color:var(--txt)">${lastAuto?new Date(+lastAuto).toLocaleDateString('id-ID',{day:'numeric',month:'short',hour:'2-digit',minute:'2-digit'}):'Belum pernah'}</div></div>
    <div style="width:1px;background:var(--bdr)"></div>
    <div><div style="color:var(--txt3);margin-bottom:1px">💾 Manual terakhir</div><div style="font-weight:700;color:var(--txt)">${lastManual?new Date(+lastManual).toLocaleDateString('id-ID',{day:'numeric',month:'short',hour:'2-digit',minute:'2-digit'}):'Belum pernah'}</div></div>
  </div>

  <!-- Aksi Utama -->
  <div style="display:flex;flex-direction:column;gap:8px;margin-bottom:12px">
    <button onclick="exportJSON()" style="display:flex;align-items:center;gap:12px;padding:13px 16px;background:linear-gradient(135deg,var(--p),var(--p2));color:#fff;border:none;border-radius:13px;font-family:inherit;cursor:pointer;text-align:left;width:100%">
      <span style="font-size:20px">💾</span>
      <div style="flex:1"><div style="font-size:13px;font-weight:800">Backup Sekarang (.json)</div><div style="font-size:12px;opacity:.75;margin-top:1px">Simpan salinan penuh ke perangkat — bisa di-restore kapan saja</div></div>
    </button>
    <button onclick="showImport()" style="display:flex;align-items:center;gap:12px;padding:13px 16px;background:var(--surf2);border:1.5px solid var(--bdr2);border-radius:13px;font-family:inherit;cursor:pointer;text-align:left;width:100%;color:var(--txt)">
      <span style="font-size:20px">📂</span>
      <div style="flex:1"><div style="font-size:13px;font-weight:800;color:var(--txt)">Restore dari File</div><div style="font-size:12px;color:var(--txt3);margin-top:1px">Import file .json backup yang sudah ada</div></div>
    </button>
  </div>

  <!-- Export Excel -->
  <div style="font-size:12px;font-weight:800;color:var(--txt3);text-transform:uppercase;letter-spacing:.7px;margin-bottom:7px">&#x1F4E4; Export ke Excel</div>
  <div style="display:flex;gap:7px;margin-bottom:12px">
    <button onclick="exportExcel('semua');closeSheet('ovGen')" style="flex:1;padding:11px 8px;background:linear-gradient(135deg,#217346,#1a5c38);color:#fff;border:none;border-radius:11px;font-size:12px;font-weight:700;cursor:pointer;font-family:inherit;display:flex;flex-direction:column;align-items:center;gap:2px">
      <span style="font-size:18px">&#x1F4CA;</span><span>Semua Data</span>
    </button>
    <button onclick="exportExcel('bulan');closeSheet('ovGen')" style="flex:1;padding:11px 8px;background:linear-gradient(135deg,#388e3c,#2e7d32);color:#fff;border:none;border-radius:11px;font-size:12px;font-weight:700;cursor:pointer;font-family:inherit;display:flex;flex-direction:column;align-items:center;gap:2px">
      <span style="font-size:18px">&#x1F4C5;</span><span>Bulan Ini</span>
    </button>
  </div>

  <!-- Google Sheets Connection -->
  ${(()=>{
    const gcfg = getGSheetCfg();
    const lastGs = localStorage.getItem('ukp_gsheet_lastSync');
    if(gcfg.scriptUrl){
      return `<div class="ukp-grad-inc" style="border-radius:12px;padding:12px 14px;margin-bottom:14px">
        <div onclick="showGSheetSetup()" style="display:flex;align-items:center;gap:10px;cursor:pointer;margin-bottom:10px">
          <span style="font-size:20px">📊</span>
          <div style="flex:1">
            <div style="font-size:12px;font-weight:800;color:var(--txt)">Google Sheets Terhubung ✅</div>
            <div style="font-size:12px;color:var(--txt2)">${lastGs?'Sinkron terakhir: '+new Date(+lastGs).toLocaleDateString('id-ID',{day:'numeric',month:'short',hour:'2-digit',minute:'2-digit'}):'Belum pernah backup ke Sheets'}</div>
          </div>
          <span style="color:var(--txt3);font-size:14px">›</span>
        </div>
        <div style="display:grid;grid-template-columns:1fr 1fr;gap:7px">
          <button onclick="backupToGSheetNow()" style="padding:8px;background:linear-gradient(135deg,#0F9D58,#0a7a42);color:#fff;border:none;border-radius:9px;font-size:12px;font-weight:700;cursor:pointer;font-family:inherit">☁️ Kirim ke Sheets</button>
          <button onclick="showRestoreFromGSheet()" style="padding:8px;background:linear-gradient(135deg,#4285F4,#2966c8);color:#fff;border:none;border-radius:9px;font-size:12px;font-weight:700;cursor:pointer;font-family:inherit">⬇️ Restore dari Sheets</button>
        </div>
        <div style="margin-top:9px;padding:8px 11px;background:rgba(99,102,241,.08);border-radius:9px;border:1px solid rgba(99,102,241,.2);display:flex;align-items:center;gap:8px">
          <span style="font-size:14px">⚠️</span>
          <div style="flex:1;font-size:12px;color:var(--txt2);line-height:1.5">Perlu update Apps Script ke <strong style="color:var(--p)">v74</strong> agar backup tidak terpotong di Sheets</div>
          <button onclick="copyAppsScriptCode()" style="flex-shrink:0;padding:5px 10px;background:var(--p);color:#fff;border:none;border-radius:7px;font-size:12px;font-weight:700;cursor:pointer;font-family:inherit">📋 Salin</button>
        </div>
      </div>`;
    } else {
      return `<div onclick="showGSheetSetup()" class="ukp-grad-purp" style="display:flex;align-items:center;gap:10px;border-style:dashed;border-radius:12px;padding:12px 14px;margin-bottom:14px;cursor:pointer">
        <span style="font-size:20px">📊</span>
        <div style="flex:1">
          <div style="font-size:12px;font-weight:800;color:var(--p)">Hubungkan ke Google Sheets</div>
          <div style="font-size:12px;color:var(--txt2)">Backup otomatis masuk spreadsheet kamu</div>
        </div>
        <span style="color:var(--p);font-size:14px;font-weight:700">Setup ›</span>
      </div>`;
    }
  })()}

  <!-- Auto-backup toggle -->
  <div style="display:flex;align-items:center;gap:10px;background:var(--surf2);border-radius:12px;padding:12px 14px;margin-bottom:12px;border:1px solid var(--bdr)">
    <span style="font-size:18px">🔁</span>
    <div style="flex:1">
      <div style="font-size:12px;font-weight:700;color:var(--txt)">Backup Otomatis Harian</div>
      <div style="font-size:12px;color:var(--txt2)">${autoOn?'✅ Aktif — pengingat backup otomatis harian':'⭕ Nonaktif — aktifkan agar data aman'}</div>
    </div>
    <div class="sw ${autoOn?'on':''}" onclick="toggleAutoBackup();showBackupSpreadsheet()"></div>
  </div>

  <!-- Backup List -->
  <div style="font-size:12px;font-weight:800;color:var(--txt3);text-transform:uppercase;letter-spacing:.7px;margin-bottom:8px">&#x1F5C3; Riwayat Backup <span style="font-weight:400;font-size:12px;text-transform:none;letter-spacing:0">${list.length}/30 entri · ${list.reduce((s,e)=>s+(e.dataSize||0),0)} KB total</span></div>
  <div style="display:flex;flex-direction:column;gap:8px;max-height:340px;overflow-y:auto;padding-right:2px">
    ${rowsHtml}
  </div>`;
  openSheet('ovGen');
}

// ── AUTO-BACKUP BULANAN ──────────────────────────────────────
// Logika: setiap buka app, cek apakah sudah pernah backup bulan ini.
// Jika belum, tampilkan notif banner + tawaran unduh otomatis.
// Key format: 'ukp_autoBackup_YYYY-MM' agar cukup sekali per bulan.

function toggleAutoBackup(){
  S.config.autoBackup=S.config.autoBackup===false?true:false;
  LS.s('cfg',S.config);
}

function _autoBackupKey(){
  const now=new Date();
  // Key per-hari (bukan per-bulan)
  return 'ukp_ab_'+now.getFullYear()+'-'+(now.getMonth()+1).toString().padStart(2,'0')+'-'+now.getDate().toString().padStart(2,'0');
}

function checkAutoBackup(){
  if(S.config.autoBackup===false) return;
  if(!S.txs||S.txs.length===0) return;
  // Sudah backup hari ini?
  if(localStorage.getItem(_autoBackupKey())) return;
  // Ditunda ("Nanti" = 3 hari, ✕ = 7 hari)? ukp_backupSnooze kini berisi waktu berakhirnya penundaan.
  const snoozeUntil=parseInt(localStorage.getItem('ukp_backupSnoozeUntil')||'0');
  if(snoozeUntil&&Date.now()<snoozeUntil) return;
  // Paling sering sekali per 24 jam, bukan tiap app dibuka.
  const shownAt=parseInt(localStorage.getItem('ukp_backupShownAt')||'0');
  if(shownAt&&Date.now()-shownAt<24*60*60*1000) return;
  setTimeout(()=>{
    if(document.getElementById('pwaBanner')) return;   // jangan menumpuk dengan banner Install
    showAutoBackupBanner();
  },3500);
}

function showAutoBackupBanner(){
  if(document.getElementById('autoBackupBanner')) return;
  try{localStorage.setItem('ukp_backupShownAt',Date.now().toString());}catch(e){}
  const cfg=getGSheetCfg();
  const hasGSheet=!!(cfg.scriptUrl);
  const lastTs=_getGSheetLastBackupTs();
  const lastStr=lastTs?new Date(lastTs).toLocaleString('id-ID',{day:'numeric',month:'short',hour:'2-digit',minute:'2-digit'}):'Belum pernah';
  const txBaru=lastTs?S.txs.filter(t=>(t.createdAt||0)>lastTs).length:S.txs.length;

  const banner=document.createElement('div');
  banner.id='autoBackupBanner';
  banner.style.cssText='position:fixed;bottom:calc(var(--nav,76px) + env(safe-area-inset-bottom,0px) + 12px);left:12px;right:12px;max-width:456px;margin:0 auto;box-sizing:border-box;overflow:hidden;z-index:9997;background:linear-gradient(135deg,#4F46E5,#7C3AED);color:#fff;border-radius:18px;padding:14px 16px;box-shadow:0 8px 32px rgba(79,70,229,.4);animation:slideUp .35s cubic-bezier(.34,1.56,.64,1) both';
  banner.innerHTML=`
    <div style="display:flex;align-items:flex-start;gap:12px">
      <div style="font-size:26px;flex-shrink:0">💾</div>
      <div style="flex:1;min-width:0;overflow-wrap:anywhere">
        <div style="font-size:14px;font-weight:800;margin-bottom:2px">Backup Harian${hasGSheet?' ke Google Sheets':''}</div>
        <div style="font-size:12px;opacity:.88;line-height:1.4">
          ${txBaru>0?`<strong>${txBaru} transaksi baru</strong> belum dibackup.`:`${S.txs.length} transaksi tersimpan.`}
          ${hasGSheet?` Backup terakhir: ${lastStr}.`:''}
        </div>
        <div style="display:flex;gap:8px;margin-top:10px;flex-wrap:wrap">
          <button onclick="doAutoBackupNow()" style="background:#fff;color:#4F46E5;border:none;border-radius:10px;padding:7px 14px;font-size:12px;font-weight:800;cursor:pointer;font-family:inherit">
            ${hasGSheet?'☁️ Backup ke Sheets':'💾 Backup Sekarang'}
          </button>
          <button onclick="snoozeAutoBackup()" style="background:rgba(255,255,255,.18);color:#fff;border:1px solid rgba(255,255,255,.3);border-radius:10px;padding:7px 14px;font-size:12px;font-weight:700;cursor:pointer;font-family:inherit">Nanti</button>
          <button onclick="dismissAutoBackup()" style="background:transparent;color:rgba(255,255,255,.7);border:none;padding:7px 8px;font-size:12px;cursor:pointer;font-family:inherit">✕</button>
        </div>
      </div>
    </div>`;
  document.body.appendChild(banner);
}

function _removeBackupBanner(){
  const b=document.getElementById('autoBackupBanner');
  if(b){b.style.opacity='0';b.style.transform='translateY(16px)';b.style.transition='all .25s';setTimeout(()=>b.remove(),260);}
}

async function doAutoBackupNow(){
  const btn=document.querySelector('#autoBackupBanner button');
  if(btn){btn.disabled=true;btn.textContent='⏳ Menyimpan...';}
  try{
    const payload={_version:5,_exported:new Date().toISOString(),_app:'UangKu Pro '+APP_VERSION,
      _autoBackup:true,txs:S.txs,akun:S.akun,kat:S.kat,budget:S.budget,budgetHistory:S.budgetHistory||{},
      tabungan:S.tabungan,aset:S.aset,hutang:S.hutang,belanja:S.belanja,
      tagihan:S.tagihan,anggota:S.anggota,config:{...S.config,pin:'',password:'',emergencyKey:''}};

    // Backup lokal dulu
    await _saveBackupToSpreadsheet(payload,'auto');

    // Backup ke GSheet jika terhubung
    const cfg=getGSheetCfg();
    if(cfg.scriptUrl){
      const res=await _sendToGSheet(payload,'auto');
      if(res.ok){
        toast(`✅ Backup ke Sheets! +${res.txNew||0} baru · Total ${S.txs.length} transaksi.`,3500);
      } else {
        toast(`💾 Backup lokal OK. GSheet: ${res.reason||'gagal'}`,3000);
      }
    } else {
      toast(`💾 Backup lokal tersimpan. ${S.txs.length} transaksi.`,3000);
    }
    // Tandai hari ini sudah backup
    localStorage.setItem(_autoBackupKey(), Date.now().toString());
    localStorage.setItem('ukp_lastAutoBackup', Date.now().toString());
    _removeBackupBanner();
  }catch(e){
    toast('❌ Gagal backup: '+e.message);
    if(btn){btn.disabled=false;btn.textContent='☁️ Backup ke Sheets';}
  }
}

function snoozeAutoBackup(){
  localStorage.setItem('ukp_backupSnoozeUntil',(Date.now()+3*86400000).toString());
  _removeBackupBanner();
  toast('🔔 Diingatkan lagi dalam 3 hari');
}

function dismissAutoBackup(){
  // ✕: diam 7 hari (backup manual tetap ada di Lainnya → Backup)
  localStorage.setItem('ukp_backupSnoozeUntil',(Date.now()+7*86400000).toString());
  _removeBackupBanner();
}

// ── BACKUP CENTER (dari menu Lainnya) ──────────────────────
function showBackupCenter(){
  showBackupSpreadsheet();
}
function showImport(){
  const sh=document.getElementById('genSheet');
  sh.innerHTML=`<div class="sheet-handle"></div>
  <div style="display:flex;align-items:center;gap:10px;margin-bottom:14px">
    <button onclick="showBackupSpreadsheet()" style="background:var(--surf2);border:1px solid var(--bdr);border-radius:10px;width:34px;height:34px;font-size:16px;cursor:pointer;color:var(--txt2);display:flex;align-items:center;justify-content:center">‹</button>
    <div class="sheet-title" style="margin-bottom:0">📂 Import dari File</div>
  </div>
  <div id="importDropZone" onclick="document.getElementById('importFile').click()"
    style="border:2.5px dashed var(--bdr2);border-radius:16px;padding:28px 16px;text-align:center;background:var(--surf2);cursor:pointer;margin-bottom:14px;transition:border-color .2s,background .2s"
    ondragover="event.preventDefault();this.style.borderColor='var(--p)';this.style.background='rgba(49,88,212,.06)'"
    ondragleave="this.style.borderColor='var(--bdr2)';this.style.background='var(--surf2)'"
    ondrop="event.preventDefault();this.style.borderColor='var(--bdr2)';this.style.background='var(--surf2)';handleImportDrop(event)">
    <div style="font-size:32px;margin-bottom:8px">📁</div>
    <div style="font-size:13px;font-weight:700;color:var(--txt);margin-bottom:4px">Tap atau seret file ke sini</div>
    <div style="font-size:12px;color:var(--txt3)">Format: .json (backup UangKu Pro) · Maks 50MB</div>
  </div>
  <input type="file" id="importFile" accept=".json,application/json" style="display:none" onchange="_previewImportFile()">
  <div id="importPreview" style="display:none;background:var(--surf2);border:1.5px solid var(--bdr2);border-radius:13px;padding:13px 14px;margin-bottom:14px">
    <div id="importPreviewContent"></div>
  </div>
  <div class="ukp-box-warn" style="border-radius:10px;padding:10px 12px;margin-bottom:14px;font-size:12px;line-height:1.6">
    ⚠️ Import akan <strong>menimpa data saat ini</strong>. Data kamu saat ini otomatis di-backup dulu sebelum restore.
  </div>
  <div style="display:grid;grid-template-columns:1fr 2fr;gap:9px">
    <button class="btn btn-g" onclick="showBackupSpreadsheet()">Batal</button>
    <button class="btn btn-p" id="importBtn" onclick="doImport()">&#x2713; Import & Restore</button>
  </div>`;
  openSheet('ovGen');
}

// FIX v64b: handler drop terpisah agar DataTransfer tidak langsung di-assign ke .files (tidak bisa di semua browser)
function handleImportDrop(event){
  const files = event.dataTransfer?.files;
  if(!files||!files.length){ toast('❌ Tidak ada file yang di-drop'); return; }
  // Gunakan DataTransfer untuk set file input jika tersedia, fallback ke simulasi
  const input = document.getElementById('importFile');
  if(!input) return;
  try{
    // Buat DataTransfer baru dan assign
    const dt = new DataTransfer();
    dt.items.add(files[0]);
    input.files = dt.files;
  }catch(e){
    // Fallback: simpan file reference manual
    input._dropFile = files[0];
  }
  _previewImportFile();
}

function _previewImportFile(){
  const input = document.getElementById('importFile');
  // FIX v64b: cek juga _dropFile dari drag-drop fallback
  const file = input?.files?.[0] || input?._dropFile;
  const preview = document.getElementById('importPreview');
  const previewContent = document.getElementById('importPreviewContent');
  const dropZone = document.getElementById('importDropZone');
  if(!file||!preview||!previewContent) return;
  if(file.size > 50*1024*1024){ toast('❌ File terlalu besar (maks 50MB)'); return; }
  // Validasi ekstensi
  if(!file.name.endsWith('.json')&&file.type!=='application/json'){
    previewContent.innerHTML='<div style="color:var(--exp);font-size:12px">❌ File harus berformat .json</div>';
    preview.style.display='block'; return;
  }
  const sizeKB = Math.round(file.size/1024);
  if(dropZone) dropZone.innerHTML='<div style="font-size:24px;margin-bottom:6px">📄</div><div style="font-size:12px;font-weight:700;color:var(--p)">'+esc(file.name)+'</div><div style="font-size:12px;color:var(--txt3)">'+sizeKB+' KB · Tap untuk ganti</div>';
  const reader = new FileReader();
  reader.onload = ev => {
    try{
      const d = JSON.parse(ev.target.result);
      const nTx=(Array.isArray(d.txs)?d.txs:[]).length, nAkun=(Array.isArray(d.akun)?d.akun:[]).length, nKat=(Array.isArray(d.kat)?d.kat:[]).length;
      const exported = d._exported ? new Date(d._exported).toLocaleDateString('id-ID',{day:'numeric',month:'short',year:'numeric',hour:'2-digit',minute:'2-digit'}) : '—';
      const appVer = d._app || 'UangKu Pro';
      previewContent.innerHTML='<div style="font-size:12px;font-weight:800;color:var(--txt);margin-bottom:8px">✅ Preview Backup Valid</div>'
        +'<div style="display:grid;grid-template-columns:1fr 1fr;gap:5px;font-size:12px">'
        +'<div style="color:var(--txt2)">Versi:</div><div style="color:var(--txt);font-weight:700">'+esc(appVer)+'</div>'
        +'<div style="color:var(--txt2)">Dibuat:</div><div style="color:var(--txt);font-weight:700">'+esc(exported)+'</div>'
        +'<div style="color:var(--txt2)">Transaksi:</div><div style="color:var(--inc);font-weight:800">'+nTx+'</div>'
        +'<div style="color:var(--txt2)">Akun:</div><div style="color:var(--txt);font-weight:700">'+nAkun+'</div>'
        +'<div style="color:var(--txt2)">Kategori:</div><div style="color:var(--txt);font-weight:700">'+nKat+'</div>'
        +'<div style="color:var(--txt2)">Ukuran:</div><div style="color:var(--txt);font-weight:700">'+sizeKB+' KB</div>'
        +'</div>';
      preview.style.display='block';
      // Aktifkan tombol import
      const importBtn = document.getElementById('importBtn');
      if(importBtn){ importBtn.disabled=false; importBtn.style.opacity='1'; }
    }catch(e){
      previewContent.innerHTML='<div style="color:var(--exp);font-size:12px">❌ File tidak valid: '+esc(e.message)+'</div>';
      preview.style.display='block';
    }
  };
  reader.onerror = ()=>{
    previewContent.innerHTML='<div style="color:var(--exp);font-size:12px">❌ Gagal membaca file dari penyimpanan Android.<br>Coba pindahkan file ke folder Downloads lalu coba lagi.</div>';
    preview.style.display='block';
  };
  reader.readAsText(file);
}
async function doImport(){
  const input = document.getElementById('importFile');
  // FIX v64b: cek juga _dropFile dari fallback drag-drop Android
  const file = input?.files?.[0] || input?._dropFile;
  if(!file){toast('⚠️ Pilih file JSON dulu');return;}
  if(file.size > 50*1024*1024){toast('❌ File terlalu besar (maks 50MB)');return;}
  const btn=document.getElementById('importBtn');
  if(btn){btn.disabled=true;btn.textContent='⏳ Memproses...';}

  // FIX v65: Bungkus seluruh proses dalam try-catch tunggal yang aman
  // Gunakan Promise eksplisit agar error dari FileReader ter-catch dengan benar
  try{
    const fileContent = await new Promise((resolve, reject)=>{
      const reader = new FileReader();
      reader.onload = ev => resolve(ev.target.result);
      reader.onerror = () => reject(new Error('Gagal membaca file dari penyimpanan'));
      reader.readAsText(file);
    });

    let d;
    try{ d = JSON.parse(fileContent); }
    catch(parseErr){ throw new Error('File JSON tidak valid / rusak: ' + parseErr.message); }

    if(!d.txs && !d.akun){
      throw new Error('File bukan backup UangKu Pro yang valid (tidak ada data txs/akun)');
    }

    // Safety backup data saat ini sebelum ditimpa
    try{
      const safe={_version:5,_exported:new Date().toISOString(),_app:'UangKu Pro v65',_preImportBackup:true,
        txs:S.txs,akun:S.akun,kat:S.kat,budget:S.budget,budgetHistory:S.budgetHistory||{},tabungan:S.tabungan,aset:S.aset,
        hutang:S.hutang,belanja:S.belanja,tagihan:S.tagihan,anggota:S.anggota,
        config:{...S.config,pin:'',password:'',emergencyKey:''}};
      await _saveBackupToSpreadsheet(safe, 'auto');
    }catch(e){ console.warn('[Import] Safety backup gagal (lanjut):', e); }

    // FIX v65: Restore satu per satu dengan try-catch per key agar tidak crash total
    // jika satu koleksi bermasalah
    const arrKeys = ['txs','aset','akun','kat','budget','tabungan','hutang','belanja','tagihan','anggota','aksiCepatAktif']; // S2-02 FIX: aksiCepatAktif harus ikut ter-restore
    let restoredCount = 0;
    for(const k of arrKeys){
      if(Array.isArray(d[k])){
        try{
          S[k] = d[k];
          LS.s(k, d[k]);
          restoredCount++;
        }catch(e){ console.warn('[Import] Gagal restore key:', k, e); }
      }
    }
    if(d.budgetHistory&&typeof d.budgetHistory==='object'&&!Array.isArray(d.budgetHistory)){
      try{ S.budgetHistory = d.budgetHistory; LS.s('budgetHistory', d.budgetHistory); restoredCount++; }catch(e){}
    }
    if(d.config&&typeof d.config==='object'&&!Array.isArray(d.config)){
      try{
        const cp=S.config.pin, cw=S.config.password, ck=S.config.emergencyKey; // S7-06 FIX: preserve auth keys lokal
        const cleanCfg={...d.config};delete cleanCfg.__proto__;delete cleanCfg.constructor;delete cleanCfg.prototype;
        if(cleanCfg.logoUrl&&!String(cleanCfg.logoUrl).startsWith('emoji:'))cleanCfg.logoUrl=_safeImgUrl(cleanCfg.logoUrl);
        S.config={...S.config,...cleanCfg,pin:cp,password:cw,emergencyKey:ck};
        LS.s('cfg',S.config);
        dark=S.config.dark==='true';
        applyDark();
        if(typeof applyTheme==='function') applyTheme();
      }catch(e){ console.warn('[Import] Gagal restore config:', e); }
    }

    // Simpan ke backup list
    try{ await _saveBackupToSpreadsheet(d, 'manual'); }catch(e){}

    closeSheet('ovGen');
    // FIX v65: renderAll dipanggil setelah delay kecil agar sheet benar-benar tertutup
    setTimeout(()=>{
      try{ renderAll(); }catch(e){ console.warn('[Import] renderAll error:', e); }
      toast('✅ Import berhasil! '+S.txs.length+' transaksi & '+S.akun.length+' akun dimuat.');
    }, 300);

  }catch(err){
    console.error('[Import] Error:', err);
    toast('❌ Gagal import: '+(err.message||String(err)));
    if(btn){btn.disabled=false;btn.textContent='✓ Import & Restore';}
  }
}
// #9: teks peringatan Reset sesuai isi tindakan sebenarnya
function _resetWarn(){
  const syncOn=!!(syncEnabled&&ROOM_ID);
  return '⚠️ <strong>PERINGATAN:</strong> Ini menghapus SEMUA data: transaksi, hutang, belanja, tagihan, anggota, budget, tabungan, dan aset. Tidak dapat dibatalkan.'
    +(syncOn?'<br><br>☁️ <strong>Sync aktif:</strong> penghapusan akan ikut ke <strong>semua HP anggota room</strong>. Mereka juga kehilangan data ini. Pastikan sudah Backup JSON.':'<br><br>💾 Disarankan Backup JSON dulu.');
}
function doReset(){
  // Require PIN/password verification before reset
  if(S.config.pin||S.config.password){
    const sh=document.getElementById('genSheet');
    sh.innerHTML=`<div class="sheet-handle"></div>
      <div class="sheet-title">🔐 Konfirmasi Reset</div>
      <div class="ukp-box-exp" style="border-radius:12px;padding:14px;margin-bottom:16px;font-size:13px;line-height:1.6">
        ${_resetWarn()}
      </div>
      ${S.config.pin?`
      <div class="fld"><label>Masukkan PIN untuk konfirmasi</label>
        <input id="resetPin" type="password" maxlength="4" inputmode="numeric" pattern="[0-9]*" placeholder="****" style="width:100%;padding:12px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:24px;letter-spacing:8px;text-align:center;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit">
      </div>`:`
      <div class="fld"><label>Masukkan Kata Sandi untuk konfirmasi</label>
        <input id="resetPw" type="password" placeholder="Kata sandi..." style="width:100%;padding:12px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit">
      </div>`}
      <div id="resetErr" style="color:var(--exp);font-size:12px;text-align:center;height:16px;margin-bottom:8px"></div>
      <div style="display:grid;grid-template-columns:1fr 2fr;gap:9px;margin-top:8px">
        <button class="btn btn-g" onclick="closeSheet('ovGen')">Batal</button>
        <button class="btn btn-p" onclick="confirmReset()" style="background:linear-gradient(135deg,#F0455A,#CC2D40)">🗑️ Hapus Semua</button>
      </div>`;
    openSheet('ovGen');
  }else{
    // FIX v45 Bug#4: Tidak ada PIN/password - minta ketik HAPUS untuk konfirmasi
    const sh=document.getElementById('genSheet');
    sh.innerHTML=`<div class="sheet-handle"></div>
      <div class="sheet-title">🗑️ Konfirmasi Hapus Semua</div>
      <div class="ukp-box-exp" style="border-radius:12px;padding:14px;margin-bottom:16px;font-size:13px;line-height:1.6">
        ${_resetWarn()}
      </div>
      <div class="fld"><label>Ketik <strong>HAPUS</strong> untuk konfirmasi</label>
        <input id="resetConfirmText" type="text" placeholder="Ketik HAPUS di sini..." style="width:100%;padding:12px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:16px;text-align:center;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit">
      </div>
      <div id="resetErr" style="color:var(--exp);font-size:12px;text-align:center;height:16px;margin-bottom:8px"></div>
      <div style="display:grid;grid-template-columns:1fr 2fr;gap:9px;margin-top:8px">
        <button class="btn btn-g" onclick="closeSheet('ovGen')">Batal</button>
        <button class="btn btn-p" onclick="confirmResetNoPin()" style="background:linear-gradient(135deg,#F0455A,#CC2D40)">🗑️ Hapus Semua</button>
      </div>`;
    openSheet('ovGen');
  }
}
function confirmResetNoPin(){
  const v=(document.getElementById('resetConfirmText').value||'').trim().toUpperCase();
  if(v!=='HAPUS'){document.getElementById('resetErr').textContent='Ketik HAPUS (kapital) untuk konfirmasi';return;}
  // FIX v49 Bug#2: Reset SEMUA koleksi data, bukan hanya txs
  // S2-03 FIX: hapus S.anggaran (typo — tidak ada di state), tambah S.aksiCepatAktif
  S.txs=[];S.hutang=[];S.belanja=[];S.tagihan=[];S.anggota=[];S.budget=[];S.budgetHistory={};S.tabungan=[];S.aset=[];S.aksiCepatAktif=[];
  LS.s('txs',[]);LS.s('hutang',[]);LS.s('belanja',[]);LS.s('tagihan',[]);LS.s('anggota',[]);LS.s('budget',[]);LS.s('budgetHistory',{});LS.s('tabungan',[]);LS.s('aset',[]);LS.s('aksiCepatAktif',[]);
  _fotoSync={};_fotoBusy={};_saveFotoSync();LS.clearFotos();
  closeSheet('ovGen');renderAll();toast('✓ Semua data berhasil dihapus');
}
function confirmReset(){
  if(S.config.pin){
    const v=document.getElementById('resetPin').value;
    (async()=>{const stored=S.config.pin||'';let match=false;if(stored.startsWith('pbkdf2:')){const[,salt,sh]=stored.split(':');match=(await pbkdf2Hash(v,salt))===sh;}else{match=(await sha256(v+'ukpv14salt'))===stored;}if(!match){document.getElementById('resetErr').textContent='PIN salah';return;}
      // FIX v49 Bug#2: Reset SEMUA koleksi data
      S.txs=[];S.hutang=[];S.belanja=[];S.tagihan=[];S.anggota=[];S.budget=[];S.budgetHistory={};S.tabungan=[];S.aset=[];S.aksiCepatAktif=[];
      LS.s('txs',[]);LS.s('hutang',[]);LS.s('belanja',[]);LS.s('tagihan',[]);LS.s('anggota',[]);LS.s('budget',[]);LS.s('budgetHistory',{});LS.s('tabungan',[]);LS.s('aset',[]);LS.s('aksiCepatAktif',[]);
      _fotoSync={};_fotoBusy={};_saveFotoSync();LS.clearFotos();
      closeSheet('ovGen');renderAll();toast('✓ Semua data berhasil dihapus');
    })(); // FIX Bug#confirmReset: IIFE harus dipanggil dengan ()
  }else{
    const v=document.getElementById('resetPw').value;
    (async()=>{const stored=S.config.password||'';let match=false;if(stored.startsWith('pbkdf2:')){const[,salt,sh]=stored.split(':');match=(await pbkdf2Hash(v,salt))===sh;}else{match=v===stored;}if(!match){document.getElementById('resetErr').textContent='Kata sandi salah';return;}
      // FIX v49 Bug#2: Reset SEMUA koleksi data
      S.txs=[];S.hutang=[];S.belanja=[];S.tagihan=[];S.anggota=[];S.budget=[];S.budgetHistory={};S.tabungan=[];S.aset=[];S.aksiCepatAktif=[];
      LS.s('txs',[]);LS.s('hutang',[]);LS.s('belanja',[]);LS.s('tagihan',[]);LS.s('anggota',[]);LS.s('budget',[]);LS.s('budgetHistory',{});LS.s('tabungan',[]);LS.s('aset',[]);LS.s('aksiCepatAktif',[]);
      _fotoSync={};_fotoBusy={};_saveFotoSync();LS.clearFotos();
      closeSheet('ovGen');renderAll();toast('✓ Semua data berhasil dihapus');
    })();
  }
}

// ── FOTO ──
function onFotoSel(event){
  const file=event.target.files[0];
  if(!file)return;
  if(file.size>10*1024*1024){toast('Ukuran foto maks 10MB');return;}
  toast('🗜️ Mengkompresi foto...');
  const img=new Image();
  const objUrl=URL.createObjectURL(file);
  img.onload=()=>{
    URL.revokeObjectURL(objUrl);
    event.target.value='';
    const canvas=document.createElement('canvas');
    // Kompresi bertahap: coba kualitas turun sampai <200KB
    const MAX=600;let w=img.width,h=img.height;
    if(w>MAX||h>MAX){if(w>h){h=Math.round(h*MAX/w);w=MAX;}else{w=Math.round(w*MAX/h);h=MAX;}}
    canvas.width=w;canvas.height=h;
    canvas.getContext('2d').drawImage(img,0,0,w,h);
    let quality=0.65;
    let compressed=canvas.toDataURL('image/jpeg',quality);
    // Kurangi kualitas lagi jika masih >200KB
    while(compressed.length>200*1024*1.37&&quality>0.3){
      quality-=0.1;
      compressed=canvas.toDataURL('image/jpeg',quality);
    }
    const sizeKB=Math.round(compressed.length*0.75/1024);
    curFotoB64=compressed;curFotoMime='image/jpeg';curFotoName=file.name;
    showFotoPreview(compressed,sizeKB);
    toast('✅ Foto '+ sizeKB +'KB (dari '+Math.round(file.size/1024)+'KB)');
    // Tampilkan tombol Scan AI
    const scanRow=document.getElementById('scanAiRow');
    if(scanRow){scanRow.style.display='block';const res=document.getElementById('scanAiResult');if(res)res.style.display='none';}
  };
  img.onerror=()=>{
    URL.revokeObjectURL(objUrl);
    event.target.value='';
    toast('❌ Gagal memuat file gambar. Coba pilih foto JPG/PNG.');
  };
  img.src=objUrl;
}
function _safeImgUrl(url){
  const u=String(url||'').trim();
  if(!u)return '';
  if(/^data:image\/(png|jpe?g|webp|gif);base64,[A-Za-z0-9+/=\s]+$/i.test(u))return u;
  if(/^https?:\/\//i.test(u)||/^blob:/i.test(u))return u;
  return '';
}
function showFotoPreview(url,sizeKB){
  const zone=document.getElementById('fotoZone');
  const safeUrl=_safeImgUrl(url);
  if(!safeUrl){resetFotoZone();return;}
  zone.style.padding='6px 10px';
  zone.style.display='flex';
  zone.style.alignItems='center';
  zone.style.gap='10px';
  const sizeLabel=sizeKB?`<span style="font-size:12px;color:var(--txt3);font-weight:600">${sizeKB}KB</span>`:'';
  zone.innerHTML=`<img src="${esc(safeUrl)}" alt="Foto" style="width:52px;height:52px;object-fit:cover;border-radius:12px;flex-shrink:0;border:1.5px solid var(--bdr)">
  <div style="flex:1;min-width:0">
    <div style="font-size:13px;font-weight:700;color:var(--txt)">Foto tersimpan ${sizeLabel}</div>
    <div style="font-size:12px;color:var(--txt3);margin-top:2px">Tap preview untuk lihat penuh</div>
  </div>
  <button onclick="clearFoto(event)" style="width:32px;height:32px;border-radius:10px;border:1.5px solid var(--bdr);background:var(--surf2);color:var(--txt3);font-size:16px;cursor:pointer;flex-shrink:0;display:flex;align-items:center;justify-content:center">✕</button>`;
  zone.querySelector('img').onclick=()=>openLb(safeUrl);
}
function resetFotoZone(){
  const zone=document.getElementById('fotoZone');
  zone.style.cssText='padding:10px 14px;display:flex;align-items:center;gap:12px;text-align:left';
  zone.innerHTML=`<input type="file" id="fotoInput" accept="image/*" capture="environment" onchange="onFotoSel(event)">
  <div id="fotoPlaceholder" style="display:flex;align-items:center;gap:12px;width:100%">
    <div style="width:40px;height:40px;border-radius:12px;background:var(--surf3);display:flex;align-items:center;justify-content:center;font-size:20px;flex-shrink:0">📷</div>
    <div>
      <div style="font-size:13px;font-weight:700;color:var(--txt2)">Tap untuk foto / galeri</div>
      <div style="font-size:12px;color:var(--txt3);margin-top:1px">JPG, PNG · Maks 5MB · Opsional</div>
    </div>
  </div>`;
  const scanRow=document.getElementById('scanAiRow');if(scanRow)scanRow.style.display='none';
}
function clearFoto(e){
  if(e)e.stopPropagation();
  curFotoB64='';curFotoMime='';curFotoName='';
  const fu=document.getElementById('fFotoUrl');if(fu)fu.value='';
  const fi=document.getElementById('fFotoId');if(fi)fi.value='';
  resetFotoZone();
  const scanRow=document.getElementById('scanAiRow');if(scanRow)scanRow.style.display='none';
}

// ── SCAN STRUK AI ─────────────────────────────────────────────
// Kirim foto struk ke Gemini Vision → parse → prefill form transaksi
async function scanStrukAI(){
  if(!curFotoB64){
    toast('❌ Pilih foto struk terlebih dahulu');
    return;
  }

  // UI: loading state
  const btn=document.getElementById('scanAiBtn');
  const btnTxt=document.getElementById('scanAiBtnTxt');
  const btnIco=document.getElementById('scanAiBtnIco');
  const resultEl=document.getElementById('scanAiResult');
  if(btn){btn.disabled=true;btn.style.opacity='0.75';}
  if(btnIco)btnIco.innerHTML='<div style="display:inline-flex;gap:3px"><div class="ai-dot"></div><div class="ai-dot"></div><div class="ai-dot"></div></div>';
  if(btnTxt)btnTxt.textContent='AI sedang membaca struk...';
  if(resultEl){resultEl.style.display='none';resultEl.innerHTML='';}

  try{
    const b64data=curFotoB64.split(',')[1]||curFotoB64;
    const res=await fetch('/api/gemini/scan-receipt',{
      method:'POST',
      headers:{'Content-Type':'application/json'},
      body:JSON.stringify({
        imageBase64:b64data,
        mimeType:curFotoMime||'image/jpeg',
        today:today()
      })
    });
    let payload={};
    try{payload=await res.json();}catch(e){}
    if(!res.ok||payload.ok===false){
      throw new Error(payload.error||('HTTP '+res.status));
    }
    const parsed=payload.data||payload;
    if(!parsed||parsed.error){
      throw new Error((parsed&&parsed.error)||'Gagal membaca struk');
    }

    // ── Prefill form ──
    const filled=[];

    // Tipe terlebih dahulu agar dropdown kategori terisi sesuai tipe
    const tipeRaw=String(parsed.tipe||'keluar').toLowerCase();
    const tipeForm=(tipeRaw==='pemasukan'||tipeRaw==='masuk')?'masuk':'keluar';
    setType(tipeForm);

    // Jumlah
    const amt=Number(parsed.total!==undefined?parsed.total:parsed.jumlah)||0;
    if(amt>0){
      const jEl=document.getElementById('fJml');
      if(jEl){jEl.value=formatMoneyVal(amt);filled.push('jumlah');}
    }

    // Deskripsi
    if(parsed.deskripsi){
      const dEl=document.getElementById('fDesk');
      if(dEl){dEl.value=parsed.deskripsi;filled.push('deskripsi');}
    }

    // Tanggal
    if(parsed.tanggal){
      const tEl=document.getElementById('fTgl');
      if(tEl){tEl.value=parsed.tanggal;filled.push('tanggal');}
    }

    // Catatan item
    if(parsed.catatan_item){
      const nEl=document.getElementById('fNote');
      if(nEl&&!nEl.value){nEl.value=parsed.catatan_item;}
    }

    // Kategori — cari match di S.kat
    const katHint=parsed.kategori_hint||parsed.kategori_saran||'';
    const targetKatTipe=tipeForm==='masuk'?'pemasukan':'pengeluaran';
    if(katHint&&S.kat){
      const saranLower=String(katHint).toLowerCase();
      const matchKat=S.kat.find(k=>
        k.tipe===targetKatTipe&&(
          k.nama.toLowerCase().includes(saranLower)||
          saranLower.includes(k.nama.toLowerCase().split(' ')[0].toLowerCase())
        )
      );
      if(matchKat){
        const kEl=document.getElementById('fKat');
        if(kEl){kEl.value=matchKat.id;showBudgetHint();filled.push('kategori');}
      }
    }

    // Tampilkan hasil ringkasan
    const confPct=parsed.confidence||0;
    const confColor=confPct>=80?'#059669':confPct>=60?'#D97706':'#E8445A';
    const itemSummary=Array.isArray(parsed.item_utama)&&parsed.item_utama.length
      ? parsed.item_utama.map(it=>esc(it)).join(' · ')
      : (parsed.catatan_item?esc(parsed.catatan_item):'');
    const itemList=itemSummary?`<div style="margin-top:6px;font-size:12px;color:var(--txt3)">📋 ${itemSummary}</div>`:'';
    if(resultEl){
      resultEl.style.display='block';
      resultEl.innerHTML=`
        <div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:6px">
          <span style="font-size:12px;font-weight:800;color:var(--txt)">✅ Form berhasil diisi AI</span>
          ${confPct?`<span style="font-size:12px;font-weight:700;color:${confColor};background:${confColor}18;padding:2px 8px;border-radius:20px">${confPct}% yakin</span>`:''}
        </div>
        <div style="font-size:12px;color:var(--txt2)">Diisi: <strong>${esc(filled.join(', ')||'—')}</strong>. Silakan periksa & koreksi sebelum simpan.</div>
        ${itemList}`;
    }

    toast('✅ Struk berhasil dibaca! Periksa form.');
    const jEl2=document.getElementById('fJml');
    if(jEl2){jEl2.style.borderColor='var(--p)';setTimeout(()=>{jEl2.style.borderColor='';},1500);}

  }catch(err){
    if(resultEl){
      resultEl.style.display='block';
      resultEl.innerHTML=`<div style="color:var(--exp);font-size:12px;font-weight:700">❌ ${esc(err.message)||'Gagal scan struk'}</div><div style="font-size:12px;color:var(--txt3);margin-top:4px">Pastikan foto jelas & terang, atau isi manual.</div>`;
    }
    toast('❌ '+(err.message||'Gagal scan struk'));
  }finally{
    if(btn){btn.disabled=false;btn.style.opacity='';}
    if(btnIco)btnIco.textContent='✨';
    if(btnTxt)btnTxt.textContent='Scan Ulang';
  }
}
// ── END SCAN STRUK AI ─────────────────────────────────────────

// ── QUICK SCAN (dari header sheet) ────────────────────────────
// Label #scanStrukQuickBtn membungkus input[type=file] secara langsung
// Tidak perlu .click() programatik — gesture user langsung ke file picker

function onFotoSelQuick(event){
  const file=event.target.files[0];
  if(!file)return;
  if(file.size>10*1024*1024){toast('Ukuran foto maks 10MB');return;}
  // Reset input agar bisa pilih file yang sama lagi
  event.target.value='';

  toast('🗜️ Memproses foto...');
  const img=new Image();
  const objUrl=URL.createObjectURL(file);
  img.onload=()=>{
    URL.revokeObjectURL(objUrl);
    const canvas=document.createElement('canvas');
    const MAX=600;let w=img.width,h=img.height;
    if(w>MAX||h>MAX){if(w>h){h=Math.round(h*MAX/w);w=MAX;}else{w=Math.round(w*MAX/h);h=MAX;}}
    canvas.width=w;canvas.height=h;
    canvas.getContext('2d').drawImage(img,0,0,w,h);
    let quality=0.65;
    let compressed=canvas.toDataURL('image/jpeg',quality);
    while(compressed.length>200*1024*1.37&&quality>0.3){quality-=0.1;compressed=canvas.toDataURL('image/jpeg',quality);}
    const sizeKB=Math.round(compressed.length*0.75/1024);
    curFotoB64=compressed;curFotoMime='image/jpeg';curFotoName=file.name;

    // Expand advanced fields agar foto & result terlihat
    _expandAdvFields();

    // Tampilkan preview di foto zone
    showFotoPreview(compressed,sizeKB);

    // Tampilkan scanAiRow
    const scanRow=document.getElementById('scanAiRow');
    if(scanRow){scanRow.style.display='block';const res=document.getElementById('scanAiResult');if(res)res.style.display='none';}

    // Update quick button state & lock input selama proses scan
    const btnQuick=document.getElementById('scanStrukQuickBtn');
    const inpQuick=document.getElementById('fotoInputQuick');
    const ico=document.getElementById('scanQuickIco');
    const txt=document.getElementById('scanQuickTxt');
    if(inpQuick)inpQuick.disabled=true;
    if(btnQuick){btnQuick.style.pointerEvents='none';btnQuick.style.opacity='0.82';}

    // Langsung jalankan scan AI
    scanStrukAI().finally(()=>{
      if(inpQuick)inpQuick.disabled=false;
      if(btnQuick){btnQuick.style.pointerEvents='';btnQuick.style.opacity='';}
      if(ico)ico.textContent='📷';
      if(txt)txt.textContent='Scan Ulang';
    });

    // Sementara jalankan: update button visual ke loading
    if(ico)ico.innerHTML='<div style="display:inline-flex;gap:2px;align-items:center"><div class="ai-dot" style="width:5px;height:5px"></div><div class="ai-dot" style="width:5px;height:5px;animation-delay:.2s"></div><div class="ai-dot" style="width:5px;height:5px;animation-delay:.4s"></div></div>';
    if(txt)txt.textContent='Scanning...';
  };
  img.onerror=()=>{
    URL.revokeObjectURL(objUrl);
    toast('❌ Gagal membaca file gambar. Coba pilih foto JPG/PNG.');
  };
  img.src=objUrl;
}
// ── END QUICK SCAN ─────────────────────────────────────────────

// ── ANDROID HARDWARE BACK BUTTON ──────────────────────────────
// Dipanggil dari NativeBridge.kt saat user tekan tombol back fisik
let _backPressTime=0;
// Urutan tumpukan UI (z-index): kalkulator 800 > lightbox 700 > splash/onboarding > sheet (ovGen di atas ovTx).
// Return 'exit' hanya bila di PWA/browser user menekan back dua kali di home (tanpa NativeBridge asli).
function onAndroidBack(){
  const isOpen=id=>{const el=document.getElementById(id);return !!(el&&el.classList.contains('open'));};
  if(isOpen('calcOverlay')){closeCalc();return;}
  if(isOpen('lightbox')){closeLb();return;}
  const sp=document.getElementById('splash'),ob=document.getElementById('onboard');
  const locked=!!((sp&&sp.style.display&&sp.style.display!=='none')||(ob&&ob.style.display&&ob.style.display!=='none'));
  if(!locked){
    // sheet paling atas dulu: ovGen (termasuk _confirm) berada di atas ovTx
    for(const id of ['ovGen','ovTx']){if(isOpen(id)){closeSheet(id);return;}}
    const innerPage=document.querySelector('.inner');
    if(innerPage&&(innerPage.closest('#moreBody')||innerPage.closest('#pageBody'))){renderMore();return;}
    if(curTab!=='home'){goTab('home');return;}
  }
  // Di home / layar kunci: tekan 2x dalam 2 detik untuk keluar
  const now=Date.now();
  if(now-_backPressTime<2000){
    const nb=window.NativeBridge;
    if(nb&&typeof nb.getVersion==='function'&&nb.getVersion()!=='0'&&typeof nb.exitApp==='function'){nb.exitApp();return;}
    return 'exit'; // PWA/browser: popstate handler melepas penjaga history
  }
  _backPressTime=now;
  toast('⬅️ Tekan sekali lagi untuk keluar');
}

// History state untuk back navigation WebView/PWA
(function(){
  if(window.history&&window.history.pushState){
    window.history.pushState({ukp:true},'','');
    window.addEventListener('popstate',function(e){
      if(e.state&&e.state.ukp!==undefined){
        const r=onAndroidBack();
        if(r==='exit'){
          // jangan push lagi: back berikutnya keluar dari PWA/tab
          try{window.history.back();}catch(_){}
          try{window.close();}catch(_){}
          return;
        }
        window.history.pushState({ukp:true},'','');
      }
    });
  }
})();
// ── END ANDROID BACK BUTTON ───────────────────────────────────
let calcExprStr='',calcLastResult=0,calcJustEvaled=false;

function openCalc(){
  calcExprStr='';calcLastResult=0;calcJustEvaled=false;
  document.getElementById('calcExpr').textContent='';
  document.getElementById('calcResult').textContent='0';
  const ov=document.getElementById('calcOverlay');
  ov.classList.add('open');
  window._onDialogOpened?.(ov);
}
function closeCalc(){const ov=document.getElementById('calcOverlay');ov.classList.remove('open');window._onDialogClosed?.(ov);}
function closeCalcOverlay(e){if(e.target===document.getElementById('calcOverlay'))closeCalc();}

function calcNum(n){
  if(calcJustEvaled){calcExprStr='';calcJustEvaled=false;}
  // Cek jika angka terakhir sudah ada dan panjang wajar
  calcExprStr+=n;
  calcUpdateDisplay();
}
function calcDot(){
  if(calcJustEvaled){calcExprStr='0';calcJustEvaled=false;}
  // Cek apakah segmen angka terakhir sudah ada koma
  const parts=calcExprStr.split(/[+\-×÷%]/);
  if(parts[parts.length-1].includes('.'))return;
  if(!calcExprStr||/[+\-×÷%]$/.test(calcExprStr))calcExprStr+='0';
  calcExprStr+='.';
  calcUpdateDisplay();
}
function calcOp(op){
  if(!calcExprStr&&op!=='-')return;
  if(/[+\-×÷%]$/.test(calcExprStr))calcExprStr=calcExprStr.slice(0,-1);
  if(calcJustEvaled){calcExprStr=String(calcLastResult);calcJustEvaled=false;}
  calcExprStr+=op;
  calcUpdateDisplay();
}
function calcDel(){
  if(calcJustEvaled){calcExprStr='';calcLastResult=0;calcJustEvaled=false;}
  calcExprStr=calcExprStr.slice(0,-1);
  calcUpdateDisplay();
}
function calcClear(){calcExprStr='';calcLastResult=0;calcJustEvaled=false;calcUpdateDisplay();}

function calcEval(expr){
  try{
    const s=String(expr||'').replace(/×/g,'*').replace(/÷/g,'/').replace(/−/g,'-').replace(/,/g,'.').replace(/\s+/g,'');
    if(!s||!/^[0-9.+\-*/%()]+$/.test(s))return null;
    let pos=0;
    function parseExpr(){
      let val=parseTerm();
      while(pos<s.length&&(s[pos]==='+'||s[pos]==='-')){
        const op=s[pos++];
        const rhs=parseTerm();
        val=op==='+'?(val+rhs):(val-rhs);
      }
      return val;
    }
    function parseTerm(){
      let val=parseFactor();
      while(pos<s.length&&(s[pos]==='*'||s[pos]==='/'||s[pos]==='%')){
        const op=s[pos++];
        const rhs=parseFactor();
        if((op==='/'||op==='%')&&rhs===0)throw new Error('div0');
        if(op==='*')val*=rhs;
        else if(op==='/')val/=rhs;
        else val%=rhs;
      }
      return val;
    }
    function parseFactor(){
      if(s[pos]==='+'){pos++;return parseFactor();}
      if(s[pos]==='-'){pos++;return -parseFactor();}
      if(s[pos]==='('){
        pos++;
        const v=parseExpr();
        if(s[pos]!==')')throw new Error('paren');
        pos++;
        return v;
      }
      const m=s.slice(pos).match(/^(?:\d+(?:\.\d*)?|\.\d+)/);
      if(!m)throw new Error('num');
      pos+=m[0].length;
      const num=parseFloat(m[0]);
      if(isNaN(num))throw new Error('nan');
      return num;
    }
    const r=parseExpr();
    if(pos!==s.length||!isFinite(r))return null;
    return Math.round(r*1e8)/1e8;
  }catch{return null;}
}

function calcUpdateDisplay(){
  const exprEl=document.getElementById('calcExpr');
  const resEl=document.getElementById('calcResult');
  exprEl.textContent=calcExprStr||'';
  if(!calcExprStr){resEl.textContent='0';return;}
  const expr=calcExprStr;
  // Preview hasil saat ekspresi valid
  if(!/[+\-×÷%]$/.test(expr)){
    const r=calcEval(expr);
    if(r!==null){
      const cc=getCurrencyCfg();
      resEl.textContent=r.toLocaleString(cc.locale,{maximumFractionDigits:4});
    }
  }
}

function calcEqual(){
  if(!calcExprStr)return;
  const r=calcEval(calcExprStr);
  if(r===null){toast('Ekspresi tidak valid');return;}
  calcLastResult=r;
  const cc=getCurrencyCfg();
  document.getElementById('calcExpr').textContent=calcExprStr+' =';
  document.getElementById('calcResult').textContent=r.toLocaleString(cc.locale,{maximumFractionDigits:4});
  calcExprStr=String(r);
  calcJustEvaled=true;
}

function calcPakai(){
  const r=calcJustEvaled?calcLastResult:calcEval(calcExprStr);
  if(r===null||r<0){toast('Nilai tidak valid');return;}
  const dec=getCurrencyCfg().dec;
  const val=dec>0?Math.round(r*100)/100:Math.round(r);
  const el=document.getElementById('fJml');
  if(el){el.value=formatMoneyVal(val);}
  closeCalc();
  toast('✅ Nilai '+rp(val)+' diterapkan');
}

// ── OVERLAY / SHEET ──
function openSheet(id){const ov=document.getElementById(id);if(!ov)return;ov.classList.add('open');window._onDialogOpened?.(ov);window._schedulePostRender?.();}
function closeSheet(id,e){
  const ov=document.getElementById(id);
  if(e&&e.target!==ov)return;
  if(ov){ov.classList.remove('open');window._onDialogClosed?.(ov);}
  // Reset input guard & state foto sementara saat form transaksi ditutup
  if(id==='ovTx'){
    curFotoB64='';curFotoMime='';curFotoName='';
    const fu=document.getElementById('fFotoUrl');if(fu)fu.value='';
    const fi=document.getElementById('fFotoId');if(fi)fi.value='';
    _inputGuardBusy=false;
    clearTimeout(_inputGuardTimer);
    _setSimapnBtnState(false);
    _hideGuardToast();
  }
}

// v44 FIX: Custom confirm — ganti native confirm() yang diblokir browser PWA
// Pakai bottom sheet agar tidak diblokir dan konsisten di semua platform
function _confirm(msg, onOk, onCancel, opts){
  opts = opts || {};
  const sh = document.getElementById('genSheet');
  const icon = opts.icon || '⚠️';
  const okLabel = opts.okLabel || 'Ya, Lanjutkan';
  const okColor = opts.danger ? 'var(--exp)' : 'var(--p)';
  sh.innerHTML = `<div class="sheet-handle"></div>
  <div style="text-align:center;padding:8px 0 4px">
    <div style="font-size:36px;margin-bottom:10px">${icon}</div>
    <div style="font-size:15px;font-weight:700;color:var(--txt);margin-bottom:8px;line-height:1.5">${String(msg).replace(/</g,'&lt;').replace(/>/g,'&gt;')}</div>
  </div>
  <div style="height:1px;background:var(--bdr);margin:12px 0"></div>
  <button id="_cfmOk" style="width:100%;padding:14px;background:${okColor};color:#fff;border:none;border-radius:14px;font-size:14px;font-weight:800;cursor:pointer;font-family:inherit;margin-bottom:10px">
    ${okLabel}
  </button>
  <button id="_cfmCancel" style="width:100%;padding:13px;background:var(--surf2);color:var(--txt2);border:1.5px solid var(--bdr);border-radius:14px;font-size:14px;font-weight:700;cursor:pointer;font-family:inherit">
    Batal
  </button>`;
  openSheet('ovGen');
  document.getElementById('_cfmOk').onclick = function(){
    closeSheet('ovGen');
    if(typeof onOk==='function') onOk();
  };
  document.getElementById('_cfmCancel').onclick = function(){
    closeSheet('ovGen');
    if(typeof onCancel==='function') onCancel();
  };
}

// ── INSIGHT ENGINE ──
function genInsights(ms,ps,mn,score){
  const ins=[];
  const total=ms.inc||1;
  // Pengeluaran naik drastis
  if(ps.exp>0&&ms.exp>ps.exp*1.3){
    ins.push({type:'d',ico:'📈',title:'Pengeluaran Naik '+Math.round((ms.exp/ps.exp-1)*100)+'%',body:'Pengeluaran bulan ini jauh lebih tinggi dari bulan lalu. Cek kategori mana yang melonjak di halaman Laporan.'});
  }
  // Tabungan bagus
  if(ms.tab/total>=0.2){
    ins.push({type:'g',ico:'🌟',title:'Nabung '+Math.round((ms.tab/total)*100)+'% dari Pemasukan!',body:'Luar biasa! Kamu berhasil menabung lebih dari 20% pendapatan. Teruskan kebiasaan ini.'});
  } else if(ms.inc>0&&ms.tab===0){
    ins.push({type:'w',ico:'💡',title:'Belum Ada Tabungan Bulan Ini',body:'Coba sisihkan minimal 10% dari pemasukan. Mulai dari nominal kecil, yang penting konsisten.'});
  }
  // Saldo mendekati 0
  const totalSaldo=totalSaldoEfektif();
  if(totalSaldo<ms.exp*0.5&&totalSaldo>=0){
    ins.push({type:'w',ico:'⚠️',title:'Saldo Menipis',body:'Total saldo di semua akun sudah kurang dari setengah pengeluaran rata-rata. Perlu tambahan pemasukan atau penghematan.'});
  }
  // Bulan baik
  if(ms.net>0&&ms.tab>0&&score>=70){
    ins.push({type:'i',ico:'🎉',title:'Bulan yang Baik!',body:'Pemasukan lebih besar dari pengeluaran dan kamu sudah menabung. Pertahankan pola ini!'});
  }
  // Hutang overdue
  const _nowMid2=new Date();_nowMid2.setHours(0,0,0,0);const ov=S.hutang.filter(h=>h.tipe==='hutang'&&h.jatuhTempo&&new Date(h.jatuhTempo+'T00:00:00')<_nowMid2&&h.sisa>0); // M2 FIX
  if(ov.length){
    ins.push({type:'d',ico:'💸',title:`${ov.length} Hutang Sudah Jatuh Tempo`,body:'Segera selesaikan hutang yang melewati tanggal jatuh tempo untuk menjaga kepercayaan dan kesehatan keuangan keluarga.'});
  }
  return ins;
}

// ── FILTER BY ANGGOTA ──
let famFilter=null;
function filterByAnggota(id){
  famFilter=famFilter===id?null:id;
  if(famFilter){
    goTab('tx');
    setTimeout(()=>{
      document.getElementById('txSrch').value='';
      renderTxList();
    },100);
  } else {
    renderHome();
  }
}

// ── ANGGOTA KELUARGA ──
function showAnggota(){
  const sh=document.getElementById('genSheet');
  const {m:cm,y:cy}=getCurrentCycleMY();
  const mn=txMonth(cm,cy);
  const totalExp=mn.filter(t=>isRealExpense(t)).reduce((s,t)=>s+(+t.jumlah),0);

  let h=`<div class="sheet-handle"></div>
  <div style="display:flex;align-items:center;gap:10px;margin-bottom:14px">
    <button type="button" class="sheet-back-btn" aria-label="Tutup" onclick="closeSheet('ovGen')">‹</button>
    <div class="sheet-title" style="margin-bottom:0;display:flex;align-items:center;gap:8px"><svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="var(--p)" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round"><use href="#ico-family"/></svg>Pelacak Pengeluaran Keluarga</div>
  </div>
  <div style="background:var(--surf3);border-radius:13px;padding:12px 14px;margin-bottom:14px;border:1px solid var(--bdr)">
    <div style="font-size:12px;font-weight:700;color:var(--txt3);margin-bottom:4px">💡 Cara Pakai</div>
    <div style="font-size:12px;color:var(--txt2);line-height:1.6">Saat catat pengeluaran, pilih <b>siapa yang menggunakan uang</b> tersebut. Berguna untuk memantau pola belanja tiap anggota keluarga.</div>
  </div>`;

  if(S.anggota.length){
    h+=`<div style="font-size:12px;font-weight:700;color:var(--txt3);text-transform:uppercase;letter-spacing:.5px;margin-bottom:10px">Pengeluaran ${getStartDay()>1?'Siklus Ini':'Bulan Ini'}</div>`;
    S.anggota.forEach(a=>{
      const txA=mn.filter(t=>_sameId(t.anggotaId,a.id)&&isRealExpense(t));
      const tot=txA.reduce((s,t)=>s+(+t.jumlah),0);
      const pct=totalExp>0?Math.round((tot/totalExp)*100):0;
      const topKat=Object.entries(txA.reduce((m,t)=>{m[t.kat]=(m[t.kat]||0)+(+t.jumlah);return m;},{})).sort((a,b)=>b[1]-a[1]).slice(0,2);
      h+=`<div style="background:var(--surf);border:1px solid var(--bdr);border-radius:13px;padding:13px;margin-bottom:9px">
        <div style="display:flex;align-items:center;gap:11px;margin-bottom:9px">
          <div style="width:44px;height:44px;border-radius:50%;background:${a.warna}22;display:flex;align-items:center;justify-content:center;font-size:24px;flex-shrink:0;border:2px solid ${a.warna}44">${a.emoji}</div>
          <div style="flex:1">
            <div style="font-size:14px;font-weight:700;color:var(--txt)">${esc(a.nama)}</div>
            <div style="font-size:12px;color:var(--txt3)">${txA.length} pengeluaran · ${pct}% dari total</div>
          </div>
          <div style="text-align:right">
            <div style="font-size:15px;font-weight:800;color:var(--exp)">${rps(tot)}</div>
            ${topKat.length?`<div style="font-size:12px;color:var(--txt3);margin-top:2px">${ki(topKat[0][0])} ${esc(kn(topKat[0][0]))}</div>`:''}
          </div>
        </div>
        <div style="height:5px;background:var(--bdr);border-radius:5px;overflow:hidden">
          <div style="height:100%;width:${pct}%;background:${a.warna};border-radius:5px;transition:width .6s"></div>
        </div>
        <div style="display:flex;justify-content:flex-end;gap:14px;margin-top:8px">
          <button onclick="editAnggota(${_jsArg(a.id)})" style="background:none;border:none;color:var(--p);cursor:pointer;font-size:12px;font-weight:600;padding:2px 0">✏️ Edit</button>
          <button onclick="delAnggota(${_jsArg(a.id)})" style="background:none;border:none;color:var(--txt3);cursor:pointer;font-size:12px;padding:2px 0">🗑️ Hapus</button>
        </div>
      </div>`;
    });
    // Pengeluaran tidak dikategorikan ke anggota
    const uncategorized=mn.filter(t=>isRealExpense(t)&&(!t.anggotaId||!S.anggota.find(a=>_sameId(a.id,t.anggotaId))));
    if(uncategorized.length){
      const uncatTotal=uncategorized.reduce((s,t)=>s+(+t.jumlah),0);
      const pctUncat=totalExp>0?Math.round((uncatTotal/totalExp)*100):0;
      h+=`<div style="background:var(--surf2);border:1px dashed var(--bdr2);border-radius:13px;padding:13px;margin-bottom:9px;display:flex;align-items:center;gap:11px">
        <div style="width:44px;height:44px;border-radius:50%;background:var(--surf3);display:flex;align-items:center;justify-content:center;font-size:22px;flex-shrink:0">👤</div>
        <div style="flex:1"><div style="font-size:13px;font-weight:600;color:var(--txt2)">Belum dikaitkan</div><div style="font-size:12px;color:var(--txt3)">${uncategorized.length} transaksi · ${pctUncat}%</div></div>
        <div style="font-size:14px;font-weight:700;color:var(--txt2)">${rps(uncatTotal)}</div>
      </div>`;
    }
  }

  h+=`<div style="margin-top:4px">
    <div style="font-size:12px;font-weight:700;color:var(--txt2);margin-bottom:10px">+ Tambah Anggota</div>
    <div style="display:flex;gap:8px;margin-bottom:10px;flex-wrap:wrap" id="emojiPicker">
      ${['👨','👩','🧒','👦','👧','👴','👵','👶','🧑','🧔','👱','🧕','👲','🎅','🤶','🧑‍💼','👨‍💼','👩‍💼','👨‍💻','👩‍💻','👨‍🍳','👩‍🍳','👨‍🔧','👩‍🔧','👨‍🎓','👩‍🎓','👨‍⚕️','👩‍⚕️','👮','💂','🧑‍🌾','👨‍🎨','🧑‍🚀','🦸','🦹'].map(e=>`<div onclick="pickEmoji('${e}',this)" style="width:40px;height:40px;border-radius:10px;background:var(--surf2);display:flex;align-items:center;justify-content:center;font-size:22px;cursor:pointer;border:2px solid var(--bdr)">${e}</div>`).join('')}
    </div>
    <input id="newAnggNama" placeholder="Nama anggota (cth: Ayah, Ibu, Anak)..." style="width:100%;padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit;margin-bottom:10px">
    <div style="display:flex;gap:6px;margin-bottom:12px;flex-wrap:wrap">
      ${['#5B4FE8','#E91E8C','#00B87A','#F5A623','#F0455A','#3498DB','#9B59B6','#1ABC9C'].map(c=>`<div onclick="pickWarna('${c}',this)" style="width:32px;height:32px;border-radius:50%;background:${c};cursor:pointer;border:3px solid transparent;flex-shrink:0;transition:transform .15s" onmouseover="this.style.transform='scale(1.15)'" onmouseout="this.style.transform='scale(1)'"></div>`).join('')}
    </div>
    <input type="hidden" id="newAnggEmoji" value="👤">
    <input type="hidden" id="newAnggWarna" value="#5B4FE8">
    <button onclick="saveAnggota()" style="width:100%;padding:12px;background:linear-gradient(135deg,var(--p),var(--p2));color:#fff;border:none;border-radius:12px;font-size:14px;font-weight:700;cursor:pointer;font-family:inherit">+ Tambah Anggota</button>
  </div>`;
  sh.innerHTML=h;
  openSheet('ovGen');
}
let _selEmoji='👤',_selWarna='#5B4FE8';
function pickEmoji(e,el){
  _selEmoji=e;
  document.getElementById('newAnggEmoji').value=e;
  document.querySelectorAll('#emojiPicker>div').forEach(d=>d.style.borderColor='var(--bdr)');
  el.style.borderColor='var(--p)';
}
function pickWarna(c,el){
  _selWarna=c;
  document.getElementById('newAnggWarna').value=c;
  el.closest('div').querySelectorAll('div').forEach(d=>d.style.borderColor='transparent');
  el.style.borderColor='#fff';
}
function saveAnggota(){
  const nama=document.getElementById('newAnggNama').value.trim();
  if(!nama){toast('Masukkan nama anggota');return;}
  S.anggota.push({id:luid(),nama,emoji:document.getElementById('newAnggEmoji').value||'👤',warna:document.getElementById('newAnggWarna').value||'#5B4FE8'});
  LS.s('anggota',S.anggota);
  closeSheet('ovGen');renderHome();toast('Anggota ditambahkan ✓');
}
function editAnggota(id){
  const a=S.anggota.find(x=>_sameId(x.id,id));
  if(!a)return;
  const sh=document.getElementById('genSheet');
  sh.innerHTML=`<div class="sheet-handle"></div>
  <div style="display:flex;align-items:center;gap:10px;margin-bottom:16px">
    <button onclick="showAnggota()" style="background:var(--surf2);border:1px solid var(--bdr);border-radius:11px;width:36px;height:36px;font-size:18px;cursor:pointer;color:var(--txt2);display:flex;align-items:center;justify-content:center;flex-shrink:0">‹</button>
    <div class="sheet-title" style="margin-bottom:0">✏️ Edit Anggota</div>
  </div>
  <div style="display:flex;gap:8px;margin-bottom:10px;flex-wrap:wrap" id="editEmojiPicker">
    ${['👨','👩','🧒','👦','👧','👴','👵','👶','🧑','🧔','👱','🧕','👲','🎅','🤶','🧑‍💼','👨‍💼','👩‍💼','👨‍💻','👩‍💻','👨‍🍳','👩‍🍳','👨‍🔧','👩‍🔧','👨‍🎓','👩‍🎓','👨‍⚕️','👩‍⚕️','👮','💂','🧑‍🌾','👨‍🎨','🧑‍🚀','🦸','🦹'].map(e=>`<div onclick="pickEditEmoji('${e}',this)" style="width:40px;height:40px;border-radius:10px;background:var(--surf2);display:flex;align-items:center;justify-content:center;font-size:22px;cursor:pointer;border:2px solid ${e===a.emoji?'var(--p)':'var(--bdr)'}">${e}</div>`).join('')}
  </div>
  <input id="editAnggNama" value="${esc(a.nama)}" placeholder="Nama anggota..." style="width:100%;padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit;margin-bottom:10px">
  <div style="display:flex;gap:6px;margin-bottom:14px;flex-wrap:wrap">
    ${['#5B4FE8','#E91E8C','#00B87A','#F5A623','#F0455A','#3498DB','#9B59B6','#1ABC9C'].map(c=>`<div onclick="pickEditWarna('${c}',this)" style="width:32px;height:32px;border-radius:50%;background:${c};cursor:pointer;border:3px solid ${c===a.warna?'#fff':'transparent'};flex-shrink:0;transition:transform .15s"></div>`).join('')}
  </div>
  <input type="hidden" id="editAnggEmoji" value="${esc(a.emoji)}">
  <input type="hidden" id="editAnggWarna" value="${esc(a.warna)}">
  <button onclick="saveEditAnggota(${_jsArg(a.id)})" style="width:100%;padding:12px;background:linear-gradient(135deg,var(--p),var(--p2));color:#fff;border:none;border-radius:12px;font-size:14px;font-weight:700;cursor:pointer;font-family:inherit">✓ Simpan Perubahan</button>`;
  openSheet('ovGen');
}
function pickEditEmoji(e,el){
  document.getElementById('editAnggEmoji').value=e;
  document.querySelectorAll('#editEmojiPicker>div').forEach(d=>d.style.borderColor='var(--bdr)');
  el.style.borderColor='var(--p)';
}
function pickEditWarna(c,el){
  document.getElementById('editAnggWarna').value=c;
  el.closest('div').querySelectorAll('div').forEach(d=>d.style.borderColor='transparent');
  el.style.borderColor='#fff';
}
function saveEditAnggota(id){
  const a=S.anggota.find(x=>_sameId(x.id,id));
  if(!a)return;
  const nama=document.getElementById('editAnggNama').value.trim();
  if(!nama){toast('Masukkan nama anggota');return;}
  a.nama=nama;
  a.emoji=document.getElementById('editAnggEmoji').value||a.emoji;
  a.warna=document.getElementById('editAnggWarna').value||a.warna;
  LS.s('anggota',S.anggota);
  toast('✓ Anggota "'+esc(nama)+'" diperbarui');
  showAnggota();renderHome();
}
function delAnggota(id){
  const a=S.anggota.find(x=>_sameId(x.id,id));
  if(!a)return;
  _confirm(`Hapus anggota "${esc(a.nama)}"?\nTransaksi terkait tidak akan ikut dihapus.`, ()=>{
  S.anggota=S.anggota.filter(x=>!_sameId(x.id,id));
  LS.s('anggota',S.anggota);
  toast('✓ Anggota "'+esc(a.nama)+'" dihapus');
  showAnggota();
  renderHome();
  },{},{ icon:'👤', okLabel:'Hapus Anggota', danger:true });
}

// ── HUTANG PIUTANG ──
function showHutang(){
  const sh=document.getElementById('genSheet');
  const hutangList=S.hutang.filter(h=>h.tipeDetail!=='cicilan');
  const totalHutang=hutangList.filter(h=>h.tipe==='hutang'&&h.sisa>0).reduce((s,h)=>s+h.sisa,0);
  const totalPiutang=hutangList.filter(h=>h.tipe==='piutang'&&h.sisa>0).reduce((s,h)=>s+h.sisa,0);
  let h=`<div class="sheet-handle"></div>
  <div style="display:flex;align-items:center;gap:10px;margin-bottom:14px">
    <button type="button" class="sheet-back-btn" aria-label="Tutup" onclick="closeSheet('ovGen')">‹</button>
    <div class="sheet-title" style="margin-bottom:0;display:flex;align-items:center;gap:8px"><svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="var(--p)" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round"><use href="#ico-hutang"/></svg>Hutang &amp; Piutang</div>
  </div>
  <div style="display:grid;grid-template-columns:1fr 1fr;gap:9px;margin-bottom:16px">
    <div class="hut-sum-exp" style="border-radius:13px;padding:12px">
      <div class="hut-lbl" style="font-size:12px;font-weight:700">Hutang Saya</div>
      <div style="font-size:18px;font-weight:800;color:var(--exp);margin-top:3px">${rps(totalHutang)}</div>
    </div>
    <div class="hut-sum-inc" style="border-radius:13px;padding:12px">
      <div class="hut-lbl" style="font-size:12px;font-weight:700">Piutang Saya</div>
      <div style="font-size:18px;font-weight:800;color:var(--inc);margin-top:3px">${rps(totalPiutang)}</div>
    </div>
  </div>`;

  if(hutangList.length){
    hutangList.filter(h=>h.sisa>0).forEach(hut=>{
      const pct=hut.jumlah>0?Math.min(100,Math.round(((hut.jumlah-hut.sisa)/hut.jumlah)*100)):0;
      const isHutang=hut.tipe==='hutang';
      const clr=isHutang?'var(--exp)':'var(--inc)';
      const bgCls=isHutang?'ukp-chip-exp':'ukp-chip-inc';
      const jt=hut.jatuhTempo?_parseLocalDate(hut.jatuhTempo):null;
      const _nowMid=new Date();_nowMid.setHours(0,0,0,0);
      const over=jt&&!isNaN(jt)&&jt<_nowMid&&hut.sisa>0;
      h+=`<div style="background:var(--surf);border:1px solid ${over?'var(--exp)':'var(--bdr)'};border-radius:14px;padding:13px;margin-bottom:9px">
        <div style="display:flex;align-items:center;gap:10px;margin-bottom:10px">
          <div class="${bgCls}" style="width:38px;height:38px;border-radius:11px;display:flex;align-items:center;justify-content:center;font-size:18px">${isHutang?'💸':'🤝'}</div>
          <div style="flex:1">
            <div style="font-size:13px;font-weight:700;color:var(--txt)">${esc(hut.nama)}</div>
            <div style="font-size:12px;color:var(--txt3)">${isHutang?'Hutang ke':'Piutang dari'} ${esc(hut.pihak)}${jt?' · JT: '+jt.toLocaleDateString('id-ID',{day:'numeric',month:'short'}):''}${over?' 🚨':''}</div>
          </div>
          <div style="text-align:right">
            <div style="font-size:14px;font-weight:800;color:${clr}">${rps(hut.sisa)}</div>
            <div style="font-size:12px;color:var(--txt3)">sisa</div>
          </div>
        </div>
        <div style="height:5px;background:var(--bdr);border-radius:5px;overflow:hidden;margin-bottom:9px">
          <div style="height:100%;width:${pct}%;background:${clr};border-radius:5px;transition:width .6s"></div>
        </div>
        <div style="display:flex;justify-content:space-between;align-items:center;gap:8px">
          <span style="font-size:12px;color:var(--txt3)">${pct}% lunas dari ${rps(hut.jumlah)}</span>
          <div style="display:flex;gap:6px">
            <button type="button" class="tgt-act" onclick="bayarHutang(${_jsArg(hut.id)})" style="background:var(--inc);color:#fff;border:none;font-size:12px;font-weight:700">Bayar</button>
            <button type="button" class="tgt-act" onclick="delHutang(${_jsArg(hut.id)})" style="background:var(--surf2);color:var(--txt2);border:1px solid var(--bdr);font-size:12px" aria-label="Hapus ${esc(hut.nama)}">Hapus</button>
          </div>
        </div>
      </div>`;
    });
    // Lunas
    const lunas=hutangList.filter(h=>h.sisa<=0);
    if(lunas.length){
      h+=`<div style="font-size:12px;font-weight:700;color:var(--txt3);margin:8px 0 6px">Lunas (${lunas.length})</div>`;
      lunas.forEach(hut=>{
        h+=`<div style="display:flex;align-items:center;gap:10px;padding:9px 0;border-bottom:1px solid var(--bdr);opacity:.65">
          <span style="font-size:16px">${hut.tipe==='hutang'?'💸':'🤝'}</span>
          <div style="flex:1;font-size:13px;font-weight:600;color:var(--txt);text-decoration:line-through">${esc(hut.nama)}</div>
          <span style="font-size:12px;font-weight:700;color:var(--inc)">✓ ${rps(hut.jumlah)}</span>
        </div>`;
      });
    }
  } else {
    h+=`<div style="text-align:center;padding:24px;color:var(--txt3)"><div style="font-size:36px;margin-bottom:8px">🤝</div><div style="font-size:14px;font-weight:600">Belum ada hutang/piutang</div><div style="font-size:12px;margin-top:4px">Untuk angsuran rutin/KPR, gunakan menu Cicilan &amp; KPR</div></div>`;
  }
  h+=`<button type="button" onclick="openAddHutang()" style="width:100%;min-height:46px;padding:13px;background:linear-gradient(135deg,var(--p),var(--p2));color:#fff;border:none;border-radius:13px;font-size:14px;font-weight:700;cursor:pointer;font-family:inherit;margin-top:12px">+ Catat Hutang / Piutang</button>`;
  sh.innerHTML=h;
  openSheet('ovGen');
}
function openAddHutang(){
  const sh=document.getElementById('genSheet');
  sh.innerHTML=`<div class="sheet-handle"></div>
  <div class="sheet-title">+ Catat Hutang / Piutang</div>
  <div class="fld"><label>Jenis</label>
    <div style="display:grid;grid-template-columns:1fr 1fr;gap:8px;margin-bottom:4px">
      <button id="btnHutangH" onclick="selHutangTipe('hutang')" style="padding:10px;border-radius:11px;border:2px solid var(--exp);background:rgba(214,69,87,.14);color:var(--exp);font-weight:700;cursor:pointer;font-family:inherit">💸 Hutang Saya</button>
      <button id="btnHutangP" onclick="selHutangTipe('piutang')" style="padding:10px;border-radius:11px;border:2px solid var(--bdr);background:var(--surf2);color:var(--txt2);font-weight:700;cursor:pointer;font-family:inherit">🤝 Piutang</button>
    </div>
  </div>
  <input type="hidden" id="htTipe" value="hutang">
  <div class="fld"><label>Nama / Keterangan</label><input id="htNama" placeholder="cth: Beli HP bareng, Bayar arisan..." style="width:100%;padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div>
  <div class="fld"><label>Pihak (kepada siapa / dari siapa)</label><input id="htPihak" placeholder="Nama orang / teman / saudara..." style="width:100%;padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div>
  <div class="r2">
    <div class="fld"><label>Jumlah (${getCurrencyCfg().sym})</label><input id="htJml" type="text" placeholder="0" inputmode="decimal" oninput="formatRupiahInput(this)" style="width:100%;padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div>
    <div class="fld"><label>Jatuh Tempo</label><input id="htJT" type="date" style="width:100%;padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div>
  </div>
  <div style="display:grid;grid-template-columns:1fr 2fr;gap:9px;margin-top:6px">
    <button class="btn btn-g" onclick="closeSheet('ovGen')">Batal</button>
    <button class="btn btn-p" onclick="saveHutang()">✓ Simpan</button>
  </div>`;
  openSheet('ovGen');
}
function selHutangTipe(t){
  document.getElementById('htTipe').value=t;
  const bH=document.getElementById('btnHutangH'),bP=document.getElementById('btnHutangP');
  if(t==='hutang'){bH.style.cssText='padding:10px;border-radius:11px;border:2px solid var(--exp);background:rgba(214,69,87,.14);color:var(--exp);font-weight:700;cursor:pointer;font-family:inherit';bP.style.cssText='padding:10px;border-radius:11px;border:2px solid var(--bdr);background:var(--surf2);color:var(--txt2);font-weight:700;cursor:pointer;font-family:inherit';}
  else{bP.style.cssText='padding:10px;border-radius:11px;border:2px solid var(--inc);background:rgba(11,138,98,.14);color:var(--inc);font-weight:700;cursor:pointer;font-family:inherit';bH.style.cssText='padding:10px;border-radius:11px;border:2px solid var(--bdr);background:var(--surf2);color:var(--txt2);font-weight:700;cursor:pointer;font-family:inherit';}
}
function saveHutang(){
  const tipe=document.getElementById('htTipe').value;
  const nama=document.getElementById('htNama').value.trim();
  const pihak=document.getElementById('htPihak').value.trim();
  const jumlah=parseRupiahInput(document.getElementById('htJml'));
  const jatuhTempo=document.getElementById('htJT').value||'';
  if(!nama||!jumlah){toast('Lengkapi nama dan jumlah');return;}
  S.hutang.push({id:luid(),tipe,nama,pihak,jumlah,sisa:jumlah,jatuhTempo,tgl:today(),bayar:[],updatedAt:Date.now()});
  LS.s('hutang',S.hutang);
  closeSheet('ovGen');renderAll();showHutang();toast('✓ Hutang/piutang dicatat');
}
function bayarHutang(id){
  const hut=S.hutang.find(h=>_sameId(h.id,id));if(!hut)return;
  const sh=document.getElementById('genSheet');
  const cc=getCurrencyCfg();
  const halfAmt=cc.dec>0?Math.round((hut.sisa/2)*100)/100:Math.round(hut.sisa/2);
  const akunOpts=S.akun.map(a=>`<option value="${esc(a.id)}">${esc(a.nama)} (${rps(hitungSaldoEfektif(a.id))})</option>`).join('');
  sh.innerHTML=`<div class="sheet-handle"></div>
  <div class="sheet-title">💰 ${hut.tipe==='piutang'?'Catat Penerimaan Piutang':'Catat Pembayaran Hutang'}</div>
  <div style="background:var(--surf2);border-radius:12px;padding:12px 14px;margin-bottom:14px;border:1px solid var(--bdr)">
    <div style="font-size:13px;font-weight:700;color:var(--txt)">${esc(hut.nama)}</div>
    <div style="font-size:12px;color:var(--txt3);margin-top:3px">Sisa ${hut.tipe==='piutang'?'piutang':'hutang'}: <strong style="color:var(--exp)">${rps(hut.sisa)}</strong></div>
  </div>
  <div class="fld"><label>${hut.tipe==='piutang'?'Jumlah Diterima ('+cc.sym+')':'Jumlah Bayar ('+cc.sym+')'}</label>
    <input id="bayarAmt" type="text" placeholder="0" inputmode="decimal" oninput="formatRupiahInput(this)" style="width:100%;padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit">
    <div style="display:flex;gap:7px;margin-top:8px">
      <button onclick="document.getElementById('bayarAmt').value=${_jsArg(formatMoneyVal(halfAmt))}" style="flex:1;padding:7px;border:1.5px solid var(--bdr);border-radius:8px;font-size:12px;font-weight:700;background:var(--surf2);color:var(--txt2);cursor:pointer">½ Sisa</button>
      <button onclick="document.getElementById('bayarAmt').value=${_jsArg(formatMoneyVal(hut.sisa))}" class="ukp-box-inc" style="flex:1;padding:7px;border-radius:8px;font-size:12px;font-weight:700;cursor:pointer">Lunas Semua</button>
    </div>
  </div>
  <div class="fld"><label>${hut.tipe==='piutang'?'Terima ke Akun':'Bayar dari Akun'}</label>
    <select id="bayarAkun" style="width:100%;padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit;-webkit-appearance:none">
      <option value="">-- ${hut.tipe==='piutang'?'Tidak ubah saldo akun':'Tidak kurangi saldo akun'} --</option>
      ${akunOpts}
    </select>
    <div style="font-size:12px;color:var(--txt3);margin-top:5px">💡 Pilih akun agar saldo ${hut.tipe==='piutang'?'bertambah':'berkurang'} otomatis</div>
  </div>
  <div style="display:grid;grid-template-columns:1fr 2fr;gap:9px;margin-top:6px">
    <button class="btn btn-g" onclick="closeSheet('ovGen')">Batal</button>
    <button class="btn btn-p" onclick="doBayarHutang(${_jsArg(hut.id)})">${hut.tipe==='piutang'?'✓ Catat Terima':'✓ Catat Bayar'}</button>
  </div>`;
  openSheet('ovGen');
}
function doBayarHutang(id){
  const amt=parseRupiahInput(document.getElementById('bayarAmt'));
  if(!amt){toast('Masukkan jumlah');return;}
  const akunRaw=document.getElementById('bayarAkun').value;
  const akunId=akunRaw?_idVal(akunRaw):null;
  const hut=S.hutang.find(h=>_sameId(h.id,id));if(!hut)return;
  const isPiutang=hut.tipe==='piutang';   // A-03: piutang = uang MASUK
  if(amt>hut.sisa){toast('Jumlah melebihi sisa '+(isPiutang?'piutang':'hutang')+' ('+rps(hut.sisa)+')');return;}
  if(akunId){
    if(!isPiutang){
      const saldoAkun=hitungSaldoEfektif(akunId);
      if(amt>saldoAkun){toast('Saldo '+esc(an(akunId))+' tidak cukup ('+rps(saldoAkun)+')');return;}
    }
    const katCicilan=S.kat.find(k=>k.tipe==='pengeluaran'&&(k.nama.toLowerCase().includes('cicilan')||k.nama.toLowerCase().includes('hutang')));
    const katMasuk=S.kat.find(k=>k.tipe==='pemasukan'&&k.nama==='Lainnya')||S.kat.find(k=>k.tipe==='pemasukan');
    S.txs.push({
      id:luid(),tgl:today(),jumlah:amt,
      desk:(isPiutang?'Terima piutang: ':'Bayar hutang: ')+hut.nama+(hut.pihak?(isPiutang?' dari ':' ke ')+hut.pihak:''),
      kat:isPiutang?(katMasuk?katMasuk.id:0):(katCicilan?katCicilan.id:(S.kat.find(k=>k.tipe==='pengeluaran')?.id||0)),
      akun:akunId,note:'Sisa: '+rps(Math.max(0,hut.sisa-amt)),
      tipe:isPiutang?'pemasukan':'pengeluaran',subTipe:isPiutang?'piutang':'hutang',fotoUrl:'',fotoId:'',
      updatedAt:new Date().toISOString(),createdAt:Date.now()
    });
    LS.s('txs',S.txs);
  }
  hut.sisa=Math.max(0,hut.sisa-amt);
  hut.bayar=hut.bayar||[];
  hut.bayar.push({tgl:today(),amt,akunId});hut.updatedAt=Date.now();
  LS.s('hutang',S.hutang);
  closeSheet('ovGen');renderAll();
  if(hut.sisa===0)toast(isPiutang?'🎉 Lunas! Saldo akun sudah bertambah':'🎉 Lunas! Saldo akun sudah dikurangi');
  else toast('✓ '+(isPiutang?'Terima ':'Bayar ')+rps(amt)+' dicatat'+(akunId?(isPiutang?' & saldo bertambah':' & saldo berkurang'):''));
}
function delHutang(id){
  _confirm('Hapus catatan hutang/piutang ini?', ()=>{
  const target=S.hutang.find(h=>_sameId(h.id,id));
  S.hutang=S.hutang.filter(h=>!_sameId(h.id,id));
  LS.s('hutang',S.hutang);
  const beforeTg=S.tagihan.length;
  S.tagihan=S.tagihan.filter(t=>!_sameId(t._cicilanId,id));
  if(S.tagihan.length!==beforeTg)LS.s('tagihan',S.tagihan);
  renderHome();
  if(target&&target.tipeDetail==='cicilan')showCicilan();else showHutang();
  toast('Dihapus');
  },{},{ icon:'💸', okLabel:'Hapus', danger:true });
}

// ── DAFTAR BELANJA BERSAMA ──
function showBelanja(){
  const sh=document.getElementById('genSheet');
  let h=`<div class="sheet-handle"></div>
  <div style="display:flex;align-items:center;gap:10px;margin-bottom:14px">
    <button type="button" class="sheet-back-btn" aria-label="Tutup" onclick="closeSheet('ovGen')">‹</button>
    <div class="sheet-title" style="margin-bottom:0;display:flex;align-items:center;gap:8px"><svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="var(--p)" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round"><use href="#ico-cart"/></svg>Daftar Belanja</div>
  </div>`;
  if(!S.belanja.length){
    h+=`<div style="text-align:center;padding:32px 20px;color:var(--txt3)">
      <div style="font-size:44px;margin-bottom:10px">🛒</div>
      <div style="font-size:14px;font-weight:600;color:var(--txt2);margin-bottom:4px">Belum ada daftar belanja</div>
      <div style="font-size:12px">Buat daftar belanja keluarga agar tidak ada yang terlewat</div>
    </div>`;
  }
  S.belanja.forEach(b=>{
    const done=b.items.filter(i=>i.done).length;
    const total=b.items.length;
    const pct=total>0?Math.round((done/total)*100):0;
    const totalHarga=b.items.reduce((s,i)=>s+((i.harga||0)*(i.qty||1)),0);
    const doneHarga=b.items.filter(i=>i.done).reduce((s,i)=>s+((i.harga||0)*(i.qty||1)),0);
    const selesai=done===total&&total>0;
    h+=`<div style="background:var(--surf);border:1.5px solid ${selesai?'var(--inc)':'var(--bdr)'};border-radius:14px;margin-bottom:12px;overflow:hidden;box-shadow:var(--sh)">
      <div style="padding:13px 13px 10px">
        <div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:8px">
          <div>
            <div style="font-size:14px;font-weight:700;color:var(--txt);display:flex;align-items:center;gap:6px">
              ${selesai?'<span style="color:var(--inc)">✅</span>':'🛒'} ${esc(b.nama)}
            </div>
            <div style="font-size:12px;color:var(--txt3);margin-top:2px">${b.tgl?_parseLocalDate(b.tgl).toLocaleDateString('id-ID',{day:'numeric',month:'short',year:'numeric'}):''} · ${done}/${total} item sudah dibeli</div>
          </div>
          <div style="display:flex;gap:6px;align-items:center">
            <button onclick="addItemBelanja(${_jsArg(b.id)})" style="background:var(--p);color:#fff;border:none;padding:5px 10px;border-radius:8px;font-size:12px;font-weight:700;cursor:pointer">+ Item</button>
            <button onclick="delBelanja(${_jsArg(b.id)})" style="background:var(--surf2);color:var(--txt3);border:1px solid var(--bdr);padding:5px 8px;border-radius:8px;font-size:12px;cursor:pointer">🗑</button>
          </div>
        </div>
        <div style="height:5px;background:var(--bdr);border-radius:5px;overflow:hidden;margin-bottom:8px">
          <div style="height:100%;width:${pct}%;background:${selesai?'var(--inc)':'var(--p)'};border-radius:5px;transition:width .5s"></div>
        </div>
        <div style="display:flex;justify-content:space-between;font-size:12px;color:var(--txt3)">
          <span>Sudah dibeli: <b style="color:var(--inc)">${rp(doneHarga)}</b></span>
          <span>Est. total: <b style="color:var(--txt)">${rp(totalHarga)}</b></span>
        </div>
        ${(()=>{const actAmt=doneHarga>0?doneHarga:totalHarga;const actLbl=doneHarga>0?('✓ Catat Item Terbeli ('+rp(doneHarga)+')'):('✓ Catat '+rp(totalHarga)+' sebagai Transaksi');return totalHarga>0?`<button onclick="catatBelanjaKeTx(${_jsArg(b.id)})" style="width:100%;margin-top:10px;padding:9px;background:linear-gradient(135deg,var(--inc),#009664);color:#fff;border:none;border-radius:10px;font-size:12px;font-weight:700;cursor:pointer;display:flex;align-items:center;justify-content:center;gap:5px">${actLbl}</button>`:'';})()}
      </div>
      ${b.items.map(it=>`<div style="display:flex;align-items:center;gap:9px;padding:9px 13px;border-top:1px solid var(--bdr);background:${it.done?'var(--surf2)':'var(--surf)'}">
        <div onclick="toggleItemBelanja(${_jsArg(b.id)},${_jsArg(it.id)})" style="width:24px;height:24px;border-radius:8px;border:2px solid ${it.done?'var(--inc)':'var(--bdr2)'};background:${it.done?'var(--inc)':'transparent'};display:flex;align-items:center;justify-content:center;cursor:pointer;flex-shrink:0;font-size:13px;color:#fff;transition:all .15s">${it.done?'✓':''}</div>
        <div style="flex:1;min-width:0">
          <div style="font-size:13px;color:${it.done?'var(--txt3)':'var(--txt)'};${it.done?'text-decoration:line-through':''};white-space:nowrap;overflow:hidden;text-overflow:ellipsis">${esc(it.nama)}</div>
          ${it.qty>1?`<div style="font-size:12px;color:var(--txt3)">${it.qty}x ${it.harga?'@ '+rp(it.harga):''}</div>`:''}
        </div>
        <div style="font-size:12px;font-weight:700;color:${it.done?'var(--txt3)':'var(--txt)'};flex-shrink:0">${it.harga?(rp((it.harga||0)*(it.qty||1))):'-'}</div>
      </div>`).join('')}
    </div>`;
  });
  h+=`<button onclick="openAddBelanja()" style="width:100%;padding:13px;background:linear-gradient(135deg,var(--p),var(--p2));color:#fff;border:none;border-radius:13px;font-size:14px;font-weight:700;cursor:pointer;font-family:inherit;margin-top:4px">🛒 Buat Daftar Belanja Baru</button>`;
  sh.innerHTML=h;openSheet('ovGen');
}
// Catat daftar belanja sebagai 1 transaksi pengeluaran (prioritaskan item terbeli jika ada nilainya)
function catatBelanjaKeTx(blId){
  const bl=S.belanja.find(b=>_sameId(b.id,blId));if(!bl)return;
  const doneTotal=bl.items.filter(i=>i.done).reduce((s,i)=>s+((i.harga||0)*(i.qty||1)),0);
  const allTotal=bl.items.reduce((s,i)=>s+((i.harga||0)*(i.qty||1)),0);
  const total=doneTotal>0?doneTotal:allTotal;
  if(!total){toast('Tidak ada harga yang tercatat di item belanja ini');return;}
  closeSheet('ovGen');
  // Buka form transaksi dengan data sudah terisi
  openAdd();
  setType('keluar');
  const srcItems=doneTotal>0?bl.items.filter(i=>i.done&&(i.harga||0)>0):bl.items.filter(i=>(i.harga||0)>0);
  const deskItems=srcItems.map(i=>i.nama+(i.qty>1?' x'+i.qty:'')).join(', ');
  const fDeskEl=document.getElementById('fDesk');if(fDeskEl)fDeskEl.value=deskItems||('Belanja: '+bl.nama);
  const fJmlEl=document.getElementById('fJml');if(fJmlEl)fJmlEl.value=formatMoneyVal(total);
  const katBelanja=S.kat.find(k=>k.tipe==='pengeluaran'&&k.nama.toLowerCase().includes('belanja'));
  const fKatEl=document.getElementById('fKat');if(fKatEl&&katBelanja)fKatEl.value=katBelanja.id;
  if(typeof showBudgetHint==='function')showBudgetHint();
  toast('Nominal sudah terisi — lengkapi akun lalu simpan');
}
function openAddBelanja(){
  const sh=document.getElementById('genSheet');
  sh.innerHTML=`<div class="sheet-handle"></div>
  <div class="sheet-title">🛒 Daftar Belanja Baru</div>
  <div class="fld"><label>Nama Daftar</label><input id="blNama" placeholder="cth: Belanja Mingguan, Lebaran..." style="width:100%;padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div>
  <div id="blItems">
    <div style="font-size:12px;font-weight:700;color:var(--txt2);margin-bottom:8px">Item Belanja</div>
    <div id="blItemList"></div>
    <button onclick="addBlItem()" style="width:100%;padding:10px;border:2px dashed var(--bdr2);border-radius:10px;background:none;color:var(--txt3);font-size:13px;cursor:pointer;font-family:inherit;margin-bottom:10px">+ Tambah Item</button>
  </div>
  <div style="display:grid;grid-template-columns:1fr 2fr;gap:9px">
    <button class="btn btn-g" onclick="closeSheet('ovGen')">Batal</button>
    <button class="btn btn-p" onclick="saveBelanja()">✓ Simpan</button>
  </div>`;
  _blItems=[];
  openSheet('ovGen');
  addBlItem();
}
let _blItems=[];
function addBlItem(){
  _blItems=_blItems||[];
  const id=Date.now();
  _blItems.push({id,nama:'',qty:1,harga:0,done:false});
  const list=document.getElementById('blItemList');
  if(!list)return;
  const div=document.createElement('div');
  div.style.cssText='display:grid;grid-template-columns:1fr 60px 80px auto;gap:6px;margin-bottom:7px;align-items:center';
  div.innerHTML=`<input placeholder="Nama item" data-id="${id}" data-field="nama" oninput="updBlItem(this)" style="padding:9px 11px;border:2px solid var(--bdr);border-radius:10px;font-size:13px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit;width:100%">
    <input placeholder="Qty" type="number" value="1" min="1" data-id="${id}" data-field="qty" oninput="updBlItem(this)" style="padding:9px 8px;border:2px solid var(--bdr);border-radius:10px;font-size:13px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit;width:100%;text-align:center">
    <input placeholder="Harga (${getCurrencyCfg().sym})" type="text" inputmode="decimal" data-id="${id}" data-field="harga" oninput="updBlItemHarga(this)" style="padding:9px 8px;border:2px solid var(--bdr);border-radius:10px;font-size:13px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit;width:100%">
    <button onclick="delBlItem(${id},this)" class="ukp-chip-exp" style="width:28px;height:28px;border-radius:8px;border:none;font-size:14px;cursor:pointer;flex-shrink:0">✕</button>`;
  list.appendChild(div);
}
function updBlItem(el){const item=_blItems.find(i=>_sameId(i.id,el.dataset.id));if(item)item[el.dataset.field]=el.value;}
function updBlItemHarga(el){
  formatRupiahInput(el);
  const num=parseRupiahInput(el);
  const item=_blItems.find(i=>_sameId(i.id,el.dataset.id));
  if(item)item.harga=num;
}
function delBlItem(id,el){_blItems=_blItems.filter(i=>!_sameId(i.id,id));el.closest('div').remove();}
function saveBelanja(){
  const nama=document.getElementById('blNama').value.trim();
  if(!nama){toast('Masukkan nama daftar');return;}
  const items=_blItems.filter(i=>i.nama.trim());
  if(!items.length){toast('Tambahkan minimal 1 item');return;}
  const dec=getCurrencyCfg().dec;
  const cleanItems=items.map(i=>({...i,id:luid(),nama:i.nama.trim(),qty:+i.qty||1,harga:dec>0?(Math.round((+i.harga||0)*100)/100):(Math.round(+i.harga)||0),done:false}));
  S.belanja.push({id:luid(),nama,items:cleanItems,tgl:today(),updatedAt:Date.now()});
  LS.s('belanja',S.belanja);_blItems=[];
  renderHome();showBelanja();toast('✓ Daftar belanja "'+nama+'" dibuat');
}
function addItemBelanja(blId){
  const sh=document.getElementById('genSheet');
  sh.innerHTML=`<div class="sheet-handle"></div>
  <div class="sheet-title">+ Tambah Item Belanja</div>
  <input id="niNama" placeholder="Nama item..." style="width:100%;padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit;margin-bottom:10px">
  <div style="display:grid;grid-template-columns:1fr 1fr;gap:9px;margin-bottom:10px">
    <input id="niQty" type="number" placeholder="Qty" value="1" min="1" style="padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit">
    <input id="niHarga" type="text" inputmode="decimal" placeholder="Harga (${getCurrencyCfg().sym})" oninput="formatRupiahInput(this)" style="padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit">
  </div>
  <div style="display:grid;grid-template-columns:1fr 2fr;gap:9px">
    <button class="btn btn-g" onclick="showBelanja()">Batal</button>
    <button class="btn btn-p" onclick="doAddItemBelanja(${_jsArg(blId)})">+ Tambah</button>
  </div>`;
  openSheet('ovGen');
}
function doAddItemBelanja(blId){
  const bl=S.belanja.find(b=>_sameId(b.id,blId));if(!bl)return;
  const nama=document.getElementById('niNama').value.trim();
  if(!nama){toast('Masukkan nama item');return;}
  const harga=parseRupiahInput(document.getElementById('niHarga'));
  bl.items.push({id:luid(),nama,qty:+document.getElementById('niQty').value||1,harga,done:false});bl.updatedAt=Date.now();
  LS.s('belanja',S.belanja);showBelanja();toast('✓ Item ditambahkan');
}
function toggleItemBelanja(blId,itemId){
  const bl=S.belanja.find(b=>_sameId(b.id,blId));if(!bl)return;
  const it=bl.items.find(i=>_sameId(i.id,itemId));if(!it)return;
  it.done=!it.done;bl.updatedAt=Date.now();LS.s('belanja',S.belanja);showBelanja();
}
function delBelanja(id){
  _confirm('Hapus daftar belanja ini?', ()=>{
  S.belanja=S.belanja.filter(b=>!_sameId(b.id,id));
  LS.s('belanja',S.belanja);showBelanja();toast('Dihapus');
  },{},{ icon:'🛒', okLabel:'Hapus Daftar', danger:true });
}

// ── TAGIHAN RUTIN ──
function showTagihan(){
  const sh=document.getElementById('genSheet');
  const _nPerm='Notification' in window?Notification.permission:'unsupported';
  const _nBtnLbl=_nPerm==='granted'?'🔔 Notif Aktif':_nPerm==='denied'?'🔕 Diblokir':'🔔 Aktifkan Notif';
  const _nBtnAct=_nPerm==='denied'?'showNotifSetupSheet()':'setupTagihanNotif()';
  const _nBtnBg=_nPerm==='granted'?'rgba(5,150,105,.12)':_nPerm==='denied'?'rgba(220,38,38,.1)':'var(--surf2)';
  const _nBtnClr=_nPerm==='granted'?'var(--inc)':_nPerm==='denied'?'var(--exp)':'var(--txt2)';
  let h=`<div class="sheet-handle"></div>
  <div style="display:flex;align-items:center;flex-wrap:wrap;gap:10px;margin-bottom:12px">
    <button type="button" class="sheet-back-btn" aria-label="Tutup" onclick="closeSheet('ovGen')">‹</button>
    <div class="sheet-title" style="margin-bottom:0;flex:1 1 130px;min-width:0;display:flex;align-items:center;gap:8px"><svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="var(--p)" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" style="flex-shrink:0"><use href="#ico-tagihan"/></svg><span style="min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap">Tagihan Rutin</span></div>
    ${_nPerm==='unsupported'?'':`<button type="button" class="tgt-act" onclick="${_nBtnAct}" style="background:${_nBtnBg};border:1px solid var(--bdr);font-size:12px;font-weight:700;color:${_nBtnClr};white-space:nowrap;flex-shrink:0">${_nBtnLbl}</button>`}
  </div>
  <input id="tagihanSrch" placeholder="🔍 Cari tagihan..." oninput="filterTagihanList()" style="width:100%;padding:10px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:13px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit;margin-bottom:12px">`;
  const now=new Date();
  if(!S.tagihan.length){
    h+=`<div style="text-align:center;padding:24px;color:var(--txt3)"><div style="font-size:36px;margin-bottom:8px">📅</div><div style="font-size:14px;font-weight:600">Belum ada tagihan rutin</div><div style="font-size:12px;margin-top:4px">Tambahkan tagihan seperti listrik, air, internet, dll.</div></div>`;
  }
  h+=`<div id="tagihanListContainer">`;
  [...S.tagihan].sort((a,b)=>_parseLocalDate(a.tgl)-_parseLocalDate(b.tgl)).forEach(t=>{
    // B10 FIX: tambahkan T00:00:00 agar tidak terjadi timezone off-by-one
    const jt=new Date(t.tgl+'T00:00:00');
    const nowMidnight=new Date(now.getFullYear(),now.getMonth(),now.getDate());
    const diff=Math.round((jt-nowMidnight)/(1000*60*60*24));
    const sts=t.lunas?'sts-ok':diff<0?'sts-over':diff<=3?'sts-warn':'sts-ok';
    const stsTxt=t.lunas?'✓ Lunas':diff<0?`Terlambat ${Math.abs(diff)}h`:diff===0?'Hari ini':`${diff} hari lagi`;
    h+=`<div class="tagihan-row" data-nama="${esc(t.nama.toLowerCase())}" style="display:flex;align-items:center;gap:11px;padding:12px 0;border-bottom:1px solid var(--bdr)">
      <div style="width:40px;height:40px;border-radius:12px;background:var(--surf2);display:flex;align-items:center;justify-content:center;font-size:18px;flex-shrink:0">${t.emoji||'📋'}</div>
      <div style="flex:1;min-width:0;overflow-wrap:anywhere">
        <div style="font-size:13px;font-weight:600;color:var(--txt)">${esc(t.nama)}</div>
        <div style="font-size:12px;color:var(--txt3)">${jt.toLocaleDateString('id-ID',{day:'numeric',month:'long'})} · ${t.ulang||'Sekali'}</div>
      </div>
      <div style="text-align:right;flex-shrink:0">
        <div style="font-size:13px;font-weight:800;color:var(--txt)">${rps(t.jumlah)}</div>
        <div class="tagihan-sts ${sts}" style="display:inline-block;margin-top:2px">${stsTxt}</div>
      </div>
      <div style="display:flex;gap:5px;flex-shrink:0">
        ${!t.lunas?`<button onclick="tandaiLunas(${_jsArg(t.id)})" style="background:var(--inc);color:#fff;border:none;padding:5px 9px;border-radius:8px;font-size:12px;font-weight:700;cursor:pointer">✓</button>`:''}
        <button onclick="delTagihan(${_jsArg(t.id)})" style="background:var(--surf2);color:var(--txt3);border:1px solid var(--bdr);padding:5px 8px;border-radius:8px;font-size:12px;cursor:pointer">🗑</button>
      </div>
    </div>`;
  });
  h+=`</div>`;
  h+=`<button onclick="openAddTagihan(true)" style="width:100%;padding:13px;background:linear-gradient(135deg,var(--p),var(--p2));color:#fff;border:none;border-radius:13px;font-size:14px;font-weight:700;cursor:pointer;font-family:inherit;margin-top:12px">+ Tambah Tagihan</button>`;
  sh.innerHTML=h;openSheet('ovGen');
}
function filterTagihanList(){
  const q=(document.getElementById('tagihanSrch')?.value||'').toLowerCase();
  document.querySelectorAll('.tagihan-row').forEach(row=>{
    row.style.display=(!q||row.dataset.nama.includes(q))?'flex':'none';
  });
}
function openAddTagihan(fromList){
  const sh=document.getElementById('genSheet');
  const emojis=['💡','💧','📡','🏠','🔥','📱','🚗','🏋️','🎓','💊','🛡️','📋','🎬','🎵','📺','🌐','☕','🛒','🍜','✈️','🏦','💈','🧴','🎮','🚌','⛽','🏥','🧹'];
  sh.innerHTML=`<div class="sheet-handle"></div>
  <div class="sheet-title">+ Tambah Tagihan Rutin</div>
  <div style="display:flex;gap:7px;flex-wrap:wrap;margin-bottom:14px">${emojis.map(e=>`<div onclick="selTagihanEmoji('${e}',this)" style="width:38px;height:38px;border-radius:10px;background:var(--surf2);border:2px solid var(--bdr);display:flex;align-items:center;justify-content:center;font-size:20px;cursor:pointer">${e}</div>`).join('')}</div>
  <input type="hidden" id="tgEmoji" value="📋">
  <div class="fld"><label>Nama Tagihan</label><input id="tgNama" placeholder="cth: Listrik PLN, Internet, Netflix..." style="width:100%;padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div>
  <div class="r2">
    <div class="fld"><label>Jumlah (${getCurrencyCfg().sym})</label><input id="tgJml" type="text" placeholder="0" inputmode="decimal" oninput="formatRupiahInput(this)" style="width:100%;padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div>
    <div class="fld"><label>Jatuh Tempo</label><input id="tgTgl" type="date" style="width:100%;padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div>
  </div>
  <div class="fld"><label>Pengulangan</label><select id="tgUlang" style="width:100%;padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit;-webkit-appearance:none">
    <option value="Sekali">Sekali</option><option value="Bulanan">Bulanan</option><option value="Tahunan">Tahunan</option>
  </select></div>
  <div style="display:grid;grid-template-columns:1fr 2fr;gap:9px">
    <button class="btn btn-g" onclick="${fromList?'showTagihan()':"closeSheet('ovGen')"}">Batal</button>
    <button class="btn btn-p" onclick="saveTagihan(${!!fromList})">✓ Simpan</button>
  </div>`;
  openSheet('ovGen');
}
function selTagihanEmoji(e,el){
  document.getElementById('tgEmoji').value=e;
  el.closest('div').querySelectorAll('div').forEach(d=>d.style.borderColor='var(--bdr)');
  el.style.borderColor='var(--p)';
}
function saveTagihan(fromList){
  const nama=document.getElementById('tgNama').value.trim();
  const jumlah=parseRupiahInput(document.getElementById('tgJml'));
  const tgl=document.getElementById('tgTgl').value;
  if(!nama||!jumlah||!tgl){toast('Lengkapi semua field');return;}
  S.tagihan.push({id:luid(),nama,jumlah,tgl,ulang:document.getElementById('tgUlang').value,emoji:document.getElementById('tgEmoji').value,lunas:false,updatedAt:Date.now()});
  LS.s('tagihan',S.tagihan);
  renderAll();
  if(fromList||curTab==='more')showTagihan();
  else closeSheet('ovGen');
  toast('✓ Tagihan disimpan');
}
function _nextTagihanDate(tgl,ulang,intervalBulan){
  const base=_parseLocalDate(tgl||today());
  if(ulang==='Tahunan')return addMonthSafe(base,12).toLocalISODate();
  if(ulang==='Mingguan'){const d=new Date(base);d.setDate(d.getDate()+7);return d.toLocalISODate();}
  if(ulang==='Harian'){const d=new Date(base);d.setDate(d.getDate()+1);return d.toLocalISODate();}
  const m=parseInt(intervalBulan,10)||1;
  return addMonthSafe(base,m).toLocalISODate();
}
function _isTagihanRecurring(t){
  return !!(t&&((t.ulang&&t.ulang!=='Sekali')||t.berulang));
}
function _spawnNextTagihanIfNeeded(t){
  if(!_isTagihanRecurring(t))return false;
  if(t._cicilanId){
    const c=S.hutang.find(h=>_sameId(h.id,t._cicilanId));
    if(!c||c.sisa<=0)return false;
  }
  const nextTgl=_nextTagihanDate(t.tgl,t.ulang||'Bulanan',t.intervalBulan);
  S.tagihan.push({...t,id:luid(),tgl:nextTgl,lunas:false,updatedAt:new Date().toISOString()});
  LS.s('tagihan',S.tagihan);
  return true;
}
function tandaiLunas(id){
  const t=S.tagihan.find(t=>_sameId(t.id,id));if(!t)return;
  // FIX #12: Jangan tandai lunas sebelum user konfirmasi jika perlu pilih akun
  if(t.jumlah>0){
    const sh2=document.getElementById('genSheet');
    const akunOpts=S.akun.map(a=>`<option value="${esc(a.id)}">${esc(a.nama)} (${rps(hitungSaldoEfektif(a.id))})</option>`).join('');
    sh2.innerHTML=`<div class="sheet-handle"></div>
    <div class="sheet-title">✓ Tandai Lunas: ${esc(t.nama)}</div>
    <div class="ukp-box-inc" style="border-radius:12px;padding:12px;margin-bottom:14px;font-size:13px">
      Jumlah: <strong>${rps(t.jumlah)}</strong><br>Pilih akun yang digunakan untuk membayar agar saldo berkurang otomatis.
    </div>
    <div class="fld"><label>Bayar dari Akun</label>
      <select id="lunasAkun" style="width:100%;padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit;-webkit-appearance:none">
        <option value="">-- Tidak kurangi saldo akun --</option>
        ${akunOpts}
      </select>
    </div>
    <div style="display:grid;grid-template-columns:1fr 2fr;gap:9px;margin-top:8px">
      <button class="btn btn-g" onclick="closeTandaiLunas(${_jsArg(t.id)})">Lewati</button>
      <button class="btn btn-p" onclick="confirmTandaiLunas(${_jsArg(t.id)})">✓ Konfirmasi Lunas</button>
    </div>`;
    openSheet('ovGen');
    return;
  }
  t.lunas=true;
  LS.s('tagihan',S.tagihan);
  const spawned=_spawnNextTagihanIfNeeded(t);
  showTagihan();renderAll();toast(spawned?'✓ Lunas! Tagihan berikutnya dibuat':'✓ Tandai lunas');
}
function closeTandaiLunas(id){
  const t=S.tagihan.find(t=>_sameId(t.id,id));if(!t)return;
  t.lunas=true;
  LS.s('tagihan',S.tagihan);
  if(t._cicilanId){
    const c=S.hutang.find(h=>_sameId(h.id,t._cicilanId));
    if(c&&c.sisa>0){
      const amt=Math.min(c.sisa,+t.jumlah||0);
      c.sisa=Math.max(0,c.sisa-amt);
      c.bayar=c.bayar||[];
      c.bayar.push({tgl:today(),amt,akunId:null});
      LS.s('hutang',S.hutang);
    }
  }
  const spawned=_spawnNextTagihanIfNeeded(t);
  closeSheet('ovGen');showTagihan();renderAll();toast(spawned?'✓ Lunas (saldo tidak dikurangi) · Tagihan berikutnya dibuat':'✓ Tandai lunas (saldo tidak dikurangi)');
}
function confirmTandaiLunas(id){
  const t=S.tagihan.find(t=>_sameId(t.id,id));if(!t)return;
  const akunRaw=document.getElementById('lunasAkun').value;
  const akunId=akunRaw?_idVal(akunRaw):null;
  if(akunId){
    const saldoAkun=hitungSaldoEfektif(akunId);
    if(t.jumlah>saldoAkun){toast('Saldo '+an(akunId)+' tidak cukup ('+rps(saldoAkun)+')');return;}
    const katTagihan=S.kat.find(k=>k.tipe==='pengeluaran'&&(k.nama.toLowerCase().includes('tagihan')||k.nama.toLowerCase().includes('utilitas')));
    S.txs.push({
      id:luid(),tgl:today(),jumlah:t.jumlah,
      desk:'Bayar tagihan: '+t.nama,
      kat:katTagihan?katTagihan.id:(S.kat.find(k=>k.tipe==='pengeluaran')?.id||0),
      akun:akunId,note:'Tagihan rutin '+t.tgl,
      tipe:'pengeluaran',subTipe:'',fotoUrl:'',fotoId:'',
      createdAt:Date.now(),updatedAt:new Date().toISOString()
    });
    LS.s('txs',S.txs);
  }
  t.lunas=true;
  LS.s('tagihan',S.tagihan);
  if(t._cicilanId){
    const c=S.hutang.find(h=>_sameId(h.id,t._cicilanId));
    if(c&&c.sisa>0){
      const amt=Math.min(c.sisa,+t.jumlah||0);
      c.sisa=Math.max(0,c.sisa-amt);
      c.bayar=c.bayar||[];
      c.bayar.push({tgl:today(),amt,akunId});
      LS.s('hutang',S.hutang);
    }
  }
  const spawned=_spawnNextTagihanIfNeeded(t);
  closeSheet('ovGen');showTagihan();renderAll();
  // B7 FIX: toast yang informatif mencakup semua kondisi
  if(akunId&&spawned) toast('✓ Lunas & saldo '+an(akunId)+' dikurangi! Tagihan berikutnya telah dibuat.');
  else if(akunId) toast('✓ Lunas & saldo '+an(akunId)+' dikurangi!');
  else if(spawned) toast('✓ Lunas! Tagihan berikutnya telah dibuat.');
  else toast('✓ Tandai lunas');
}
function delTagihan(id){
  _confirm('Hapus tagihan ini?', ()=>{
  S.tagihan=S.tagihan.filter(t=>!_sameId(t.id,id));
  LS.s('tagihan',S.tagihan);showTagihan();renderAll();toast('Dihapus');
  },{},{ icon:'📋', okLabel:'Hapus Tagihan', danger:true });
}

// ── LAPORAN PER ANGGOTA ──
function showLapAnggota(){
  const sh=document.getElementById('genSheet');
  const {m:cm,y:cy}=getCurrentCycleMY();
  const mn=txMonth(cm,cy);
  const bulanStr=cycleMonthLabel(cm,cy,{month:'long',year:'numeric'});
  let h=`<div class="sheet-handle"></div>
  <div style="display:flex;align-items:center;gap:10px;margin-bottom:16px">
    <button type="button" class="sheet-back-btn" aria-label="Tutup" onclick="closeSheet('ovGen')">‹</button>
    <div style="flex:1"><div class="sheet-title" style="margin-bottom:0;display:flex;align-items:center;gap:8px"><svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="var(--p)" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round"><use href="#ico-lapanggota"/></svg>Pengeluaran Per Anggota</div><div style="font-size:12px;color:var(--txt3);margin-top:2px">${bulanStr}</div></div>
  </div>`;
  if(!S.anggota.length){
    h+=`<div style="text-align:center;padding:24px;color:var(--txt3)">Belum ada anggota. Tambah dulu di halaman utama.</div>`;
    sh.innerHTML=h;openSheet('ovGen');return;
  }
  // Hitung data semua anggota
  const dataAnggota=S.anggota.map(a=>{
    const txA=mn.filter(t=>_sameId(t.anggotaId,a.id));
    const exp=txA.filter(t=>isRealExpense(t)).reduce((s,t)=>s+(+t.jumlah),0);
    const katMap={};
    txA.filter(t=>t.tipe==='pengeluaran').forEach(t=>{katMap[t.kat]=(katMap[t.kat]||0)+(+t.jumlah);});
    const topK=Object.entries(katMap).sort((a,b)=>b[1]-a[1]).slice(0,3);
    return{a,exp,topK,txCount:txA.length};
  });
  const totalExp=dataAnggota.reduce((s,d)=>s+d.exp,0);
  const maxExp=Math.max(...dataAnggota.map(d=>d.exp),1);
  // Juga hitung "Bersama"
  const bersamaTxs=mn.filter(t=>t.anggotaId==='bersama'&&isRealExpense(t));
  const bersamaExp=bersamaTxs.reduce((s,t)=>s+(+t.jumlah),0);
  // Bar chart visual HTML
  h+=`<div style="background:var(--surf);border:1px solid var(--bdr);border-radius:13px;padding:14px;margin-bottom:14px">
    <div style="font-size:12px;font-weight:700;color:var(--txt3);text-transform:uppercase;margin-bottom:12px">Perbandingan Pengeluaran</div>`;
  dataAnggota.forEach(({a,exp})=>{
    const pct=maxExp>0?Math.round((exp/maxExp)*100):0;
    h+=`<div style="margin-bottom:10px">
      <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:4px">
        <div style="font-size:12px;font-weight:700;color:var(--txt);display:flex;align-items:center;gap:5px">${a.emoji} ${esc(a.nama)}</div>
        <div style="font-size:12px;font-weight:800;color:var(--exp)">${rps(exp)}</div>
      </div>
      <div style="height:8px;background:var(--bdr);border-radius:8px;overflow:hidden">
        <div style="height:100%;width:${pct}%;background:${a.warna};border-radius:8px;transition:width .7s"></div>
      </div>
      <div style="font-size:12px;color:var(--txt3);margin-top:2px">${totalExp>0?Math.round((exp/totalExp)*100):0}% dari total</div>
    </div>`;
  });
  if(bersamaExp>0){
    const pct=maxExp>0?Math.round((bersamaExp/maxExp)*100):0;
    h+=`<div style="margin-bottom:4px">
      <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:4px">
        <div style="font-size:12px;font-weight:700;color:var(--txt)">👨‍👩‍👧 Bersama</div>
        <div style="font-size:12px;font-weight:800;color:var(--exp)">${rps(bersamaExp)}</div>
      </div>
      <div style="height:8px;background:var(--bdr);border-radius:8px;overflow:hidden">
        <div style="height:100%;width:${pct}%;background:#9B59B6;border-radius:8px"></div>
      </div>
    </div>`;
  }
  h+=`</div>`;
  // Detail per anggota
  dataAnggota.forEach(({a,exp,topK,txCount})=>{
    h+=`<div style="background:var(--surf2);border:1px solid var(--bdr);border-radius:14px;padding:14px;margin-bottom:12px">
      <div style="display:flex;align-items:center;gap:10px;margin-bottom:12px">
        <div style="width:44px;height:44px;border-radius:50%;background:${a.warna}22;display:flex;align-items:center;justify-content:center;font-size:24px">${a.emoji}</div>
        <div><div style="font-size:15px;font-weight:800;color:var(--txt)">${esc(a.nama)}</div>
          <div style="font-size:12px;color:var(--txt3)">${txCount} transaksi ${getStartDay()>1?'siklus ini':'bulan ini'}</div></div>
        <div style="margin-left:auto;text-align:right">
          <div style="font-size:16px;font-weight:800;color:var(--exp)">${rps(exp)}</div>
          <div style="font-size:12px;color:var(--txt3)">${totalExp>0?Math.round((exp/totalExp)*100):0}% total</div>
        </div>
      </div>
      ${topK.length?`<div style="font-size:12px;font-weight:700;color:var(--txt3);margin-bottom:7px;text-transform:uppercase;letter-spacing:.4px">Top Pengeluaran</div>
        ${topK.map(([kid,amt])=>`<div style="display:flex;justify-content:space-between;align-items:center;font-size:12px;padding:5px 0;border-bottom:1px solid var(--bdr);color:var(--txt)"><span>${ki(kid)} ${esc(kn(kid))}</span><span style="font-weight:700">${rps(amt)}</span></div>`).join('')}`:'<div style="font-size:12px;color:var(--txt3);text-align:center;padding:8px 0">Belum ada pengeluaran</div>'}
    </div>`;
  });
  // Transaksi tanpa anggota
  const tanpaAnggota=mn.filter(t=>isRealExpense(t)&&!t.anggotaId&&!S.anggota.find(a=>_sameId(a.id,t.anggotaId)));
  if(tanpaAnggota.length){
    const tanpaTotal=tanpaAnggota.reduce((s,t)=>s+(+t.jumlah),0);
    h+=`<div style="font-size:12px;color:var(--txt3);padding:8px 2px;display:flex;justify-content:space-between">
      <span>📌 ${tanpaAnggota.length} transaksi belum dikaitkan ke anggota</span>
      <span style="font-weight:700">${rps(tanpaTotal)}</span>
    </div>`;
  }
  sh.innerHTML=h;openSheet('ovGen');
}

// ── HEALTH DETAIL ──
function showHealthDetail(){
  const {m:cm,y:cy}=getCurrentCycleMY();
  const mn=txMonth(cm,cy);
  const ms=calcS(mn);
  const {score,details}=calcHealthScore(mn,ms);
  const scoreColor=score>=75?'#00B87A':score>=50?'#F5A623':'#F0455A';
  const scoreEmoji=score>=80?'🌟':score>=65?'👍':score>=50?'⚠️':'🚨';
  const scoreLabel=score>=80?'Sangat Sehat':score>=65?'Sehat':score>=50?'Cukup Baik':'Perlu Perhatian';

  // Penjelasan detail tiap komponen
  const kompDesc=[
    {
      lbl:'Nabung',icon:'🎯',max:25,
      desc:'Mengukur rasio tabungan dari total pemasukan bulan ini.',
      cara:`Skor penuh (25 poin) jika nabung ≥20% dari pemasukan.\nBulan ini Anda menabung ${ms.inc>0?Math.round((ms.tab/(ms.inc||1))*100):0}% dari pemasukan (${rp(ms.tab)} dari ${rp(ms.inc)}).`,
      tip:'💡 Coba metode "bayar diri sendiri dulu": langsung sisihkan 20% gaji saat terima.'
    },
    {
      lbl:'Hemat',icon:'💰',max:30,
      desc:'Mengukur efisiensi pengeluaran dibanding pemasukan.',
      cara:`Skor penuh (30 poin) jika pengeluaran ≤70% pemasukan.\nBulan ini pengeluaran Anda ${ms.inc>0?Math.round(((ms.exp)/(ms.inc||1))*100):0}% dari pemasukan (${rp(ms.exp)} dari ${rp(ms.inc)}).`,
      tip:'💡 Cek kategori pengeluaran terbesar di tab Laporan dan buat budget per kategori.'
    },
    {
      lbl:'Hutang',icon:'💸',max:25,
      desc:'Mengukur kondisi hutang yang jatuh tempo atau tertunggak.',
      cara:`Skor penuh (25 poin) jika tidak ada hutang yang lewat jatuh tempo.\nSetiap 1 hutang overdue mengurangi 8 poin.`,
      tip:'💡 Prioritaskan hutang dengan jatuh tempo terdekat. Gunakan fitur Hutang & Piutang untuk pantau.'
    },
    {
      lbl:'Konsisten',icon:'📅',max:20,
      desc:'Mengukur konsistensi pencatatan transaksi setiap minggu.',
      cara:`Skor penuh (20 poin) jika ada transaksi di 4 minggu berbeda bulan ini.\nSemakin rutin mencatat, skor makin tinggi.`,
      tip:'💡 Biasakan catat transaksi setiap hari — sekecil apapun pengeluarannya.'
    },
  ];

  const tips=[
    {kondisi:ms.tab/(ms.inc||1)<0.1,tip:'💡 Nabung minimal 10% dari pemasukan. Mulai dari jumlah kecil, yang penting konsisten.'},
    {kondisi:ms.exp>(ms.inc||1)*0.8,tip:'⚠️ Pengeluaran >80% pemasukan. Identifikasi kategori terbesar dan buat batas budget.'},
    {kondisi:S.hutang.filter(h=>h.tipe==='hutang'&&h.sisa>0).length>2,tip:'💸 Lebih dari 2 hutang aktif. Prioritaskan yang berbunga tinggi atau jatuh tempo terdekat.'},
    {kondisi:S.tagihan.filter(t=>!t.lunas).length>0&&score<70,tip:'📅 Pastikan semua tagihan rutin dibayar tepat waktu untuk menghindari denda.'},
  ].filter(t=>t.kondisi).map(t=>t.tip);

  const sh=document.getElementById('genSheet');
  sh.innerHTML=`<div class="sheet-handle"></div>
  <div style="display:flex;align-items:center;gap:10px;margin-bottom:14px">
    <button onclick="closeSheet('ovGen')" style="background:var(--surf2);border:1px solid var(--bdr);border-radius:11px;width:36px;height:36px;font-size:18px;cursor:pointer;color:var(--txt2);display:flex;align-items:center;justify-content:center;flex-shrink:0">‹</button>
    <div class="sheet-title" style="margin-bottom:0">❤️ Skor Kesehatan Keuangan</div>
  </div>

  <!-- Skor utama -->
  <div style="text-align:center;padding:16px 0 18px;border-bottom:1px solid var(--bdr);margin-bottom:16px">
    <div style="font-size:60px;font-weight:800;color:${scoreColor};line-height:1">${score}</div>
    <div style="font-size:13px;color:var(--txt3);margin-top:4px">dari 100 poin</div>
    <div style="display:inline-flex;align-items:center;gap:6px;margin-top:8px;background:${scoreColor}18;border:1.5px solid ${scoreColor}44;border-radius:20px;padding:5px 14px">
      <span style="font-size:16px">${scoreEmoji}</span>
      <span style="font-size:14px;font-weight:800;color:${scoreColor}">${scoreLabel}</span>
    </div>
  </div>

  <!-- Apa itu skor ini? -->
  <div style="background:var(--surf2);border-radius:13px;padding:13px 14px;margin-bottom:16px;border:1px solid var(--bdr)">
    <div style="font-size:12px;font-weight:800;color:var(--txt);margin-bottom:6px">📊 Apa itu Skor Kesehatan Keuangan?</div>
    <div style="font-size:12px;color:var(--txt2);line-height:1.7">
      Skor ini menilai kondisi keuangan keluarga Anda bulan ini dari <b>4 faktor</b>: seberapa banyak yang ditabung, seberapa hemat pengeluaran, kondisi hutang, dan konsistensi pencatatan. Skor 0–100, makin tinggi makin baik.
    </div>
  </div>

  <!-- Detail 4 komponen -->
  <div style="font-size:12px;font-weight:800;color:var(--txt3);text-transform:uppercase;letter-spacing:.5px;margin-bottom:10px">Rincian 4 Komponen</div>
  ${kompDesc.map((k,i)=>{
    const d=details[i]||{val:0,max:k.max,color:'#999'};
    const pct=Math.round((d.val/k.max)*100);
    return`<div style="background:var(--surf);border:1px solid var(--bdr);border-radius:14px;padding:13px 14px;margin-bottom:10px">
      <div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:8px">
        <div style="display:flex;align-items:center;gap:8px">
          <span style="font-size:20px">${k.icon}</span>
          <div>
            <div style="font-size:13px;font-weight:800;color:var(--txt)">${k.lbl}</div>
            <div style="font-size:12px;color:var(--txt3)">Bobot: maks ${k.max} poin</div>
          </div>
        </div>
        <div style="font-size:18px;font-weight:800;color:${d.color}">${d.val}<span style="font-size:12px;color:var(--txt3)">/${k.max}</span></div>
      </div>
      <div style="height:7px;background:var(--bdr);border-radius:7px;overflow:hidden;margin-bottom:10px">
        <div style="height:100%;width:${pct}%;background:${d.color};border-radius:7px;transition:width .8s"></div>
      </div>
      <div style="font-size:12px;color:var(--txt2);line-height:1.6;margin-bottom:4px">${k.desc}</div>
      <div style="font-size:12px;color:var(--txt);background:var(--surf2);border-radius:8px;padding:8px 10px;white-space:pre-line;line-height:1.6">${k.cara}</div>
      <div style="font-size:12px;color:var(--p);margin-top:7px;font-weight:600">${k.tip}</div>
    </div>`;
  }).join('')}

  <!-- Saran perbaikan -->
  ${tips.length?`<div style="font-size:12px;font-weight:800;color:var(--txt3);text-transform:uppercase;letter-spacing:.5px;margin:4px 0 10px">🔧 Saran untuk Anda Bulan Ini</div>
  ${tips.map(t=>`<div style="background:var(--surf2);border-radius:11px;padding:11px 13px;margin-bottom:8px;font-size:12px;color:var(--txt);line-height:1.6;border:1px solid var(--bdr)">${t}</div>`).join('')}`:''}
  <div style="font-size:12px;color:var(--txt3);text-align:center;padding:10px 0 4px">Skor dihitung ulang otomatis setiap bulan</div>`;
  openSheet('ovGen');
}

// Tambahkan field anggotaId ke form transaksi - hanya untuk transaksi KELUAR
function getAnggotaOptions(selId){
  if(!S.anggota.length)return'';
  if(curType!=='keluar')return'';
  // Jika belum ada pilihan, default ke null (tidak ada pilihan aktif)
  return`<div class="fld">
    <label style="display:flex;align-items:center;gap:6px">
      <span>👤 Siapa yang belanja? <span style="font-size:12px;font-weight:500;color:var(--txt3)">(opsional)</span></span>
    </label>
    <div style="display:flex;gap:7px;overflow-x:auto;padding:4px 0;scrollbar-width:none">
      <div onclick="selAnggotaForm('bersama',this)" data-aid="bersama" style="display:flex;flex-direction:column;align-items:center;gap:4px;cursor:pointer;flex-shrink:0;padding:6px 10px;border-radius:12px;border:2px solid ${String(selId||'')==='bersama'?'var(--p)':'var(--bdr)'};background:${String(selId||'')==='bersama'?'var(--surf3)':'var(--surf2)'}">
        <span style="font-size:22px">👨‍👩‍👧</span>
        <span style="font-size:12px;font-weight:700;color:${String(selId||'')==='bersama'?'var(--p)':'var(--txt3)'};white-space:nowrap">Bersama</span>
      </div>
      ${S.anggota.map(a=>`<div onclick="selAnggotaForm(${_jsArg(a.id)},this)" data-aid="${esc(a.id)}" style="display:flex;flex-direction:column;align-items:center;gap:4px;cursor:pointer;flex-shrink:0;padding:6px 10px;border-radius:12px;border:2px solid ${_sameId(a.id,selId)?'var(--p)':'var(--bdr)'};background:${_sameId(a.id,selId)?'var(--surf3)':'var(--surf2)'}">
        <span style="font-size:22px">${a.emoji}</span>
        <span style="font-size:12px;font-weight:700;color:${_sameId(a.id,selId)?'var(--p)':'var(--txt3)'};white-space:nowrap;max-width:52px;overflow:hidden;text-overflow:ellipsis">${esc(a.nama)}</span>
      </div>`).join('')}
    </div>
    <input type="hidden" id="fAnggota" value="${esc(selId||'')}">
  </div>`;
}
function selAnggotaForm(id,el){
  document.getElementById('fAnggota').value=id!=null?id:'';
  el.closest('div[style*="display:flex;gap:7px"]').querySelectorAll('[data-aid]').forEach(d=>{
    const aid=d.dataset.aid;
    const sel=(id!=null&&_sameId(aid,id))||(id==null&&aid==='');
    d.style.borderColor=sel?'var(--p)':'var(--bdr)';
    d.style.background=sel?'var(--surf3)':'var(--surf2)';
    d.querySelector('span:last-child').style.color=sel?'var(--p)':'var(--txt3)';
  });
}

// ── MENU LAINNYA (terstruktur, aksesibel, sinkron antar-modul) ──
function renderMore(){
  _resetMoreScroll();
  const _nowMid3=new Date();_nowMid3.setHours(0,0,0,0);
  const hutangOnly=S.hutang.filter(h=>h.tipeDetail!=='cicilan');
  const activeHutang=hutangOnly.filter(h=>h.sisa>0);
  const overdueH=hutangOnly.filter(h=>{if(h.tipe!=='hutang'||!h.jatuhTempo||!(h.sisa>0))return false;const jt=_parseLocalDate(h.jatuhTempo);return !isNaN(jt.getTime())&&new Date(jt.getFullYear(),jt.getMonth(),jt.getDate())<_nowMid3;}).length;
  const cicilanActive=S.hutang.filter(h=>h.tipeDetail==='cicilan'&&h.sisa>0);
  const cicilanMonthly=cicilanActive.reduce((s,c)=>s+(+c.cicilan||0),0);
  const unpaidTagihan=S.tagihan.filter(t=>!t.lunas).length;
  const soon=S.tagihan.filter(t=>{if(t.lunas||!t.tgl)return false;const jt=_parseLocalDate(t.tgl);if(isNaN(jt.getTime()))return false;const diff=Math.round((new Date(jt.getFullYear(),jt.getMonth(),jt.getDate())-_nowMid3)/86400000);return diff<=7&&diff>=-2;}).length;
  const notif=getActiveNotifications().length;
  const _cc=LS.g('cloudCfg');
  const asetTotal=hitungTotalAset();
  const totalTabAll=totalTabunganAkumulasi();
  const totalSaldo=totalSaldoEfektif();
  const activeBelanja=(S.belanja||[]).filter(b=>b.items&&b.items.some(i=>!i.done)).length;
  const autoKatOn=!S.config||S.config.autoKat!==false;

  const _body=document.body;
  const _isNeon=_body.classList.contains('th-neondark');
  const _isDark=_body.classList.contains('dk');
  const _mkBg=(lightBg,accentRgb)=>_isNeon?`rgba(${accentRgb},.15)`:_isDark?`rgba(${accentRgb},.18)`:lightBg;
  const icoSvg=(id,clr)=>`<svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="currentColor" style="color:${clr}" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round"><use href="#ico-${id}"/></svg>`;

  const mRow=(icoId,clr,icoBg,label,sub,fn,rightHtml='')=>`
    <button type="button" onclick="${fn}" class="more-row">
      <span class="more-row-ico" style="background:${icoBg};color:${clr}">${icoSvg(icoId,clr)}</span>
      <span class="more-row-body">
        <span class="more-row-title" style="display:block">${label}</span>
        ${sub?`<span class="more-row-sub">${sub}</span>`:''}
      </span>
      <span class="more-row-end">
        ${rightHtml}
        <span class="more-chev" aria-hidden="true">›</span>
      </span>
    </button>`;

  const mSec=(label)=>`<div class="more-sec">${label}</div>`;
  const mAlert=(txt,warn=false)=>`<span class="more-alert-pill${warn?' warn':''}">${txt}</span>`;
  const mStatus=(txt,tone='')=>`<span class="more-status${tone?' '+tone:''}">${txt}</span>`;

  // Budget status
  let budgetSub='Atur batas pengeluaran bulanan';
  let budgetRight=mStatus('Atur','info');
  if(S.budget.length){
    const {m:cm2,y:cy2}=getCurrentCycleMY();
    const mn2=txMonth(cm2,cy2);
    let overCnt=0;
    const spent=S.budget.reduce((s,b)=>{
      const exp=mn2.filter(t=>isRealExpense(t)&&_sameId(t.kat,b.katId)).reduce((ss,t)=>ss+(+t.jumlah),0);
      if(exp>b.amount)overCnt++;
      return s+exp;
    },0);
    const tot=S.budget.reduce((s,b)=>s+b.amount,0);
    const pct=tot>0?Math.round((spent/tot)*100):0;
    budgetSub=`${S.budget.length} kategori aktif`+(overCnt>0?` · ${overCnt} melewati batas`:'');
    budgetRight=overCnt>0?mAlert(pct+'%'):mStatus(pct+'%',pct>=80?'warn':'ok');
  }

  const hutangSub=activeHutang.length
    ?`${activeHutang.length} catatan aktif${overdueH>0?' · '+overdueH+' lewat tempo':''}`
    :'Pantau hutang & piutang personal';
  const hutangRight=overdueH>0?mAlert(overdueH+' lewat'):(activeHutang.length?mStatus(activeHutang.length+' aktif'):'');

  const tagihanSub=unpaidTagihan
    ?`${unpaidTagihan} belum dibayar${soon>0?' · '+soon+' segera jatuh tempo':''}`
    :'Listrik, air, internet & langganan';
  const tagihanRight=soon>0?mAlert(soon+' segera',true):(unpaidTagihan?mStatus(unpaidTagihan+' tagihan'):'');

  const cicilanSub=cicilanActive.length
    ?`${cicilanActive.length} aktif${cicilanMonthly>0?' · '+rps(cicilanMonthly)+'/bln':''}`
    :'Tracker angsuran & KPR';
  const cicilanRight=cicilanActive.length?mStatus(cicilanActive.length+' aktif'):'';

  const user=_auth&&_auth.currentUser;
  const roleLbl=_cc&&_cc.role==='member'?'Anggota Room':'Pemilik Room';
  const accSub=user
    ?(esc(user.email||'')+(_cc&&_cc.roomId?' · '+roleLbl:' · belum pilih room'))
    :(_cc&&_cc.email?esc(_cc.email)+' · sesi berakhir, masuk lagi':'Masuk atau daftar untuk sync cloud');
  const accRight=user
    ?((_cc&&_cc.roomId)?mStatus('Masuk','ok'):mAlert('Pilih room',true))
    :mStatus('Lokal');

  const cloudSub=_cc&&_cc.roomId
    ?(_syncPermDenied?'Akses ditolak · gabung ulang room '+esc(_cc.roomId):'Tersinkron · Room '+esc(_cc.roomId))
    :(user?'Siap dihubungkan ke room keluarga':'Masuk akun dulu untuk sync multi-HP');
  const cloudRight=_cc&&_cc.roomId
    ?(_syncPermDenied?mAlert('Ditolak'):mStatus('Aktif','ok'))
    :mStatus('Nonaktif');

  const pushConfigured=typeof ukpPushConfigured==='function'&&ukpPushConfigured();
  const pushActive=typeof ukpPushIsActive==='function'&&ukpPushIsActive();
  const notifPerm='Notification' in window?Notification.permission:'unsupported';
  const pushSub=typeof ukpPushSub==='function'
    ?ukpPushSub()
    :(pushActive
      ?'Aktif di perangkat ini · ketuk untuk atur'
      :(!pushConfigured
        ?'Ketuk untuk aktifkan notif real-time (GitHub/web)'
        :(notifPerm==='denied'?'Izin notifikasi diblokir di browser':'Dapat notif saat pasangan catat transaksi')));
  const pushRight=pushActive
    ?mStatus('Aktif','ok')
    :(notifPerm==='denied'?mAlert('Diblokir'):(!pushConfigured?mStatus('Real-time','info'):''));

  const backupSub=(()=>{
    const lb=localStorage.getItem('ukp_lastAutoBackup')||localStorage.getItem('ukp_lastManualBackup');
    return lb?'Terakhir: '+new Date(+lb).toLocaleDateString('id-ID',{day:'numeric',month:'short',year:'numeric'}):'Belum pernah backup — simpan salinan data';
  })();
  const hasBackup=!!(localStorage.getItem('ukp_lastAutoBackup')||localStorage.getItem('ukp_lastManualBackup'));
  const backupRight=hasBackup?mStatus('Aman','ok'):mStatus('Belum','warn');

  const bodyEl=document.getElementById('moreBody');
  if(!bodyEl)return;
  bodyEl.innerHTML=`
  <div class="more-hdr">
    <div class="more-hdr-top">
      <div class="more-hdr-main">
        <div class="more-hdr-tit">Menu</div>
        <div class="more-hdr-meta">${S.txs.length} transaksi · ${S.akun.length} akun · ${S.anggota.length} anggota</div>
      </div>
      ${notif>0?`<button type="button" class="more-notif-btn" onclick="showNotifCenter()" aria-label="Buka ${notif} notifikasi penting">
        <svg viewBox="0 0 24 24" width="15" height="15" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><use href="#ico-bell"/></svg>
        <span>${notif} perlu perhatian ›</span>
      </button>`:''}
    </div>
  </div>

  <div class="more-cards-grid">
    <div class="more-grp">
      ${mSec('Keuangan &amp; Perencanaan')}
      ${mRow('budget','#7C3AED',_mkBg('#EDE9FE','124,58,237'),'Budget Bulanan',budgetSub,'showBudget()',budgetRight)}
      ${mRow('goal','#0369A1',_mkBg('#E0F2FE','3,105,161'),'Tabungan &amp; Goals',S.tabungan.length?`${S.tabungan.length} goal · total ${rps(totalTabAll)}`:(totalTabAll>0?`Terkumpul ${rps(totalTabAll)}`:'Buat target &amp; pantau progress'),"goTab('tab')",S.tabungan.length?mStatus(S.tabungan.length+' goal','info'):'')}
      ${mRow('hutang','#DC2626',_mkBg('#FEE2E2','220,38,38'),'Hutang &amp; Piutang',hutangSub,'showHutang()',hutangRight)}
      ${mRow('tagihan','#D97706',_mkBg('#FEF3C7','217,119,6'),'Tagihan Rutin',tagihanSub,'showTagihan()',tagihanRight)}
      ${mRow('cicilan','#B45309',_mkBg('#FFEDD5','180,83,9'),'Cicilan &amp; KPR',cicilanSub,'showCicilan()',cicilanRight)}
      ${mRow('aset','#92400E',_mkBg('#FEF3C7','146,64,14'),'Aset &amp; Kekayaan',S.aset.length?rps(asetTotal)+' · '+S.aset.length+' item':'Catat emas, properti &amp; investasi','showAsetPage()')}
    </div>

    <div class="more-grp">
      ${mSec('Keluarga &amp; Master Data')}
      ${mRow('lapanggota','#1565C0',_mkBg('#DBEAFE','21,101,192'),'Laporan per Anggota','Pantau pengeluaran tiap anggota keluarga','showLapAnggota()')}
      ${mRow('cart','#065F46',_mkBg('#D1FAE5','6,95,70'),'Daftar Belanja',activeBelanja?`${activeBelanja} daftar belum selesai`:'Buat &amp; kelola checklist belanja','showBelanja()',activeBelanja?mStatus(activeBelanja+' aktif','info'):'')}
      ${mRow('family','#2563EB',_mkBg('#EFF6FF','37,99,235'),'Kelola Anggota',S.anggota.length+' anggota keluarga terdaftar','showAnggota()')}
      ${mRow('akun','#173B7A',_mkBg('#E0E7FF','55,48,163'),'Akun Keuangan',`${S.akun.length} akun · saldo ${rps(totalSaldo)}`,'showAkun()')}
      ${mRow('kategori','#5B21B6',_mkBg('#EDE9FE','91,33,182'),'Kategori',`${S.kat.length} kategori · auto-deteksi ${autoKatOn?'aktif':'off'}`,'showKat()')}
    </div>

    <div class="more-grp">
      ${mSec('Cloud &amp; Notifikasi')}
      ${mRow('user','#4338CA',_mkBg('#E0E7FF','67,56,202'),'Akun &amp; Room Keluarga',accSub,'accountRowTap()',accRight)}
      ${mRow('cloud','#5B21B6',_mkBg('#EDE9FE','91,33,182'),'Sinkronisasi Multi-HP',cloudSub,'showCloudSetup()',cloudRight)}
      ${mRow('bell','#D97706',_mkBg('#FEF3C7','217,119,6'),'Notifikasi Transaksi',pushSub,'ukpPushToggle()',pushRight)}
    </div>

    <div class="more-grp">
      ${mSec('Sistem &amp; Pencadangan')}
      ${mRow('backup','#065F46',_mkBg('#D1FAE5','6,95,70'),'Backup &amp; Restore',backupSub,'showBackupCenter()',backupRight)}
      ${mRow('export','#1565C0',_mkBg('#DBEAFE','21,101,192'),'Export Excel','Unduh laporan transaksi (.xlsx)','openExportMenu()')}
      ${!_isStandaloneMode()?mRow('install','#2563EB',_mkBg('#DBEAFE','37,99,235'),'Pasang Aplikasi (PWA)','Akses offline cepat dari layar utama','triggerInstall()',mStatus('Offline','info')):''}
      ${mRow('settings','#B45309',_mkBg('#FEF3C7','180,83,9'),'Pengaturan Lengkap','PIN, tema, mata uang &amp; keamanan','showSetting()')}
    </div>
  </div>

  <div class="more-footer">UangKu Pro ${APP_VERSION} · Family Finance App</div>`;
}

// ── CICILAN / KPR TRACKER ──
function showCicilan(){
  const sh=document.getElementById('genSheet');
  const cicilans=S.hutang.filter(h=>h.tipeDetail==='cicilan');
  let h=`<div class="sheet-handle"></div>
  <div style="display:flex;align-items:center;gap:10px;margin-bottom:16px">
    <button type="button" class="sheet-back-btn" aria-label="Tutup" onclick="closeSheet('ovGen')">‹</button>
    <div class="sheet-title" style="margin-bottom:0;display:flex;align-items:center;gap:8px"><svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="var(--p)" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round"><use href="#ico-cicilan"/></svg>Tracker Cicilan &amp; KPR</div>
  </div>`;
  if(!cicilans.length){
    h+=`<div style="text-align:center;padding:28px 20px;color:var(--txt3)">
      <div style="font-size:44px;margin-bottom:10px">🏦</div>
      <div style="font-size:14px;font-weight:600;color:var(--txt2);margin-bottom:4px">Belum ada cicilan</div>
      <div style="font-size:12px">Tambahkan KPR, kredit motor, atau pinjaman lainnya</div>
    </div>`;
  }
  cicilans.forEach(c=>{
    const sudahBayar=(c.jumlah-c.sisa);
    const pct=c.jumlah>0?Math.min(100,Math.round((sudahBayar/c.jumlah)*100)):0;
    const sisaBulan=c.cicilan>0?Math.ceil(c.sisa/c.cicilan):0;
    const tglEst=addMonthSafe(new Date(),sisaBulan); // FIX Bug#6: estimasi bulan aman
    const estStr=sisaBulan>0?tglEst.toLocaleDateString('id-ID',{month:'short',year:'numeric'}):'Lunas';
    h+=`<div style="background:var(--surf);border:1.5px solid ${pct>=100?'var(--inc)':'var(--bdr)'};border-radius:14px;padding:14px;margin-bottom:12px;box-shadow:var(--sh)">
      <div style="display:flex;align-items:center;gap:10px;margin-bottom:11px">
        <div style="width:42px;height:42px;border-radius:12px;background:var(--surf3);display:flex;align-items:center;justify-content:center;font-size:20px;flex-shrink:0">${c.ico||'🏦'}</div>
        <div style="flex:1">
          <div style="font-size:14px;font-weight:700;color:var(--txt)">${esc(c.nama)}</div>
          <div style="font-size:12px;color:var(--txt3)">${esc(c.pihak||'')} · ${c.cicilan?rps(c.cicilan)+'/bln':''}</div>
        </div>
        <div style="text-align:right">
          <div style="font-size:13px;font-weight:800;color:var(--exp)">${rps(c.sisa)}</div>
          <div style="font-size:12px;color:var(--txt3)">sisa</div>
        </div>
      </div>
      <div style="height:8px;background:var(--bdr);border-radius:8px;overflow:hidden;margin-bottom:8px">
        <div style="height:100%;width:${pct}%;background:linear-gradient(90deg,var(--p),var(--inc));border-radius:8px;transition:width .7s"></div>
      </div>
      <div style="display:grid;grid-template-columns:1fr 1fr 1fr;gap:6px;margin-bottom:10px">
        <div style="background:var(--surf2);border-radius:9px;padding:8px;text-align:center">
          <div style="font-size:12px;color:var(--txt3);font-weight:700;text-transform:uppercase">Total</div>
          <div style="font-size:12px;font-weight:800;color:var(--txt)">${rps(c.jumlah)}</div>
        </div>
        <div style="background:var(--surf2);border-radius:9px;padding:8px;text-align:center">
          <div style="font-size:12px;color:var(--txt3);font-weight:700;text-transform:uppercase">Lunas</div>
          <div style="font-size:12px;font-weight:800;color:var(--inc)">${pct}%</div>
        </div>
        <div style="background:var(--surf2);border-radius:9px;padding:8px;text-align:center">
          <div style="font-size:12px;color:var(--txt3);font-weight:700;text-transform:uppercase">Est. Selesai</div>
          <div style="font-size:12px;font-weight:800;color:var(--p)">${estStr}</div>
        </div>
      </div>
      ${c.sisa>0?`<div style="display:flex;gap:7px">
        <button onclick="bayarHutang(${_jsArg(c.id)})" style="flex:2;padding:9px;background:linear-gradient(135deg,var(--p),var(--p2));color:#fff;border:none;border-radius:10px;font-size:12px;font-weight:700;cursor:pointer">💳 Bayar Cicilan</button>
        <button onclick="delHutang(${_jsArg(c.id)})" style="flex:1;padding:9px;background:var(--surf2);color:var(--txt3);border:1px solid var(--bdr);border-radius:10px;font-size:12px;cursor:pointer">🗑 Hapus</button>
      </div>`:`<div class="ukp-box-inc" style="border-radius:9px;padding:9px;text-align:center;font-size:12px;font-weight:700">🎉 Cicilan Lunas!</div>`}
    </div>`;
  });
  h+=`<button onclick="openAddCicilan()" style="width:100%;padding:13px;background:linear-gradient(135deg,var(--p),var(--p2));color:#fff;border:none;border-radius:13px;font-size:14px;font-weight:700;cursor:pointer;font-family:inherit;margin-top:4px">+ Tambah Cicilan / KPR</button>`;
  sh.innerHTML=h;openSheet('ovGen');
}
function openAddCicilan(){
  const sh=document.getElementById('genSheet');
  const sym=getCurrencyCfg().sym;
  const icoOpts=[{v:'🏠',l:'KPR / Rumah'},{v:'🚗',l:'Kredit Motor/Mobil'},{v:'📱',l:'Kredit HP'},{v:'🏋️',l:'Pinjaman Bank'},{v:'💳',l:'Kartu Kredit'},{v:'🏦',l:'Lainnya'}];
  sh.innerHTML=`<div class="sheet-handle"></div>
  <div class="sheet-title">+ Tambah Cicilan / KPR</div>
  <div style="display:grid;grid-template-columns:repeat(3,1fr);gap:8px;margin-bottom:14px">
    ${icoOpts.map(o=>`<div onclick="selCicilanIco('${o.v}',this)" data-ico="${o.v}" style="padding:10px 6px;border-radius:11px;border:2px solid var(--bdr);background:var(--surf2);cursor:pointer;text-align:center;transition:all .15s">
      <div style="font-size:20px">${o.v}</div>
      <div style="font-size:12px;font-weight:700;color:var(--txt2);margin-top:3px">${o.l}</div>
    </div>`).join('')}
  </div>
  <input type="hidden" id="cIco" value="🏦">
  <div class="fld"><label>Nama Cicilan</label><input id="cNama" placeholder="cth: KPR BTN, Kredit Motor Honda..." style="width:100%;padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div>
  <div class="fld"><label>Bank / Leasing / Pemberi Pinjaman</label><input id="cPihak" placeholder="cth: BTN, FIF, Bank Mandiri..." style="width:100%;padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div>
  <div style="display:grid;grid-template-columns:1fr 1fr;gap:10px">
    <div class="fld"><label>Total Pinjaman (${sym})</label><input id="cTotal" type="text" placeholder="0" inputmode="decimal" oninput="formatRupiahInput(this)" style="width:100%;padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div>
    <div class="fld"><label>Cicilan / Bulan (${sym})</label><input id="cCicilan" type="text" placeholder="0" inputmode="decimal" oninput="formatRupiahInput(this)" style="width:100%;padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div>
  </div>
  <div class="fld"><label>Sisa Hutang Saat Ini (${sym}) <span style="font-size:12px;color:var(--txt3)">— jika sudah berjalan</span></label><input id="cSisa" type="text" placeholder="Kosongkan jika belum mulai" inputmode="decimal" oninput="formatRupiahInput(this)" style="width:100%;padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div>
  <div style="display:grid;grid-template-columns:1fr 2fr;gap:9px;margin-top:4px">
    <button class="btn btn-g" onclick="closeSheet('ovGen')">Batal</button>
    <button class="btn btn-p" onclick="saveAddCicilan()">✓ Simpan Cicilan</button>
  </div>`;
  openSheet('ovGen');
}
function selCicilanIco(ico,el){
  document.getElementById('cIco').value=ico;
  el.closest('div').querySelectorAll('[data-ico]').forEach(d=>{
    d.style.borderColor=d.dataset.ico===ico?'var(--p)':'var(--bdr)';
    d.style.background=d.dataset.ico===ico?'var(--surf3)':'var(--surf2)';
  });
}
function saveAddCicilan(){
  const nama=document.getElementById('cNama').value.trim();
  const pihak=document.getElementById('cPihak').value.trim();
  const total=parseRupiahInput(document.getElementById('cTotal'));
  const cicilan=parseRupiahInput(document.getElementById('cCicilan'));
  const sisaInput=document.getElementById('cSisa').value.trim();
  const sisa=sisaInput?parseRupiahInput(document.getElementById('cSisa')):total;
  const ico=document.getElementById('cIco').value||'🏦';
  if(!nama||!total){toast('Lengkapi nama dan total pinjaman');return;}
  const newC={id:luid(),tipe:'hutang',tipeDetail:'cicilan',ico,nama,pihak,jumlah:total,sisa,cicilan,jatuhTempo:'',tgl:today(),bayar:[]};
  S.hutang.push(newC);

  // T3-13: Auto-generate tagihan bulanan pertama
  if(cicilan>0){
    const tglNext=addMonthSafe(new Date(),1);
    S.tagihan.push({
      id:luid(),nama:`Cicilan: ${nama}`,jumlah:cicilan,
      tgl:tglNext.toLocalISODate(),
      emoji:ico,lunas:false,ulang:'Bulanan',berulang:true,intervalBulan:1,
      _cicilanId:newC.id,updatedAt:new Date().toISOString()
    });
    LS.s('tagihan',S.tagihan);
  }

  LS.s('hutang',S.hutang);
  closeSheet('ovGen');showCicilan();
  toast('✓ Cicilan ditambahkan\n📅 Tagihan bulanan otomatis dibuat');
}

function changeAutoLock(){
  const sh=document.getElementById('genSheet');
  const opts=[{v:'1',l:'1 menit'},{v:'5',l:'5 menit'},{v:'10',l:'10 menit'},{v:'30',l:'30 menit'},{v:'off',l:'Nonaktif'}];
  const cur=S.config.autoLock||'5';
  let rows='';
  opts.forEach(function(o){
    var sel=o.v===cur;
    var bdr=sel?'var(--p)':'var(--bdr)';
    var bg=sel?'var(--surf3)':'var(--surf2)';
    var clr=sel?'var(--p)':'var(--txt)';
    var chk=sel?'<span style="color:var(--p);font-weight:800">&#x2713;</span>':'';
    rows+='<div onclick="setAutoLock(&quot;'+o.v+'&quot;)" style="display:flex;align-items:center;justify-content:space-between;padding:13px 14px;border-radius:12px;border:2px solid '+bdr+';background:'+bg+';margin-bottom:8px;cursor:pointer"><span style="font-size:14px;font-weight:600;color:'+clr+'">'+o.l+'</span>'+chk+'</div>';
  });
  sh.innerHTML='<div class="sheet-handle"></div><div class="sheet-title">&#x23F1;&#xFE0F; Auto-Lock</div><div style="font-size:13px;color:var(--txt2);margin-bottom:14px">Kunci otomatis setelah tidak aktif selama:</div>'+rows+'<button class="btn btn-g" onclick="closeSheet(&quot;ovGen&quot;)" style="margin-top:8px;width:100%">Tutup</button>';
  openSheet('ovGen');
}
function setAutoLock(v){
  S.config.autoLock=v;
  // Save config without triggering cloud push for config
  try{localStorage.setItem('ukp_cfg',JSON.stringify(S.config));}catch(e){}
  closeSheet('ovGen');
  showSetting();
  toast('Auto-lock diatur: '+(v==='off'?'Nonaktif':v+' menit'));
  resetAutoLock();
}


// ════════════════════════════════════════════════════════════
// ── KALENDER KEUANGAN ──
// ════════════════════════════════════════════════════════════
let kalM=new Date().getMonth(), kalY=new Date().getFullYear(), kalSelDay=null;
const DAY_NAMES=['Sen','Sel','Rab','Kam','Jum','Sab','Min'];
const MONTH_NAMES=['Januari','Februari','Maret','April','Mei','Juni','Juli','Agustus','September','Oktober','November','Desember'];

function renderKal(){
  const top=document.getElementById('kalTop');
  const detail=document.getElementById('kalDetail');
  if(!top||!detail)return;
  const now=new Date();
  const isToday=(d)=>d.getDate()===now.getDate()&&d.getMonth()===now.getMonth()&&d.getFullYear()===now.getFullYear();
  const isSelected=(d)=>kalSelDay&&d.getDate()===kalSelDay.d&&d.getMonth()===kalSelDay.m&&d.getFullYear()===kalSelDay.y;
  // Build day map for this month
  const dayMap={};
  S.txs.forEach(tx=>{
    if(!tx.tgl)return;
    const dt=new Date(tx.tgl+'T00:00:00');
    if(dt.getMonth()===kalM&&dt.getFullYear()===kalY){
      const k=dt.getDate();
      if(!dayMap[k])dayMap[k]={inc:0,exp:0,tab:0,txs:[]};
      if(tx.subTipe==='pindah'||tx.subTipe==='mutasi'){/* transfer bukan arus kas */}
      else if(tx.tipe==='pemasukan')dayMap[k].inc+=(+tx.jumlah||0);
      else if(tx.tipe==='pengeluaran'){if(tx.subTipe==='tabungan')dayMap[k].tab+=(+tx.jumlah||0);else dayMap[k].exp+=(+tx.jumlah||0);}
      dayMap[k].txs.push(tx);
    }
  });
  // Calendar grid
  const firstDay=new Date(kalY,kalM,1).getDay(); // 0=Sun
  const daysInMonth=new Date(kalY,kalM+1,0).getDate();
  const startOffset=firstDay===0?6:firstDay-1; // Mon=0
  let calHtml='<div class="cal-grid">';
  DAY_NAMES.forEach((d,i)=>{
    calHtml+='<div class="cal-day-hdr'+(i>=5?' sat':'')+'">'+d+'</div>';
  });
  // Previous month days
  const prevDays=new Date(kalY,kalM,0).getDate();
  for(let i=startOffset-1;i>=0;i--){
    calHtml+='<div class="cal-cell other-month"><div class="cal-dn">'+(prevDays-i)+'</div></div>';
  }
  // Current month days
  for(let d=1;d<=daysInMonth;d++){
    const dt=new Date(kalY,kalM,d);
    const dm=dayMap[d];
    const todayCls=isToday(dt)?'today':'';
    const selCls=isSelected(dt)?'selected':'';
    const net=dm?netOf(dm):0;
    let dotsHtml='';
    if(dm){
      if(dm.inc>0)dotsHtml+='<div class="cal-dot inc"></div>';
      if(dm.exp>0||dm.tab>0)dotsHtml+='<div class="cal-dot exp"></div>';
    }
    const symPrefix=getCurrencyCfg().sym+'\u00A0';
    const amtHtml=dm&&(dm.inc>0||dm.exp>0||dm.tab>0)?
      '<div class="cal-amt '+(net>=0?'pos':'neg')+'">'+(net>=0?'+':'')+rps(net).replace(symPrefix,'').replace(getCurrencyCfg().sym+' ','')+'</div>':'';
    calHtml+='<div class="cal-cell '+todayCls+' '+selCls+'" onclick="kalSelDate('+d+')">'
      +'<div class="cal-dn">'+d+'</div>'
      +'<div class="cal-dots">'+dotsHtml+'</div>'
      +amtHtml
      +'</div>';
  }
  // Next month filler
  const totalCells=Math.ceil((startOffset+daysInMonth)/7)*7;
  for(let d=1;d<=totalCells-(startOffset+daysInMonth);d++){
    calHtml+='<div class="cal-cell other-month"><div class="cal-dn">'+d+'</div></div>';
  }
  calHtml+='</div>';
  // Nav + grid
  top.innerHTML='<div class="inner-hdr"><button type="button" class="inner-back" onclick="_backFromSubPane()">&lsaquo; Kembali</button><div class="inner-tit">📅 Kalender Keuangan</div></div>'
    +'<div class="cal-nav">'
    +'<button class="cal-nav-btn tgt44" aria-label="Bulan sebelumnya" onclick="kalChM(-1)">&#x2039;</button>'
    +'<div class="cal-month">'+MONTH_NAMES[kalM]+' '+kalY+'</div>'
    +'<button class="cal-nav-btn tgt44" aria-label="Bulan berikutnya" onclick="kalChM(1)">&#x203A;</button>'
    +'</div>'
    +calHtml;
  // Detail panel
  renderKalDetail();
}
function kalChM(d){kalM+=d;if(kalM<0){kalM=11;kalY--;}if(kalM>11){kalM=0;kalY++;}kalSelDay=null;renderKal();}
function kalSelDate(d){
  if(kalSelDay&&kalSelDay.d===d&&kalSelDay.m===kalM&&kalSelDay.y===kalY){kalSelDay=null;}
  else{kalSelDay={d,m:kalM,y:kalY};}
  renderKal();
}
function renderKalDetail(){
  const detail=document.getElementById('kalDetail');
  if(!detail)return;
  if(!kalSelDay){
    // Show month summary
    const txsThisM=S.txs.filter(t=>{if(!t.tgl)return false;const dt=new Date(t.tgl+'T00:00:00');return dt.getMonth()===kalM&&dt.getFullYear()===kalY;});
    const _kc=calcS(txsThisM);const inc=_kc.inc,exp=_kc.exp,tabK=_kc.tab||0,sisaK=netOf(_kc);
detail.innerHTML='<div class="cal-detail">'
      +'<div class="cal-det-date">Ringkasan '+MONTH_NAMES[kalM]+' '+kalY+'</div>'
      +'<div class="cal-det-row"><span style="color:var(--txt2)">&#x25B2; Pemasukan</span><span style="font-weight:800;color:var(--inc)">'+rps(inc)+'</span></div>'
      +'<div class="cal-det-row"><span style="color:var(--txt2)">&#x25BC; Pengeluaran</span><span style="font-weight:800;color:var(--exp)">'+rps(exp)+'</span></div>'
      +'<div class="cal-det-row"><span style="color:var(--txt2)">&#x1F3AF; Ditabung</span><span style="font-weight:800;color:var(--gold2)">'+rps(tabK)+'</span></div>'
+'<div class="cal-det-row"><span style="color:var(--txt2)">Sisa</span><span style="font-weight:800;color:'+(sisaK>=0?'var(--inc)':'var(--exp)')+'">'+(sisaK>=0?'+':'')+rps(sisaK)+'</span></div>'
      +'<div style="font-size:12px;color:var(--txt3);text-align:center;margin-top:10px">Tap tanggal untuk lihat detail transaksi</div>'
      +'</div>';
    return;
  }
  const {d,m,y}=kalSelDay;
  const dayNames=['Minggu','Senin','Selasa','Rabu','Kamis','Jumat','Sabtu'];
  const dayName=dayNames[new Date(y,m,d).getDay()];
  const tglStr=y+'-'+String(m+1).padStart(2,'0')+'-'+String(d).padStart(2,'0');
  const txs=S.txs.filter(t=>t.tgl===tglStr&&t.subTipe!=='pindah'&&t.subTipe!=='mutasi');
  const _dc=calcS(txs);const inc=_dc.inc,exp=_dc.exp,tabDay=_dc.tab||0;
  let h='<div class="cal-detail">'
    +'<div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:10px">'
    +'<div class="cal-det-date">'+dayName+' '+d+'/'+String(m+1).padStart(2,'0')+'/'+String(y).slice(2)+'</div>'
    +'<div style="font-size:12px;font-weight:700;color:var(--txt3)">'+txs.length+' transaksi</div>'
    +'</div>'
    +'<div style="display:grid;grid-template-columns:1fr 1fr 1fr;gap:8px;margin-bottom:10px">'
    +'<div class="ukp-chip-inc" style="border-radius:10px;padding:8px;text-align:center"><div style="font-size:12px;font-weight:700;text-transform:uppercase">Masuk</div><div style="font-size:14px;font-weight:800">'+rps(inc)+'</div></div>'
    +'<div class="ukp-chip-exp" style="border-radius:10px;padding:8px;text-align:center"><div style="font-size:12px;font-weight:700;text-transform:uppercase">Keluar</div><div style="font-size:14px;font-weight:800">'+rps(exp)+'</div></div>'
    +'<div class="ukp-chip-warn" style="border-radius:10px;padding:8px;text-align:center"><div style="font-size:12px;font-weight:700;text-transform:uppercase">Ditabung</div><div style="font-size:14px;font-weight:800">'+rps(tabDay)+'</div></div>'
    +'</div>';
  if(!txs.length){
    h+='<div style="text-align:center;padding:16px;color:var(--txt3);font-size:13px">Tidak ada transaksi</div>';
  } else {
    txs.sort((a,b)=>((+b.jumlah||0)-(+a.jumlah||0)));
    txs.forEach(t=>{
      const isInc=t.tipe==='pemasukan';
      h+='<div class="cal-det-row" onclick="openEdit('+_jsArg(t.id)+')">'
        +'<div style="display:flex;align-items:center;gap:8px">'
        +'<div class="'+(isInc?'ukp-chip-inc':'ukp-chip-exp')+'" style="width:28px;height:28px;border-radius:8px;display:flex;align-items:center;justify-content:center;font-size:13px">'+ki(t.kat)+'</div>'
        +'<div><div style="font-size:12px;font-weight:700;color:var(--txt)">'+esc(t.desk||'-')+'</div>'
        +'<div style="font-size:12px;color:var(--txt3)">'+esc(kn(t.kat))+'</div></div>'
        +'</div>'
        +'<div style="font-weight:800;font-size:13px;color:'+(isInc?'var(--inc)':'var(--exp)')+'">'+rps(t.jumlah)+'</div>'
        +'</div>';
    });
  }
  h+='<button onclick="openAdd(\''+tglStr+'\')" style="width:100%;margin-top:10px;padding:10px;background:linear-gradient(135deg,var(--p),var(--p2));color:#fff;border:none;border-radius:11px;font-size:13px;font-weight:700;cursor:pointer;font-family:inherit">+ Catat Transaksi ('+d+'/'+(m+1)+')</button>';
  h+='</div>';
  detail.innerHTML=h;
}

// ════════════════════════════════════════════════════════════
// ── ASET & KEKAYAAN ──
// ════════════════════════════════════════════════════════════
const ASET_TYPES=[
  {id:'emas',label:'Emas',ico:'🥇',clr:'#C6A300',bg:'rgba(245,166,35,.15)',unit:'gram',harga_unit:1650000},
  {id:'properti',label:'Properti',ico:'🏠',clr:'#5B4FE8',bg:'rgba(108,92,231,.15)',unit:'unit',harga_unit:0},
  {id:'kendaraan',label:'Kendaraan',ico:'🚗',clr:'#E17055',bg:'rgba(225,112,85,.15)',unit:'unit',harga_unit:0},
  {id:'saham',label:'Saham/Reksa Dana',ico:'📈',clr:'#00B894',bg:'rgba(0,184,148,.15)',unit:'lembar',harga_unit:0},
  {id:'tabungan_bank',label:'Tabungan Bank',ico:'🏦',clr:'#3498DB',bg:'rgba(52,152,219,.15)',unit:'nominal',harga_unit:1},
  {id:'crypto',label:'Kripto',ico:'₿',clr:'#F39C12',bg:'rgba(243,156,18,.15)',unit:'koin',harga_unit:0},
  {id:'lainnya',label:'Aset Lainnya',ico:'💼',clr:'#9B59B6',bg:'rgba(155,89,182,.15)',unit:'unit',harga_unit:0},
];

function showAsetPage(){
  _resetMoreScroll();
  const totalAset=hitungTotalAset();
  const totalSaldo=S.akun.reduce((s,a)=>s+hitungSaldoEfektif(a.id),0);
  const totalHutang=S.hutang.filter(h=>h.tipe==='hutang').reduce((s,h)=>s+h.sisa,0);
  const netWorth=totalAset+totalSaldo-totalHutang;
  const asetPerTipe={};
  S.aset.forEach(a=>{const v=hitungNilaiAset(a);asetPerTipe[a.tipe]=(asetPerTipe[a.tipe]||0)+v;});
  let h='<div class="inner"><div class="inner-hdr"><button type="button" class="inner-back" onclick="renderMore()">&#x2039; Kembali</button><div class="inner-tit"><svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round"><use href="#ico-aset"/></svg>Aset &amp; Kekayaan</div></div>';

  // T3-16: Net Worth banner (dipindah dari beranda)
  h+=renderNetWorthBanner();

  // Search bar untuk aset
  h+='<div style="padding:0 14px 10px"><input id="asetSrch" placeholder="🔍 Cari nama aset..." oninput="filterAsetList()" style="width:100%;padding:10px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:13px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div>';
  // Summary
  h+='<div class="aset-summary">'
    +'<div class="as-lbl">Total Kekayaan Bersih</div>'
    +'<div class="as-val">'+rps(totalAset)+'</div>'
    +'<div class="as-grid">';
  const emasAset=S.aset.filter(a=>a.tipe==='emas');
  const totalEmas=emasAset.reduce((s,a)=>s+(+a.qty||0),0);
  const nilaiEmas=emasAset.reduce((s,a)=>s+hitungNilaiAset(a),0);
  h+='<div class="as-item"><div class="as-it-lbl">&#x1F947; Emas</div><div class="as-it-val">'+totalEmas.toFixed(2)+' gr</div></div>';
  h+='<div class="as-item"><div class="as-it-lbl">&#x1F3E6; Properti & Lain</div><div class="as-it-val">'+S.aset.filter(a=>a.tipe!=='emas').length+' item</div></div>';
  h+='</div></div>';
  // Group by type
  const hasAny=S.aset.length>0;
  if(!hasAny){
    h+='<div class="empty"><div class="empty-ico">&#x1F4B0;</div><div class="empty-txt">Belum ada aset tercatat</div><div class="empty-sub">Tambahkan emas, properti, atau aset lainnya</div><button class="empty-btn" onclick="openAddAset()">+ Tambah Aset</button></div>';
  } else {
    ASET_TYPES.forEach(tipe=>{
      const items=S.aset.filter(a=>a.tipe===tipe.id);
      if(!items.length)return;
      h+='<div class="sh"><span class="st">'+tipe.ico+' '+tipe.label+'</span></div>';
      items.forEach(a=>{
        const nilai=hitungNilaiAset(a);
        const asetDef=ASET_TYPES.find(t=>t.id===a.tipe)||ASET_TYPES[6];
        h+='<div class="aset-card" data-nama="'+esc(a.nama.toLowerCase())+'">'
          +'<div class="aset-hdr">'
          +'<div class="aset-ico" style="background:'+asetDef.bg+'">'+asetDef.ico+'</div>'
          +'<div style="flex:1"><div class="aset-tit">'+esc(a.nama)+'</div>'
          +'<div class="aset-sub">'+esc(a.tempat||'Dipegang sendiri')+'</div></div>'
          +'<button type="button" class="tgt-act" onclick="delAset('+_jsArg(a.id)+')" aria-label="Hapus aset '+esc(a.nama)+'" style="background:none;border:none;color:var(--txt3);font-size:16px">&#x2715;</button>'
          +'</div>'
          +'<div class="aset-body">'
          +'<div class="aset-row">';
        if(a.tipe==='emas'){
          h+='<div class="aset-n"><div class="aset-n-lbl">Berat</div><div class="aset-n-val">'+(+a.qty||0).toFixed(2)+'g</div></div>';
          h+='<div class="aset-n"><div class="aset-n-lbl">Harga/gr</div><div class="aset-n-val">'+rps(a.harga_unit||0)+'</div></div>';
          h+='<div class="aset-n"><div class="aset-n-lbl">Total Nilai</div><div class="aset-n-val" style="color:var(--p)">'+rps(nilai)+'</div></div>';
        } else {
          h+='<div class="aset-n"><div class="aset-n-lbl">Jumlah</div><div class="aset-n-val">'+(+a.qty||1)+'</div></div>';
          h+='<div class="aset-n"><div class="aset-n-lbl">Nilai Unit</div><div class="aset-n-val">'+rps(a.harga_unit||0)+'</div></div>';
          h+='<div class="aset-n"><div class="aset-n-lbl">Total Nilai</div><div class="aset-n-val" style="color:var(--p)">'+rps(nilai)+'</div></div>';
        }
        h+='</div>';
        if(a.catatan)h+='<div style="font-size:12px;color:var(--txt3);margin-top:4px">📝 '+esc(a.catatan)+'</div>';
        h+='<div style="display:flex;gap:7px;margin-top:10px">'
          +'<button onclick="openEditAset('+_jsArg(a.id)+')" style="flex:1;padding:8px;background:var(--p);color:#fff;border:none;border-radius:9px;font-size:12px;font-weight:700;cursor:pointer;font-family:inherit">&#x270F;&#xFE0F; Edit</button>'
          +'<button onclick="updateHargaAset('+_jsArg(a.id)+')" style="flex:1;padding:8px;background:var(--surf2);color:var(--txt2);border:1px solid var(--bdr);border-radius:9px;font-size:12px;cursor:pointer;font-family:inherit">&#x1F4B9; Update Harga</button>'
          +'</div>'
          +'</div>'
          +'</div>';
      });
    });
    h+='<button onclick="openAddAset()" style="margin:4px 14px;width:calc(100% - 28px);padding:13px;background:linear-gradient(135deg,var(--p),var(--p2));color:#fff;border:none;border-radius:13px;font-size:14px;font-weight:700;cursor:pointer;font-family:inherit">+ Tambah Aset</button>';
  }
  h+='</div>';
  document.getElementById('moreBody').innerHTML=h;
}

function filterAsetList(){
  const q=(document.getElementById('asetSrch')?.value||'').toLowerCase();
  document.querySelectorAll('.aset-card').forEach(card=>{
    card.style.display=(!q||card.dataset.nama?.includes(q))?'block':'none';
  });
}

function hitungNilaiAset(a){return _hitungNilaiAsetPure(a);}
function hitungTotalAset(){return _hitungTotalAsetPure(S.aset);}

function openAddAset(){
  const sh=document.getElementById('genSheet');
  const sym=getCurrencyCfg().sym;
  sh.innerHTML='<div class="sheet-handle"></div>'
    +'<div class="sheet-title">&#x1F4B0; Tambah Aset</div>'
    +'<div class="fld"><label>Jenis Aset</label>'
    +'<select id="aTipeAset" onchange="onAsetTipeChange()" style="width:100%;padding:12px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit;-webkit-appearance:none">'
    +ASET_TYPES.map(t=>'<option value="'+t.id+'">'+t.ico+' '+t.label+'</option>').join('')
    +'</select></div>'
    +'<div class="fld"><label>Nama Aset</label><input id="aNamaAset" placeholder="cth: Emas Antam LM, Tanah Bandung..." style="width:100%;padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div>'
    +'<div class="fld"><label>Disimpan di / Tempat</label><input id="aTempatAset" placeholder="cth: Pegadaian, Bank BCA, Dipegang sendiri..." style="width:100%;padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div>'
    +'<div style="display:grid;grid-template-columns:1fr 1fr;gap:10px">'
    +'<div class="fld"><label id="aQtyLbl">Jumlah / Berat (gr)</label><input id="aQtyAset" type="text" placeholder="0" inputmode="decimal" oninput="formatDecimalInput(this)" style="width:100%;padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div>'
    +'<div class="fld"><label id="aHargaLbl">Harga / gram ('+sym+')</label><input id="aHargaAset" type="text" placeholder="0" inputmode="decimal" oninput="formatRupiahInput(this)" style="width:100%;padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div>'
    +'</div>'
    +'<div id="aHargaHint" class="ukp-box-warn" style="border-radius:10px;padding:9px 12px;font-size:12px;margin-bottom:12px">&#x1F947; Emas: Harga LM Antam saat ini sekitar Rp 1.600.000 - 1.700.000/gram</div>'
    +'<div class="fld"><label>Catatan (opsional)</label><textarea id="aCatatanAset" placeholder="Tambahan info..." style="width:100%;padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit;height:60px;resize:none"></textarea></div>'
    +'<div style="display:grid;grid-template-columns:1fr 2fr;gap:9px;margin-top:6px">'
    +'<button class="btn btn-g" onclick="closeSheet(&quot;ovGen&quot;)">Batal</button>'
    +'<button class="btn btn-p" onclick="saveAset(false)">&#x2713; Simpan Aset</button>'
    +'</div>';
  openSheet('ovGen');
}

function onAsetTipeChange(){
  const v=document.getElementById('aTipeAset').value;
  const hint=document.getElementById('aHargaHint');
  const qLbl=document.getElementById('aQtyLbl');
  const hLbl=document.getElementById('aHargaLbl');
  const sym=getCurrencyCfg().sym;
  if(v==='emas'){if(hint)hint.style.display='block';if(qLbl)qLbl.textContent='Berat (gram)';if(hLbl)hLbl.textContent='Harga / gram ('+sym+')';}
  else if(v==='tabungan_bank'){if(hint)hint.style.display='none';if(qLbl)qLbl.textContent='Nominal ('+sym+')';if(hLbl)hLbl.textContent='(biarkan kosong / 1)';}
  else{if(hint)hint.style.display='none';if(qLbl)qLbl.textContent='Jumlah / Unit';if(hLbl)hLbl.textContent='Nilai per unit ('+sym+')';}
}

function saveAset(isEdit,id){
  const tipe=document.getElementById('aTipeAset').value;
  const nama=document.getElementById('aNamaAset').value.trim();
  const tempat=document.getElementById('aTempatAset').value.trim();
  const qty=parseDecimalInput(document.getElementById('aQtyAset'));
  const harga_unit=parseRupiahInput(document.getElementById('aHargaAset'))||1;
  const catatan=document.getElementById('aCatatanAset').value.trim();
  if(!nama){toast('Masukkan nama aset');return;}
  if(!qty){toast('Masukkan jumlah/berat');return;}
  if(isEdit){
    const existing=S.aset.find(a=>_sameId(a.id,id));
    if(existing){Object.assign(existing,{tipe,nama,tempat,qty,harga_unit,catatan,updatedAt:Date.now()});}
  } else {
    S.aset.push({id:luid(),tipe,nama,tempat,qty,harga_unit,catatan,tglBeli:today(),updatedAt:Date.now()});
  }
  LS.s('aset',S.aset);
  closeSheet('ovGen');
  showAsetPage();
  toast('&#x1F4B0; Aset berhasil disimpan');
}

function openEditAset(id){
  const a=S.aset.find(x=>_sameId(x.id,id));if(!a)return;
  const sh=document.getElementById('genSheet');
  const sym=getCurrencyCfg().sym;
  const qtyVal=(+a.qty||0)?String(+a.qty).replace('.',','):'0';
  sh.innerHTML='<div class="sheet-handle"></div>'
    +'<div class="sheet-title">&#x270F;&#xFE0F; Edit Aset</div>'
    +'<div class="fld"><label>Jenis Aset</label>'
    +'<select id="aTipeAset" onchange="onAsetTipeChange()" style="width:100%;padding:12px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit;-webkit-appearance:none">'
    +ASET_TYPES.map(t=>'<option value="'+t.id+'"'+(t.id===a.tipe?' selected':'')+'>'+t.ico+' '+t.label+'</option>').join('')
    +'</select></div>'
    +'<div class="fld"><label>Nama Aset</label><input id="aNamaAset" value="'+esc(a.nama)+'" style="width:100%;padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div>'
    +'<div class="fld"><label>Disimpan di</label><input id="aTempatAset" value="'+esc(a.tempat||'')+'" style="width:100%;padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div>'
    +'<div style="display:grid;grid-template-columns:1fr 1fr;gap:10px">'
    +'<div class="fld"><label id="aQtyLbl">Jumlah / Berat</label><input id="aQtyAset" type="text" value="'+esc(qtyVal)+'" inputmode="decimal" oninput="formatDecimalInput(this)" style="width:100%;padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div>'
    +'<div class="fld"><label id="aHargaLbl">Harga / unit ('+sym+')</label><input id="aHargaAset" type="text" value="'+esc(formatMoneyVal(+a.harga_unit||0))+'" inputmode="decimal" oninput="formatRupiahInput(this)" style="width:100%;padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div>'
    +'</div>'
    +'<div id="aHargaHint" style="display:none"></div>'
    +'<div class="fld"><label>Catatan</label><textarea id="aCatatanAset" style="width:100%;padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit;height:60px;resize:none">'+esc(a.catatan||'')+'</textarea></div>'
    +'<div style="display:grid;grid-template-columns:1fr 2fr;gap:9px;margin-top:6px">'
    +'<button class="btn btn-g" onclick="closeSheet(&quot;ovGen&quot;)">Batal</button>'
    +'<button class="btn btn-p" onclick="saveAset(true,'+_jsArg(a.id)+')">&#x2713; Simpan</button>'
    +'</div>';
  openSheet('ovGen');
}

function updateHargaAset(id){
  const a=S.aset.find(x=>_sameId(x.id,id));if(!a)return;
  const sh=document.getElementById('genSheet');
  const asetDef=ASET_TYPES.find(t=>t.id===a.tipe)||ASET_TYPES[6];
  const sym=getCurrencyCfg().sym;
  sh.innerHTML='<div class="sheet-handle"></div>'
    +'<div class="sheet-title">&#x1F4B9; Update Harga: '+esc(a.nama)+'</div>'
    +'<div style="background:var(--surf2);border-radius:12px;padding:12px;margin-bottom:14px">'
    +'<div style="font-size:12px;color:var(--txt3);margin-bottom:4px">Harga saat ini</div>'
    +'<div style="font-size:18px;font-weight:800;color:var(--txt)">'+rps(a.harga_unit||0)+' / '+(asetDef.unit||'unit')+'</div>'
    +'<div style="font-size:12px;color:var(--txt3);margin-top:2px">Total nilai: '+rps(hitungNilaiAset(a))+'</div>'
    +'</div>'
    +'<div class="fld"><label>Harga Baru ('+sym+' / '+esc(asetDef.unit||'unit')+')</label>'
    +'<input id="aHargaBaru" type="text" placeholder="'+esc(rps(a.harga_unit||0))+'" inputmode="decimal" oninput="formatRupiahInput(this)" style="width:100%;padding:11px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div>'
    +(a.tipe==='emas'?'<div class="ukp-box-warn" style="border-radius:10px;padding:9px;font-size:12px;margin-bottom:12px">&#x1F4F1; Cek harga emas terkini di: logammulia.com atau antam.com</div>':'')
    +'<div style="display:grid;grid-template-columns:1fr 2fr;gap:9px;margin-top:6px">'
    +'<button class="btn btn-g" onclick="closeSheet(&quot;ovGen&quot;)">Batal</button>'
    +'<button class="btn btn-p" onclick="doUpdateHargaAset('+_jsArg(a.id)+')">&#x1F4B9; Update Harga</button>'
    +'</div>';
  openSheet('ovGen');
}

function doUpdateHargaAset(id){
  const a=S.aset.find(x=>_sameId(x.id,id));if(!a)return;
  const harga=parseRupiahInput(document.getElementById('aHargaBaru'));
  if(!harga){toast('Masukkan harga baru');return;}
  const oldNilai=hitungNilaiAset(a);
  a.harga_unit=harga;
  a.updatedAt=Date.now();
  LS.s('aset',S.aset);
  closeSheet('ovGen');
  showAsetPage();
  const newNilai=hitungNilaiAset(a);
  const diff=newNilai-oldNilai;
  toast('&#x1F4B9; Harga diperbarui! '+(diff>=0?'&#x25B2; +':'&#x25BC; ')+rps(Math.abs(diff)));
}

function delAset(id){
  _confirm('Hapus aset ini?', ()=>{
  S.aset=S.aset.filter(a=>!_sameId(a.id,id));
  LS.s('aset',S.aset);
  showAsetPage();
  toast('Aset dihapus');
  },{},{ icon:'🏠', okLabel:'Hapus Aset', danger:true });
}

// ════════════════════════════════════════════════════════════
// ── NOTIFIKASI PUSH LOKAL (Web Notification API) ──
// ════════════════════════════════════════════════════════════
let _tagihanNotifTimer=null;

function requestNotifPermission(){
  if(!('Notification' in window))return Promise.resolve(false);
  if(Notification.permission==='granted')return Promise.resolve(true);
  return Notification.requestPermission().then(p=>p==='granted');
}

function sendLocalNotif(title, body, icon){
  if(!('Notification' in window)||Notification.permission!=='granted')return false;
  try{
    new Notification(title,{body,icon:icon||"data:image/svg+xml,<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 192 192'><rect width='192' height='192' rx='40' fill='%235B4FE8'/><text y='130' x='96' text-anchor='middle' font-size='110'>💰</text></svg>",tag:'uangku-'+Date.now(),renotify:true});
    return true;
  }catch(e){
    console.warn('Notif error:',e);
    return false;
  }
}

function _ensureTagihanNotifScheduler(){
  if(!('Notification' in window)||Notification.permission!=='granted')return;
  if(_tagihanNotifTimer)clearInterval(_tagihanNotifTimer);
  _tagihanNotifTimer=setInterval(checkTagihanNotif, 60*60*1000);
}

// Cek tagihan jatuh tempo dan kirim notifikasi lokal
function checkTagihanNotif(){
  if(!('Notification' in window)||Notification.permission!=='granted')return;
  const now=new Date();
  const today0=new Date(now.getFullYear(),now.getMonth(),now.getDate());
  const todayISO=today0.toLocalISODate();

  // Bersihkan key notifikasi tagihan dari hari-hari sebelumnya
  try{
    for(let i=localStorage.length-1;i>=0;i--){
      const k=localStorage.key(i);
      if(k&&k.startsWith('ukp_notif_')&&!k.endsWith('_'+todayISO)){
        localStorage.removeItem(k);
      }
    }
  }catch(e){}

  S.tagihan.filter(t=>!t.lunas).forEach(t=>{
    if(!t.tgl)return;
    const jt=_parseLocalDate(t.tgl);
    if(isNaN(jt.getTime()))return;
    const jt0=new Date(jt.getFullYear(),jt.getMonth(),jt.getDate());
    const diff=Math.round((jt0-today0)/86400000);
    const lastNotifKey='ukp_notif_'+t.id+'_'+todayISO;
    if(localStorage.getItem(lastNotifKey))return; // sudah notif hari ini
    if(diff===0){
      sendLocalNotif('📅 Tagihan Hari Ini!',t.nama+' - '+rps(t.jumlah)+' jatuh tempo hari ini');
      localStorage.setItem(lastNotifKey,'1');
    }else if(diff===1){
      sendLocalNotif('⚠️ Tagihan Besok',t.nama+' - '+rps(t.jumlah)+' jatuh tempo besok');
      localStorage.setItem(lastNotifKey,'1');
    }else if(diff<0&&diff>=-3){
      sendLocalNotif('🚨 Tagihan Terlambat!',t.nama+' - '+rps(t.jumlah)+' sudah '+Math.abs(diff)+' hari terlambat');
      localStorage.setItem(lastNotifKey,'1');
    }
  });
}

function setupTagihanNotif(){
  if(!('Notification' in window)){toast('Browser tidak mendukung notifikasi');return;}
  if(Notification.permission==='denied'){
    showNotifSetupSheet();
    return;
  }
  if(Notification.permission==='granted'){
    _ensureTagihanNotifScheduler();
    checkTagihanNotif();
    toast('🔔 Notifikasi tagihan sudah aktif!');
    return;
  }
  requestNotifPermission().then(ok=>{
    if(ok){
      toast('🔔 Notifikasi tagihan aktif!');
      checkTagihanNotif();
      _ensureTagihanNotifScheduler();
      if(document.getElementById('tagihanListContainer'))showTagihan();
    }else{
      toast('Notifikasi ditolak oleh browser');
      if(document.getElementById('tagihanListContainer'))showTagihan();
    }
  });
}

// ── NOTIF CENTER — klik lonceng di beranda ──
function showNotifCenter(){
  const items = getActiveNotifications();
  const np = 'Notification' in window ? Notification.permission : 'unsupported';
  const npTxt = np==='granted'
    ? '✅ Notifikasi browser aktif — tap untuk kelola'
    : np==='denied'
      ? '🚫 Diblokir browser — tap untuk cara mengaktifkan'
      : np==='unsupported'
        ? 'ℹ️ Pengingat dalam aplikasi aktif'
        : '🔕 Belum diizinkan — tap untuk aktifkan';

  const sh = document.getElementById('genSheet');
  sh.innerHTML = '<div class="sheet-handle"></div>'
    + '<div style="display:flex;align-items:center;justify-content:space-between;gap:10px;margin-bottom:4px">'
    + '<div class="sheet-title" style="margin-bottom:0;min-width:0">🔔 Notifikasi</div>'
    + '<button type="button" onclick="closeSheet(\'ovGen\')" style="font-size:12px;font-weight:700;color:var(--txt3);background:var(--surf2);border:1px solid var(--bdr);border-radius:9px;padding:6px 10px;cursor:pointer;flex-shrink:0;white-space:nowrap">✕ Tutup</button>'
    + '</div>'
    + '<div style="font-size:12px;color:var(--txt3);margin-bottom:12px">'+items.length+' notifikasi aktif</div>'
    + (items.length === 0
      ? '<div style="text-align:center;padding:32px 0"><div style="font-size:40px;margin-bottom:10px">✅</div><div style="font-size:13px;font-weight:700;color:var(--txt)">Semua beres!</div><div style="font-size:12px;color:var(--txt3);margin-top:4px">Tidak ada hal yang perlu perhatian</div></div>'
      : items.map(it=>'<button type="button" onclick="closeSheet(\'ovGen\');'+it.onclick+'" style="width:100%;text-align:left;font-family:inherit;display:flex;align-items:flex-start;gap:12px;background:var(--surf);border:1.5px solid '+(it.urgent?it.color:'var(--bdr2)')+';border-radius:13px;padding:13px;margin-bottom:8px;cursor:pointer;box-sizing:border-box;overflow:hidden">'
          + '<div style="width:38px;height:38px;border-radius:11px;background:var(--surf2);display:flex;align-items:center;justify-content:center;font-size:20px;flex-shrink:0">'+it.ico+'</div>'
          + '<div style="flex:1;min-width:0;overflow-wrap:anywhere"><div style="font-size:13px;font-weight:700;color:'+(it.urgent?it.color:'var(--txt)')+';margin-bottom:2px">'+it.title+'</div>'
          + '<div style="font-size:12px;color:var(--txt2)">'+it.body+'</div></div>'
          + '<span style="color:var(--txt3);font-size:16px;flex-shrink:0">›</span></button>').join('')
    )
    + '<button type="button" onclick="closeSheet(\'ovGen\');showNotifSetupSheet()" style="width:100%;text-align:left;font-family:inherit;margin-top:8px;padding:12px;background:var(--surf2);border:1px solid var(--bdr);border-radius:12px;display:flex;align-items:center;gap:10px;cursor:pointer;box-sizing:border-box;overflow:hidden">'
    + '<div style="font-size:22px;flex-shrink:0">'+(np==='granted'?'🔔':'🔕')+'</div>'
    + '<div style="flex:1;min-width:0;overflow-wrap:anywhere"><div style="font-size:12px;font-weight:700;color:var(--txt)">Pengaturan Notifikasi Browser</div>'
    + '<div style="font-size:12px;color:var(--txt3);margin-top:1px">'+npTxt+'</div></div>'
    + '<span style="color:var(--txt3);flex-shrink:0">›</span></button>';
  openSheet('ovGen');
}

function showPWAStatus(){
  const installed = window.matchMedia('(display-mode: standalone)').matches || window.navigator.standalone===true;
  const sh = document.getElementById('genSheet');
  sh.innerHTML = '<div class="sheet-handle"></div>'
    + '<div class="sheet-title">📱 Status Instalasi PWA</div>'
    + (installed
        ? '<div class="ukp-box-inc" style="border-width:2px;border-radius:14px;padding:16px;text-align:center;margin-bottom:16px"><div style="font-size:32px;margin-bottom:8px">🎉</div><div style="font-size:16px;font-weight:800;color:var(--inc)">Sudah Terinstall!</div><div style="font-size:12px;color:var(--txt3);margin-top:4px">UangKu Pro berjalan sebagai app native</div></div>'
        : '<div class="ukp-box-purp" style="border-radius:14px;padding:16px;margin-bottom:16px"><div style="font-size:14px;font-weight:800;margin-bottom:10px">📲 Cara Install di HP Android:</div>'
          + '<div style="font-size:13px;color:var(--txt);line-height:2">1️⃣ Buka file ini di <strong>Chrome</strong><br>2️⃣ Tap menu <strong>⋮</strong> (3 titik kanan atas)<br>3️⃣ Pilih <strong>"Add to Home Screen"</strong><br>4️⃣ Tap <strong>"Add"</strong><br>5️⃣ Ikon 💰 muncul di layar utama!</div></div>'
          + '<div class="ukp-box-warn" style="border-radius:12px;padding:12px;margin-bottom:14px"><div style="font-size:12px;font-weight:700;margin-bottom:4px">📱 Di iPhone / Safari iOS:</div><div style="font-size:12px;color:var(--txt2);line-height:1.8">Tap ikon Share → "Add to Home Screen" → Add</div></div>')
    + (!installed ? '<button onclick="triggerInstall()" style="width:100%;padding:13px;background:linear-gradient(135deg,#5B4FE8,#3D35C0);color:#fff;border:none;border-radius:13px;font-size:14px;font-weight:700;cursor:pointer;font-family:inherit;margin-bottom:8px">⬇️ Install Sekarang</button>' : '')
    + '<button onclick="closeSheet(&quot;ovGen&quot;)" style="width:100%;padding:11px;background:var(--surf2);color:var(--txt2);border:1px solid var(--bdr);border-radius:13px;font-size:13px;cursor:pointer;font-family:inherit">Tutup</button>';
  openSheet('ovGen');
}

// ══════════════════════════════════════════════════════════
// v17: ADDITIONAL UPGRADES & FIXES
// ══════════════════════════════════════════════════════════

// ── Export Excel Upgraded with Summary Sheet ──
// ── v17: Text Summary Export ──
function showExportOptions(){
  const sh=document.getElementById('genSheet');
  const todayStr=today();
  const cur=getCurrentCycleMY();
  const firstOfMonth=getCycleRange(cur.m,cur.y).startISO;
  sh.innerHTML=`<div class="sheet-handle"></div>
  <div class="sheet-title">📤 Export & Backup Data</div>
  <div style="background:var(--surf3);border-radius:12px;padding:12px 14px;margin-bottom:14px;border:1px solid var(--bdr)">
    <div style="font-size:12px;font-weight:700;color:var(--txt3);margin-bottom:6px">📅 Filter Rentang Tanggal</div>
    <div style="display:grid;grid-template-columns:1fr 1fr;gap:9px">
      <div class="fld" style="margin:0"><label style="font-size:12px">Dari</label><input type="date" id="expFrom" value="${firstOfMonth}" style="width:100%;padding:9px 11px;border:2px solid var(--bdr);border-radius:10px;font-size:13px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div>
      <div class="fld" style="margin:0"><label style="font-size:12px">Sampai</label><input type="date" id="expTo" value="${todayStr}" style="width:100%;padding:9px 11px;border:2px solid var(--bdr);border-radius:10px;font-size:13px;background:var(--surf2);color:var(--txt);outline:none;font-family:inherit"></div>
    </div>
  </div>
  <div style="display:flex;flex-direction:column;gap:10px;margin-bottom:8px">
    <button onclick="exportExcelRange()" style="width:100%;padding:14px;background:linear-gradient(135deg,#217346,#1a5c38);color:#fff;border:none;border-radius:13px;font-size:14px;font-weight:700;cursor:pointer;font-family:inherit;display:flex;align-items:center;justify-content:center;gap:8px">
      <span style="font-size:20px">📊</span> Export Excel (Rentang)
    </button>
    <button onclick="exportExcel('semua');closeSheet('ovGen')" style="width:100%;padding:14px;background:linear-gradient(135deg,#145c30,#0e3d20);color:#fff;border:none;border-radius:13px;font-size:14px;font-weight:700;cursor:pointer;font-family:inherit;display:flex;align-items:center;justify-content:center;gap:8px">
      <span style="font-size:20px">📋</span> Export Excel (Semua Data)
    </button>
    <button onclick="exportJSON();closeSheet('ovGen')" style="width:100%;padding:14px;background:linear-gradient(135deg,var(--p),var(--p2));color:#fff;border:none;border-radius:13px;font-size:14px;font-weight:700;cursor:pointer;font-family:inherit;display:flex;align-items:center;justify-content:center;gap:8px">
      <span style="font-size:20px">💾</span> Backup JSON (Semua)
    </button>
    <button onclick="exportTextSummary();closeSheet('ovGen')" style="width:100%;padding:14px;background:linear-gradient(135deg,#25D366,#128C7E);color:#fff;border:none;border-radius:13px;font-size:14px;font-weight:700;cursor:pointer;font-family:inherit;display:flex;align-items:center;justify-content:center;gap:8px">
      <span style="font-size:20px">📱</span> Salin Ringkasan (Teks)
    </button>
    <button onclick="shareReport();closeSheet('ovGen')" style="width:100%;padding:14px;background:linear-gradient(135deg,#667eea,#764ba2);color:#fff;border:none;border-radius:13px;font-size:14px;font-weight:700;cursor:pointer;font-family:inherit;display:flex;align-items:center;justify-content:center;gap:8px">
      <span style="font-size:20px">🔗</span> Bagikan Laporan
    </button>
    <button onclick="closeSheet('ovGen')" style="width:100%;padding:11px;background:var(--surf2);color:var(--txt2);border:1px solid var(--bdr);border-radius:13px;font-size:13px;cursor:pointer;font-family:inherit">Batal</button>
  </div>`;
  openSheet('ovGen');
}
async function exportExcelRange(){
  if(!window.XLSX){toast('⏳ Memuat library Excel...');if(!(await _loadLib('xlsx'))){toast('❌ Library Excel gagal dimuat. Cek koneksi internet.');return;}}
  const from=document.getElementById('expFrom')?.value;
  const to=document.getElementById('expTo')?.value;
  if(!from||!to){toast('Pilih rentang tanggal');return;}
  if(from>to){toast('Tanggal awal harus sebelum tanggal akhir');return;}
  const txsList=S.txs.filter(t=>t.tgl>=from&&t.tgl<=to);
  if(!txsList||txsList.length===0){
    toast('⚠️ Tidak ada transaksi dalam rentang '+from+' s/d '+to);
    return;
  }
  closeSheet('ovGen');
  try{
    const txs=[...txsList].sort((a,b)=>_parseLocalDate(b.tgl)-_parseLocalDate(a.tgl));
    const fmtTgl=t=>{if(!t)return'';if(/^\d{4}-\d{2}-\d{2}/.test(t))return t.slice(8,10)+'/'+t.slice(5,7)+'/'+t.slice(0,4);const d=_parseLocalDate(t);return isNaN(d)?'':d.getDate().toString().padStart(2,'0')+'/'+(d.getMonth()+1).toString().padStart(2,'0')+'/'+d.getFullYear();};
    const cc=getCurrencyCfg();
    const fmtRp=n=>rp(n);
    const colJml='Jumlah ('+cc.code+')';
    const colExp='Pengeluaran ('+cc.code+')';
    const colInc='Pemasukan ('+cc.code+')';
    const tipeLabel=t=>t.subTipe==='tabungan'?'Tabungan':t.subTipe==='pindah'||t.subTipe==='mutasi'?(t.tipe==='pengeluaran'?'Pindah Keluar':'Pindah Masuk'):(t.tipe==='pemasukan'?'Pemasukan':'Pengeluaran');
    const rows=txs.map((t,i)=>({'No':i+1,'Tanggal':fmtTgl(t.tgl),'Tipe':tipeLabel(t),'Deskripsi':t.desk||'','Kategori':kn(t.kat),'Akun':an(t.akun),'Jumlah':+t.jumlah,[colJml]:fmtRp(t.jumlah),'Anggota':t.anggotaId==='bersama'?'Bersama':(S.anggota.find(a=>_sameId(a.id,t.anggotaId))?.nama||'-'),'Tag':(t.tags||[]).join(', '),'Catatan':t.note||''}));
    const wb=XLSX.utils.book_new();
    const ws=XLSX.utils.json_to_sheet(rows);
    ws['!cols']=[{wch:5},{wch:13},{wch:14},{wch:30},{wch:18},{wch:18},{wch:14},{wch:18},{wch:14},{wch:20},{wch:24}];
    ws['!autofilter']={ref:ws['!ref']};
    ws['!freeze']={xSplit:0,ySplit:1};
    const rng=XLSX.utils.decode_range(ws['!ref']||'A1');
    _xlsxFmtNum(ws,6,rng.s.r+1,rng.e.r);
    _xlsxStyleHeader(ws,11);
    XLSX.utils.book_append_sheet(wb,ws,'Transaksi');
    // Sheet ringkasan per kategori untuk range
    const katMap={};
    txs.forEach(t=>{
      if(t.subTipe==='pindah'||t.subTipe==='mutasi') return;
      const k=kn(t.kat)||'Tanpa Kategori';
      if(!katMap[k])katMap[k]={Kategori:k,Pemasukan:0,Pengeluaran:0,Tabungan:0,Jml_TX:0};
      katMap[k].Jml_TX++;
      if(t.tipe==='pemasukan') katMap[k].Pemasukan+=+t.jumlah;
      else if(t.subTipe==='tabungan') katMap[k].Tabungan+=+t.jumlah;
      else katMap[k].Pengeluaran+=+t.jumlah;
    });
    const katRows=Object.values(katMap).sort((a,b)=>b.Pengeluaran-a.Pengeluaran).map(r=>({'Kategori':r.Kategori,'Jml Transaksi':r.Jml_TX,'Pengeluaran':r.Pengeluaran,[colExp]:fmtRp(r.Pengeluaran),'Pemasukan':r.Pemasukan,[colInc]:fmtRp(r.Pemasukan)}));
    if(katRows.length>0){
      const wsK=XLSX.utils.json_to_sheet(katRows);
      wsK['!cols']=[{wch:22},{wch:14},{wch:14},{wch:18},{wch:14},{wch:18}];
      _xlsxFmtNum(wsK,2,1,katRows.length);_xlsxFmtNum(wsK,4,1,katRows.length);
      _xlsxStyleHeader(wsK,6);
      XLSX.utils.book_append_sheet(wb,wsK,'Per Kategori');
    }
    const fname='UangKu_'+from+'_sd_'+to+'_'+new Date().toLocalISODate()+'.xlsx';
    toast('⏳ Menyimpan file Excel...');
    await _xlsxSave(wb,fname);
    setTimeout(()=>{toast('✅ Excel ('+txs.length+' transaksi) berhasil diunduh');},600);
  }catch(e){toast('Gagal export: '+e.message);console.error(e);}
}


// ── v17: Share Report via Web Share API ──
function shareReport(){
  const cur=getCurrentCycleMY();
  const mn=txMonth(cur.m,cur.y);
  const ms=calcS(mn);
  const nw=calcNetWorth();
  const bulan=cycleMonthLabel(cur.m,cur.y,{month:'long',year:'numeric'});
  const text=`📊 Laporan Keuangan ${bulan}\n\n💰 Pemasukan: ${rp(ms.inc)}\n💸 Pengeluaran: ${rp(ms.exp)}\n🎯 Tabungan: ${rp(ms.tab)}\n📈 Net Worth: ${rp(nw.netto)}\n\nDibuat dengan UangKu Pro ${APP_VERSION}`;
  if(navigator.share){
    navigator.share({title:'Laporan Keuangan UangKu Pro',text}).catch(()=>{});
  }else{
    copyToClipboard(text,'Laporan disalin!');
  }
}

// ── v17: Keyboard Shortcuts & Lock Screen PIN Keys ──
document.addEventListener('keydown',function(e){
  const sp=document.getElementById('splash');
  const ob=document.getElementById('onboard');
  const lg=document.getElementById('loginScreen');
  const ovGen=document.getElementById('ovGen');
  if(sp&&sp.style.display!=='none'){
    if(ovGen&&ovGen.classList.contains('open'))return;
    const panPin=document.getElementById('panPin');
    if(panPin&&panPin.style.display!=='none'&&!e.ctrlKey&&!e.metaKey&&!e.altKey){
      if(/^[0-9]$/.test(e.key)){e.preventDefault();pk(e.key);}
      else if(e.key==='Backspace'){e.preventDefault();pdel();}
    }
    return;
  }
  if((ob&&ob.style.display!=='none')||(lg&&lg.classList.contains('on')))return;
  // Cmd/Ctrl+N → New transaction
  if((e.metaKey||e.ctrlKey)&&e.key==='n'){e.preventDefault();openAdd();}
});

// ── v17: Performance optimization - lazy render charts ──
const chartObserver=typeof IntersectionObserver!=='undefined'?new IntersectionObserver((entries)=>{
  entries.forEach(e=>{
    if(e.isIntersecting){
      const canvasId=e.target.id;
      if(canvasId==='chartHome'&&!charts['chartHome'])renderChart6M('chartHome');
    }
  });
},{threshold:0.1}):null;

// ── v17: Auto-format rupiah inputs on all sheets ──
document.addEventListener('input',function(e){
  if(e.target&&e.target.dataset.rupiah==='true'){
    formatRupiahInput(e.target);
  }
});

// ── v17: Enhanced toast with icons ──
let _toastTimer=null,_toastGapTimer=null,_toastActive=false,_toastCurrentMsg='';
const _toastQueue=[];
function _displayToast(msg,duration){
  const el=document.getElementById('toast');
  if(!el){_toastActive=false;return;}
  _toastActive=true;
  _toastCurrentMsg=msg;
  if(_toastTimer)clearTimeout(_toastTimer);
  el.innerHTML=msg.replace(/</g,'&lt;').replace(/>/g,'&gt;'); // XSS: toast hanya teks
  el.classList.add('show');
  _toastTimer=setTimeout(()=>{
    el.classList.remove('show');
    _toastCurrentMsg='';
    if(_toastQueue.length){
      _toastGapTimer=setTimeout(()=>{
        const next=_toastQueue.shift();
        if(next)_displayToast(next.msg,next.duration);
        else _toastActive=false;
      },160);
    }else{
      _toastActive=false;
    }
  },duration);
}
function toast(msg,durationOrOpts=2500){
  const el=document.getElementById('toast');
  if(!el)return;
  const text=String(msg||'');
  const opts=typeof durationOrOpts==='object'&&durationOrOpts!==null
    ? durationOrOpts
    : {duration:Number(durationOrOpts)||2500};
  const duration=Number(opts.duration)||2500;
  if(opts.immediate){
    if(_toastTimer)clearTimeout(_toastTimer);
    if(_toastGapTimer)clearTimeout(_toastGapTimer);
    _toastQueue.length=0;
    _displayToast(text,duration);
    return;
  }
  if(_toastActive){
    if(_toastCurrentMsg===text||_toastQueue.some(q=>q.msg===text))return;
    if(_toastQueue.length>=3)_toastQueue.shift();
    _toastQueue.push({msg:text,duration});
    return;
  }
  _displayToast(text,duration);
}



// ── v17: Double tap prevention on FAB ──
let _lastFabTap=0;
function openAddSafe(){
  const now=Date.now();
  if(now-_lastFabTap<800)return;
  _lastFabTap=now;
  haptic('light');
  openAdd();
}

// v42: Quick Add — form minimal 2 input (dari shortcut ?tab=quick)
function openQuickAdd(autoMic){
  const sh=document.getElementById('genSheet');
  const cc=getCurrencyCfg();
  const akunOpts=S.akun.map(a=>`<option value="${esc(a.id)}">${esc(a.nama)} (${rps(hitungSaldoEfektif(a.id))})</option>`).join('');
  const katOpts=S.kat.filter(k=>k.tipe==='pengeluaran'||!k.tipe).map(k=>`<option value="${esc(k.id)}">${esc(k.nama)}</option>`).join('');
  sh.innerHTML=`<div class="sheet-handle"></div>
  <div class="sheet-title">⚡ Catat Cepat</div>
  <div style="display:flex;flex-direction:column;gap:10px">
    ${typeof ukpVoicePanelHTML==='function'?ukpVoicePanelHTML():''}
    <div style="display:grid;grid-template-columns:1fr 1fr;gap:8px">
      <button onclick="qaSetType('keluar',this)" id="qaKeluar" class="btn btn-p" style="font-size:13px">⬇️ Keluar</button>
      <button onclick="qaSetType('masuk',this)" id="qaMasuk" class="btn btn-g" style="font-size:13px">⬆️ Masuk</button>
    </div>
    <div>
      <label for="qaJml" style="display:block;font-size:12px;font-weight:700;color:var(--txt2);margin-bottom:4px">Jumlah (${cc.code})</label>
      <input id="qaJml" type="text" inputmode="${cc.dec>0?'decimal':'numeric'}" placeholder="0" oninput="formatRupiahInput(this);this.classList.remove('fld-err')"
        style="width:100%;padding:14px;border:2px solid var(--bdr);border-radius:14px;font-size:22px;font-weight:800;text-align:center;background:var(--surf2);color:var(--txt);font-family:inherit;box-sizing:border-box">
    </div>
    <div>
      <label for="qaDesk" style="display:block;font-size:12px;font-weight:700;color:var(--txt2);margin-bottom:4px">Keterangan</label>
      <input id="qaDesk" type="text" placeholder="Contoh: Kopi susu, Belanja..." autocomplete="off" oninput="qaAutoMatchKat(this.value);this.classList.remove('fld-err')"
        style="width:100%;padding:12px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:14px;background:var(--surf2);color:var(--txt);font-family:inherit;box-sizing:border-box">
    </div>
    <div style="display:grid;grid-template-columns:1fr 1fr;gap:8px">
      <div>
        <label for="qaKat" style="display:block;font-size:12px;font-weight:700;color:var(--txt2);margin-bottom:4px">Kategori</label>
        <select id="qaKat" onchange="window._qaKatManual=true;const h=document.getElementById('qaAutoKatHint');if(h)h.style.display='none';" style="width:100%;padding:10px 12px;border:2px solid var(--bdr);border-radius:12px;font-size:13px;background:var(--surf2);color:var(--txt);font-family:inherit">${katOpts}</select>
      </div>
      <div>
        <label for="qaAkun" style="display:block;font-size:12px;font-weight:700;color:var(--txt2);margin-bottom:4px">Akun</label>
        <select id="qaAkun" style="width:100%;padding:10px 12px;border:2px solid var(--bdr);border-radius:12px;font-size:13px;background:var(--surf2);color:var(--txt);font-family:inherit">${akunOpts}</select>
      </div>
    </div>
    <div>
      <label for="qaTgl" style="display:block;font-size:12px;font-weight:700;color:var(--txt2);margin-bottom:4px">Tanggal</label>
      <input id="qaTgl" type="date" value="${today()}" onchange="window._qaTgl=this.value" style="width:100%;padding:10px 12px;border:2px solid var(--bdr);border-radius:12px;font-size:13px;background:var(--surf2);color:var(--txt);font-family:inherit;box-sizing:border-box">
    </div>
    <div id="qaAutoKatHint" style="display:none;font-size:11px;color:var(--p);font-weight:700;margin-top:-2px"></div>
    <button id="qaSave" onclick="doQuickSave()" class="btn btn-p" style="padding:14px;font-size:15px;font-weight:800">✅ Simpan</button>
    <button onclick="closeSheet('ovGen');openAdd();" class="btn btn-g" style="font-size:13px">📋 Form Lengkap</button>
  </div>`;
  window._qaType='keluar';window._qaTgl=today();window._qaKatManual=false;
  openSheet('ovGen');
  if(autoMic===true&&typeof voiceListen==='function'){setTimeout(voiceListen,350);}
  else setTimeout(()=>document.getElementById('qaJml')?.focus(),200);
}
function qaAutoMatchKat(deskVal){
  const h=document.getElementById('qaAutoKatHint');
  if(window._qaKatManual){
    if(h&&(!deskVal||String(deskVal).trim().length<2))h.style.display='none';
    return null;
  }
  const m=matchKatByDesk(deskVal,window._qaType||'keluar');
  if(!m){if(h)h.style.display='none';return null;}
  const katEl=document.getElementById('qaKat');
  if(katEl&&[...katEl.options].some(o=>_sameId(o.value,m.katId))){
    katEl.value=String(m.katId);
    if(h){
      h.style.display='block';
      h.innerHTML=`✨ Otomatis: ${esc(ki(m.katId))} ${esc(m.kat.nama)} <span style="color:var(--txt3);font-weight:500">· ${esc(m.label)}</span>`;
    }
    return m;
  }
  if(h)h.style.display='none';
  return null;
}
function qaSetType(t,btn){
  window._qaType=t;
  window._qaKatManual=false;
  document.getElementById('qaKeluar').className='btn '+(t==='keluar'?'btn-p':'btn-g');
  document.getElementById('qaMasuk').className='btn '+(t==='masuk'?'btn-p':'btn-g');
  const katEl=document.getElementById('qaKat');
  if(katEl&&Array.isArray(S.kat)){
    const want=t==='masuk'?'pemasukan':'pengeluaran';
    const cur=katEl.value;
    katEl.innerHTML=S.kat.filter(k=>k.tipe===want||(!k.tipe&&want==='pengeluaran'))
      .map(k=>`<option value="${esc(k.id)}">${esc(k.nama)}</option>`).join('');
    if([...katEl.options].some(o=>o.value===cur))katEl.value=cur;
  }
  qaAutoMatchKat(document.getElementById('qaDesk')?.value||'');
}
function doQuickSave(){
  if(_inputGuardBusy && syncEnabled && DB && ROOM_ID){
    _showGuardToast('Tunggu sebentar — transaksi sebelumnya sedang di-sync', 'wait');
    clearTimeout(_inputGuardTimer);
    _inputGuardTimer = setTimeout(()=>{
      if(_inputGuardBusy){ _inputGuardBusy=false; _setSimapnBtnState(false); _hideGuardToast(); }
    }, 5000);
    return;
  }
  const jmlEl=document.getElementById('qaJml');
  const deskEl=document.getElementById('qaDesk');
  const jumlah=parseRupiahInput(jmlEl);
  const desk=(deskEl.value||'').trim();
  const kat=_idVal(document.getElementById('qaKat').value);
  const akun=_idVal(document.getElementById('qaAkun').value);
  [jmlEl,deskEl].forEach(el=>el&&el.classList.remove('fld-err'));
  if(!jumlah||!desk){
    const firstErr=!jumlah?jmlEl:deskEl;
    if(!jumlah&&jmlEl)jmlEl.classList.add('fld-err');
    if(!desk&&deskEl)deskEl.classList.add('fld-err');
    if(firstErr){try{firstErr.focus({preventScroll:true});}catch(e){}}
    toast('Isi jumlah dan keterangan!');return;
  }
  const tipe=window._qaType==='masuk'?'pemasukan':'pengeluaran';
  // S2-04 FIX: cek saldo untuk pengeluaran — sama ketat dengan saveTx()
  if(tipe==='pengeluaran'&&akun){
    const sf=hitungSaldoEfektif(akun);
    if(jumlah>sf){toast('Saldo '+an(akun)+' tidak cukup! Saldo: '+rp(sf));return;}
  }
  const tglVal=document.getElementById('qaTgl')?.value||window._qaTgl||today();
  if(typeof checkDuplicate==='function')checkDuplicate(desk,jumlah,tglVal);
  const tx={id:luid(),tgl:tglVal,jumlah,desk,kat,akun,note:'',anggotaId:null,tipe,tags:[],fotoUrl:'',fotoId:'',updatedAt:new Date().toISOString(),createdAt:Date.now()};
  S.txs.push(tx);
  LS.s('txs',S.txs);
  if(typeof ukpPushNotify==='function'){try{ukpPushNotify(tx);}catch(e){}}
  closeSheet('ovGen');
  renderAll();
  haptic('medium');
  toast('⚡ '+rps(jumlah)+' dicatat!');
  if(typeof checkBudgetToast==='function')checkBudgetToast(kat,tipe);
  if(typeof checkBudgetNotif==='function')checkBudgetNotif();
  // Sync ke cloud jika aktif
  if(syncEnabled && DB && ROOM_ID){
    _inputGuardBusy=true;
    clearTimeout(_inputGuardTimer);
    _inputGuardTimer=setTimeout(()=>{
      if(_inputGuardBusy){_inputGuardBusy=false;_setSimapnBtnState(false);_hideGuardToast();}
    },5000);
    cloudPushWithCallback('quick-save',(ok)=>{_onSyncComplete(ok,'quick-save');_onPushDone(ok);});
  }
}

// ── v17: Pull to refresh (simple) ──
(function(){
  let startY=0,pulling=false;
  document.addEventListener('touchstart',e=>{startY=e.touches[0].clientY;},{ passive:true });
  document.addEventListener('touchmove',e=>{
    const pane=document.querySelector('.pane.active');
    if(!pane)return;
    if(pane.scrollTop===0&&e.touches[0].clientY-startY>60&&!pulling){
      pulling=true;
      const ind=document.getElementById('ptrIndicator');
      if(ind){ind.classList.add('visible');ind.textContent='🔄 Lepas untuk refresh...';}
    }
  },{passive:true});
  document.addEventListener('touchend',()=>{
    if(pulling){
      pulling=false;
      const ind=document.getElementById('ptrIndicator');
      if(ind){ind.classList.remove('visible');}
      if(curTab==='home')renderHome();
      else if(curTab==='tx')renderTxList();
      else if(curTab==='lap')renderLap();
      else if(curTab==='tab')renderTab();
      else if(curTab==='more')renderMore();
      // FIX #8: semua tab didukung pull-to-refresh
    }
  });
})();

// ── FIX #13: Resize semua chart saat ukuran layar berubah (orientasi, sidebar)
window.addEventListener('resize', ()=>{
  Object.values(charts).forEach(c=>{try{if(c&&typeof c.resize==='function')c.resize();}catch(e){}});
});

// v44 FIX: window.onerror duplikat dihapus — handler utama sudah ada di atas (errorScreen)

// FIX: Tangani query param ?tab=... dari shortcut PWA
(function(){
  const params = new URLSearchParams(window.location.search);
  const tab = params.get('tab');
  if(tab && ['home','tx','lap','tab','more'].includes(tab)){
    // Override tab awal setelah boot
    window._initTab = tab;
  }
  // v42: quick add shortcut
  if(tab === 'quick'){
    window._initQuickAdd = true;
  }
})();


// ══════════════════════════════════════════════════════════
// v29 CHART UPGRADES — IDE #02 hingga #10
// ══════════════════════════════════════════════════════════

// ── IDE #10: Animated Count-Up Summary Strip ──
let _prevSummaryVals={inc:0,exp:0,net:0};
function _renderAnimatedSummaryStrip(incArr,expArr,tabArr,mtdP){
  const el=document.getElementById('home6mSummaryStrip');
  if(!el)return;
  const inc=incArr[incArr.length-1]||0;
  const exp=expArr[expArr.length-1]||0;
  const net=inc-exp-((tabArr&&tabArr[tabArr.length-1])||0);
  const incPrev=(mtdP?mtdP.inc:incArr[incArr.length-2])||0;
  const expPrev=(mtdP?mtdP.exp:expArr[expArr.length-2])||0;
  const incDelta=incPrev>0?Math.round(((inc-incPrev)/incPrev)*100):0;
  const expDelta=expPrev>0?Math.round(((exp-expPrev)/expPrev)*100):0;
  const incArrow=incDelta>0?'▲':incDelta<0?'▼':'=';
  const expArrow=expDelta>0?'▲':expDelta<0?'▼':'=';
  const incClr=incDelta>=0?'#10B981':'#EF4444';
  const expClr=expDelta>0?'#EF4444':'#10B981';
  el.innerHTML=`<div class="sum-strip-inner">
    <div class="sum-strip-item">
      <div class="sum-strip-val" id="ssv_inc">${rps(inc)}</div>
      <div class="sum-strip-lbl">MASUK</div>
      <div class="sum-strip-delta" style="color:${incClr}">${incArrow} ${Math.abs(incDelta)}%</div>
    </div>
    <div class="sum-strip-sep"></div>
    <div class="sum-strip-item">
      <div class="sum-strip-val" id="ssv_exp">${rps(exp)}</div>
      <div class="sum-strip-lbl">KELUAR</div>
      <div class="sum-strip-delta" style="color:${expClr}">${expArrow} ${Math.abs(expDelta)}%</div>
    </div>
    <div class="sum-strip-sep"></div>
    <div class="sum-strip-item">
      <div class="sum-strip-val" id="ssv_net" style="color:${net>=0?'var(--inc)':'var(--exp)'}">${net>=0?'+':''}${rps(net)}</div>
      <div class="sum-strip-lbl">SISA</div>
      <div class="sum-strip-delta" style="color:var(--txt3)">${getStartDay()>1?'siklus ini':'bulan ini'}</div>
    </div>
  </div>`;
  // Animate count-up
  _animCountUp(document.getElementById('ssv_inc'),_prevSummaryVals.inc,inc);
  _animCountUp(document.getElementById('ssv_exp'),_prevSummaryVals.exp,exp);
  _animCountUp(document.getElementById('ssv_net'),_prevSummaryVals.net,net,true);
  _prevSummaryVals={inc,exp,net};
}
function _animCountUp(el,from,to,signed=false,dur=900){
  if(!el)return;
  const start=performance.now();
  const dec=getCurrencyCfg().dec;
  function step(now){
    const t=Math.min((now-start)/dur,1);
    const ease=1-Math.pow(1-t,3);
    const raw=from+(to-from)*ease;
    const val=dec>0?Math.round(raw*100)/100:Math.round(raw);
    const display=signed?(val>=0?'+'+rps(val):'-'+rps(Math.abs(val))):rps(Math.abs(val));
    el.textContent=display;
    if(t<1)requestAnimationFrame(step);
  }
  requestAnimationFrame(step);
}

// ── IDE #02: Sparkline Mini Charts helper ──
function _renderSparklines(){
  // S4-01 FIX: guard Chart.js tidak tersedia (CDN gagal)
  if(typeof Chart==='undefined')return;
  const now=new Date();
  const days=7;
  const incData=[],expData=[],tabData=[];
  for(let i=days-1;i>=0;i--){
    const d=new Date(now);d.setDate(d.getDate()-i);
    const dStr=d.toLocalISODate();
    const txDay=S.txs.filter(t=>t.tgl===dStr);
    const s=calcS(txDay);
    incData.push(s.inc);expData.push(s.exp);tabData.push(s.tab||0);
  }
  const mkSpark=(id,data,color)=>{
    const c=document.getElementById(id);if(!c)return;
    if(charts['_spark_'+id]){try{charts['_spark_'+id].destroy();}catch(e){}delete charts['_spark_'+id];}
    try{
      charts['_spark_'+id]=new Chart(c,{
        type:'line',
        data:{labels:Array.from({length:data.length},(_,i)=>i),datasets:[{data,borderColor:color,borderWidth:2.2,fill:true,backgroundColor:(()=>{try{const g=c.getContext('2d').createLinearGradient(0,0,0,c.offsetHeight||60);const base=color.replace(')',',0.5)').replace('rgb','rgba');const mid=color.replace(')',',0.12)').replace('rgb','rgba');const end=color.replace(')',',0.01)').replace('rgb','rgba');g.addColorStop(0,base);g.addColorStop(0.5,mid);g.addColorStop(1,end);return g;}catch(e){return color.replace(')',',0.15)').replace('rgb','rgba');}})(),tension:0.5,pointRadius:0,cubicInterpolationMode:'default'}]},
        options:{responsive:true,maintainAspectRatio:false,animation:{duration:600},plugins:{legend:{display:false},tooltip:{enabled:false}},scales:{x:{display:false},y:{display:false}}}
      });
    }catch(e){}
  };
  mkSpark('sparkInc7d',incData,'rgb(16,185,129)');
  mkSpark('sparkExp7d',expData,'rgb(239,68,68)');
  mkSpark('sparkTab7d',tabData,'rgb(49,88,212)');
}

// ── IDE #04: Waterfall Cashflow Chart — SVG native (no Chart.js dependency) ──
function renderChartWaterfall(canvasId){
  const canvas=document.getElementById(canvasId);
  if(!canvas)return;
  const parent=canvas.parentElement;
  if(!parent)return;

  const curTxs=txMonth(vM,vY);
  const cs=calcS(curTxs);
  // L5: saldo awal = saldo awal akun + semua transaksi sebelum awal siklus yg dilihat;
  // saldo akhir = idem sampai akhir siklus tsb. Tabungan sudah termasuk keluar di saldo.
  const cr=getCycleRange(vM,vY);
  const _mulai=cr.startISO;
  const _batas=cr.endExclusiveISO;
  const _sal=(lt)=>S.akun.reduce((s0,a)=>s0+(+a.saldo||0),0)+S.txs.reduce((s0,t)=>{
    if(!(String(t.tgl)<lt))return s0;
    const j=+t.jumlah||0;
    if(t.subTipe==='tabungan'&&(t.tabungMode==='dalam'||(t.tabungMode==='pindah'&&t.akunTo)))return s0;
    return s0+(t.tipe==='pemasukan'?j:t.tipe==='pengeluaran'?-j:0);
  },0);
  const saldoAwal=_sal(_mulai);
  const totalSaldo=_sal(_batas);
  const tabOut=curTxs.filter(t=>t.subTipe==='tabungan'&&t.tabungMode!=='dalam'&&!(t.tabungMode==='pindah'&&t.akunTo)).reduce((s,t)=>s+(+t.jumlah||0),0);
  const isDark=document.body.classList.contains('dk')||document.body.classList.contains('th-neondark');

  const bars=[
    {label:'Saldo\nAwal',  val:saldoAwal, color:'#818CF8', type:'base'},
    {label:'Pemasukan',    val:cs.inc,    color:'#10B981', type:'up'},
    {label:'Pengeluaran',  val:cs.exp,    color:'#EF4444', type:'down'},
    ...(tabOut>0?[{label:'Ditabung\nKeluar', val:tabOut, color:'#F59E0B', type:'down'}]:[]),
    {label:'Saldo\nAkhir', val:totalSaldo,color:'#6366F1', type:'base'},
  ];

  // Format angka ringkas sesuai mata uang aktif
  const fmt=v=>compactNum(v);

  const maxVal=Math.max(...bars.map(b=>b.val),saldoAwal+cs.inc,1);

  // Layout — lebih lebar dan tinggi
  const W=340, H=220;
  const PAD_T=44;   // ruang label nilai di atas bar
  const PAD_B=38;   // ruang label nama di bawah
  const PAD_L=4, PAD_R=4;
  const chartW=W-PAD_L-PAD_R;
  const chartH=H-PAD_T-PAD_B;
  const n=bars.length;
  const barW=44;
  const totalBarW=n*barW;
  const totalGap=chartW-totalBarW;
  const gap=totalGap/(n+1);

  // Warna teks adaptif
  const txtMain=isDark?'#E4E4E7':'#18181B';
  const txtSub=isDark?'#71717A':'#6B7280';
  const connClr=isDark?'rgba(255,255,255,.1)':'rgba(0,0,0,.08)';
  const gridClr=isDark?'rgba(255,255,255,.05)':'rgba(0,0,0,.05)';

  // Running y untuk waterfall
  let runY=Math.max(0,saldoAwal);
  const rects=bars.map((b,i)=>{
    let yStart,yEnd;
    if(b.type==='base'){
      yStart=0; yEnd=Math.max(0,b.val);
    } else if(b.type==='up'){
      yStart=runY; yEnd=runY+b.val; runY+=b.val;
    } else {
      yStart=runY-b.val; yEnd=runY; runY-=b.val;
    }
    const x=PAD_L+gap+(barW+gap)*i;
    const yTop=PAD_T+chartH*(1-Math.min(yEnd,maxVal)/maxVal);
    const yBot=PAD_T+chartH*(1-Math.max(Math.min(yStart,maxVal),0)/maxVal);
    const hh=Math.max(yBot-yTop,4);
    return {x,y:yTop,w:barW,h:hh,color:b.color,label:b.label,val:b.val,type:b.type};
  });

  // Grid lines (3 horizontal)
  const gridLines=[0.25,0.5,0.75].map(pct=>{
    const gy=PAD_T+chartH*(1-pct);
    const gv=fmt(maxVal*pct);
    return `<line x1="${PAD_L}" y1="${gy}" x2="${W-PAD_R}" y2="${gy}" stroke="${gridClr}" stroke-width="1"/>
    <text x="${PAD_L+2}" y="${gy-3}" font-size="7.5" fill="${txtSub}" font-family="-apple-system,system-ui,sans-serif" opacity=".7">${gv}</text>`;
  }).join('');

  // Connector lines
  const connectors=rects.slice(0,-1).map((r,i)=>{
    const connY=bars[i].type==='up'?r.y:(r.y+r.h);
    const nextR=rects[i+1];
    return `<line x1="${r.x+r.w}" y1="${connY}" x2="${nextR.x}" y2="${connY}" stroke="${connClr}" stroke-width="1.5" stroke-dasharray="5,3"/>`;
  }).join('');

  // Bars + labels
  const svgBars=rects.map((r,i)=>{
    const valStr=fmt(r.val);
    // Label nilai — di ATAS bar jika ada ruang, selalu terlihat
    const valY=Math.max(r.y-8, PAD_T-4);
    // Label nama di BAWAH chart, multi-line support
    const labelLines=r.label.split('\n');
    const labelY1=H-PAD_B+14;
    const labelY2=H-PAD_B+26;
    const cx=r.x+r.w/2;

    // Bar glow/shadow
    const glowId=`glow${i}`;
    return `
      <defs>
        <filter id="${glowId}" x="-30%" y="-30%" width="160%" height="160%">
          <feGaussianBlur stdDeviation="3" result="blur"/>
          <feComposite in="SourceGraphic" in2="blur" operator="over"/>
        </filter>
      </defs>
      <!-- Bar shadow -->
      <rect x="${r.x+2}" y="${r.y+4}" width="${r.w}" height="${r.h}" rx="10" fill="${r.color}" opacity="0.15"/>
      <!-- Bar body -->
      <rect x="${r.x}" y="${r.y}" width="${r.w}" height="${r.h}" rx="10" fill="${r.color}" opacity="0.92"/>
      <!-- Bar top shine -->
      <rect x="${r.x+2}" y="${r.y+2}" width="${r.w-4}" height="${Math.min(r.h-2,10)}" rx="8" fill="rgba(255,255,255,.25)"/>
      <!-- Nilai di atas bar — putih di dalam bar jika bar cukup tinggi, luar jika tidak -->
      ${r.h>=28
        ? `<text x="${cx}" y="${r.y+r.h/2+1}" text-anchor="middle" font-size="11" font-weight="900" fill="#fff" font-family="-apple-system,system-ui,sans-serif" dominant-baseline="middle">${valStr}</text>`
        : `<rect x="${cx-18}" y="${valY-13}" width="36" height="15" rx="7" fill="${r.color}" opacity="0.15"/>
           <text x="${cx}" y="${valY}" text-anchor="middle" font-size="11" font-weight="900" fill="${r.color}" font-family="-apple-system,system-ui,sans-serif">${valStr}</text>`
      }
      <!-- Label nama di bawah -->
      <text x="${cx}" y="${labelY1}" text-anchor="middle" font-size="9.5" font-weight="800" fill="${txtMain}" font-family="-apple-system,system-ui,sans-serif">${labelLines[0]}</text>
      ${labelLines[1]?`<text x="${cx}" y="${labelY2}" text-anchor="middle" font-size="9.5" font-weight="800" fill="${txtMain}" font-family="-apple-system,system-ui,sans-serif">${labelLines[1]}</text>`:''}
    `;
  }).join('');

  // Arrow indicators di kanan bar Pemasukan & Pengeluaran
  const arrows=rects.map((r,i)=>{
    if(bars[i].type==='base')return'';
    const isUp=bars[i].type==='up';
    const ax=r.x+r.w+5;
    const ay=r.y+r.h/2;
    return `<text x="${ax}" y="${ay+4}" font-size="10" fill="${r.color}" font-family="-apple-system,system-ui,sans-serif" font-weight="900" opacity=".7">${isUp?'↑':'↓'}</text>`;
  }).join('');

  const svgEl=document.createElement('div');
  svgEl.style.cssText='width:100%;overflow-x:auto;-webkit-overflow-scrolling:touch;';
  svgEl.innerHTML=`<svg viewBox="0 0 ${W} ${H}" width="100%" preserveAspectRatio="xMidYMid meet" style="display:block;min-height:${H}px;max-height:${H}px">
    ${gridLines}
    ${connectors}
    ${svgBars}
    ${arrows}
  </svg>`;
  canvas.replaceWith(svgEl);

  // ── Summary row — angka besar yang selalu terbaca ──
  const summaryEl=document.getElementById('chartWaterfallSummary');
  if(summaryEl){
    const isPos=totalSaldo>=saldoAwal;
    const delta=totalSaldo-saldoAwal;
    const deltaStr=(delta>=0?'+':'-')+fmt(Math.abs(delta));
    summaryEl.innerHTML=`
      <div style="display:grid;grid-template-columns:repeat(4,1fr);gap:6px;margin-top:12px;border-top:1px solid var(--bdr);padding-top:12px">
        ${[
          {label:'Saldo Awal',val:saldoAwal,clr:'#818CF8'},
          {label:'Pemasukan', val:cs.inc,   clr:'#10B981'},
          {label:'Pengeluaran',val:cs.exp,  clr:'#EF4444'},
          {label:'Saldo Akhir',val:totalSaldo,clr:'#6366F1'},
        ].map(s=>`
          <div style="text-align:center">
            <div style="font-size:12px;font-weight:700;color:var(--txt3);margin-bottom:3px;letter-spacing:.2px">${s.label}</div>
            <div style="font-size:12px;font-weight:800;color:${s.clr};letter-spacing:-.3px">${fmt(s.val)}</div>
          </div>
        `).join('')}
      </div>
      <div style="text-align:center;margin-top:8px;padding:6px 12px;border-radius:10px;background:${isPos?'rgba(16,185,129,.08)':'rgba(239,68,68,.08)'};border:1px solid ${isPos?'rgba(16,185,129,.2)':'rgba(239,68,68,.2)'}">
        <span style="font-size:12px;font-weight:800;color:${isPos?'#10B981':'#EF4444'}">${isPos?'📈':'📉'} Perubahan Saldo: ${deltaStr} ${getStartDay()>1?'siklus ini':'bulan ini'}</span>
      </div>`;
  }
}

// ── IDE #06: Radial Gauge SVG builder ──
function _buildGaugeSVG(pct,color,label,sublabel){
  const r=32,cx=40,cy=40;
  const circ=2*Math.PI*r;
  const noVal=(pct===null||pct===undefined); // tanpa data tampil "–", bukan 0%
  if(noVal)pct=0;
  const filled=Math.max(0,Math.min(1,pct/100))*circ;
  const gColor=pct>=100?'#EF4444':pct>=80?'#F59E0B':color||'#10B981';
  return `<svg viewBox="0 0 80 80" width="70" height="70">
    <circle cx="${cx}" cy="${cy}" r="${r}" fill="none" stroke="${gColor}20" stroke-width="8"/>
    <circle cx="${cx}" cy="${cy}" r="${r}" fill="none" stroke="${gColor}" stroke-width="8"
      stroke-dasharray="${filled.toFixed(1)} ${circ.toFixed(1)}"
      stroke-dashoffset="0" stroke-linecap="round"
      transform="rotate(-90 ${cx} ${cy})"
      style="transition:stroke-dasharray 1.2s cubic-bezier(.4,0,.2,1)"/>
    <text x="${cx}" y="${cy-5}" text-anchor="middle" font-size="13" font-weight="900"
      fill="currentColor" font-family="-apple-system,system-ui,sans-serif">${noVal?'–':Math.min(999,pct)+'%'}</text>
    <text x="${cx}" y="${cy+10}" text-anchor="middle" font-size="7" font-weight="700"
      fill="${gColor}" font-family="-apple-system,system-ui,sans-serif" opacity=".85">${sublabel||''}</text>
  </svg>`;
}
// Render gauge section di laporan budget harian
function _renderBudgetGauges(){
  const el=document.getElementById('budgetGaugesRow');if(!el)return;
  const now=new Date();
  const {m:cm,y:cy}=getCurrentCycleMY(now);
  const cr=getCycleRange(cm,cy);
  const mn=txMonth(cm,cy);
  const cs=calcS(mn);
  const dim=cr.dim;
  const budgetPerHari=S.config?.budgetHarian>0?S.config.budgetHarian:(cs.inc>0?Math.round(cs.inc/dim):0);
  // Hari ini
  const todayStr=now.toLocalISODate();
  const spentToday=mn.filter(t=>t.tgl===todayStr&&isRealExpense(t)).reduce((s,t)=>s+(+t.jumlah),0);
  const pctHari=budgetPerHari>0?Math.round((spentToday/budgetPerHari)*100):0;
  // Minggu ini
  const weekStartDate=new Date(now.getFullYear(),now.getMonth(),now.getDate()-now.getDay()).toLocalISODate();
  const spentWeek=mn.filter(t=>t.tgl>=weekStartDate&&isRealExpense(t)).reduce((s,t)=>s+(+t.jumlah),0);
  const budgetMinggu=budgetPerHari*7;
  const pctMinggu=budgetMinggu>0?Math.round((spentWeek/budgetMinggu)*100):0;
  // Bulan / siklus ini
  const pctBulan=cs.inc>0?Math.min(150,Math.round((cs.exp/cs.inc)*100)):0;
  const noB=budgetPerHari<=0; // R5: tanpa budget/pemasukan jangan beri label Aman/Surplus
  const lblHM=p=>noB?'Belum diatur':p>=100?'⚠️ Habis':p>=80?'🟡 Hampir':'✅ Aman';
  const lblBulan=cs.inc>0?(pctBulan>=100?'⚠️ Defisit':pctBulan>=80?'🟡 Waspada':'✅ Surplus'):(cs.exp>0?'Tanpa pemasukan':'–');
  el.innerHTML=`
    <div class="gauge-item">
      <div style="color:var(--txt)">${_buildGaugeSVG(noB?null:pctHari,'#10B981','Harian','HARI')}</div>
      <div class="gauge-label">${lblHM(pctHari)}</div>
      <div class="gauge-sub">Hari Ini</div>
    </div>
    <div class="gauge-item">
      <div style="color:var(--txt)">${_buildGaugeSVG(noB?null:pctMinggu,'#6366F1','Mingguan','MINGGU')}</div>
      <div class="gauge-label">${lblHM(pctMinggu)}</div>
      <div class="gauge-sub">Minggu Ini</div>
    </div>
    <div class="gauge-item">
      <div style="color:var(--txt)">${_buildGaugeSVG(cs.inc>0?pctBulan:null,'#F59E0B','Bulanan',getStartDay()>1?'SIKLUS':'BULAN')}</div>
      <div class="gauge-label">${lblBulan}</div>
      <div class="gauge-sub">${getStartDay()>1?'Siklus Ini':'Bulan Ini'}</div>
    </div>`;
}

// ── IDE #07: Stacked Bar Chart Mingguan — SVG native ──
function renderChartStackedWeekly(canvasId){
  const canvas=document.getElementById(canvasId);
  if(!canvas)return;
  const parent=canvas.parentElement;
  if(!parent)return;

  const cr=getCycleRange(vM,vY);
  const curTxs=txMonth(vM,vY);
  const weeks=cycleWeekBuckets(cr.dim);
  const wkLabels=['Mg 1','Mg 2','Mg 3','Mg 4','Mg 5'];
  const katMap={};
  curTxs.filter(t=>isRealExpense(t)).forEach(t=>{katMap[t.kat]=(katMap[t.kat]||0)+(+t.jumlah);});
  const top5=Object.entries(katMap).sort((a,b)=>b[1]-a[1]).slice(0,5);
  const isDark=document.body.classList.contains('dk');
  const textColor=isDark?'#A1A1AA':'#6B7280';

  if(!top5.length){
    const ph=document.createElement('div');
    ph.style.cssText='display:flex;align-items:center;justify-content:center;height:160px;flex-direction:column;gap:8px;color:var(--txt3);font-size:12px;';
    ph.innerHTML='<span style="font-size:28px">📊</span><span>Belum ada data pengeluaran periode ini</span>';
    canvas.replaceWith(ph);
    return;
  }

  const STACKCOLORS=['#6366F1','#10B981','#F59E0B','#EF4444','#6B7280'];
  // Hitung data per minggu per kategori
  const wkData=weeks.map(([s,e])=>{
    const totals=top5.map(([katId])=>
      curTxs.filter(t=>{const d=cycleDayIndex(t.tgl,cr);return d>=s&&d<=e&&isRealExpense(t)&&_sameId(t.kat,katId);})
        .reduce((sum,t)=>sum+(+t.jumlah),0)
    );
    return totals;
  });
  const wkTotals=wkData.map(w=>w.reduce((a,b)=>a+b,0));
  const maxTotal=Math.max(...wkTotals,1);

  const W=320,H=170,PAD_B=28,PAD_T=8,PAD_L=4,PAD_R=4;
  const chartH=H-PAD_B-PAD_T;
  const numWk=5;
  const barW=42;
  const gap=(W-PAD_L-PAD_R-numWk*barW)/(numWk+1);

  // Build bars SVG
  let barsSVG='';
  weeks.forEach(([s,e],wi)=>{
    const x=PAD_L+gap+(barW+gap)*wi;
    let yOff=0;
    top5.forEach(([katId],ki)=>{
      const val=wkData[wi][ki];
      if(!val)return;
      const barH=Math.max((val/maxTotal)*chartH,2);
      const y=PAD_T+chartH-yOff-barH;
      const isTop=(ki===top5.length-1)||(!top5[ki+1]||!wkData[wi][ki+1]);
      barsSVG+=`<rect x="${x}" y="${y.toFixed(1)}" width="${barW}" height="${barH.toFixed(1)}" rx="${isTop?7:3}" fill="${STACKCOLORS[ki]}" opacity="0.9"/>`;
      yOff+=barH;
    });
    // Week label
    barsSVG+=`<text x="${x+barW/2}" y="${H-8}" text-anchor="middle" font-size="9" font-weight="700" fill="${textColor}" font-family="-apple-system,system-ui,sans-serif">${wkLabels[wi]}</text>`;
    // Total label on top
    if(wkTotals[wi]>0){
      const totalH=(wkTotals[wi]/maxTotal)*chartH;
      const totalY=PAD_T+chartH-totalH-4;
      const tv=wkTotals[wi];
      const tvStr=compactNum(tv);
      barsSVG+=`<text x="${x+barW/2}" y="${totalY.toFixed(1)}" text-anchor="middle" font-size="8.5" font-weight="900" fill="${isDark?'#F4F4F5':'#1F2937'}" font-family="-apple-system,system-ui,sans-serif">${tvStr}</text>`;
    }
  });

  // Legend
  const legendItems=top5.map(([katId],i)=>`
    <div style="display:flex;align-items:center;gap:4px;font-size:12px;color:var(--txt2);font-weight:600">
      <div style="width:8px;height:8px;border-radius:2px;background:${STACKCOLORS[i]};flex-shrink:0"></div>
      <span style="white-space:nowrap;overflow:hidden;text-overflow:ellipsis;max-width:70px">${esc(kn(_idVal(katId))||'Lain')}</span>
    </div>`).join('');

  const svgEl=document.createElement('div');
  svgEl.innerHTML=`
    <svg viewBox="0 0 ${W} ${H}" width="100%" preserveAspectRatio="xMidYMid meet" style="display:block;max-height:170px">${barsSVG}</svg>
    <div style="display:flex;flex-wrap:wrap;gap:6px 10px;padding:4px 0 2px">${legendItems}</div>`;
  canvas.replaceWith(svgEl);
}

// ── IDE #09: Multi-Period Overlay Chart — SVG native ──
function renderChartMultiPeriod(canvasId){
  const canvas=document.getElementById(canvasId);
  if(!canvas)return;
  const parent=canvas.parentElement;
  if(!parent)return;

  const curCr=getCycleRange(vM,vY);
  const dim=curCr.dim;
  const isDark=document.body.classList.contains('dk');
  const textColor=isDark?'#71717A':'#9CA3AF';
  const gridColor=isDark?'rgba(255,255,255,0.05)':'rgba(0,0,0,0.05)';

  // 3 periode berturut
  const months3=[];
  for(let i=0;i<3;i++){
    let m=vM-i,y=vY;while(m<0){m+=12;y--;}
    const cr=getCycleRange(m,y);
    const txs=txMonth(m,y);
    const dailyExp=Array.from({length:dim},(_,d)=>{
      if(d>=cr.dim)return 0;
      return calcS(txs.filter(t=>cycleDayIndex(t.tgl,cr)===d+1)).exp||0;
    });
    months3.push({
      label:cycleMonthLabel(m,y,{month:'short',year:'2-digit'}),
      data:dailyExp
    });
  }
  const COLORS=['#EF4444','#6366F1','#10B981'];
  const OPACITIES=[1,0.75,0.55];
  const STROKES=[3,2.2,1.8];
  const DASHES=['','6,3','3,3'];

  const allVals=months3.flatMap(m=>m.data);
  const maxVal=Math.max(...allVals,1);

  const W=320,H=150,PAD_L=36,PAD_R=8,PAD_T=10,PAD_B=22;
  const chartW=W-PAD_L-PAD_R;
  const chartH=H-PAD_T-PAD_B;

  // Y grid lines
  const yTicks=4;
  let gridSVG='';
  for(let i=0;i<=yTicks;i++){
    const y=PAD_T+chartH*(1-i/yTicks);
    const val=Math.round(maxVal*(i/yTicks));
    const vStr=compactNum(val);
    gridSVG+=`<line x1="${PAD_L}" y1="${y.toFixed(1)}" x2="${W-PAD_R}" y2="${y.toFixed(1)}" stroke="${gridColor}" stroke-width="1"/>`;
    gridSVG+=`<text x="${PAD_L-3}" y="${(y+3).toFixed(1)}" text-anchor="end" font-size="7.5" fill="${textColor}" font-family="-apple-system,system-ui,sans-serif">${vStr}</text>`;
  }

  // X labels (every 7 days)
  let xLabels='';
  for(let d=0;d<dim;d+=7){
    const x=PAD_L+chartW*(d/(dim-1));
    xLabels+=`<text x="${x.toFixed(1)}" y="${H-5}" text-anchor="middle" font-size="8" fill="${textColor}" font-family="-apple-system,system-ui,sans-serif">${d+1}</text>`;
  }

  // Line paths
  let linesSVG='';
  months3.forEach((mn,mi)=>{
    const pts=mn.data.map((v,d)=>{
      const x=PAD_L+chartW*(d/(Math.max(dim-1,1)));
      const y=PAD_T+chartH*(1-v/maxVal);
      return `${x.toFixed(1)},${y.toFixed(1)}`;
    });
    // Smooth polyline with SVG path cubic bezier
    const coords=mn.data.map((v,d)=>({
      x:PAD_L+chartW*(d/(Math.max(dim-1,1))),
      y:PAD_T+chartH*(1-v/maxVal)
    }));
    let d2='M '+coords[0].x.toFixed(1)+' '+coords[0].y.toFixed(1);
    for(let i=1;i<coords.length;i++){
      const cp1x=coords[i-1].x+(coords[i].x-coords[i-1].x)*0.4;
      const cp1y=coords[i-1].y;
      const cp2x=coords[i-1].x+(coords[i].x-coords[i-1].x)*0.6;
      const cp2y=coords[i].y;
      d2+=` C ${cp1x.toFixed(1)} ${cp1y.toFixed(1)}, ${cp2x.toFixed(1)} ${cp2y.toFixed(1)}, ${coords[i].x.toFixed(1)} ${coords[i].y.toFixed(1)}`;
    }
    const dash=DASHES[mi]?`stroke-dasharray="${DASHES[mi]}"`: '';
    linesSVG+=`<path d="${d2}" fill="none" stroke="${COLORS[mi]}" stroke-width="${STROKES[mi]}" stroke-opacity="${OPACITIES[mi]}" stroke-linecap="round" stroke-linejoin="round" ${dash}/>`;
  });

  // Legend
  const legendItems=months3.map((mn,i)=>`
    <div style="display:flex;align-items:center;gap:4px;font-size:12px;color:var(--txt2);font-weight:600;opacity:${OPACITIES[i]}">
      <div style="width:16px;height:2.5px;background:${COLORS[i]};border-radius:2px"></div>
      <span>${mn.label}</span>
    </div>`).join('');

  const svgEl=document.createElement('div');
  svgEl.innerHTML=`
    <svg viewBox="0 0 ${W} ${H}" width="100%" preserveAspectRatio="xMidYMid meet" style="display:block;max-height:160px;overflow:visible">${gridSVG}${linesSVG}${xLabels}</svg>
    <div style="display:flex;gap:12px;padding:4px 0 2px;justify-content:flex-end">${legendItems}</div>`;
  canvas.replaceWith(svgEl);
}

// ── IDE #03: Enhanced Heatmap — render ulang saat tap ──
// Fungsi ini sudah ada di renderLap(), ini adalah upgrade helper
function _upgradeHeatmap(){
  // Tambahkan interaction pada sel heatmap yang sudah ada
  document.querySelectorAll('.hm-cell[data-day]').forEach(cell=>{
    cell.style.cursor='pointer';
    cell.addEventListener('click',()=>{
      const day=+cell.dataset.day;
      const mo=+(cell.dataset.month??vM);
      const yr=+(cell.dataset.year??vY);
      showHeatmapDay(day,mo,yr);
    });
  });
}

// boot() dipanggil setelah semua skrip di bawah selesai dimuat (lihat akhir <body>)

// ── Hero spark & tab motion ──
/* v89 langkah 13: chip filter Transaksi memudar di tepi kanan sampai digeser ke ujung */
(function(){
  var c=document.getElementById('txChips');if(!c)return;
  function u(){c.classList.toggle('at-end',c.scrollLeft+c.clientWidth>=c.scrollWidth-4);}
  c.addEventListener('scroll',u,{passive:true});window.addEventListener('resize',u);
  setTimeout(u,300);
})();

// ── Redesain: sparkline hero (data aktual), gerak pindah tab, hitung naik ──
function heroSparkHtml(){
  try{
    var f=function(x){return x.getFullYear()+'-'+String(x.getMonth()+1).padStart(2,'0')+'-'+String(x.getDate()).padStart(2,'0')};
    var d={},has=0;
    (S.txs||[]).forEach(function(t){
      if(t.tipe!=='pemasukan'&&t.tipe!=='pengeluaran')return;
      var st=t.subTipe||'';
      if(st==='pindah'||st==='mutasi'||st==='transfer'||st==='koreksi')return;
      var k=String(t.tgl||'').slice(0,10);if(!k)return;
      d[k]=(d[k]||0)+(t.tipe==='pemasukan'?1:-1)*(+t.jumlah||0);
    });
    var now=new Date(),vals=[],cum=0,days=0;
    for(var i=29;i>=0;i--){var x=new Date(now);x.setDate(now.getDate()-i);var k=f(x);if(d[k]!==undefined)days++;cum+=(d[k]||0);vals.push(cum);}
    if(days<2)return '';
    var mn=Math.min.apply(null,vals),mx=Math.max.apply(null,vals),rg=(mx-mn)||1,W=300,H=46,pad=3;
    var pts=vals.map(function(v,i){return [(i/(vals.length-1))*W,H-pad-((v-mn)/rg)*(H-pad*2)]});
    var line=pts.map(function(p,i){return (i?'L':'M')+p[0].toFixed(1)+' '+p[1].toFixed(1)}).join(' ');
    return '<div class="bal-spark" role="img" aria-label="Arus kas bersih 30 hari terakhir"><svg viewBox="0 0 '+W+' '+H+'" preserveAspectRatio="none" aria-hidden="true"><defs><linearGradient id="hsg" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="#fff" stop-opacity=".28"/><stop offset="1" stop-color="#fff" stop-opacity="0"/></linearGradient></defs><path d="'+line+' L'+W+' '+H+' L0 '+H+' Z" fill="url(#hsg)"/><path d="'+line+'" fill="none" stroke="#fff" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" vector-effect="non-scaling-stroke"/></svg><span class="bal-spark-lbl">Arus kas bersih 30 hari</span></div>';
  }catch(e){return ''}
}
(function(){
  var last=null;
  function parse(t){
    var m=t.match(/[\d.,]+/);if(!m)return null;
    var raw=m[0];
    var cc=typeof getCurrencyCfg==='function'?getCurrencyCfg():{locale:'id-ID',dec:0};
    var isID=(cc.locale==='id-ID');
    var decSep=isID?',':'.';
    var grpRe=isID?/\./g:/,/g;
    var dec=(raw.split(decSep)[1]||'').length;
    var norm=raw.replace(grpRe,'');
    if(isID)norm=norm.replace(',','.');
    var v=parseFloat(norm);
    if(isNaN(v))return null;
    return{pre:t.slice(0,m.index),post:t.slice(m.index+raw.length),v:v,dec:dec,isID:isID};
  }
  function fmt(v,d,isID){
    var loc=isID?'id-ID':'en-US';
    if(d)return v.toLocaleString(loc,{minimumFractionDigits:d,maximumFractionDigits:d});
    return Math.round(v).toLocaleString(loc);
  }
  function count(el){
    if(!el||matchMedia('(prefers-reduced-motion:reduce)').matches)return;
    var p=parse(el.textContent||'');if(!p||p.v===0)return;
    var t0=performance.now(),D=750;
    (function f(n){var k=Math.min(1,(n-t0)/D),e=1-Math.pow(1-k,3);el.textContent=p.pre+fmt(p.v*e,p.dec,p.isID)+p.post;if(k<1)requestAnimationFrame(f);else el.textContent=p.pre+fmt(p.v,p.dec,p.isID)+p.post})(t0);
  }
  window.goTab = window.goTab || goTab;
  var _g=window.goTab;
  window.goTab=function(t){
    _g.apply(this,arguments);
    if(t===last)return; last=t;
    var pn=document.getElementById('p'+t.charAt(0).toUpperCase()+t.slice(1));
    if(pn){pn.classList.remove('pane-in');void pn.offsetWidth;pn.classList.add('pane-in');setTimeout(function(){pn.classList.remove('pane-in')},700)}
    if(t==='home')['hInc','hExp','hTab'].forEach(function(i){count(document.getElementById(i))});
  };
})();

// ── Global window exports for inline DOM handlers & bridges ──
window.generateSalt = generateSalt;
window.pbkdf2Hash = pbkdf2Hash;
window.sha256 = sha256;
window.runMigrations = runMigrations;
window.showSyncSuccessBadge = showSyncSuccessBadge;
window._syncAgeText = _syncAgeText;
window.setSyncStatus = setSyncStatus;
window._saveFotoSync = _saveFotoSync;
window._cfgOk = _cfgOk;
window._rc = _rc;
window._devId = _devId;
window._clean = _clean;
window._cj = _cj;
window._strip = _strip;
window._rand = _rand;
window._ensureIds = _ensureIds;
window._scheduleRender = _scheduleRender;
window._errMsg = _errMsg;
window._waitFirebaseReady = _waitFirebaseReady;
window.initFirebase = initFirebase;
window.schedulePush = schedulePush;
window._shrink = _shrink;
window._doPush = _doPush;
window.cloudPush = cloudPush;
window._listenErr = _listenErr;
window._applyCol = _applyCol;
window._applyFotos = _applyFotos;
window.cloudListen = cloudListen;
window._startSync = _startSync;
window._stopSync = _stopSync;
window._getLocalUserRooms = _getLocalUserRooms;
window._addLocalUserRoom = _addLocalUserRoom;
window._verifyRoomAccess = _verifyRoomAccess;
window._discoverUserRooms = _discoverUserRooms;
window._renderSavedRoomButtons = _renderSavedRoomButtons;
window.bootCloud = bootCloud;
window.refreshSync = refreshSync;
window.disableCloud = disableCloud;
window.cloudSignOut = cloudSignOut;
window._authMsg = _authMsg;
window.cloudTab = cloudTab;
window.cloudToggleEye = cloudToggleEye;
window.cloudForgot = cloudForgot;
window.cloudLogin = cloudLogin;
window._saveRoomCfg = _saveRoomCfg;
window.cloudCreateRoom = cloudCreateRoom;
window.cloudCreateRoomUI = cloudCreateRoomUI;
window.cloudMakeInvite = cloudMakeInvite;
window.cloudPickRoom = cloudPickRoom;
window.cloudJoinRoom = cloudJoinRoom;
window.cloudJoinRoomUI = cloudJoinRoomUI;
window._loginDecision = _loginDecision;
window._canDismissLogin = ()=>_lgCanDismiss;
window._lgEl = _lgEl;
window._lgErr = _lgErr;
window.lgTab = lgTab;
window.lgToggleEye = lgToggleEye;
window._lgStep = _lgStep;
window.showLogin = showLogin;
window.hideLogin = hideLogin;
window._lgReady = _lgReady;
window.lgSubmit = lgSubmit;
window._lgAfterAuth = _lgAfterAuth;
window._lgRefresh = _lgRefresh;
window.lgForgot = lgForgot;
window.lgLocal = lgLocal;
window.lgCreateRoom = lgCreateRoom;
window.lgPickRoom = lgPickRoom;
window.lgJoinRoom = lgJoinRoom;
window.lgSkipRoom = lgSkipRoom;
window.lgSwitchAccount = lgSwitchAccount;
window._loginGate = _loginGate;
window.accountRowTap = accountRowTap;
window.showCloudSetup = showCloudSetup;
window.showFirebaseDataChecker = showFirebaseDataChecker;
window.resetAutoLock = resetAutoLock;
window.getOrCreateDeviceId = getOrCreateDeviceId;
window._checkBiometricAvailable = _checkBiometricAvailable;
window.setupBiometric = setupBiometric;
window.doBiometricLogin = doBiometricLogin;
window.showBiometricSettings = showBiometricSettings;
window.lsInit = lsInit;
window.luid = luid;
window.migrateData = migrateData;
window.boot = boot;
window._showSplashOrApp = _showSplashOrApp;
window.animateNumber = animateNumber;
window.calcNetWorth = calcNetWorth;
window.getSmartSuggestions = getSmartSuggestions;
window.setQuickAmt = setQuickAmt;
window.getSmartAmts = getSmartAmts;
window.renderQuickAmts = renderQuickAmts;
window.refreshSmartAmts = refreshSmartAmts;
window.detectRecurring = detectRecurring;
window.addMonthSafe = addMonthSafe;
window._recNext = _recNext;
window._recOccurrences = _recOccurrences;
window.checkRecurringDue = checkRecurringDue;
window.catetRecurringBatch = catetRecurringBatch;
window.getBudgetAlerts = getBudgetAlerts;
window.calcProjection = calcProjection;
window.getCategoryPieData = getCategoryPieData;
window.getDayProgress = getDayProgress;
window.copyToClipboard = copyToClipboard;
window.fallbackCopy = fallbackCopy;
window._isWebView = _isWebView;
window._saveFileNative = _saveFileNative;
window._blobToBase64 = _blobToBase64;
window._xlsxSave = _xlsxSave;
window._pdfSave = _pdfSave;
window.exportSummarySheet = exportSummarySheet;
window.haptic = haptic;
window.smartDate = smartDate;
window.tagihanCountdown = tagihanCountdown;
window.getSpendingTrend = getSpendingTrend;
window.checkDuplicate = checkDuplicate;
window.calcIncomeDiversity = calcIncomeDiversity;
window.calcBudgetEfficiency = calcBudgetEfficiency;
window.exportTextSummary = exportTextSummary;
window.getUrgentNotifications = getUrgentNotifications;
window.renderNotifBadge = renderNotifBadge;
window.renderBentoGrid = renderBentoGrid;
window.renderBudgetRingCards = renderBudgetRingCards;
window.renderCashflowTimeline = renderCashflowTimeline;
window.renderMatCatChips = renderMatCatChips;
window.renderRadialDonut = renderRadialDonut;
window.renderBrutSummary = renderBrutSummary;
window.renderNetWorthBanner = renderNetWorthBanner;
window.renderQuickActions = renderQuickActions;
window.quickAddTx = quickAddTx;
window.renderBudgetAlerts = renderBudgetAlerts;
window.renderRatioBar = renderRatioBar;
window.renderHealthWidget = renderHealthWidget;
window.renderUpcomingTagihan = renderUpcomingTagihan;
window.renderGoalsWidget = renderGoalsWidget;
window.renderSmartInsights = renderSmartInsights;
window.animateBalanceNumber = animateBalanceNumber;
window.renderSearchBar = renderSearchBar;
window._obSyncUI = _obSyncUI;
window.obStep = obStep;
window.obPrev = obPrev;
window.obGo = obGo;
window.obFinish = obFinish;
window.startSplash = startSplash;
window.showForgotPin = showForgotPin;
window._wipeLocalKeepCloud = _wipeLocalKeepCloud;
window.forgotPinResetLocal = forgotPinResetLocal;
window.doEmergencyAccess = doEmergencyAccess;
window.spTab = spTab;
window._loadLockState = _loadLockState;
window._saveLockState = _saveLockState;
window._startPinCountdown = _startPinCountdown;
window._startPwCountdown = _startPwCountdown;
window._isPinLocked = _isPinLocked;
window.pk = pk;
window.pdel = pdel;
window.tryPw = tryPw;
window.togglePwEye = togglePwEye;
window.showMain = showMain;
window.changeLogo = changeLogo;
window.onLogoSel = onLogoSel;
window.setLogoEmoji = setLogoEmoji;
window.saveAppConfig = saveAppConfig;
window.getCurrencyCfg = getCurrencyCfg;
window._sameId = _sameId;
window._idVal = _idVal;
window._jsArg = _jsArg;
window.formatMoneyVal = formatMoneyVal;
window.compactNum = compactNum;
window.rp = rp;
window._fd1 = _fd1;
window.rps = rps;
window.today = today;
window.kn = kn;
window.an = an;
window.esc = esc;
window.getStartDay = getStartDay;
window.getCycleRange = getCycleRange;
window.getCurrentCycleMY = getCurrentCycleMY;
window.cycleMonthLabel = cycleMonthLabel;
window.cycleDayIndex = cycleDayIndex;
window.cycleWeekBuckets = cycleWeekBuckets;
window.syncCycleViews = syncCycleViews;
window._getGreeting = _getGreeting;
window.showQuickActSetting = showQuickActSetting;
window.toggleQA = toggleQA;
window.saveQAConfig = saveQAConfig;
window.isRealExpense = isRealExpense;
window.netOf = netOf;
window.isRealIncome = isRealIncome;
window.calcS = calcS;
window.txMonth = txMonth;
window.prevM = prevM;
window.projMonth = projMonth;
window.mtdPrev = mtdPrev;
window.dChart = dChart;
window.applyDark = applyDark;
window.toggleDark = toggleDark;
window.applyTheme = applyTheme;
window.setTheme = setTheme;
window.setAccent = setAccent;
window.openLb = openLb;
window.closeLb = closeLb;
window._clearSaldoCache = _clearSaldoCache;
window.hitungSaldoEfektif = hitungSaldoEfektif;
window.totalSaldoEfektif = totalSaldoEfektif;
window.hitungTabunganDiAkun = hitungTabunganDiAkun;
window.hitungLegacyTabunganAkun = hitungLegacyTabunganAkun;
window.totalTabunganAkumulasi = totalTabunganAkumulasi;
window._convertLegacyTabungToDalam = _convertLegacyTabungToDalam;
window.ki = ki;
window._getThemeKey = _getThemeKey;
window.ai = ai;
window.kc = kc;
window._backFromSubPane = _backFromSubPane;
window.renderAll = renderAll;
window.updHdr = updHdr;
window.formatRupiahInput = formatRupiahInput;
window.parseRupiahInput = parseRupiahInput;
window.formatDecimalInput = formatDecimalInput;
window.parseDecimalInput = parseDecimalInput;
window.calcHealthScore = calcHealthScore;
window.getAksiAktif = getAksiAktif;
window.renderAksiCepat = renderAksiCepat;
window.showManageAksi = showManageAksi;
window.toggleAksi = toggleAksi;
window.saveAksiCepat = saveAksiCepat;
window.renderWeeklySummary = renderWeeklySummary;
window._animHomeTotalSaldo = _animHomeTotalSaldo;
window.renderHome = renderHome;
window.setHomePeriod = setHomePeriod;
window.setHomePeriodView = setHomePeriodView;
window.renderChartHomePeriod = renderChartHomePeriod;
window.getBankLogo = getBankLogo;
window.txRow = txRow;
window._txAccBadgeHtml = _txAccBadgeHtml;
window.openTxDetail = openTxDetail;
window.confirmDelTx = confirmDelTx;
window.fmtTgl = fmtTgl;
window.getChartColors = getChartColors;
window.yScaleDynamic = yScaleDynamic;
window.mkGrad = mkGrad;
window.mkBarGrad = mkBarGrad;
window.chartDefaults = chartDefaults;
window._getPrevMonthData = _getPrevMonthData;
window.mkLineDS = mkLineDS;
window.mkBarDS = mkBarDS;
window.calcTrend = calcTrend;
window.deltaColor = deltaColor;
window.deltaArrow = deltaArrow;
window.renderChart6M = renderChart6M;
window.setTxFilter = setTxFilter;
window.resetAllTxFilters = resetAllTxFilters;
window.renderTxList = renderTxList;
window._loadMoreTx = _loadMoreTx;
window.setHome6mFilter = setHome6mFilter;
window.renderLap = renderLap;
window._lapOpenState = _lapOpenState;
window._lapRenderGroups = _lapRenderGroups;
window._lapRenderTren = _lapRenderTren;
window.toggleLapGroup = toggleLapGroup;
window.lapCumul = lapCumul;
window.renderChartCumul = renderChartCumul;
window.chM = chM;
window._getLapTrend6Data = _getLapTrend6Data;
window._renderLapTrendMarkup = _renderLapTrendMarkup;
window.setLapTrend = setLapTrend;
window.setLapPeriod = setLapPeriod;
window.setLapPeriodChart = setLapPeriodChart;
window.setLapPeriodView = setLapPeriodView;
window.toggleRecurringField = toggleRecurringField;
window.initTagUI = initTagUI;
window.loadTagsForEdit = loadTagsForEdit;
window.renderTagChips = renderTagChips;
window.renderTagPresets = renderTagPresets;
window.onTagKey = onTagKey;
window.commitTagInput = commitTagInput;
window.removeTag = removeTag;
window.togglePresetTag = togglePresetTag;
window.getTagsFromForm = getTagsFromForm;
window.getAllTags = getAllTags;
window.setTagFilter = setTagFilter;
window.exportPDFLaporan = exportPDFLaporan;
window.openBudgetHarianSetting = openBudgetHarianSetting;
window.saveBudgetHarian = saveBudgetHarian;
window.setHeatmapView = setHeatmapView;
window.closeHeatmapDayModal = closeHeatmapDayModal;
window.showHeatmapDay = showHeatmapDay;
window.renderChartT6Panels = renderChartT6Panels;
window.renderChartPeriod = renderChartPeriod;
window.renderChartDonutKat = renderChartDonutKat;
window._highlightDonutSegment = _highlightDonutSegment;
window.renderChartTrend = renderChartTrend;
window.renderChartMingguan = renderChartMingguan;
window.renderTab = renderTab;
window.openAddGoal = openAddGoal;
window.saveGoal = saveGoal;
window.updateGoalSaldo = updateGoalSaldo;
window.doUpdateGoalSaldo = doUpdateGoalSaldo;
window.delGoal = delGoal;
window.openAddTabunganTx = openAddTabunganTx;
window.renderGoalChart = renderGoalChart;
window._showGuardToast = _showGuardToast;
window._hideGuardToast = _hideGuardToast;
window._onPushDone = _onPushDone;
window._onSyncComplete = _onSyncComplete;
window._setSimapnBtnState = _setSimapnBtnState;
window.cloudPushWithCallback = cloudPushWithCallback;
window._editRefund = _editRefund;
window.saveTx = saveTx;
window.showTxKatFilter = showTxKatFilter;
window.applyTxKatFilter = applyTxKatFilter;
window.clearTxKatFilter = clearTxKatFilter;
window.showTxAkunFilter = showTxAkunFilter;
window.applyTxAkunFilter = applyTxAkunFilter;
window.clearTxAkunFilter = clearTxAkunFilter;
window._autoKatHasKw = _autoKatHasKw;
window.matchKatByDesk = matchKatByDesk;
window._hideAutoKatHint = _hideAutoKatHint;
window.autoMatchFormKat = autoMatchFormKat;
window._closeDeskSuggest = _closeDeskSuggest;
window._deskSuggestKey = _deskSuggestKey;
window.showDeskSuggest = showDeskSuggest;
window._pickSuggest = _pickSuggest;
window.pickDeskSuggest = pickDeskSuggest;
window.showBudgetHint = showBudgetHint;
window.renderSaldoMinusWarning = renderSaldoMinusWarning;
window.renderHariIniReminder = renderHariIniReminder;
window.setTabungMode = setTabungMode;
window.setType = setType;
window.populateTxAkunTo = populateTxAkunTo;
window.populateTxSelects = populateTxSelects;
window.openAddWithType = openAddWithType;
window._collapseAdvFields = _collapseAdvFields;
window._expandAdvFields = _expandAdvFields;
window.toggleAdvancedFields = toggleAdvancedFields;
window.openAdd = openAdd;
window.openEdit = openEdit;
window.delTx = delTx;
window.showAkun = showAkun;
window.editAkun = editAkun;
window.selEditAkunIco = selEditAkunIco;
window.saveEditAkun = saveEditAkun;
window.openAddAkun = openAddAkun;
window.selAkunIco = selAkunIco;
window.saveAkun = saveAkun;
window.delAkun = delAkun;
window._confirmDelAkun = _confirmDelAkun;
window.showRekonSaldo = showRekonSaldo;
window._hitungSelisihRekon = _hitungSelisihRekon;
window.simpanRekonSaldo = simpanRekonSaldo;
window.showTxAdvFilter = showTxAdvFilter;
window.showKat = showKat;
window.toggleAutoKat = toggleAutoKat;
window.openAddKatRule = openAddKatRule;
window.saveKatRule = saveKatRule;
window.delKatRule = delKatRule;
window.editKat = editKat;
window.selEditKatIco = selEditKatIco;
window.saveEditKat = saveEditKat;
window.openAddKat = openAddKat;
window.toggleEmojiPicker = toggleEmojiPicker;
window.selKatIco = selKatIco;
window.saveKat = saveKat;
window.delKat = delKat;
window._confirmDelKat = _confirmDelKat;
window.goToBudget = goToBudget;
window._backFromBudget = _backFromBudget;
window.chBudgetM = chBudgetM;
window.renderBudgetTrendChart = renderBudgetTrendChart;
window.openBudgetDetail = openBudgetDetail;
window._budgetYmKey = _budgetYmKey;
window._resetBudgetNotifCache = _resetBudgetNotifCache;
window.copyBudgetToNextMonth = copyBudgetToNextMonth;
window.applyBudgetTemplate = applyBudgetTemplate;
window.openBudgetTemplates = openBudgetTemplates;
window.showBudget = showBudget;
window.openAddBudget = openAddBudget;
window.previewBudgetSaran = previewBudgetSaran;
window.editBudget = editBudget;
window.saveBudget = saveBudget;
window.delBudget = delBudget;
window.setupBudgetNotif = setupBudgetNotif;
window.checkBudgetNotif = checkBudgetNotif;
window.checkBudgetToast = checkBudgetToast;
window.showNotifSetupSheet = showNotifSetupSheet;
window.showSetting = showSetting;
window.setPattern = setPattern;
window.applyPattern = applyPattern;
window.toggleBudgetAlert = toggleBudgetAlert;
window.toggleSaldoWarning = toggleSaldoWarning;
window.togglePrediksi = togglePrediksi;
window.toggleBudgetHarian = toggleBudgetHarian;
window.toggleHighContrast = toggleHighContrast;
window.toggleReduceMotion = toggleReduceMotion;
window.changeFontSize = changeFontSize;
window.setFontSize = setFontSize;
window.changeStartDay = changeStartDay;
window.setStartDay = setStartDay;
window.changeCurrency = changeCurrency;
window.promptConvertCurrency = promptConvertCurrency;
window.setCurrency = setCurrency;
window.changeEmergencyKey = changeEmergencyKey;
window.saveEmergencyKey = saveEmergencyKey;
window.editNama = editNama;
window.editPin = editPin;
window.savePin = savePin;
window.disPin = disPin;
window.editPw = editPw;
window.savePw = savePw;
window.disPw = disPw;
window.openExportMenu = openExportMenu;
window._xlsxStyleHeader = _xlsxStyleHeader;
window._xlsxFmtNum = _xlsxFmtNum;
window.exportExcel = exportExcel;
window.exportJSON = exportJSON;
window._saveBackupToSpreadsheet = _saveBackupToSpreadsheet;
window._getBackupList = _getBackupList;
window.getGSheetCfg = getGSheetCfg;
window.saveGSheetCfg = saveGSheetCfg;
window._getGSheetLastBackupTs = _getGSheetLastBackupTs;
window._setGSheetLastBackupTs = _setGSheetLastBackupTs;
window._sendToGSheet = _sendToGSheet;
window.testGSheetConnection = testGSheetConnection;
window.showGSheetSetup = showGSheetSetup;
window.saveAndTestGSheet = saveAndTestGSheet;
window.disconnectGSheet = disconnectGSheet;
window.backupToGSheetNow = backupToGSheetNow;
window.showRestoreFromGSheet = showRestoreFromGSheet;
window.restoreFromGSheetSnapshot = restoreFromGSheetSnapshot;
window.copyAppsScriptCode = copyAppsScriptCode;
window.deleteBackupEntry = deleteBackupEntry;
window.restoreFromSpreadsheet = restoreFromSpreadsheet;
window.showBackupSpreadsheet = showBackupSpreadsheet;
window.toggleAutoBackup = toggleAutoBackup;
window._autoBackupKey = _autoBackupKey;
window.checkAutoBackup = checkAutoBackup;
window.showAutoBackupBanner = showAutoBackupBanner;
window._removeBackupBanner = _removeBackupBanner;
window.doAutoBackupNow = doAutoBackupNow;
window.snoozeAutoBackup = snoozeAutoBackup;
window.dismissAutoBackup = dismissAutoBackup;
window.showBackupCenter = showBackupCenter;
window.showImport = showImport;
window.handleImportDrop = handleImportDrop;
window._previewImportFile = _previewImportFile;
window.doImport = doImport;
window._resetWarn = _resetWarn;
window.doReset = doReset;
window.confirmResetNoPin = confirmResetNoPin;
window.confirmReset = confirmReset;
window.onFotoSel = onFotoSel;
window._safeImgUrl = _safeImgUrl;
window.showFotoPreview = showFotoPreview;
window.resetFotoZone = resetFotoZone;
window.clearFoto = clearFoto;
window.scanStrukAI = scanStrukAI;
window.onFotoSelQuick = onFotoSelQuick;
window.onAndroidBack = onAndroidBack;
window.openCalc = openCalc;
window.closeCalc = closeCalc;
window.closeCalcOverlay = closeCalcOverlay;
window.calcNum = calcNum;
window.calcDot = calcDot;
window.calcOp = calcOp;
window.calcDel = calcDel;
window.calcClear = calcClear;
window.calcEval = calcEval;
window.calcUpdateDisplay = calcUpdateDisplay;
window.calcEqual = calcEqual;
window.calcPakai = calcPakai;
window.openSheet = openSheet;
window.closeSheet = closeSheet;
window._confirm = _confirm;
window.genInsights = genInsights;
window.filterByAnggota = filterByAnggota;
window.showAnggota = showAnggota;
window.pickEmoji = pickEmoji;
window.pickWarna = pickWarna;
window.saveAnggota = saveAnggota;
window.editAnggota = editAnggota;
window.pickEditEmoji = pickEditEmoji;
window.pickEditWarna = pickEditWarna;
window.saveEditAnggota = saveEditAnggota;
window.delAnggota = delAnggota;
window.showHutang = showHutang;
window.openAddHutang = openAddHutang;
window.selHutangTipe = selHutangTipe;
window.saveHutang = saveHutang;
window.bayarHutang = bayarHutang;
window.doBayarHutang = doBayarHutang;
window.delHutang = delHutang;
window.showBelanja = showBelanja;
window.catatBelanjaKeTx = catatBelanjaKeTx;
window.openAddBelanja = openAddBelanja;
window.addBlItem = addBlItem;
window.updBlItem = updBlItem;
window.updBlItemHarga = updBlItemHarga;
window.delBlItem = delBlItem;
window.saveBelanja = saveBelanja;
window.addItemBelanja = addItemBelanja;
window.doAddItemBelanja = doAddItemBelanja;
window.toggleItemBelanja = toggleItemBelanja;
window.delBelanja = delBelanja;
window.showTagihan = showTagihan;
window.filterTagihanList = filterTagihanList;
window.openAddTagihan = openAddTagihan;
window.selTagihanEmoji = selTagihanEmoji;
window.saveTagihan = saveTagihan;
window._nextTagihanDate = _nextTagihanDate;
window._isTagihanRecurring = _isTagihanRecurring;
window._spawnNextTagihanIfNeeded = _spawnNextTagihanIfNeeded;
window.tandaiLunas = tandaiLunas;
window.closeTandaiLunas = closeTandaiLunas;
window.confirmTandaiLunas = confirmTandaiLunas;
window.delTagihan = delTagihan;
window.showLapAnggota = showLapAnggota;
window.showHealthDetail = showHealthDetail;
window.getAnggotaOptions = getAnggotaOptions;
window.selAnggotaForm = selAnggotaForm;
window.renderMore = renderMore;
window.showCicilan = showCicilan;
window.openAddCicilan = openAddCicilan;
window.selCicilanIco = selCicilanIco;
window.saveAddCicilan = saveAddCicilan;
window.changeAutoLock = changeAutoLock;
window.setAutoLock = setAutoLock;
window.renderKal = renderKal;
window.kalChM = kalChM;
window.kalSelDate = kalSelDate;
window.renderKalDetail = renderKalDetail;
window.showAsetPage = showAsetPage;
window.filterAsetList = filterAsetList;
window.hitungNilaiAset = hitungNilaiAset;
window.hitungTotalAset = hitungTotalAset;
window.openAddAset = openAddAset;
window.onAsetTipeChange = onAsetTipeChange;
window.saveAset = saveAset;
window.openEditAset = openEditAset;
window.updateHargaAset = updateHargaAset;
window.doUpdateHargaAset = doUpdateHargaAset;
window.delAset = delAset;
window.getActiveNotifications = getActiveNotifications;
window.requestNotifPermission = requestNotifPermission;
window.sendLocalNotif = sendLocalNotif;
window._ensureTagihanNotifScheduler = _ensureTagihanNotifScheduler;
window.checkTagihanNotif = checkTagihanNotif;
window.setupTagihanNotif = setupTagihanNotif;
window.testBrowserNotif = testBrowserNotif;
window.showNotifCenter = showNotifCenter;
window.showPWAStatus = showPWAStatus;
window.showExportOptions = showExportOptions;
window.exportExcelRange = exportExcelRange;
window.shareReport = shareReport;
window.toast = toast;
window.openAddSafe = openAddSafe;
window.openQuickAdd = openQuickAdd;
window.qaAutoMatchKat = qaAutoMatchKat;
window.qaSetType = qaSetType;
window.doQuickSave = doQuickSave;
window._renderAnimatedSummaryStrip = _renderAnimatedSummaryStrip;
window._animCountUp = _animCountUp;
window._renderSparklines = _renderSparklines;
window.renderChartWaterfall = renderChartWaterfall;
window._buildGaugeSVG = _buildGaugeSVG;
window._renderBudgetGauges = _renderBudgetGauges;
window.renderChartStackedWeekly = renderChartStackedWeekly;
window.renderChartMultiPeriod = renderChartMultiPeriod;
window._upgradeHeatmap = _upgradeHeatmap;
window.heroSparkHtml = heroSparkHtml;

// Live mutable state bindings for legacy DOM/bridge compatibility
Object.defineProperties(window, {
  S: { get: () => S, set: (v) => { S = v; }, configurable: true },
  ROOM_ID: { get: () => ROOM_ID, set: (v) => { ROOM_ID = v; }, configurable: true },
  _fs: { get: () => _fs, set: (v) => { _fs = v; }, configurable: true },
  _auth: { get: () => _auth, set: (v) => { _auth = v; }, configurable: true },
  _fsReady: { get: () => _fsReady, set: (v) => { _fsReady = v; }, configurable: true },
  curTab: { get: () => curTab, set: (v) => { curTab = v; }, configurable: true },
  editId: { get: () => editId, set: (v) => { editId = v; }, configurable: true },
  dark: { get: () => dark, set: (v) => { dark = v; }, configurable: true },
  charts: { get: () => charts, set: (v) => { charts = v; }, configurable: true },
  DB: { get: () => DB, set: (v) => { DB = v; }, configurable: true },
  syncEnabled: { get: () => syncEnabled, set: (v) => { syncEnabled = v; }, configurable: true },
  APP_VERSION: { get: () => APP_VERSION, configurable: true },
  lastSyncAt: { get: () => lastSyncAt, set: (v) => { lastSyncAt = v; }, configurable: true },
  _lastLocalChange: { get: () => _lastLocalChange, set: (v) => { _lastLocalChange = v; }, configurable: true },
  LS: { get: () => LS, configurable: true },
  _rc: { get: () => _rc, configurable: true },
  _devId: { get: () => _devId, configurable: true },
  _TS: { get: () => _TS, configurable: true },
});
if (typeof window._qaTgl === 'undefined') window._qaTgl = null;

