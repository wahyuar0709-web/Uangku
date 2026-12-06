/* UangKu Pro — voice-tx.js
   Catat transaksi lewat suara/kalimat: "beli kopi dua puluh lima ribu pakai BCA".
   Bagian 1: parser murni (bisa diuji di Node). Bagian 2: pengisi form Catat Cepat + mikrofon (browser). */
(function (root) {
  'use strict';

  const SAT = { nol: 0, satu: 1, dua: 2, tiga: 3, empat: 4, lima: 5, enam: 6, tujuh: 7, delapan: 8, sembilan: 9 };
  const SLANG = { seceng: 1000, goceng: 5000, ceban: 10000, gocap: 50000, cepek: 100000 };
  const SCALE = { ribu: 1e3, rb: 1e3, k: 1e3, juta: 1e6, jt: 1e6, m: 1e9, miliar: 1e9, milyar: 1e9 };
  const NUMW = new Set(['sepuluh', 'sebelas', 'belas', 'puluh', 'ratus', 'seratus', 'seribu', 'sejuta', 'setengah']);
  const FILLER = new Set(['rp', 'rupiah', 'catat', 'catatkan', 'tambah', 'tambahkan', 'transaksi', 'pengeluaran', 'pemasukan',
    'tolong', 'dong', 'ya', 'seharga', 'sebesar', 'senilai', 'sebanyak', 'harga', 'total', 'sekitar', 'kemarin', 'lusa', 'besok', 'hari', 'ini', 'tadi']);

  const isDigit = (t) => /^\d[\d.,]*$/.test(t);
  const isNegDigit = (t) => /^-\d[\d.,]*$/.test(t);
  const isScale = (t) => SCALE[t] !== undefined;
  const isNumStart = (t) => isDigit(t) || SAT[t] !== undefined || NUMW.has(t) || SLANG[t] !== undefined;
  const isNumContinue = (t) => isNumStart(t) || isScale(t);

  function numTok(t) {
    if (/^\d{1,3}([.,]\d{3})+$/.test(t)) return parseFloat(t.replace(/[.,]/g, ''));
    if (/^\d+[.,]\d+$/.test(t)) return parseFloat(t.replace(',', '.'));
    return parseInt(t.replace(/[.,]/g, ''), 10) || 0;
  }

  function calc(run) {
    let total = 0, cur = 0, unit = 0, hasMultiplier = false;
    for (let i = 0; i < run.length; i++) {
      const t = run[i];
      if (isDigit(t)) { cur += numTok(t); hasMultiplier = true; continue; }
      if (SAT[t] !== undefined) { unit = SAT[t]; hasMultiplier = true; continue; }
      if (SLANG[t] !== undefined) { total += SLANG[t]; hasMultiplier = true; continue; }
      if (t === 'sepuluh') { cur += 10; hasMultiplier = true; continue; }
      if (t === 'sebelas') { cur += 11; hasMultiplier = true; continue; }
      if (t === 'belas') { cur += unit + 10; unit = 0; hasMultiplier = true; continue; }
      if (t === 'puluh') { cur += (unit || 1) * 10; unit = 0; hasMultiplier = true; continue; }
      if (t === 'seratus') { cur += 100; hasMultiplier = true; continue; }
      if (t === 'ratus') { cur += (unit || 1) * 100; unit = 0; hasMultiplier = true; continue; }
      if (t === 'seribu') { total += 1e3; hasMultiplier = true; continue; }
      if (t === 'sejuta') { total += 1e6; hasMultiplier = true; continue; }
      if (t === 'setengah') { cur += unit + 0.5; unit = 0; hasMultiplier = true; continue; }
      if (SCALE[t] !== undefined) {
        if (!hasMultiplier && cur === 0 && unit === 0) return 0;
        cur += unit; unit = 0; total += (cur || 1) * SCALE[t]; cur = 0; hasMultiplier = false; continue;
      }
    }
    return Math.round(total + cur + unit);
  }

  function tokenize(text) {
    let s = String(text || '').toLowerCase();
    s = s.replace(/-\s*(?:rp\.?\s*)?(?=\d)/g, '-').replace(/(^|\s)rp\.?\s*(?=\d)/g, '$1 ').replace(/(\d)\s*([a-z])/g, '$1 $2');
    return s.split(/\s+/).map((t) => (isDigit(t) || isNegDigit(t) ? t.replace(/[.,]+$/, '') : t.replace(/[.,!?;:]+$/g, ''))).filter(Boolean);
  }

  function isoDate(d) {
    return d.getFullYear() + '-' + String(d.getMonth() + 1).padStart(2, '0') + '-' + String(d.getDate()).padStart(2, '0');
  }

  const KAT_KELUAR = [
    [/parkir|\btol\b|e-?toll/, /parkir|tol/],
    [/bensin|pertalite|pertamax|solar|ojek|ojol|gojek|grab(?!food)|taksi|taxi|\bbus\b|kereta|krl|angkot|transport|servis|oli\b/, /transport|bensin/],
    [/pulsa|paket data|kuota/, /pulsa|data/],
    [/wifi|internet|indihome|tv kabel/, /internet|tv/],
    [/netflix|spotify|youtube|disney|vidio|langganan/, /streaming|langganan/],
    [/listrik|pln|token|pdam|\bair\b|\bgas\b|tagihan|bpjs|pajak/, /tagihan|utilitas/],
    [/obat|dokter|apotek|klinik|rumah sakit|vitamin|berobat/, /kesehatan|obat/],
    [/bioskop|nonton|game|wisata|liburan|hiburan/, /hiburan/],
    [/sekolah|spp|kuliah|buku|\bles\b|kursus/, /pendidikan/],
    [/popok|susu|mainan|\banak\b/, /keluarga|anak/],
    [/cicilan|kpr|kredit|angsuran/, /cicilan|kpr/],
    [/sedekah|zakat|infaq|infak|donasi/, /sedekah|zakat/],
    [/masjid|ibadah|kajian/, /ibadah/],
    [/salon|potong rambut|cukur|skincare|sabun|sampo/, /perawatan/],
    [/baju|celana|sepatu|jaket|kaos|fashion/, /pakaian|fashion/],
    [/\bgym\b|fitness|olahraga|futsal|renang/, /olahraga|fitness/],
    [/shopee|tokopedia|lazada|online|tiktok/, /online/],
    [/makan|minum|kopi|\bteh\b|bakso|nasi|\bmie\b|sarapan|jajan|snack|resto|warung|cafe|kafe|boba|ayam|sate|gofood|grabfood|lunch|dinner|\bes\b/, /makan|minum/],
    [/belanja|supermarket|indomaret|alfamart|pasar|sembako|minimarket|beli/, /offline|belanja/],
  ];
  const KAT_MASUK = [
    [/gaji|gajian|upah/, /gaji|upah/],
    [/bonus|\bthr\b|rapel/, /bonus|thr/],
    [/freelance|jasa|proyek/, /freelance|jasa/],
    [/dividen|investasi|bunga/, /investasi|dividen/],
    [/sewa|kontrakan|\bkos\b/, /sewa/],
    [/jual|terjual|laku/, /penjualan/],
    [/komisi|referral/, /komisi|referral/],
    [/hadiah|kiriman|dikasih|diberi/, /hadiah|kiriman/],
    [/ngajar|mengajar|\bles\b/, /mengajar|les/],
    [/usaha|dagang|omzet/, /bisnis|usaha/],
  ];

  function detectTipe(low) {
    if (/pemasukan|uang masuk|income/.test(low)) return 'masuk';
    if (/pengeluaran|uang keluar/.test(low)) return 'keluar';
    if (/\b(beli|membeli|bayar|membayar|belanja|jajan|isi|topup|top up|keluar|traktir)\b/.test(low)) return 'keluar';
    if (/\b(gaji|gajian|terima|menerima|dapat|dapet|bonus|thr|komisi|cashback|dibayar|dibayarin|dikasih|diberi|hadiah|jual|menjual|terjual|laku|masuk|upah|rapel)\b/.test(low)) return 'masuk';
    return 'keluar';
  }

  function pickKat(low, tipe, kats, katRules) {
    const want = tipe === 'masuk' ? 'pemasukan' : 'pengeluaran';
    const pool = (kats || []).filter((k) => k.tipe === want || (!k.tipe && want === 'pengeluaran'));
    if (Array.isArray(katRules) && katRules.length) {
      for (const r of katRules) {
        const hit = pool.find((k) => String(k.id) === String(r.katId));
        if (!hit) continue;
        const kws = String(r.keywords || '').split(/[,;\n]+/).map((s) => s.trim().toLowerCase()).filter((s) => s.length >= 2);
        const matched = kws.some((kw) => kw.length <= 3
          ? new RegExp('(?:^|[^a-z0-9])' + escRe(kw) + '(?:$|[^a-z0-9])').test(low)
          : low.includes(kw));
        if (matched) return hit.id;
      }
    }
    const rules = tipe === 'masuk' ? KAT_MASUK : KAT_KELUAR;
    for (const [kw, nm] of rules) {
      if (!kw.test(low)) continue;
      const hit = pool.find((k) => nm.test(String(k.nama || '').toLowerCase()));
      if (hit) return hit.id;
    }
    const words = low.split(/[^a-z]+/).filter((w) => w.length >= 4);
    for (const k of pool) {
      const n = String(k.nama || '').toLowerCase();
      if (words.some((w) => n.includes(w))) return k.id;
    }
    return null;
  }

  const AKUN_STOP = new Set(['bank', 'kas', 'akun', 'dompet', 'rekening', 'saldo', 'wallet', 'e']);
  const escRe = (s) => String(s).replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  function pickAkun(low, akuns) {
    const list = akuns || [];
    for (const a of list) {
      const n = String(a.nama || '').toLowerCase();
      if (!n) continue;
      const toks = n.split(/[^a-z0-9]+/).filter((w) => w.length >= 3 && !AKUN_STOP.has(w));
      const hitTok = toks.find((w) => new RegExp('\\b' + escRe(w) + '\\b').test(low));
      if (low.includes(n) || hitTok) return { id: a.id, token: hitTok || n };
    }
    if (/\b(tunai|cash|kontan)\b/.test(low)) {
      const c = list.find((a) => /tunai|cash|kas|dompet/i.test(a.nama || ''));
      if (c) { return { id: c.id, token: (low.match(/\b(tunai|cash|kontan)\b/) || [])[1] }; }
    }
    return null;
  }

  function parse(text, ctx) {
    ctx = ctx || {};
    const heard = String(text || '').trim();
    const toks = tokenize(heard);
    const low = toks.join(' ');
    const runs = [];
    let best = null;
    for (let i = 0; i < toks.length;) {
      if (isNegDigit(toks[i])) {
        let j = i + 1, hasScale = false;
        while (j < toks.length && isNumContinue(toks[j])) { if (isScale(toks[j])) hasScale = true; j++; }
        runs.push({ v: 0, i, j, hasScale, isNegative: true });
        i = j;
        continue;
      }
      if (!isNumStart(toks[i])) { i++; continue; }
      let j = i, hasScale = false;
      while (j < toks.length && isNumContinue(toks[j])) { if (isScale(toks[j])) hasScale = true; j++; }
      const run = toks.slice(i, j), v = calc(run);
      const r = { v, i, j, hasScale, isNegative: false };
      runs.push(r);
      if (v >= 100 && (!best || v > best.v)) best = r;
      i = j;
    }
    const jumlah = best ? best.v : 0;
    const tipe = detectTipe(low);
    const katId = pickKat(low, tipe, ctx.kat, ctx.katRules);
    const ak = pickAkun(low, ctx.akun);
    let tgl = null;
    const now = ctx.now ? new Date(ctx.now) : new Date();
    if (/\bkemarin lusa\b/.test(low)) { now.setDate(now.getDate() - 2); tgl = isoDate(now); }
    else if (/\bkemarin\b/.test(low)) { now.setDate(now.getDate() - 1); tgl = isoDate(now); }
    else if (/\blusa\b/.test(low)) { now.setDate(now.getDate() + 2); tgl = isoDate(now); }
    else if (/\bbesok\b/.test(low)) { now.setDate(now.getDate() + 1); tgl = isoDate(now); }
    else if (/\bhari ini\b/.test(low)) { tgl = isoDate(now); }

    const removeSet = new Set();
    runs.forEach((r) => {
      if (r === best || r.isNegative || r.hasScale || r.v >= 100) {
        for (let idx = r.i; idx < r.j; idx++) removeSet.add(idx);
      }
    });
    let rest = toks.filter((_, idx) => !removeSet.has(idx));
    if (ak && ak.token) {
      const tEsc = escRe(ak.token);
      const s = rest.join(' ').replace(new RegExp('\\b(pakai|pake|dengan|dari|lewat|via|menggunakan|ke)\\s+(bank\\s+)?' + tEsc + '(?:\\b|(?=\\s|$))', 'g'), ' ')
        .replace(new RegExp('(?:^|\\s)' + tEsc + '(?:\\b|(?=\\s|$))', 'g'), ' ');
      rest = s.split(/\s+/).filter(Boolean);
    }
    rest = rest.filter((w) => !FILLER.has(w) && !['pakai', 'pake', 'dengan', 'dari', 'lewat', 'via', 'untuk'].includes(w));
    let desk = rest.join(' ').replace(/\s+/g, ' ').trim();
    if (desk) desk = desk.charAt(0).toUpperCase() + desk.slice(1);
    return { heard, jumlah, tipe, desk, katId, akunId: ak ? ak.id : null, tgl };
  }

  const api = { parse, _calc: calc, _tokenize: tokenize };
  if (typeof module !== 'undefined' && module.exports) module.exports = api;
  root.ukpVoiceParse = parse;
  if (typeof document === 'undefined') return;

  /* ───────────── Bagian browser: panel suara di Catat Cepat ───────────── */
  let rec = null;
  const $ = (id) => document.getElementById(id);
  const rupiah = (n) => 'Rp ' + (+n).toLocaleString('id-ID');
  const esc = (t) => String(t == null ? '' : t).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));

  const ICON_MIC = '<svg viewBox="0 0 24 24" width="26" height="26" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><rect x="9" y="3" width="6" height="11" rx="3"/><path d="M5 11a7 7 0 0014 0M12 18v3"/></svg>';
  const ICON_STOP = '<svg viewBox="0 0 24 24" width="22" height="22" fill="currentColor" aria-hidden="true"><rect x="6" y="6" width="12" height="12" rx="2.5"/></svg>';

  if (!$('vxStyle')) {
    const st = document.createElement('style');
    st.id = 'vxStyle';
    st.textContent =
      '.vx{display:flex;align-items:center;gap:12px;padding:10px 12px;border-radius:18px;background:var(--surf2);border:1.5px solid var(--bdr);transition:background .2s,border-color .2s}' +
      '.vx.on{background:rgba(208,49,74,.09);border-color:var(--exp)}' +
      '.vx.ok{border-color:var(--inc)}' +
      '.vx.warn{border-color:#D97706}' +
      '.vx-btn{position:relative;flex-shrink:0;width:60px;height:60px;border-radius:50%;border:none;background:var(--p);color:#fff;display:flex;align-items:center;justify-content:center;cursor:pointer;box-shadow:0 4px 14px rgba(var(--prgb),.35);transition:transform .15s,background .2s}' +
      '.vx-btn:active{transform:scale(.93)}' +
      '.vx.on .vx-btn{background:var(--exp);box-shadow:0 0 0 0 rgba(208,49,74,.45);animation:vxPulse 1.4s ease-out infinite}' +
      '@keyframes vxPulse{0%{box-shadow:0 0 0 0 rgba(208,49,74,.45)}100%{box-shadow:0 0 0 18px rgba(208,49,74,0)}}' +
      '.vx-txt{flex:1;min-width:0}' +
      '.vx-st{font-size:14px;font-weight:800;color:var(--txt);line-height:1.3}' +
      '.vx-st b{font-weight:800}.vx-inc{color:var(--inc)}.vx-exp{color:var(--exp)}' +
      '.vx-sub{font-size:12px;color:var(--txt3);margin-top:2px;line-height:1.4;overflow-wrap:anywhere}' +
      '.vx-bars{display:none;gap:3px;align-items:center;height:20px;flex-shrink:0}' +
      '.vx.on .vx-bars{display:flex}' +
      '.vx-bars i{display:block;width:3px;height:6px;border-radius:2px;background:var(--exp);animation:vxBar .9s ease-in-out infinite}' +
      '.vx-bars i:nth-child(2){animation-delay:.15s}.vx-bars i:nth-child(3){animation-delay:.3s}.vx-bars i:nth-child(4){animation-delay:.45s}' +
      '@keyframes vxBar{0%,100%{height:6px}50%{height:20px}}' +
      '.vx-flash{animation:vxFlash 1.3s ease-out}' +
      '@keyframes vxFlash{0%{box-shadow:0 0 0 4px rgba(var(--prgb),.45)}100%{box-shadow:0 0 0 0 rgba(var(--prgb),0)}}' +
      '@media (prefers-reduced-motion:reduce){.vx.on .vx-btn,.vx-bars i,.vx-flash{animation:none}.vx-bars i{height:12px}}';
    document.head.appendChild(st);
  }

  // Markup panel — dipanggil dari openQuickAdd() di index.html
  root.ukpVoicePanelHTML = function () {
    if (rec) { try { rec.abort(); } catch (e) {} rec = null; }
    const first = !localStorage.getItem('ukp_voiceSeen');
    return '<div class="vx" id="vxBox">' +
      '<button id="qaMic" class="vx-btn" type="button" onclick="voiceListen()" aria-pressed="false" aria-label="Catat dengan suara. Ketuk lalu bicara">' + ICON_MIC + '</button>' +
      '<div class="vx-txt" id="qaHeard" role="status" aria-live="polite">' +
        '<div class="vx-st" id="vxSt">Ketuk mikrofon, lalu bicara</div>' +
        '<div class="vx-sub" id="vxSub">' + (first ? 'Browser akan meminta izin mikrofon saat pertama kali.' : 'Contoh: “kopi dua puluh lima ribu pakai BCA”') + '</div>' +
      '</div>' +
      '<div class="vx-bars" aria-hidden="true"><i></i><i></i><i></i><i></i></div>' +
    '</div>' +
    '<input id="qaSay" type="text" placeholder="Atau ketik kalimatnya di sini, lalu Enter" autocomplete="off" enterkeyhint="done" ' +
      'onkeydown="if(event.key===\'Enter\'){event.preventDefault();voiceFillFromText(this.value)}" onchange="voiceFillFromText(this.value)" ' +
      'style="width:100%;padding:10px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:13px;background:var(--surf2);color:var(--txt);font-family:inherit;box-sizing:border-box">';
  };

  function setVx(state, st, sub) {
    const box = $('vxBox'); if (!box) return;
    box.classList.remove('on', 'ok', 'warn');
    if (state === 'on' || state === 'ok' || state === 'warn') box.classList.add(state);
    const b = $('qaMic');
    if (b) {
      b.innerHTML = state === 'on' ? ICON_STOP : ICON_MIC;
      b.setAttribute('aria-pressed', state === 'on' ? 'true' : 'false');
      b.setAttribute('aria-label', state === 'on' ? 'Berhenti merekam' : 'Catat dengan suara. Ketuk lalu bicara');
    }
    if ($('vxSt')) $('vxSt').innerHTML = st;
    if ($('vxSub')) $('vxSub').innerHTML = sub || '';
  }

  function setKatOptions(tipe, selectId) {
    const el = $('qaKat'); if (!el || typeof S === 'undefined') return;
    const want = tipe === 'masuk' ? 'pemasukan' : 'pengeluaran';
    const cur = el.value;
    el.innerHTML = S.kat.filter((k) => k.tipe === want || (!k.tipe && want === 'pengeluaran'))
      .map((k) => '<option value="' + esc(k.id) + '">' + esc(k.nama) + '</option>').join('');
    if (selectId != null) el.value = String(selectId); else if ([...el.options].some((o) => o.value === cur)) el.value = cur;
  }

  function flash(ids) {
    ids.forEach((id) => { const e = $(id); if (!e) return; e.classList.remove('vx-flash'); void e.offsetWidth; e.classList.add('vx-flash'); });
  }

  root.voiceFillFromText = function (text) {
    text = String(text || '').trim();
    const sayEl = $('qaSay');
    if (!text || !$('qaJml') || (sayEl && sayEl._last === text)) return;
    if (sayEl) sayEl._last = text;
    const katRules = (typeof S !== 'undefined' && S.config && S.config.autoKat !== false && Array.isArray(S.config.katRules)) ? S.config.katRules : [];
    const r = parse(text, { kat: S.kat, akun: S.akun, katRules });
    if (!r.jumlah) {
      setVx('warn', 'Nominal belum terdengar', 'Sebut jumlahnya, mis. “kopi <b>dua puluh lima ribu</b>”. Ketuk mikrofon untuk coba lagi.');
      return;
    }
    if (typeof window.qaSetType === 'function') window.qaSetType(r.tipe);
    setKatOptions(r.tipe, r.katId);
    $('qaJml').value = String(r.jumlah);
    const katNama = r.katId ? (S.kat.find((k) => k.id == r.katId) || {}).nama : null;
    $('qaDesk').value = r.desk || katNama || 'Transaksi suara';
    if ($('qaAutoKatHint')) $('qaAutoKatHint').style.display = 'none';
    if (r.akunId != null && $('qaAkun')) $('qaAkun').value = String(r.akunId);
    window._qaTgl = r.tgl || null;
    if (r.tgl && $('qaTgl')) $('qaTgl').value = r.tgl;
    const akunNama = r.akunId != null ? (S.akun.find((a) => a.id == r.akunId) || {}).nama : null;
    const masuk = r.tipe === 'masuk';
    const bits = [katNama, akunNama, r.tgl ? 'tgl ' + r.tgl : null].filter(Boolean).map(esc).join(' · ');
    setVx('ok',
      '<span class="' + (masuk ? 'vx-inc' : 'vx-exp') + '">' + (masuk ? '＋ Masuk ' : '－ Keluar ') + rupiah(r.jumlah) + '</span>',
      (bits ? bits + '<br>' : '') + 'Periksa di bawah, lalu tekan <b>Simpan</b>.');
    const save = $('qaSave');
    if (save) save.textContent = '✅ Simpan ' + rupiah(r.jumlah);
    flash(['qaJml', 'qaDesk', 'qaKat', 'qaAkun']);
    if (typeof haptic === 'function') haptic('medium');
  };

  root.voiceListen = function () {
    const SR = root.SpeechRecognition || root.webkitSpeechRecognition;
    const say = $('qaSay');
    if (!SR) {
      setVx('warn', 'Browser ini belum mendukung suara', 'Ketik kalimatnya di kolom bawah, atau pakai ikon mikrofon di keyboard HP.');
      if (say) say.focus();
      return;
    }
    if (rec) { try { rec.stop(); } catch (e) {} return; }
    const r = new SR();
    r.lang = 'id-ID'; r.interimResults = true; r.continuous = false; r.maxAlternatives = 1;
    let finalText = '', applied = false, failed = false;
    r.onstart = () => {
      try { localStorage.setItem('ukp_voiceSeen', '1'); } catch (e) {}
      setVx('on', 'Mendengarkan…', 'Sebut nominal dan keterangan. Ketuk lagi untuk berhenti.');
      if (say) { say._last = ''; say.value = ''; }
      if (typeof haptic === 'function') haptic('light');
    };
    r.onresult = (e) => {
      let t = '';
      for (let i = 0; i < e.results.length; i++) t += e.results[i][0].transcript;
      finalText = t;
      if (say) say.value = t;
      const sub = $('vxSub'); if (sub) sub.textContent = '“' + t + '”';
      if (e.results[e.results.length - 1].isFinal && !applied) { applied = true; root.voiceFillFromText(t); }
    };
    r.onerror = (e) => {
      failed = true;
      const m = {
        'not-allowed': ['Izin mikrofon ditolak', 'Izinkan mikrofon untuk situs ini di pengaturan browser, lalu coba lagi.'],
        'service-not-allowed': ['Izin mikrofon ditolak', 'Izinkan mikrofon untuk situs ini di pengaturan browser, lalu coba lagi.'],
        'no-speech': ['Tidak ada suara terdengar', 'Ketuk mikrofon dan bicara lebih dekat.'],
        'network': ['Butuh koneksi internet', 'Pengenalan suara memakai layanan online browser.'],
        'audio-capture': ['Mikrofon tidak ditemukan', 'Periksa mikrofon perangkat.'],
      }[e.error];
      if (m) setVx('warn', m[0], m[1]);
    };
    r.onend = () => {
      rec = null;
      if (!applied && finalText) root.voiceFillFromText(finalText);
      else if (!applied && !failed) setVx('idle', 'Ketuk mikrofon, lalu bicara', 'Contoh: “kopi dua puluh lima ribu pakai BCA”');
      else if (!$('vxBox') || $('vxBox').classList.contains('on')) setVx('idle', 'Ketuk mikrofon, lalu bicara', '');
    };
    rec = r;
    try { r.start(); } catch (e) { rec = null; setVx('idle', 'Ketuk mikrofon, lalu bicara', ''); }
  };
})(typeof window !== 'undefined' ? window : globalThis);
