/* UangKu Pro — voice-tx.js
   Catat transaksi lewat suara/kalimat: "beli kopi dua puluh lima ribu pakai BCA".
   Bagian 1: parser murni (bisa diuji di Node). Bagian 2: pengisi form Catat Cepat + mikrofon (browser). */
(function (root) {
  'use strict';

  const SAT = { nol: 0, satu: 1, dua: 2, tiga: 3, empat: 4, lima: 5, enam: 6, tujuh: 7, delapan: 8, sembilan: 9 };
  const SLANG = { seceng: 1000, goceng: 5000, ceban: 10000, gocap: 50000, cepek: 100000 };
  const SCALE = { ribu: 1e3, rb: 1e3, k: 1e3, juta: 1e6, jt: 1e6, miliar: 1e9 };
  const NUMW = new Set(['sepuluh', 'sebelas', 'belas', 'puluh', 'ratus', 'seratus', 'seribu', 'sejuta', 'setengah']);
  const FILLER = new Set(['rp', 'rupiah', 'catat', 'catatkan', 'tambah', 'tambahkan', 'transaksi', 'pengeluaran', 'pemasukan',
    'tolong', 'dong', 'ya', 'seharga', 'sebesar', 'senilai', 'sebanyak', 'harga', 'total', 'sekitar', 'kemarin', 'lusa', 'hari', 'ini', 'tadi']);

  const isDigit = (t) => /^\d[\d.,]*$/.test(t);
  const isNum = (t) => isDigit(t) || SAT[t] !== undefined || NUMW.has(t) || SCALE[t] !== undefined || SLANG[t] !== undefined;

  function numTok(t, next) {
    if (/^\d{1,3}([.,]\d{3})+$/.test(t)) return parseFloat(t.replace(/[.,]/g, ''));
    if (/^\d+[.,]\d+$/.test(t)) return parseFloat(t.replace(',', '.'));
    return parseInt(t.replace(/[.,]/g, ''), 10) || 0;
  }

  function calc(run) {
    let total = 0, cur = 0, unit = 0;
    for (let i = 0; i < run.length; i++) {
      const t = run[i];
      if (isDigit(t)) { cur += numTok(t, run[i + 1]); continue; }
      if (SAT[t] !== undefined) { unit = SAT[t]; continue; }
      if (SLANG[t] !== undefined) { total += SLANG[t]; continue; }
      if (t === 'sepuluh') { cur += 10; continue; }
      if (t === 'sebelas') { cur += 11; continue; }
      if (t === 'belas') { cur += unit + 10; unit = 0; continue; }
      if (t === 'puluh') { cur += (unit || 1) * 10; unit = 0; continue; }
      if (t === 'seratus') { cur += 100; continue; }
      if (t === 'ratus') { cur += (unit || 1) * 100; unit = 0; continue; }
      if (t === 'seribu') { total += 1e3; continue; }
      if (t === 'sejuta') { total += 1e6; continue; }
      if (t === 'setengah') { cur += unit + 0.5; unit = 0; continue; }
      if (SCALE[t] !== undefined) { cur += unit; unit = 0; total += (cur || 1) * SCALE[t]; cur = 0; continue; }
    }
    return Math.round(total + cur + unit);
  }

  function tokenize(text) {
    let s = String(text || '').toLowerCase();
    s = s.replace(/rp\.?\s*(?=\d)/g, ' ').replace(/(\d)\s*([a-z])/g, '$1 $2');
    return s.split(/\s+/).map((t) => (isDigit(t) ? t.replace(/[.,]+$/, '') : t.replace(/[.,!?;:]+$/g, ''))).filter(Boolean);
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

  function pickKat(low, tipe, kats) {
    const want = tipe === 'masuk' ? 'pemasukan' : 'pengeluaran';
    const pool = (kats || []).filter((k) => k.tipe === want || (!k.tipe && want === 'pengeluaran'));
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
  function pickAkun(low, akuns) {
    const list = akuns || [];
    let used = null;
    for (const a of list) {
      const n = String(a.nama || '').toLowerCase();
      if (!n) continue;
      const toks = n.split(/[^a-z0-9]+/).filter((w) => w.length >= 3 && !AKUN_STOP.has(w));
      const hitTok = toks.find((w) => new RegExp('\\b' + w + '\\b').test(low));
      if (low.includes(n) || hitTok) return { id: a.id, token: hitTok || n };
    }
    if (/\b(tunai|cash|kontan)\b/.test(low)) {
      const c = list.find((a) => /tunai|cash|kas|dompet/i.test(a.nama || ''));
      if (c) { used = c; return { id: c.id, token: (low.match(/\b(tunai|cash|kontan)\b/) || [])[1] }; }
    }
    return null;
  }

  function parse(text, ctx) {
    ctx = ctx || {};
    const heard = String(text || '').trim();
    const toks = tokenize(heard);
    const low = toks.join(' ');
    // cari semua "barisan angka", pilih nilai terbesar
    let best = null;
    for (let i = 0; i < toks.length;) {
      if (!isNum(toks[i]) || (toks[i] === 'k' && !(i > 0 && isDigit(toks[i - 1])))) { i++; continue; }
      let j = i;
      while (j < toks.length && isNum(toks[j])) j++;
      const run = toks.slice(i, j), v = calc(run);
      if (v >= 100 && (!best || v > best.v)) best = { v, i, j };
      i = j;
    }
    const jumlah = best ? best.v : 0;
    const tipe = detectTipe(low);
    const katId = pickKat(low, tipe, ctx.kat);
    const ak = pickAkun(low, ctx.akun);
    let tgl = null;
    const now = ctx.now ? new Date(ctx.now) : new Date();
    if (/\bkemarin lusa\b/.test(low)) { now.setDate(now.getDate() - 2); tgl = isoDate(now); }
    else if (/\bkemarin\b/.test(low)) { now.setDate(now.getDate() - 1); tgl = isoDate(now); }

    // keterangan: buang barisan angka, mata uang, kata pengisi, dan frasa akun
    let rest = toks.filter((_, idx) => !(best && idx >= best.i && idx < best.j));
    if (ak && ak.token) {
      const t = ak.token;
      const s = rest.join(' ').replace(new RegExp('\\b(pakai|pake|dengan|dari|lewat|via|menggunakan|ke)\\s+(bank\\s+)?' + t + '\\b', 'g'), ' ')
        .replace(new RegExp('\\b' + t + '\\b', 'g'), ' ');
      rest = s.split(/\s+/).filter(Boolean);
    }
    rest = rest.filter((w) => !FILLER.has(w) && !['pakai', 'pake', 'dengan', 'dari', 'lewat', 'via', 'untuk'].includes(w) || false);
    let desk = rest.join(' ').replace(/\s+/g, ' ').trim();
    if (desk) desk = desk.charAt(0).toUpperCase() + desk.slice(1);
    return { heard, jumlah, tipe, desk, katId, akunId: ak ? ak.id : null, tgl };
  }

  const api = { parse, _calc: calc, _tokenize: tokenize };
  if (typeof module !== 'undefined' && module.exports) module.exports = api;
  root.ukpVoiceParse = parse;
  if (typeof document === 'undefined') return;

  /* ───────────── Bagian browser: form Catat Cepat + mikrofon ───────────── */
  let rec = null;
  const $ = (id) => document.getElementById(id);
  const rupiah = (n) => 'Rp ' + (+n).toLocaleString('id-ID');

  function setKatOptions(tipe, selectId) {
    const el = $('qaKat'); if (!el || typeof S === 'undefined') return;
    const want = tipe === 'masuk' ? 'pemasukan' : 'pengeluaran';
    const cur = el.value;
    el.innerHTML = S.kat.filter((k) => k.tipe === want || (!k.tipe && want === 'pengeluaran'))
      .map((k) => '<option value="' + k.id + '">' + String(k.nama).replace(/</g, '&lt;') + '</option>').join('');
    if (selectId != null) el.value = String(selectId); else if ([...el.options].some((o) => o.value === cur)) el.value = cur;
  }

  root.voiceFillFromText = function (text) {
    text = String(text || '').trim();
    const sayEl = $('qaSay');
    if (!text || !$('qaJml') || (sayEl && sayEl._last === text)) return;
    if (sayEl) sayEl._last = text;
    const r = parse(text, { kat: S.kat, akun: S.akun });
    const heard = $('qaHeard');
    if (!r.jumlah) {
      if (heard) heard.textContent = '⚠️ Nominal tidak terdengar. Coba: "kopi dua puluh lima ribu".';
      return;
    }
    if (typeof window.qaSetType === 'function') window.qaSetType(r.tipe);
    setKatOptions(r.tipe, r.katId);
    $('qaJml').value = String(r.jumlah);
    $('qaDesk').value = r.desk || (r.katId ? (S.kat.find((k) => k.id == r.katId) || {}).nama : '') || 'Transaksi suara';
    if (r.akunId != null && $('qaAkun')) $('qaAkun').value = String(r.akunId);
    window._qaTgl = r.tgl || null;
    if (heard) {
      const kn = r.katId ? (S.kat.find((k) => k.id == r.katId) || {}).nama : null;
      heard.textContent = '✅ ' + (r.tipe === 'masuk' ? 'Masuk' : 'Keluar') + ' · ' + rupiah(r.jumlah) + (kn ? ' · ' + kn : '') +
        (r.tgl ? ' · ' + r.tgl : '') + ' — periksa, lalu tekan Simpan';
    }
    if (typeof haptic === 'function') haptic('light');
  };

  function micState(on) {
    const b = $('qaMic'); if (!b) return;
    b.textContent = on ? '⏹' : '🎤';
    b.style.background = on ? '#EF4444' : 'var(--p,#3158D4)';
    b.setAttribute('aria-pressed', on ? 'true' : 'false');
  }

  root.voiceListen = function () {
    const SR = root.SpeechRecognition || root.webkitSpeechRecognition;
    const say = $('qaSay');
    if (!SR) {
      if (typeof toast === 'function') toast('Browser belum mendukung suara. Ketik kalimatnya, atau pakai ikon mikrofon di keyboard.', 4500);
      if (say) say.focus();
      return;
    }
    if (rec) { try { rec.stop(); } catch (e) {} return; }
    const r = new SR();
    r.lang = 'id-ID'; r.interimResults = true; r.continuous = false; r.maxAlternatives = 1;
    let finalText = '', applied = false;
    r.onstart = () => { micState(true); const h = $('qaHeard'); if (h) h.textContent = '🎙️ Mendengarkan…'; if (say) say._last = ''; };
    r.onresult = (e) => {
      let t = '';
      for (let i = 0; i < e.results.length; i++) t += e.results[i][0].transcript;
      finalText = t; if (say) say.value = t;
      if (e.results[e.results.length - 1].isFinal && !applied) { applied = true; root.voiceFillFromText(t); }
    };
    r.onerror = (e) => {
      const m = { 'not-allowed': 'Izin mikrofon ditolak. Aktifkan di pengaturan browser.', 'service-not-allowed': 'Izin mikrofon ditolak.',
        'no-speech': 'Tidak ada suara terdengar. Coba lagi.', 'network': 'Pengenalan suara butuh internet.', 'audio-capture': 'Mikrofon tidak ditemukan.' }[e.error];
      if (m && typeof toast === 'function') toast('🎤 ' + m, 3500);
    };
    r.onend = () => { rec = null; micState(false); if (!applied && finalText) root.voiceFillFromText(finalText); };
    rec = r;
    try { r.start(); } catch (e) { rec = null; micState(false); }
  };
})(typeof window !== 'undefined' ? window : globalThis);
