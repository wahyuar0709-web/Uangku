import type { Akun, Kat, KatRule, VoiceParseContext, VoiceParseResult } from '../types/finance';

const SAT: Record<string, number> = {
  nol: 0,
  satu: 1,
  dua: 2,
  tiga: 3,
  empat: 4,
  lima: 5,
  enam: 6,
  tujuh: 7,
  delapan: 8,
  sembilan: 9,
};

const SLANG: Record<string, number> = {
  seceng: 1000,
  goceng: 5000,
  ceban: 10000,
  gocap: 50000,
  cepek: 100000,
};

const SCALE: Record<string, number> = {
  ribu: 1e3,
  rb: 1e3,
  k: 1e3,
  juta: 1e6,
  jt: 1e6,
  m: 1e9,
  miliar: 1e9,
  milyar: 1e9,
};

const NUMW = new Set([
  'sepuluh',
  'sebelas',
  'belas',
  'puluh',
  'ratus',
  'seratus',
  'seribu',
  'sejuta',
  'setengah',
]);

const FILLER = new Set([
  'rp',
  'rupiah',
  'catat',
  'catatkan',
  'tambah',
  'tambahkan',
  'transaksi',
  'pengeluaran',
  'pemasukan',
  'tolong',
  'dong',
  'ya',
  'seharga',
  'sebesar',
  'senilai',
  'sebanyak',
  'harga',
  'total',
  'sekitar',
  'kemarin',
  'lusa',
  'besok',
  'hari',
  'ini',
  'tadi',
]);

const PREP_DROP = new Set(['pakai', 'pake', 'dengan', 'dari', 'lewat', 'via', 'untuk']);

const isDigit = (t: string): boolean => /^\d[\d.,]*$/.test(t);
const isNegDigit = (t: string): boolean => /^-\d[\d.,]*$/.test(t);
const isScale = (t: string): boolean => SCALE[t] !== undefined;
const isNumStart = (t: string): boolean =>
  isDigit(t) || SAT[t] !== undefined || NUMW.has(t) || SLANG[t] !== undefined;
const isNumContinue = (t: string): boolean => isNumStart(t) || isScale(t);

function escRe(s: string): string {
  return String(s).replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

function numTok(t: string): number {
  if (/^\d{1,3}([.,]\d{3})+$/.test(t)) return parseFloat(t.replace(/[.,]/g, ''));
  if (/^\d+[.,]\d+$/.test(t)) return parseFloat(t.replace(',', '.'));
  return parseInt(t.replace(/[.,]/g, ''), 10) || 0;
}

export function calcRunValue(run: string[]): number {
  let total = 0;
  let cur = 0;
  let unit = 0;
  let hasMultiplier = false;

  for (let i = 0; i < run.length; i++) {
    const t = run[i];
    if (isDigit(t)) {
      cur += numTok(t);
      hasMultiplier = true;
      continue;
    }
    if (SAT[t] !== undefined) {
      unit = SAT[t];
      hasMultiplier = true;
      continue;
    }
    if (SLANG[t] !== undefined) {
      total += SLANG[t];
      hasMultiplier = true;
      continue;
    }
    if (t === 'sepuluh') {
      cur += 10;
      hasMultiplier = true;
      continue;
    }
    if (t === 'sebelas') {
      cur += 11;
      hasMultiplier = true;
      continue;
    }
    if (t === 'belas') {
      cur += unit + 10;
      unit = 0;
      hasMultiplier = true;
      continue;
    }
    if (t === 'puluh') {
      cur += (unit || 1) * 10;
      unit = 0;
      hasMultiplier = true;
      continue;
    }
    if (t === 'seratus') {
      cur += 100;
      hasMultiplier = true;
      continue;
    }
    if (t === 'ratus') {
      cur += (unit || 1) * 100;
      unit = 0;
      hasMultiplier = true;
      continue;
    }
    if (t === 'seribu') {
      total += 1e3;
      hasMultiplier = true;
      continue;
    }
    if (t === 'sejuta') {
      total += 1e6;
      hasMultiplier = true;
      continue;
    }
    if (t === 'setengah') {
      cur += unit + 0.5;
      unit = 0;
      hasMultiplier = true;
      continue;
    }
    if (SCALE[t] !== undefined) {
      // Scale token without any preceding multiplier/number word is invalid (e.g. standalone "rb")
      if (!hasMultiplier && cur === 0 && unit === 0) {
        return 0;
      }
      cur += unit;
      unit = 0;
      total += (cur || 1) * SCALE[t];
      cur = 0;
      hasMultiplier = false;
      continue;
    }
  }
  return Math.round(total + cur + unit);
}

export function tokenizeVoiceText(text: string): string[] {
  let s = String(text || '').toLowerCase();
  // Keep negative sign bound to digits even across "rp" or space (e.g. "- 50rb", "-rp 50rb")
  s = s.replace(/-\s*(?:rp\.?\s*)?(?=\d)/g, '-');
  s = s.replace(/(^|\s)rp\.?\s*(?=\d)/g, '$1 ');
  s = s.replace(/(\d)\s*([a-z])/g, '$1 $2');
  return s
    .split(/\s+/)
    .map((t) =>
      isDigit(t) || isNegDigit(t) ? t.replace(/[.,]+$/, '') : t.replace(/[.,!?;:]+$/g, '')
    )
    .filter(Boolean);
}

function isoDate(d: Date): string {
  return (
    d.getFullYear() +
    '-' +
    String(d.getMonth() + 1).padStart(2, '0') +
    '-' +
    String(d.getDate()).padStart(2, '0')
  );
}

const KAT_KELUAR: [RegExp, RegExp][] = [
  [/parkir|\btol\b|e-?toll/, /parkir|tol/],
  [
    /bensin|pertalite|pertamax|solar|ojek|ojol|gojek|grab(?!food)|taksi|taxi|\bbus\b|kereta|krl|angkot|transport|servis|oli\b/,
    /transport|bensin/,
  ],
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
  [
    /makan|minum|kopi|\bteh\b|bakso|nasi|\bmie\b|sarapan|jajan|snack|resto|warung|cafe|kafe|boba|ayam|sate|gofood|grabfood|lunch|dinner|\bes\b/,
    /makan|minum/,
  ],
  [/belanja|supermarket|indomaret|alfamart|pasar|sembako|minimarket|beli/, /offline|belanja/],
];

const KAT_MASUK: [RegExp, RegExp][] = [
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

function detectTipe(low: string): 'masuk' | 'keluar' {
  if (/pemasukan|uang masuk|income/.test(low)) return 'masuk';
  if (/pengeluaran|uang keluar/.test(low)) return 'keluar';
  if (/\b(beli|membeli|bayar|membayar|belanja|jajan|isi|topup|top up|keluar|traktir)\b/.test(low)) {
    return 'keluar';
  }
  if (
    /\b(gaji|gajian|terima|menerima|dapat|dapet|bonus|thr|komisi|cashback|dibayar|dibayarin|dikasih|diberi|hadiah|jual|menjual|terjual|laku|masuk|upah|rapel)\b/.test(
      low
    )
  ) {
    return 'masuk';
  }
  return 'keluar';
}

function pickKat(
  low: string,
  tipe: 'masuk' | 'keluar',
  kats?: Kat[],
  katRules?: KatRule[]
): string | number | null {
  const want = tipe === 'masuk' ? 'pemasukan' : 'pengeluaran';
  const pool = (kats || []).filter((k) => k.tipe === want || (!k.tipe && want === 'pengeluaran'));

  if (Array.isArray(katRules) && katRules.length) {
    for (const r of katRules) {
      const hit = pool.find((k) => String(k.id) === String(r.katId));
      if (!hit) continue;
      const kws = String(r.keywords || '')
        .split(/[,;\n]+/)
        .map((s) => s.trim().toLowerCase())
        .filter((s) => s.length >= 2);
      const matched = kws.some((kw) =>
        kw.length <= 3
          ? new RegExp('(?:^|[^a-z0-9])' + escRe(kw) + '(?:$|[^a-z0-9])').test(low)
          : low.includes(kw)
      );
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

function pickAkun(low: string, akuns?: Akun[]): { id: string | number; token: string } | null {
  const list = akuns || [];
  for (const a of list) {
    const n = String(a.nama || '').toLowerCase();
    if (!n) continue;
    const toks = n
      .split(/[^a-z0-9]+/)
      .filter((w) => w.length >= 3 && !AKUN_STOP.has(w));
    const hitTok = toks.find((w) => new RegExp('\\b' + escRe(w) + '\\b').test(low));
    if (low.includes(n) || hitTok) return { id: a.id, token: hitTok || n };
  }
  if (/\b(tunai|cash|kontan)\b/.test(low)) {
    const c = list.find((a) => /tunai|cash|kas|dompet/i.test(a.nama || ''));
    if (c) {
      const m = low.match(/\b(tunai|cash|kontan)\b/);
      return { id: c.id, token: (m && m[1]) || 'tunai' };
    }
  }
  return null;
}

interface NumericRun {
  v: number;
  i: number;
  j: number;
  hasScale: boolean;
  isNegative: boolean;
}

export function parseVoiceTx(text: string, ctx?: VoiceParseContext): VoiceParseResult {
  const c = ctx || {};
  const heard = String(text || '').trim();
  const toks = tokenizeVoiceText(heard);
  const low = toks.join(' ');

  const runs: NumericRun[] = [];
  let best: NumericRun | null = null;

  for (let i = 0; i < toks.length; ) {
    const tok = toks[i];
    // Handle negative numeric tokens (e.g. "-50rb" -> ["-50", "rb"]) without evaluating trailing scale to 1000
    if (isNegDigit(tok)) {
      let j = i + 1;
      let hasScale = false;
      while (j < toks.length && isNumContinue(toks[j])) {
        if (isScale(toks[j])) hasScale = true;
        j++;
      }
      runs.push({ v: 0, i, j, hasScale, isNegative: true });
      i = j;
      continue;
    }

    if (!isNumStart(tok)) {
      i++;
      continue;
    }

    let j = i;
    let hasScale = false;
    while (j < toks.length && isNumContinue(toks[j])) {
      if (isScale(toks[j])) hasScale = true;
      j++;
    }

    const slice = toks.slice(i, j);
    const v = calcRunValue(slice);
    const runObj: NumericRun = { v, i, j, hasScale, isNegative: false };
    runs.push(runObj);
    if (v >= 100 && (!best || v > best.v)) {
      best = runObj;
    }
    i = j;
  }

  const jumlah = best ? best.v : 0;
  const tipe = detectTipe(low);
  const katId = pickKat(low, tipe, c.kat, c.katRules);
  const ak = pickAkun(low, c.akun);

  // Extract relative dates BEFORE removing filler tokens
  let tgl: string | null = null;
  const now = c.now ? new Date(c.now) : new Date();
  if (/\bkemarin lusa\b/.test(low)) {
    now.setDate(now.getDate() - 2);
    tgl = isoDate(now);
  } else if (/\bkemarin\b/.test(low)) {
    now.setDate(now.getDate() - 1);
    tgl = isoDate(now);
  } else if (/\blusa\b/.test(low)) {
    now.setDate(now.getDate() + 2);
    tgl = isoDate(now);
  } else if (/\bbesok\b/.test(low)) {
    now.setDate(now.getDate() + 1);
    tgl = isoDate(now);
  } else if (/\bhari ini\b/.test(low)) {
    tgl = isoDate(now);
  }

  // Strip the chosen nominal run, any secondary monetary runs (e.g. "kopi 25rb roti 50rb"), and negative runs
  const removeIndices = new Set<number>();
  for (const r of runs) {
    if (r === best || r.isNegative || r.hasScale || r.v >= 100) {
      for (let idx = r.i; idx < r.j; idx++) {
        removeIndices.add(idx);
      }
    }
  }

  let rest = toks.filter((_, idx) => !removeIndices.has(idx));
  if (ak && ak.token) {
    const tEsc = escRe(ak.token);
    const s = rest
      .join(' ')
      .replace(
        new RegExp(
          '\\b(pakai|pake|dengan|dari|lewat|via|menggunakan|ke)\\s+(bank\\s+)?' +
            tEsc +
            '(?:\\b|(?=\\s|$))',
          'g'
        ),
        ' '
      )
      .replace(new RegExp('(?:^|\\s)' + tEsc + '(?:\\b|(?=\\s|$))', 'g'), ' ');
    rest = s.split(/\s+/).filter(Boolean);
  }

  rest = rest.filter((w) => !FILLER.has(w) && !PREP_DROP.has(w));
  let desk = rest.join(' ').replace(/\s+/g, ' ').trim();
  if (desk) desk = desk.charAt(0).toUpperCase() + desk.slice(1);

  return {
    heard,
    jumlah,
    tipe,
    desk,
    katId,
    akunId: ak ? ak.id : null,
    tgl,
  };
}
