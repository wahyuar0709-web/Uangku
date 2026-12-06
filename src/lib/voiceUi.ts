import { parseVoiceTx } from './voiceParser';
import type { Akun, Kat, KatRule } from '../types/finance';

interface SpeechRecognitionAlternative {
  transcript: string;
}
interface SpeechRecognitionResult {
  isFinal: boolean;
  0: SpeechRecognitionAlternative;
}
interface SpeechRecognitionEvent extends Event {
  results: ArrayLike<SpeechRecognitionResult>;
}
interface SpeechRecognitionErrorEvent extends Event {
  error: string;
}
interface SpeechRecognitionLike {
  lang: string;
  interimResults: boolean;
  continuous: boolean;
  maxAlternatives: number;
  onstart: (() => void) | null;
  onresult: ((e: SpeechRecognitionEvent) => void) | null;
  onerror: ((e: SpeechRecognitionErrorEvent) => void) | null;
  onend: (() => void) | null;
  start: () => void;
  stop: () => void;
  abort: () => void;
}

interface LegacyGlobals {
  S?: {
    kat: Kat[];
    akun: Akun[];
    config?: { autoKat?: boolean; katRules?: KatRule[] };
  };
  qaSetType?: (t: string) => void;
  haptic?: (t: string) => void;
  _qaTgl?: string | null;
  ukpVoiceParse?: typeof parseVoiceTx;
  ukpVoicePanelHTML?: () => string;
  voiceFillFromText?: (text: string) => void;
  voiceListen?: () => void;
  SpeechRecognition?: new () => SpeechRecognitionLike;
  webkitSpeechRecognition?: new () => SpeechRecognitionLike;
}

let rec: SpeechRecognitionLike | null = null;
const $ = (id: string) => document.getElementById(id);
const rupiah = (n: number) => 'Rp ' + Number(n).toLocaleString('id-ID');
const esc = (t: unknown) =>
  String(t == null ? '' : t).replace(/[&<>"']/g, (c) =>
    ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c] || c)
  );

const ICON_MIC =
  '<svg viewBox="0 0 24 24" width="26" height="26" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><rect x="9" y="3" width="6" height="11" rx="3"/><path d="M5 11a7 7 0 0014 0M12 18v3"/></svg>';
const ICON_STOP =
  '<svg viewBox="0 0 24 24" width="22" height="22" fill="currentColor" aria-hidden="true"><rect x="6" y="6" width="12" height="12" rx="2.5"/></svg>';

function ensureVoiceStyle(): void {
  if ($('vxStyle')) return;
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

function setVx(state: string, st: string, sub?: string): void {
  const box = $('vxBox');
  if (!box) return;
  box.classList.remove('on', 'ok', 'warn');
  if (state === 'on' || state === 'ok' || state === 'warn') box.classList.add(state);
  const b = $('qaMic');
  if (b) {
    b.innerHTML = state === 'on' ? ICON_STOP : ICON_MIC;
    b.setAttribute('aria-pressed', state === 'on' ? 'true' : 'false');
    b.setAttribute('aria-label', state === 'on' ? 'Berhenti merekam' : 'Catat dengan suara. Ketuk lalu bicara');
  }
  const stEl = $('vxSt');
  if (stEl) stEl.innerHTML = st;
  const subEl = $('vxSub');
  if (subEl) subEl.innerHTML = sub || '';
}

function setKatOptions(tipe: string, selectId: string | number | null): void {
  const w = window as unknown as LegacyGlobals;
  const el = $('qaKat') as HTMLSelectElement | null;
  if (!el || !w.S) return;
  const want = tipe === 'masuk' ? 'pemasukan' : 'pengeluaran';
  const cur = el.value;
  el.innerHTML = w.S.kat
    .filter((k) => k.tipe === want || (!k.tipe && want === 'pengeluaran'))
    .map((k) => '<option value="' + esc(k.id) + '">' + esc(k.nama) + '</option>')
    .join('');
  if (selectId != null) el.value = String(selectId);
  else if (Array.from(el.options).some((o) => o.value === cur)) el.value = cur;
}

function flash(ids: string[]): void {
  ids.forEach((id) => {
    const e = $(id);
    if (!e) return;
    e.classList.remove('vx-flash');
    void e.offsetWidth;
    e.classList.add('vx-flash');
  });
}

export function initVoiceBridge(): void {
  ensureVoiceStyle();
  const w = window as unknown as LegacyGlobals;
  w.ukpVoiceParse = parseVoiceTx;

  w.ukpVoicePanelHTML = function () {
    if (rec) {
      try {
        rec.abort();
      } catch {
        // ignore
      }
      rec = null;
    }
    const first = !localStorage.getItem('ukp_voiceSeen');
    return (
      '<div class="vx" id="vxBox">' +
      '<button id="qaMic" class="vx-btn" type="button" onclick="voiceListen()" aria-pressed="false" aria-label="Catat dengan suara. Ketuk lalu bicara">' +
      ICON_MIC +
      '</button>' +
      '<div class="vx-txt" id="qaHeard" role="status" aria-live="polite">' +
      '<div class="vx-st" id="vxSt">Ketuk mikrofon, lalu bicara</div>' +
      '<div class="vx-sub" id="vxSub">' +
      (first
        ? 'Browser akan meminta izin mikrofon saat pertama kali.'
        : 'Contoh: “kopi dua puluh lima ribu pakai BCA”') +
      '</div></div>' +
      '<div class="vx-bars" aria-hidden="true"><i></i><i></i><i></i><i></i></div>' +
      '</div>' +
      '<input id="qaSay" type="text" placeholder="Atau ketik kalimatnya di sini, lalu Enter" autocomplete="off" enterkeyhint="done" ' +
      'onkeydown="if(event.key===\'Enter\'){event.preventDefault();voiceFillFromText(this.value)}" onchange="voiceFillFromText(this.value)" ' +
      'style="width:100%;padding:10px 14px;border:2px solid var(--bdr);border-radius:12px;font-size:13px;background:var(--surf2);color:var(--txt);font-family:inherit;box-sizing:border-box">'
    );
  };

  w.voiceFillFromText = function (text: string) {
    text = String(text || '').trim();
    const sayEl = $('qaSay') as (HTMLInputElement & { _last?: string }) | null;
    const jmlEl = $('qaJml') as HTMLInputElement | null;
    if (!text || !jmlEl || (sayEl && sayEl._last === text)) return;
    if (sayEl) sayEl._last = text;

    const S = w.S;
    const katRules =
      S && S.config && S.config.autoKat !== false && Array.isArray(S.config.katRules)
        ? S.config.katRules
        : [];
    const r = parseVoiceTx(text, { kat: S?.kat || [], akun: S?.akun || [], katRules });
    if (!r.jumlah) {
      setVx(
        'warn',
        'Nominal belum terdengar',
        'Sebut jumlahnya, mis. “kopi <b>dua puluh lima ribu</b>”. Ketuk mikrofon untuk coba lagi.'
      );
      return;
    }

    if (typeof w.qaSetType === 'function') w.qaSetType(r.tipe);
    setKatOptions(r.tipe, r.katId);
    jmlEl.value = String(r.jumlah);

    const katNama = r.katId && S ? S.kat.find((k) => k.id == r.katId)?.nama || null : null;
    const deskEl = $('qaDesk') as HTMLInputElement | null;
    if (deskEl) deskEl.value = r.desk || katNama || 'Transaksi suara';

    const hintEl = $('qaAutoKatHint');
    if (hintEl) hintEl.style.display = 'none';

    const akunEl = $('qaAkun') as HTMLSelectElement | null;
    if (r.akunId != null && akunEl) akunEl.value = String(r.akunId);

    w._qaTgl = r.tgl || null;
    const tglEl = $('qaTgl') as HTMLInputElement | null;
    if (r.tgl && tglEl) tglEl.value = r.tgl;

    const akunNama = r.akunId != null && S ? S.akun.find((a) => a.id == r.akunId)?.nama || null : null;
    const masuk = r.tipe === 'masuk';
    const bits = [katNama, akunNama, r.tgl ? 'tgl ' + r.tgl : null].filter(Boolean).map(esc).join(' · ');
    setVx(
      'ok',
      '<span class="' +
        (masuk ? 'vx-inc' : 'vx-exp') +
        '">' +
        (masuk ? '＋ Masuk ' : '－ Keluar ') +
        rupiah(r.jumlah) +
        '</span>',
      (bits ? bits + '<br>' : '') + 'Periksa di bawah, lalu tekan <b>Simpan</b>.'
    );
    const save = $('qaSave');
    if (save) save.textContent = '✅ Simpan ' + rupiah(r.jumlah);
    flash(['qaJml', 'qaDesk', 'qaKat', 'qaAkun']);
    if (typeof w.haptic === 'function') w.haptic('medium');
  };

  w.voiceListen = function () {
    const SR = w.SpeechRecognition || w.webkitSpeechRecognition;
    const say = $('qaSay') as (HTMLInputElement & { _last?: string }) | null;
    if (!SR) {
      setVx(
        'warn',
        'Browser ini belum mendukung suara',
        'Ketik kalimatnya di kolom bawah, atau pakai ikon mikrofon di keyboard HP.'
      );
      if (say) say.focus();
      return;
    }
    if (rec) {
      try {
        rec.stop();
      } catch {
        // ignore
      }
      return;
    }

    const r = new SR();
    r.lang = 'id-ID';
    r.interimResults = true;
    r.continuous = false;
    r.maxAlternatives = 1;
    let finalText = '';
    let applied = false;
    let failed = false;

    r.onstart = () => {
      try {
        localStorage.setItem('ukp_voiceSeen', '1');
      } catch {
        // ignore
      }
      setVx('on', 'Mendengarkan…', 'Sebut nominal dan keterangan. Ketuk lagi untuk berhenti.');
      if (say) {
        say._last = '';
        say.value = '';
      }
      if (typeof w.haptic === 'function') w.haptic('light');
    };

    r.onresult = (e) => {
      let t = '';
      for (let i = 0; i < e.results.length; i++) t += e.results[i][0].transcript;
      finalText = t;
      if (say) say.value = t;
      const sub = $('vxSub');
      if (sub) sub.textContent = '“' + t + '”';
      if (e.results[e.results.length - 1].isFinal && !applied) {
        applied = true;
        w.voiceFillFromText?.(t);
      }
    };

    r.onerror = (e) => {
      failed = true;
      const messages: Record<string, [string, string]> = {
        'not-allowed': ['Izin mikrofon ditolak', 'Izinkan mikrofon untuk situs ini di pengaturan browser, lalu coba lagi.'],
        'service-not-allowed': ['Izin mikrofon ditolak', 'Izinkan mikrofon untuk situs ini di pengaturan browser, lalu coba lagi.'],
        'no-speech': ['Tidak ada suara terdengar', 'Ketuk mikrofon dan bicara lebih dekat.'],
        network: ['Butuh koneksi internet', 'Pengenalan suara memakai layanan online browser.'],
        'audio-capture': ['Mikrofon tidak ditemukan', 'Periksa mikrofon perangkat.'],
      };
      const m = messages[e.error];
      if (m) setVx('warn', m[0], m[1]);
    };

    r.onend = () => {
      rec = null;
      if (!applied && finalText) w.voiceFillFromText?.(finalText);
      else if (!applied && !failed)
        setVx('idle', 'Ketuk mikrofon, lalu bicara', 'Contoh: “kopi dua puluh lima ribu pakai BCA”');
      else if (!$('vxBox') || $('vxBox')?.classList.contains('on'))
        setVx('idle', 'Ketuk mikrofon, lalu bicara', '');
    };

    rec = r;
    try {
      r.start();
    } catch {
      rec = null;
      setVx('idle', 'Ketuk mikrofon, lalu bicara', '');
    }
  };
}
