import type { AsetItem, HutangItem, TabunganGoal, Tx } from '../types/finance';

export interface CycleRange {
  startISO: string;
  endExclusiveISO: string;
  dim?: number;
  startDate?: Date;
}

export interface RekonDiffResult {
  state: 'empty' | 'matched' | 'diff';
  selisih: number;
  abs: number;
  isPlus: boolean;
}

export function hitungNilaiAset(a: AsetItem | null | undefined): number {
  if (!a) return 0;
  const qty = Number(a.qty) || 0;
  const hargaUnit = Number(a.harga_unit) || 0;
  if (qty > 0 || hargaUnit > 0) {
    return qty * hargaUnit;
  }
  return Number(a.nilai) || 0;
}

export function hitungTotalAset(asets: AsetItem[] | null | undefined): number {
  if (!Array.isArray(asets)) return 0;
  return asets.reduce((s, a) => s + hitungNilaiAset(a), 0);
}

export function calcNetWorthPure(
  totalAkun: number,
  asets: AsetItem[],
  hutangs: HutangItem[],
  tabungan: TabunganGoal[]
): { akun: number; aset: number; hutang: number; goal: number; netto: number } {
  const totalAset = hitungTotalAset(asets);
  const totalHutang = (hutangs || [])
    .filter((h) => h && h.tipe === 'hutang' && (Number(h.sisa) || 0) > 0)
    .reduce((s, h) => s + (Number(h.sisa) || 0), 0);
  const totalGoal = (tabungan || []).reduce((s, g) => s + (Number(g.saldo) || 0), 0);
  return {
    akun: totalAkun,
    aset: totalAset,
    hutang: totalHutang,
    goal: totalGoal,
    netto: totalAkun + totalAset - totalHutang,
  };
}

export function isRealExpense(t: Tx | null | undefined): boolean {
  return (
    !!t &&
    t.tipe === 'pengeluaran' &&
    t.subTipe !== 'tabungan' &&
    t.subTipe !== 'pindah' &&
    t.subTipe !== 'mutasi' &&
    t.subTipe !== 'transfer' &&
    t.subTipe !== 'koreksi'
  );
}

export function isRealIncome(t: Tx | null | undefined): boolean {
  return (
    !!t &&
    t.tipe === 'pemasukan' &&
    t.subTipe !== 'pindah' &&
    t.subTipe !== 'mutasi' &&
    t.subTipe !== 'transfer' &&
    t.subTipe !== 'tabungan' &&
    t.subTipe !== 'koreksi'
  );
}

export function calcS(txs: Tx[]): { inc: number; exp: number; tab: number; net: number } {
  let masuk = 0;
  let keluar = 0;
  let tabung = 0;
  for (const t of txs || []) {
    if (!t) continue;
    const st = t.subTipe || '';
    if (st === 'pindah' || st === 'mutasi' || st === 'transfer' || st === 'koreksi') {
      continue;
    }
    if (t.tipe === 'pemasukan') {
      masuk += Number(t.jumlah) || 0;
    } else if (t.tipe === 'pengeluaran') {
      const amt = Number(t.jumlah) || 0;
      keluar += amt;
      if (st === 'tabungan') tabung += amt;
    }
  }
  return {
    inc: masuk,
    exp: keluar - tabung,
    tab: tabung,
    net: masuk - keluar,
  };
}

export function netOf(c: { inc?: number; exp?: number; tab?: number }): number {
  return (c.inc || 0) - (c.exp || 0) - (c.tab || 0);
}

/**
 * Compute reconciliation diff cleanly allowing literal 0 actual balance.
 */
export function hitungSelisihRekonPure(
  rawValue: string,
  aktual: number,
  saldoApp: number
): RekonDiffResult {
  const trimmed = String(rawValue || '').trim();
  if (trimmed === '') {
    return { state: 'empty', selisih: 0, abs: 0, isPlus: false };
  }
  const selisih = aktual - saldoApp;
  if (selisih === 0) {
    return { state: 'matched', selisih: 0, abs: 0, isPlus: false };
  }
  return {
    state: 'diff',
    selisih,
    abs: Math.abs(selisih),
    isPlus: selisih > 0,
  };
}

/**
 * Memoized transaction slice per billing cycle so repeated txMonth() calls in a render pass are O(1).
 */
export class CycleTxCache {
  private sourceRef: Tx[] | null = null;
  private sourceLength = -1;
  private cycleKey = '';
  private buckets = new Map<string, Tx[]>();
  private version = 0;

  invalidate(): void {
    this.version += 1;
    this.buckets.clear();
    this.sourceRef = null;
  }

  getMonthTxs(
    txs: Tx[],
    m: number,
    y: number,
    startDay: number,
    getRange: (mm: number, yy: number) => CycleRange
  ): Tx[] {
    const cKey = `${this.version}:${startDay}`;
    if (this.sourceRef !== txs || this.sourceLength !== txs.length || this.cycleKey !== cKey) {
      this.sourceRef = txs;
      this.sourceLength = txs.length;
      this.cycleKey = cKey;
      this.buckets.clear();
    }
    const key = `${y}-${m}`;
    const hit = this.buckets.get(key);
    if (hit) return hit;

    const r = getRange(m, y);
    const filtered = txs.filter((t) => t && t.tgl >= r.startISO && t.tgl < r.endExclusiveISO);
    this.buckets.set(key, filtered);
    return filtered;
  }
}
