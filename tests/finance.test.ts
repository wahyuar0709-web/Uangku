import { describe, it, expect } from 'vitest';
import {
  hitungNilaiAset,
  hitungTotalAset,
  calcNetWorthPure,
  isRealExpense,
  isRealIncome,
  calcS,
  netOf,
  hitungSelisihRekonPure,
  CycleTxCache,
} from '../src/lib/finance';
import type { Tx } from '../src/types/finance';

describe('finance calculations', () => {
  it('computes multi-unit asset valuation using qty * harga_unit and updates Net Worth', () => {
    const asets = [
      { id: 1, nama: 'Emas Antam', qty: 10, harga_unit: 1_500_000 },
      { id: 2, nama: 'Rumah', qty: 1, harga_unit: 500_000_000 },
    ];
    expect(hitungNilaiAset(asets[0])).toBe(15_000_000);
    expect(hitungTotalAset(asets)).toBe(515_000_000);

    const nw = calcNetWorthPure(
      25_000_000,
      asets,
      [{ id: 1, tipe: 'hutang', sisa: 5_000_000 }],
      [{ id: 1, saldo: 3_000_000, target: 10_000_000 }]
    );
    expect(nw.aset).toBe(515_000_000);
    expect(nw.hutang).toBe(5_000_000);
    expect(nw.goal).toBe(3_000_000);
    expect(nw.netto).toBe(25_000_000 + 515_000_000 - 5_000_000);
  });

  it('allows zero ("0") actual balance during account reconciliation', () => {
    expect(hitungSelisihRekonPure('', 0, 100_000).state).toBe('empty');

    const zeroDiff = hitungSelisihRekonPure('0', 0, 150_000);
    expect(zeroDiff.state).toBe('diff');
    expect(zeroDiff.selisih).toBe(-150_000);
    expect(zeroDiff.abs).toBe(150_000);
    expect(zeroDiff.isPlus).toBe(false);

    const zeroExact = hitungSelisihRekonPure('0', 0, 0);
    expect(zeroExact.state).toBe('matched');
    expect(zeroExact.selisih).toBe(0);
  });

  it('maintains cashflow invariants across income, expenses, transfers, koreksi, and savings', () => {
    const txs: Tx[] = [
      { id: 1, tgl: '2026-12-01', jumlah: 10_000_000, desk: 'Gaji', kat: 1, akun: 2, tipe: 'pemasukan' },
      { id: 2, tgl: '2026-12-02', jumlah: 2_000_000, desk: 'Belanja', kat: 12, akun: 2, tipe: 'pengeluaran' },
      { id: 3, tgl: '2026-12-03', jumlah: 1_500_000, desk: 'Nabung', kat: 33, akun: 2, tipe: 'pengeluaran', subTipe: 'tabungan' },
      { id: 4, tgl: '2026-12-04', jumlah: 500_000, desk: 'Pindah', kat: 0, akun: 2, tipe: 'pengeluaran', subTipe: 'pindah' },
      { id: 5, tgl: '2026-12-05', jumlah: 100_000, desk: 'Koreksi', kat: 0, akun: 1, tipe: 'pengeluaran', subTipe: 'koreksi' },
    ];

    expect(isRealIncome(txs[0])).toBe(true);
    expect(isRealExpense(txs[1])).toBe(true);
    expect(isRealExpense(txs[2])).toBe(false);
    expect(isRealExpense(txs[3])).toBe(false);
    expect(isRealExpense(txs[4])).toBe(false);

    const summary = calcS(txs);
    expect(summary.inc).toBe(10_000_000);
    expect(summary.exp).toBe(2_000_000);
    expect(summary.tab).toBe(1_500_000);
    expect(summary.net).toBe(6_500_000);
    expect(netOf(summary)).toBe(6_500_000);
  });

  it('memoizes cycle transactions and invalidates cache on mutation or cycle startDay changes', () => {
    const cache = new CycleTxCache();
    const txs: Tx[] = [
      { id: 1, tgl: '2026-11-26', jumlah: 100_000, desk: 'A', kat: 10, akun: 1, tipe: 'pengeluaran' },
      { id: 2, tgl: '2026-12-10', jumlah: 200_000, desk: 'B', kat: 10, akun: 1, tipe: 'pengeluaran' },
    ];
    let rangeCalls = 0;
    const getRange = (m: number, _y: number) => {
      rangeCalls += 1;
      if (m === 11) return { startISO: '2026-11-25', endExclusiveISO: '2026-12-25' };
      return { startISO: '2026-12-01', endExclusiveISO: '2027-01-01' };
    };

    const first = cache.getMonthTxs(txs, 11, 2026, 25, getRange);
    const second = cache.getMonthTxs(txs, 11, 2026, 25, getRange);
    expect(first).toBe(second);
    expect(first).toHaveLength(2);
    expect(rangeCalls).toBe(1);

    cache.invalidate();
    const afterInvalidate = cache.getMonthTxs(txs, 11, 2026, 25, getRange);
    expect(afterInvalidate).not.toBe(first);
    expect(rangeCalls).toBe(2);
  });
});
