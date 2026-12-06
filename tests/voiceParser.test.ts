import { describe, it, expect } from 'vitest';
import fs from 'node:fs';
import vm from 'node:vm';
import path from 'node:path';
import { parseVoiceTx, calcRunValue, tokenizeVoiceText } from '../src/lib/voiceParser';

const voiceSandbox: { ukpVoiceParse?: typeof parseVoiceTx } = {};
vm.runInNewContext(fs.readFileSync(path.resolve('voice-tx.js'), 'utf8'), voiceSandbox);
const legacyParse = voiceSandbox.ukpVoiceParse!;

const SAMPLE_CTX = {
  now: '2026-12-06T10:00:00',
  kat: [
    { id: 1, nama: 'Gaji / Upah', tipe: 'pemasukan' },
    { id: 10, nama: 'Makanan & Minuman', tipe: 'pengeluaran' },
    { id: 11, nama: 'Transport & Bensin', tipe: 'pengeluaran' },
    { id: 12, nama: 'Belanja Offline', tipe: 'pengeluaran' },
  ],
  akun: [
    { id: 1, nama: 'Kas Tunai' },
    { id: 2, nama: 'Bank BCA' },
    { id: 3, nama: 'GoPay' },
  ],
  katRules: [{ katId: 10, keywords: 'kopi, starbucks, teh' }],
};

describe('voiceParser (TS + voice-tx.js parity)', () => {
  it('ignores negative nominals like "-50rb"', () => {
    const rTs = parseVoiceTx('kopi -50rb', SAMPLE_CTX);
    expect(rTs.jumlah).toBe(0);
    const rTsSpaced = parseVoiceTx('kopi - rp 50rb', SAMPLE_CTX);
    expect(rTsSpaced.jumlah).toBe(0);
    expect(legacyParse('kopi -50rb', SAMPLE_CTX).jumlah).toBe(0);
  });

  it('parses milyar/miliar/"m" scale tokens accurately', () => {
    expect(calcRunValue(['5', 'm'])).toBe(5_000_000_000);
    expect(parseVoiceTx('jual rumah 2 miliar', SAMPLE_CTX).jumlah).toBe(2_000_000_000);
    expect(parseVoiceTx('terima warisan 3 milyar', SAMPLE_CTX).jumlah).toBe(3_000_000_000);
    expect(parseVoiceTx('cicilan tanah 5m pakai BCA', SAMPLE_CTX).jumlah).toBe(5_000_000_000);
    expect(legacyParse('jual rumah 2 miliar', SAMPLE_CTX).jumlah).toBe(2_000_000_000);
  });

  it('extracts relative dates including kemarin, kemarin lusa, besok, and lusa', () => {
    expect(parseVoiceTx('kopi 25rb besok', SAMPLE_CTX).tgl).toBe('2026-12-07');
    expect(parseVoiceTx('kopi 25rb lusa', SAMPLE_CTX).tgl).toBe('2026-12-08');
    expect(parseVoiceTx('kopi 25rb kemarin', SAMPLE_CTX).tgl).toBe('2026-12-05');
    expect(parseVoiceTx('kopi 25rb kemarin lusa', SAMPLE_CTX).tgl).toBe('2026-12-04');
    expect(legacyParse('kopi 25rb lusa', SAMPLE_CTX).tgl).toBe('2026-12-08');
  });

  it('strips secondary nominals when cleaning multi-nominal descriptions', () => {
    const r = parseVoiceTx('kopi 25rb roti 50rb pakai BCA', SAMPLE_CTX);
    expect(r.jumlah).toBe(50000);
    expect(r.desk).toBe('Kopi roti');
    expect(r.akunId).toBe(2);
    expect(r.katId).toBe(10);

    const rLegacy = legacyParse('kopi 25rb roti 50rb pakai BCA', SAMPLE_CTX);
    expect(rLegacy.jumlah).toBe(50000);
    expect(rLegacy.desk).toBe('Kopi roti');
  });

  it('keeps small item quantities (<100 without scale) in descriptions and parses slang', () => {
    const rQty = parseVoiceTx('beli 2 roti 20rb tunai', SAMPLE_CTX);
    expect(rQty.jumlah).toBe(20000);
    expect(rQty.desk).toContain('2 roti');
    expect(rQty.akunId).toBe(1);

    const rSlang = parseVoiceTx('gaji tambahan gocap', SAMPLE_CTX);
    expect(rSlang.jumlah).toBe(50000);
    expect(rSlang.tipe).toBe('masuk');
    expect(rSlang.katId).toBe(1);
  });

  it('rejects standalone scale tokens like "rb" without a multiplier', () => {
    expect(calcRunValue(['rb'])).toBe(0);
    expect(tokenizeVoiceText('kopi -50rb')).toEqual(['kopi', '-50', 'rb']);
  });
});
