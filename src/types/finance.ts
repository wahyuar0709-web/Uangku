export type TxTipe = 'pemasukan' | 'pengeluaran' | 'tabungan' | string;

export interface Tx {
  id: string | number;
  tgl: string;
  jumlah: number;
  desk: string;
  kat: string | number;
  akun: string | number;
  note?: string;
  anggotaId?: string | number | null;
  tipe: TxTipe;
  subTipe?: string;
  tabungMode?: string;
  akunTo?: string | number | null;
  linkedId?: string | number | null;
  goalId?: string | number | null;
  tags?: string[];
  fotoUrl?: string;
  fotoId?: string;
  isRecurring?: boolean;
  recurringPeriod?: string;
  updatedAt?: string | number;
  createdAt?: number;
  deletedAt?: number;
  [key: string]: unknown;
}

export interface Akun {
  id: string | number;
  nama: string;
  saldoAwal?: number;
  saldo?: number;
  tipe?: string;
  updatedAt?: string | number;
  [key: string]: unknown;
}

export interface Kat {
  id: string | number;
  nama: string;
  tipe?: 'pemasukan' | 'pengeluaran' | 'tabungan' | string;
  ico?: string;
  updatedAt?: string | number;
  [key: string]: unknown;
}

export interface Budget {
  id: string | number;
  katId: string | number;
  amount: number;
  exp?: number;
  updatedAt?: string | number;
  [key: string]: unknown;
}

export type BudgetHistoryMap = Record<string, Budget[]>;

export interface TabunganGoal {
  id: string | number;
  nama?: string;
  saldo: number;
  target: number;
  updatedAt?: string | number;
  [key: string]: unknown;
}

export interface HutangItem {
  id: string | number;
  tipe: 'hutang' | 'piutang' | string;
  sisa: number;
  jatuhTempo?: string;
  updatedAt?: string | number;
  [key: string]: unknown;
}

export interface AsetItem {
  id: string | number;
  tipe?: string;
  nama: string;
  tempat?: string;
  qty?: number;
  harga_unit?: number;
  nilai?: number;
  catatan?: string;
  tglBeli?: string;
  updatedAt?: string | number;
  [key: string]: unknown;
}

export interface KatRule {
  katId: string | number;
  keywords: string;
}

export interface VoiceParseContext {
  kat?: Kat[];
  akun?: Akun[];
  katRules?: KatRule[];
  now?: Date | string | number;
}

export interface VoiceParseResult {
  heard: string;
  jumlah: number;
  tipe: 'masuk' | 'keluar';
  desk: string;
  katId: string | number | null;
  akunId: string | number | null;
  tgl: string | null;
}
