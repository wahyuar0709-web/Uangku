export const FS_COLS = [
  'txs',
  'akun',
  'kat',
  'budget',
  'budgetHistory',
  'tabungan',
  'anggota',
  'hutang',
  'belanja',
  'tagihan',
  'aset',
] as const;

export type FsColName = (typeof FS_COLS)[number];

export interface SyncableRecord {
  id?: string | number;
  updatedAt?: string | number;
  deletedAt?: number;
  _u?: unknown;
  [key: string]: unknown;
}

export function toEpochMs(ts: unknown): number {
  if (typeof ts === 'number' && Number.isFinite(ts)) return ts;
  if (typeof ts === 'string' && ts.trim()) {
    const num = Number(ts);
    if (Number.isFinite(num) && /^\d+$/.test(ts.trim())) return num;
    const parsed = Date.parse(ts);
    return Number.isFinite(parsed) ? parsed : 0;
  }
  if (ts && typeof ts === 'object') {
    const maybe = ts as { toMillis?: () => number; seconds?: number };
    if (typeof maybe.toMillis === 'function') {
      const ms = maybe.toMillis();
      return Number.isFinite(ms) ? ms : 0;
    }
    if (typeof maybe.seconds === 'number') {
      return maybe.seconds * 1000;
    }
  }
  return 0;
}

export function mergeDocLWW<T extends SyncableRecord>(
  localItem: T | null | undefined,
  remoteItem: T,
  remoteServerTs?: unknown
): { action: 'apply_remote' | 'keep_local'; item: T } {
  if (!localItem) {
    return { action: 'apply_remote', item: remoteItem };
  }
  const localTs = toEpochMs(localItem.updatedAt);
  const remoteTs = Math.max(toEpochMs(remoteItem.updatedAt), toEpochMs(remoteServerTs));

  if (localTs > 0 && remoteTs > 0 && localTs > remoteTs) {
    return { action: 'keep_local', item: localItem };
  }
  return { action: 'apply_remote', item: remoteItem };
}

export function shouldKeepDeletedTombstone(
  deletedAtMs: unknown,
  remoteUpdatedAt: unknown,
  remoteServerTs?: unknown
): boolean {
  const delTs = toEpochMs(deletedAtMs);
  if (delTs <= 0) return false;
  const remoteTs = Math.max(toEpochMs(remoteUpdatedAt), toEpochMs(remoteServerTs));
  if (remoteTs <= 0) return true;
  return delTs > remoteTs;
}

export function shouldAllowInitialPush(state: {
  initialSnapshotsComplete: boolean;
  timedOut: boolean;
}): boolean {
  return state.initialSnapshotsComplete && !state.timedOut;
}
