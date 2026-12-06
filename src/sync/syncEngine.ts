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

export function dedupeRecordsById<T extends SyncableRecord>(
  items: T[]
): { items: T[]; changed: boolean } {
  if (!Array.isArray(items)) return { items: [], changed: false };
  const result: T[] = [];
  const indexById = new Map<string, number>();
  let changed = false;

  for (const item of items) {
    if (!item || typeof item !== 'object') {
      changed = true;
      continue;
    }
    const rawId = item.id;
    if (rawId === undefined || rawId === null || rawId === '') {
      result.push(item);
      continue;
    }
    const id = String(rawId);
    const existingIdx = indexById.get(id);
    if (existingIdx === undefined) {
      indexById.set(id, result.length);
      result.push(item);
    } else {
      changed = true;
      const existing = result[existingIdx];
      if (toEpochMs(item.updatedAt) >= toEpochMs(existing.updatedAt)) {
        result[existingIdx] = item;
      }
    }
  }

  return { items: result, changed };
}

export function isDefaultSeedRecord(col: FsColName | string, item: SyncableRecord | null | undefined): boolean {
  if (!item || typeof item !== 'object') return false;
  if (toEpochMs(item.updatedAt) !== 0) return false;
  const id = item.id === undefined || item.id === null ? '' : String(item.id);
  if (!id) return false;
  if (col === 'akun') {
    return id === '1' || id === '2' || id === '3' || id === '4';
  }
  if (col === 'anggota') {
    return id === '1' || id === '2' || id === '3';
  }
  if (col === 'kat') {
    const n = Number(id);
    return Number.isInteger(n) && n >= 1 && n <= 52 && String(n) === id;
  }
  return false;
}

export function shouldKeepLocalOnRemoteDelete(opts: {
  dirtyAt?: unknown;
  syncedAt?: unknown;
}): boolean {
  const dirtyTs = toEpochMs(opts.dirtyAt);
  if (dirtyTs <= 0) return false;
  const syncedTs = toEpochMs(opts.syncedAt);
  return dirtyTs > syncedTs;
}

export function mergeDocWithDirtyState<T extends SyncableRecord>(opts: {
  localItem: T | null | undefined;
  remoteItem: T;
  remoteServerTs?: unknown;
  isLocallyDirty: boolean;
  wasPreviouslySynced: boolean;
}): { action: 'apply_remote' | 'keep_local'; item: T } {
  if (!opts.localItem) {
    return { action: 'apply_remote', item: opts.remoteItem };
  }
  if (opts.wasPreviouslySynced && !opts.isLocallyDirty) {
    return { action: 'apply_remote', item: opts.remoteItem };
  }
  return mergeDocLWW(opts.localItem, opts.remoteItem, opts.remoteServerTs);
}

export function reconcileCollectionAgainstServer<T extends SyncableRecord>(opts: {
  col: FsColName | string;
  localItems: T[];
  remoteIds: Set<string>;
  syncedIds: Record<string, number>;
  dirtyIds: Record<string, number>;
  hasRemoteRoomData: boolean;
}): { items: T[]; removedIds: string[]; changed: boolean } {
  const deduped = dedupeRecordsById(opts.localItems);
  const nextItems: T[] = [];
  const removedIds: string[] = [];
  let changed = deduped.changed;

  for (const item of deduped.items) {
    const id = item.id === undefined || item.id === null ? '' : String(item.id);
    if (!id || opts.remoteIds.has(id)) {
      nextItems.push(item);
      continue;
    }

    const syncedAt = opts.syncedIds[id];
    const dirtyAt = opts.dirtyIds[id];

    if (syncedAt) {
      if (shouldKeepLocalOnRemoteDelete({ dirtyAt, syncedAt })) {
        nextItems.push(item);
      } else {
        removedIds.push(id);
        changed = true;
      }
      continue;
    }

    if (opts.hasRemoteRoomData && isDefaultSeedRecord(opts.col, item) && !(toEpochMs(dirtyAt) > 0)) {
      removedIds.push(id);
      changed = true;
      continue;
    }

    nextItems.push(item);
  }

  return { items: nextItems, removedIds, changed };
}

