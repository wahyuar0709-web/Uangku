const DB_NAME = 'uangku_pro_db';
const DB_VERSION = 1;
const STORE_COLLECTIONS = 'collections';
const STORE_FOTOS = 'fotos';
const STORE_META = 'meta';

// Heavy collections & photos live in IndexedDB; lightweight boot/theme flags remain in localStorage
const HEAVY_KEYS = new Set([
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
  'aksiCepatAktif',
  'backupList',
  'db_version',
  'onb_seen',
  'cloudCfg',
  'waCfg',
  'nid',
  'katRules',
]);

function openIDB(): Promise<IDBDatabase> {
  return new Promise((resolve, reject) => {
    if (typeof indexedDB === 'undefined') {
      reject(new Error('IndexedDB unavailable'));
      return;
    }
    const req = indexedDB.open(DB_NAME, DB_VERSION);
    req.onupgradeneeded = () => {
      const db = req.result;
      if (!db.objectStoreNames.contains(STORE_COLLECTIONS)) {
        db.createObjectStore(STORE_COLLECTIONS);
      }
      if (!db.objectStoreNames.contains(STORE_FOTOS)) {
        db.createObjectStore(STORE_FOTOS);
      }
      if (!db.objectStoreNames.contains(STORE_META)) {
        db.createObjectStore(STORE_META);
      }
    };
    req.onsuccess = () => resolve(req.result);
    req.onerror = () => reject(req.error || new Error('Failed to open IndexedDB'));
  });
}

function readAllStore(db: IDBDatabase, storeName: string): Promise<Map<string, unknown>> {
  return new Promise((resolve, reject) => {
    const out = new Map<string, unknown>();
    const tx = db.transaction(storeName, 'readonly');
    const store = tx.objectStore(storeName);
    const req = store.openCursor();
    req.onsuccess = () => {
      const cur = req.result;
      if (cur) {
        out.set(String(cur.key), cur.value);
        cur.continue();
      } else {
        resolve(out);
      }
    };
    req.onerror = () => reject(req.error);
  });
}

function idbPut(db: IDBDatabase, storeName: string, key: string, value: unknown): Promise<void> {
  return new Promise((resolve, reject) => {
    const tx = db.transaction(storeName, 'readwrite');
    tx.objectStore(storeName).put(value, key);
    tx.oncomplete = () => resolve();
    tx.onerror = () => reject(tx.error);
  });
}

function idbDelete(db: IDBDatabase, storeName: string, key: string): Promise<void> {
  return new Promise((resolve, reject) => {
    const tx = db.transaction(storeName, 'readwrite');
    tx.objectStore(storeName).delete(key);
    tx.oncomplete = () => resolve();
    tx.onerror = () => reject(tx.error);
  });
}

function idbClearAll(db: IDBDatabase): Promise<void> {
  return new Promise((resolve, reject) => {
    const tx = db.transaction([STORE_COLLECTIONS, STORE_FOTOS, STORE_META], 'readwrite');
    tx.objectStore(STORE_COLLECTIONS).clear();
    tx.objectStore(STORE_FOTOS).clear();
    tx.objectStore(STORE_META).clear();
    tx.oncomplete = () => resolve();
    tx.onerror = () => reject(tx.error);
  });
}

export class HybridStorage {
  private db: IDBDatabase | null = null;
  private colCache = new Map<string, unknown>();
  private fotoCache = new Map<string, string>();
  private pendingOps: Promise<void> = Promise.resolve();
  private ready = false;
  private onInvalidateCallback: ((k: string) => void) | null = null;

  setInvalidateHook(fn: (k: string) => void): void {
    this.onInvalidateCallback = fn;
  }

  async init(): Promise<void> {
    if (this.ready) return;
    try {
      this.db = await openIDB();
      const [cols, fotos, meta] = await Promise.all([
        readAllStore(this.db, STORE_COLLECTIONS),
        readAllStore(this.db, STORE_FOTOS),
        readAllStore(this.db, STORE_META),
      ]);

      cols.forEach((v, k) => this.colCache.set(k, v));
      fotos.forEach((v, k) => {
        if (typeof v === 'string') this.fotoCache.set(k, v);
      });

      const migrated = meta.get('migrated_v1') === true;
      if (!migrated) {
        await this.migrateFromLocalStorage();
      }
      this.ready = true;
    } catch (e) {
      console.warn('[Storage] IndexedDB fallback to localStorage:', e);
      this.db = null;
      this.ready = true;
    }
  }

  private async migrateFromLocalStorage(): Promise<void> {
    if (!this.db || typeof localStorage === 'undefined') return;
    const keysToRemove: string[] = [];

    for (let i = 0; i < localStorage.length; i++) {
      const fullKey = localStorage.key(i);
      if (!fullKey) continue;

      if (fullKey.startsWith('ukp_foto_')) {
        const txId = fullKey.slice('ukp_foto_'.length);
        const rawFoto = localStorage.getItem(fullKey);
        if (rawFoto && !this.fotoCache.has(txId)) {
          this.fotoCache.set(txId, rawFoto);
          await idbPut(this.db, STORE_FOTOS, txId, rawFoto);
        }
        keysToRemove.push(fullKey);
      } else if (fullKey.startsWith('ukp_')) {
        const k = fullKey.slice('ukp_'.length);
        if (HEAVY_KEYS.has(k)) {
          try {
            const parsed = JSON.parse(localStorage.getItem(fullKey) || 'null');
            if (parsed !== null && !this.colCache.has(k)) {
              this.colCache.set(k, parsed);
              await idbPut(this.db, STORE_COLLECTIONS, k, parsed);
            }
            keysToRemove.push(fullKey);
          } catch {
            // Keep unparseable entry intact rather than dropping data
          }
        }
      }
    }

    await idbPut(this.db, STORE_META, 'migrated_v1', true);
    // Remove heavy keys from localStorage ONLY after IDB persistence succeeds
    for (const lk of keysToRemove) {
      try {
        localStorage.removeItem(lk);
      } catch {
        // ignore quota/security errors on cleanup
      }
    }
  }

  private enqueue(op: () => Promise<void>): void {
    this.pendingOps = this.pendingOps.then(op).catch((e) => {
      console.warn('[Storage] Async IDB write error:', e);
    });
  }

  async flush(): Promise<void> {
    await this.pendingOps;
  }

  g<T = unknown>(k: string): T | null {
    if (HEAVY_KEYS.has(k) && this.db) {
      return this.colCache.has(k) ? (this.colCache.get(k) as T) : null;
    }
    try {
      const raw = localStorage.getItem('ukp_' + k);
      return raw ? (JSON.parse(raw) as T) : null;
    } catch {
      return null;
    }
  }

  s(k: string, v: unknown): void {
    let saveVal = v;
    if (k === 'txs' && Array.isArray(v)) {
      saveVal = v.map((t) => {
        if (t && typeof t === 'object' && typeof t.fotoUrl === 'string' && t.fotoUrl.startsWith('data:')) {
          this.saveFoto(String(t.id), t.fotoUrl);
          const { fotoUrl: _omitted, ...rest } = t;
          return rest;
        }
        return t;
      });
    }

    if (HEAVY_KEYS.has(k) && this.db) {
      if (saveVal === null || saveVal === undefined) {
        this.colCache.delete(k);
        const db = this.db;
        this.enqueue(() => idbDelete(db, STORE_COLLECTIONS, k));
      } else {
        // Clone plain JSON data into cache to avoid accidental shared-mutation surprises
        const cloned = JSON.parse(JSON.stringify(saveVal));
        this.colCache.set(k, cloned);
        const db = this.db;
        this.enqueue(() => idbPut(db, STORE_COLLECTIONS, k, cloned));
      }
    } else {
      try {
        if (saveVal === null || saveVal === undefined) {
          localStorage.removeItem('ukp_' + k);
        } else {
          localStorage.setItem('ukp_' + k, JSON.stringify(saveVal));
        }
      } catch (e: unknown) {
        console.warn('LS write fail', e);
      }
    }

    if (this.onInvalidateCallback) {
      this.onInvalidateCallback(k);
    }
  }

  d(k: string, v: unknown): void {
    if (this.g(k) === null) this.s(k, v);
  }

  saveFoto(txId: string | number, b64: string): void {
    const id = String(txId);
    if (!b64) {
      this.delFoto(id);
      return;
    }
    this.fotoCache.set(id, b64);
    if (this.db) {
      const db = this.db;
      this.enqueue(() => idbPut(db, STORE_FOTOS, id, b64));
    } else {
      try {
        localStorage.setItem('ukp_foto_' + id, b64);
      } catch (e) {
        console.warn('foto save fail', e);
      }
    }
  }

  loadFoto(txId: string | number): string {
    const id = String(txId);
    if (this.fotoCache.has(id)) {
      return this.fotoCache.get(id) || '';
    }
    try {
      return localStorage.getItem('ukp_foto_' + id) || '';
    } catch {
      return '';
    }
  }

  delFoto(txId: string | number): void {
    const id = String(txId);
    this.fotoCache.delete(id);
    if (this.db) {
      const db = this.db;
      this.enqueue(() => idbDelete(db, STORE_FOTOS, id));
    }
    try {
      localStorage.removeItem('ukp_foto_' + id);
    } catch {
      // ignore
    }
  }

  async clearAllFotos(): Promise<void> {
    this.fotoCache.clear();
    if (this.db) {
      const db = this.db;
      this.enqueue(
        () =>
          new Promise<void>((resolve, reject) => {
            const tx = db.transaction(STORE_FOTOS, 'readwrite');
            tx.objectStore(STORE_FOTOS).clear();
            tx.oncomplete = () => resolve();
            tx.onerror = () => reject(tx.error);
          })
      );
    }
    try {
      if (typeof localStorage !== 'undefined') {
        for (let i = localStorage.length - 1; i >= 0; i--) {
          const lk = localStorage.key(i);
          if (lk && lk.startsWith('ukp_foto_')) localStorage.removeItem(lk);
        }
      }
    } catch {
      // ignore
    }
  }

  async clearAll(): Promise<void> {
    this.colCache.clear();
    this.fotoCache.clear();
    if (this.db) {
      const db = this.db;
      await this.pendingOps;
      await idbClearAll(db);
    }
    try {
      localStorage.clear();
    } catch {
      // ignore
    }
  }
}

export const hybridStorage = new HybridStorage();
