import { describe, it, expect, beforeEach } from 'vitest';
import {
  FS_COLS,
  toEpochMs,
  mergeDocLWW,
  shouldAllowInitialPush,
  shouldKeepDeletedTombstone,
} from '../src/sync/syncEngine';
import { HybridStorage } from '../src/storage/idb';
import {
  enhanceAccessibility,
  onDialogOpened,
  onDialogClosed,
  syncNavAriaCurrent,
} from '../src/lib/domLifecycle';

describe('syncEngine LWW & timeout safety', () => {
  it('includes budgetHistory in Firestore collections list', () => {
    expect(FS_COLS).toContain('budgetHistory');
    expect(FS_COLS).toContain('txs');
    expect(FS_COLS).toContain('aset');
  });

  it('normalizes numbers, numeric strings, ISO strings, and Firestore timestamps', () => {
    expect(toEpochMs(1700000000000)).toBe(1700000000000);
    expect(toEpochMs('1700000000000')).toBe(1700000000000);
    expect(toEpochMs('2026-12-06T00:00:00.000Z')).toBe(Date.parse('2026-12-06T00:00:00.000Z'));
    expect(toEpochMs({ toMillis: () => 1700000000123 })).toBe(1700000000123);
    expect(toEpochMs({ seconds: 1700 })).toBe(1_700_000);
  });

  it('keeps newer local document instead of blindly overwriting with stale remote snapshot', () => {
    const localDoc = { id: 'tx1', desk: 'Baru Lokal', updatedAt: 2000 };
    const staleRemote = { id: 'tx1', desk: 'Lama Cloud', updatedAt: 1000 };
    const newerRemote = { id: 'tx1', desk: 'Baru Cloud', updatedAt: 3000 };

    expect(mergeDocLWW(localDoc, staleRemote).action).toBe('keep_local');
    expect(mergeDocLWW(localDoc, newerRemote).action).toBe('apply_remote');
    expect(mergeDocLWW(null, staleRemote).action).toBe('apply_remote');
  });

  it('prevents stale remote snapshots from resurrecting locally deleted records', () => {
    expect(shouldKeepDeletedTombstone(5000, 3000)).toBe(true);
    expect(shouldKeepDeletedTombstone(5000, 7000)).toBe(false);
    expect(shouldKeepDeletedTombstone(undefined, 3000)).toBe(false);
  });

  it('blocks initial push if initial cloud snapshots timed out', () => {
    expect(shouldAllowInitialPush({ initialSnapshotsComplete: false, timedOut: true })).toBe(false);
    expect(shouldAllowInitialPush({ initialSnapshotsComplete: true, timedOut: true })).toBe(false);
    expect(shouldAllowInitialPush({ initialSnapshotsComplete: true, timedOut: false })).toBe(true);
  });
});

describe('HybridStorage fallback & photo separation', () => {
  beforeEach(() => {
    localStorage.clear();
  });

  it('strips inline base64 photos from txs and stores them separately cleanly', async () => {
    const store = new HybridStorage();
    await store.init();
    store.s('txs', [
      { id: 99, tgl: '2026-12-06', jumlah: 15000, desk: 'Kopi', fotoUrl: 'data:image/jpeg;base64,AAAA' },
      { id: 100, tgl: '2026-12-06', jumlah: 25000, desk: 'Teh', fotoUrl: 'data:image/jpeg;base64,BBBB' },
    ]);

    const txs = store.g<Array<{ id: number; fotoUrl?: string }>>('txs');
    expect(txs).toHaveLength(2);
    expect(txs![0].fotoUrl).toBeUndefined();
    expect(store.loadFoto(99)).toBe('data:image/jpeg;base64,AAAA');

    store.delFoto(99);
    expect(store.loadFoto(99)).toBe('');

    await store.clearAllFotos();
    expect(store.loadFoto(100)).toBe('');
  });
});

describe('domLifecycle replacement for MutationObservers', () => {
  beforeEach(() => {
    document.body.innerHTML = '';
  });

  it('enhances accessibility, dialog focus tracking, and nav aria-current without observers', () => {
    document.body.innerHTML = `
      <nav>
        <button id="nbHome" class="nb on">Home</button>
        <button id="nbTx" class="nb">Tx</button>
      </nav>
      <div id="pHome"><button id="triggerBtn">Open</button></div>
      <div class="overlay" id="ovTest"><div class="sheet"><div class="sheet-title">Judul</div><div onclick="x()">Tap</div></div></div>
    `;
    const btn = document.getElementById('triggerBtn') as HTMLButtonElement;
    btn.focus();

    const ov = document.getElementById('ovTest') as HTMLElement;
    ov.classList.add('open');
    onDialogOpened(ov);

    const sheet = ov.querySelector('.sheet') as HTMLElement;
    expect(sheet.getAttribute('role')).toBe('dialog');
    expect(sheet.getAttribute('aria-modal')).toBe('true');

    const tapEl = ov.querySelector('[onclick="x()"]') as HTMLElement;
    expect(tapEl.getAttribute('role')).toBe('button');
    expect(tapEl.getAttribute('tabindex')).toBe('0');

    enhanceAccessibility(document);
    expect(document.querySelector('#pHome > h1.sr-only')?.textContent).toBe('Beranda');

    syncNavAriaCurrent();
    expect(document.getElementById('nbHome')?.getAttribute('aria-current')).toBe('page');
    expect(document.getElementById('nbTx')?.getAttribute('aria-current')).toBeNull();

    ov.classList.remove('open');
    onDialogClosed(ov);
  });
});
