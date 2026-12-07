// @vitest-environment happy-dom
import fs from 'node:fs';
import path from 'node:path';
import * as acorn from 'acorn';
import { describe, expect, it } from 'vitest';

describe('legacyApp.js ESM integrity & boot smoke test', () => {
  it('exposes only top-level declared symbols on window (no template-string or block-scoped leaks)', () => {
    const filePath = path.resolve(process.cwd(), 'src/legacy/legacyApp.js');
    const code = fs.readFileSync(filePath, 'utf8');
    const ast = acorn.parse(code, { ecmaVersion: 'latest', sourceType: 'module', locations: true });

    const topDecls = new Set<string>();
    for (const node of ast.body) {
      if (node.type === 'FunctionDeclaration' && node.id) {
        topDecls.add(node.id.name);
      } else if (node.type === 'VariableDeclaration') {
        for (const d of node.declarations) {
          if (d.id.type === 'Identifier') topDecls.add(d.id.name);
        }
      } else if (node.type === 'ImportDeclaration') {
        for (const s of node.specifiers) {
          topDecls.add(s.local.name);
        }
      }
    }

    const danglingExports: Array<{ line: number; name: string }> = [];
    for (const node of ast.body) {
      if (
        node.type === 'ExpressionStatement' &&
        node.expression.type === 'AssignmentExpression' &&
        node.expression.left.type === 'MemberExpression' &&
        node.expression.left.object.type === 'Identifier' &&
        node.expression.left.object.name === 'window' &&
        node.expression.left.property.type === 'Identifier' &&
        node.expression.right.type === 'Identifier'
      ) {
        const rhsName = node.expression.right.name;
        if (!topDecls.has(rhsName)) {
          danglingExports.push({ line: node.loc?.start.line || 0, name: rhsName });
        }
      }
    }

    expect(danglingExports).toEqual([]);
  });

  it('imports src/main.ts and completes boot() without ReferenceError or fatal error', async () => {
    const htmlPath = path.resolve(process.cwd(), 'index.html');
    const rawHtml = fs.readFileSync(htmlPath, 'utf8');
    const bodyMatch = rawHtml.match(/<body[^>]*>([\s\S]*)<\/body>/i);
    const rawBody = bodyMatch ? bodyMatch[1] : '';
    document.body.innerHTML = rawBody.replace(/<script\b[\s\S]*?<\/script>/gi, '');

    // Replicate inline pre-boot helpers from index.html head
    const w = window as unknown as Record<string, unknown> & {
      goTab?: (tab: string) => void;
      __emergencyTimeout?: ReturnType<typeof setTimeout>;
    };
    w._parseLocalDate = (s: unknown) => {
      if (s instanceof Date) return s;
      const str = String(s || '').trim();
      return /^\d{4}-\d{2}-\d{2}$/.test(str) ? new Date(str + 'T00:00:00') : new Date(str);
    };
    (Date.prototype as Date & { toLocalISODate: (this: Date) => string }).toLocalISODate = function (
      this: Date
    ) {
      return (
        this.getFullYear() +
        '-' +
        String(this.getMonth() + 1).padStart(2, '0') +
        '-' +
        String(this.getDate()).padStart(2, '0')
      );
    };
    w.NativeBridge = {
      isBiometricAvailable: () => false,
      setStatusBarColor: () => {},
      setDarkMode: () => {},
      vibrate: () => {},
      saveFile: null,
      exitApp: () => {},
      saveRoomId: () => {},
      clearRoomId: () => {},
      getVersion: () => '0',
    };

    const errors: string[] = [];
    window.onerror = (msg) => {
      errors.push(String(msg));
      return false;
    };

    await import('../src/main');
    await new Promise((r) => setTimeout(r, 150));

    expect(errors).toEqual([]);
    expect(typeof w.boot).toBe('function');
    expect(typeof w.goTab).toBe('function');
    expect(typeof w.renderAll).toBe('function');
    expect(typeof w.saveTx).toBe('function');
    expect(typeof w.calcNetWorth).toBe('function');
    expect(typeof w.copyAppsScriptCode).toBe('function');

    w.goTab?.('tx');
    w.goTab?.('lap');
    w.goTab?.('more');
    w.goTab?.('home');
    expect(errors).toEqual([]);

    expect(w.__appModuleLoaded).toBe(true);
    expect(rawHtml).toContain('window.__appModuleLoaded');
    const viteCfg = fs.readFileSync(path.resolve(process.cwd(), 'vite.config.ts'), 'utf8');
    expect(viteCfg).toContain("importScripts: ['push-sw.js']");
    expect(viteCfg).toContain("'**/firebase-config.js'");

    const errScreen = document.getElementById('errorScreen');
    expect(errScreen?.style.display).not.toBe('flex');

    // Login decision & skip-room vs local-mode isolation
    const loginDecision = w._loginDecision as (o: Record<string, unknown>) => string;
    expect(loginDecision({ cfgOk: false, localMode: false, user: null, hasRoom: false })).toBe('none');
    expect(loginDecision({ cfgOk: true, localMode: true, user: null, hasRoom: false })).toBe('none');
    expect(loginDecision({ cfgOk: true, localMode: false, user: null, hasRoom: false })).toBe('auth');
    expect(loginDecision({ cfgOk: true, localMode: false, user: { uid: 'u1' }, hasRoom: false, roomSkipped: true })).toBe('none');
    expect(loginDecision({ cfgOk: true, localMode: false, user: { uid: 'u1' }, hasRoom: false, roomSkipped: false })).toBe('room');
    expect(loginDecision({ cfgOk: true, localMode: false, user: { uid: 'u1' }, hasRoom: true })).toBe('none');

    // Login tab ARIA & field clearing
    const lgTab = w.lgTab as (m: string) => void;
    const lgToggleEye = w.lgToggleEye as () => void;
    lgTab('up');
    expect(document.getElementById('lgTabUp')?.getAttribute('aria-selected')).toBe('true');
    expect(document.getElementById('lgTabIn')?.getAttribute('aria-selected')).toBe('false');
    (document.getElementById('lgPass2') as HTMLInputElement).value = 'secret123';
    lgTab('in');
    expect(document.getElementById('lgTabIn')?.getAttribute('aria-selected')).toBe('true');
    expect((document.getElementById('lgPass2') as HTMLInputElement).value).toBe('');
    lgToggleEye();
    expect(document.getElementById('lgEye')?.getAttribute('aria-pressed')).toBe('true');
    lgToggleEye();
    expect(document.getElementById('lgEye')?.getAttribute('aria-pressed')).toBe('false');

    // CSS layer order: .overlay must sit above .splash so showForgotPin() is visible
    const cssText = fs.readFileSync(path.resolve(process.cwd(), 'src/styles/app.css'), 'utf8');
    const ovZMatch = cssText.match(/\.overlay\{[^}]*z-index:(\d+)/);
    const spZMatch = cssText.match(/\.splash\{[^}]*z-index:(\d+)/);
    expect(Number(ovZMatch?.[1] || 0)).toBeGreaterThan(Number(spZMatch?.[1] || 0));

    // Firestore rules & sync safety: read rules must not apply isValidId(id) regex to list queries
    const rulesText = fs.readFileSync(path.resolve(process.cwd(), 'firestore.rules'), 'utf8');
    expect(rulesText).not.toMatch(/allow read:\s*if[^\n]*isValidId\(id\)/);
    expect(rulesText).toContain('allow list: if signedIn() && resource.data.ownerUid == request.auth.uid;');
    const legacyText = fs.readFileSync(path.resolve(process.cwd(), 'src/legacy/legacyApp.js'), 'utf8');
    expect(legacyText).toContain('await _verifyRoomAccessDetailed(u,cfg.roomId)');

    // 2-email 1-room guard: hide Buat Room Keluarga when account already has a room
    const showLoginFn = w.showLogin as (step: string, cb?: unknown, rooms?: Array<{ id: string; role: string }>) => void;
    showLoginFn('room', undefined, [{ id: 'Rfamily12345', role: 'owner' }]);
    expect(document.getElementById('lgCreateWrap')?.style.display).toBe('none');
    expect(document.getElementById('lgSavedRooms')?.style.display).toBe('block');
    showLoginFn('room', undefined, []);
    expect(document.getElementById('lgCreateWrap')?.style.display).toBe('block');

    // Notification end-to-end & WA removal checks
    expect(w.sendWANotif).toBeUndefined();
    expect(w.showWASetting).toBeUndefined();
    expect(w.showWAReportSettings).toBeUndefined();
    expect(w.getWACfg).toBeUndefined();
    expect(w.saveWACfg).toBeUndefined();
    expect(w.toggleWA).toBeUndefined();
    expect(w.buildWAMsg).toBeUndefined();
    expect(legacyText).not.toMatch(/wa\.me|Kirim WA|Laporan WA/i);
    expect(rawHtml).not.toContain('id="ico-wa"');

    // Unified notification source of truth & toggle filtering
    const S = w.S as {
      akun: Array<{ id: string; nama: string; tipe: string; saldo: number; saldoAwal?: number }>;
      kat: Array<{ id: string; nama: string; tipe: string }>;
      txs: Array<Record<string, unknown>>;
      budget: Array<{ katId: string; amount: number }>;
      hutang: Array<{ id: string; tipe: string; nama: string; sisa: number; jatuhTempo: string }>;
      tagihan: Array<{ id: string; nama: string; jumlah: number; tgl: string; lunas: boolean }>;
      config: Record<string, unknown>;
    };
    const origAkun = [...S.akun];
    const origBudget = [...S.budget];
    const origHutang = [...S.hutang];
    const origTagihan = [...S.tagihan];
    const origTxs = [...S.txs];
    const origCfg = { ...S.config };

    const todayStr = (new Date() as Date & { toLocalISODate: () => string }).toLocalISODate();
    S.akun = [{ id: 'ak_test_minus', nama: 'Dompet Minus', tipe: 'tunai', saldo: -50000, saldoAwal: -50000 }];
    S.kat = [{ id: 'kat_test_1', nama: 'Makan Test', tipe: 'pengeluaran' }];
    S.txs = [{ id: 'tx_test_1', tipe: 'pengeluaran', jumlah: 90000, kat: 'kat_test_1', akun: 'ak_test_minus', tgl: todayStr, ket: 'Tes' }];
    S.budget = [{ katId: 'kat_test_1', amount: 100000 }];
    S.hutang = [{ id: 'ht_test_1', tipe: 'hutang', nama: 'Budi', sisa: 25000, jatuhTempo: todayStr }];
    S.tagihan = [{ id: 'tg_test_1', nama: 'Listrik', jumlah: 150000, tgl: todayStr, lunas: false }];
    S.config.budgetAlert = true;
    S.config.saldoWarning = true;

    const getActiveNotifications = w.getActiveNotifications as () => Array<{ kind: string }>;
    const getBudgetAlerts = w.getBudgetAlerts as () => Array<unknown>;
    const renderSaldoMinusWarning = w.renderSaldoMinusWarning as () => string;
    const renderHome = w.renderHome as () => void;
    const renderNotifBadge = w.renderNotifBadge as () => void;

    if (typeof w._clearSaldoCache === 'function') (w._clearSaldoCache as () => void)();
    const activeAll = getActiveNotifications();
    expect(activeAll.some((n) => n.kind === 'hutang')).toBe(true);
    expect(activeAll.some((n) => n.kind === 'tagihan')).toBe(true);
    expect(activeAll.some((n) => n.kind === 'budget')).toBe(true);
    expect(activeAll.some((n) => n.kind === 'saldo')).toBe(true);

    renderHome();
    renderNotifBadge();
    const homeBellCount = document.querySelector('#homeBody .hbtn .badge-cnt')?.textContent;
    const navMoreCount = document.querySelector('.nb:last-child .notif-badge')?.textContent;
    const expectedLabel = activeAll.length > 9 ? '9+' : String(activeAll.length);
    expect(homeBellCount).toBe(expectedLabel);
    expect(navMoreCount).toBe(expectedLabel);

    // Toggling budgetAlert & saldoWarning off must suppress both cards and notifications
    S.config.budgetAlert = false;
    S.config.saldoWarning = false;
    expect(getBudgetAlerts()).toEqual([]);
    expect(renderSaldoMinusWarning()).toBe('');
    const activeFiltered = getActiveNotifications();
    expect(activeFiltered.some((n) => n.kind === 'budget')).toBe(false);
    expect(activeFiltered.some((n) => n.kind === 'saldo')).toBe(false);

    // Toast sequential queue must not overwrite active toast immediately
    const toastFn = w.toast as (msg: string, opts?: unknown) => void;
    const toastEl = document.getElementById('toast');
    toastFn('Pesan Pertama', { duration: 100, immediate: true });
    toastFn('Pesan Kedua', 100);
    expect(toastEl?.textContent).toBe('Pesan Pertama');
    await new Promise((r) => setTimeout(r, 360));
    expect(toastEl?.textContent).toBe('Pesan Kedua');

    // GitHub Pages / static hosting real-time notification fallback & dedup
    expect(legacyText).toContain('_onPartnerTxSynced');
    const origFetch = globalThis.fetch;
    const origNotification = (window as unknown as Record<string, unknown>).Notification;
    const origAuth = w._auth;
    const origRoom = w.ROOM_ID;
    const origPushCfg = w.PUSH_CONFIG;
    try {
      w.PUSH_CONFIG = {};
      w.ROOM_ID = 'Rfam12345';
      w._auth = { currentUser: { uid: 'uid-u1', email: 'suami@example.com', getIdToken: async () => 't' } };
      delete (window as unknown as Record<string, unknown>).Notification;
      globalThis.fetch = (async () => new Response('Not Found', { status: 404, headers: { 'content-type': 'text/html' } })) as typeof fetch;

      await (w.ukpPushToggle as () => Promise<void>)();
      expect((w.ukpPushIsActive as () => boolean)()).toBe(true);
      expect((w.ukpPushSub as () => string)()).toContain('Aktif real-time');

      // Flush the 5500ms setup toast before testing partner notification toast
      toastFn('Ready', { duration: 20, immediate: true });
      await new Promise((r) => setTimeout(r, 260));

      // Partner transaction triggers notification; duplicate within dedup window is suppressed
      const onPartner = w._onPartnerTxSynced as (p: { notification: { title: string; body: string }; data: { senderDevice: string } }) => void;
      onPartner({
        notification: { title: 'Pasangan mencatat pengeluaran', body: 'Beli Susu · Rp 45.000' },
        data: { senderDevice: 'dev-partner-999' },
      });
      await new Promise((r) => setTimeout(r, 120));
      expect(toastEl?.textContent).toContain('Beli Susu · Rp 45.000');

      toastFn('Cleared', { duration: 20, immediate: true });
      await new Promise((r) => setTimeout(r, 260));
      onPartner({
        notification: { title: 'Istri mencatat pengeluaran', body: 'Beli Susu · Rp 45.000' },
        data: { senderDevice: 'dev-partner-999' },
      });
      await new Promise((r) => setTimeout(r, 60));
      expect(toastEl?.textContent).toBe('Cleared');

      // Toggling again turns real-time notifications off
      await (w.ukpPushToggle as () => Promise<void>)();
      expect((w.ukpPushIsActive as () => boolean)()).toBe(false);
    } finally {
      globalThis.fetch = origFetch;
      if (origNotification !== undefined) (window as unknown as Record<string, unknown>).Notification = origNotification;
      w._auth = origAuth;
      w.ROOM_ID = origRoom;
      w.PUSH_CONFIG = origPushCfg;
      localStorage.removeItem('ukp_rt_notif');
    }

    // Restore original state cleanly
    S.akun = origAkun;
    S.budget = origBudget;
    S.hutang = origHutang;
    S.tagihan = origTagihan;
    S.txs = origTxs;
    S.config = origCfg;

    if (w.__emergencyTimeout) clearTimeout(w.__emergencyTimeout);
  });
});
