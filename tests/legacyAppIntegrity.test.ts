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

    const errScreen = document.getElementById('errorScreen');
    expect(errScreen?.style.display).not.toBe('flex');
    if (w.__emergencyTimeout) clearTimeout(w.__emergencyTimeout);
  });
});
