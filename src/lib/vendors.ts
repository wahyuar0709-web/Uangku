import Chart from 'chart.js/auto';
import ChartAnnotation from 'chartjs-plugin-annotation';

let _vendorsInitialized = false;

export function initBundledVendors(): void {
  if (_vendorsInitialized) return;
  _vendorsInitialized = true;

  const w = window as unknown as Record<string, unknown>;

  try {
    Chart.register(ChartAnnotation);
  } catch {
    // plugin already registered
  }
  w.Chart = Chart;
  w.ChartAnnotation = ChartAnnotation;

  const libPromises: Record<string, Promise<boolean> | undefined> = {};

  w._loadLib = function loadLib(name: string): Promise<boolean> {
    if (name === 'firebase') {
      if (w.firebase) return Promise.resolve(true);
      if (libPromises.firebase) return libPromises.firebase;
      libPromises.firebase = import('firebase/compat/app')
        .then(async (appMod) => {
          await Promise.all([
            import('firebase/compat/auth'),
            import('firebase/compat/firestore'),
            import('firebase/compat/messaging'),
          ]);
          const fb = (appMod as { default?: unknown }).default || appMod;
          w.firebase = fb;
          return !!w.firebase;
        })
        .catch((e) => {
          delete libPromises.firebase;
          console.warn('[UangKuPro] gagal memuat firebase:', e);
          return false;
        });
      return libPromises.firebase;
    }

    if (name === 'xlsx') {
      if (w.XLSX) return Promise.resolve(true);
      if (libPromises.xlsx) return libPromises.xlsx;
      libPromises.xlsx = import('xlsx')
        .then((mod) => {
          const xlsxObj = (mod && (mod as { default?: unknown }).default) || mod;
          w.XLSX = xlsxObj;
          return !!w.XLSX;
        })
        .catch((e) => {
          delete libPromises.xlsx;
          console.warn('[UangKuPro] gagal memuat xlsx:', e);
          return false;
        });
      return libPromises.xlsx;
    }

    if (name === 'jspdf') {
      if ((w.jspdf as { jsPDF?: unknown } | undefined)?.jsPDF || w.jsPDF) {
        return Promise.resolve(true);
      }
      if (libPromises.jspdf) return libPromises.jspdf;
      libPromises.jspdf = import('jspdf')
        .then((mod) => {
          const jsPDFCtor =
            (mod as { jsPDF?: unknown; default?: unknown }).jsPDF ||
            (mod as { default?: unknown }).default;
          if (jsPDFCtor) {
            w.jsPDF = jsPDFCtor;
            w.jspdf = { jsPDF: jsPDFCtor };
            return true;
          }
          return false;
        })
        .catch((e) => {
          delete libPromises.jspdf;
          console.warn('[UangKuPro] gagal memuat jspdf:', e);
          return false;
        });
      return libPromises.jspdf;
    }

    return Promise.resolve(false);
  };
}
