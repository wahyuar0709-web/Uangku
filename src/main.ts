import './styles/app.css';
import { initBundledVendors } from './lib/vendors';
import { initDomLifecycle } from './lib/domLifecycle';
import { initPwaLifecycle } from './lib/pwaUi';
import './legacy/legacyApp.js';
import { initVoiceBridge } from './lib/voiceUi';
import { initPushClient } from './sync/pushClient';

initBundledVendors();
initDomLifecycle();
initPwaLifecycle();
initVoiceBridge();
initPushClient();

const w = window as unknown as {
  boot?: () => Promise<void> | void;
};

if (typeof w.boot === 'function') {
  void w.boot();
}
