/**
 * Browser entrypoint mounting AppController and compiling global SCSS stylesheet.
 */

import './view/styles/main.scss';
import { AppController } from './controller/AppController';

const root = document.getElementById('app');
if (!root) {
  throw new Error('Missing #app mount container in index.html');
}

const controller = new AppController(root);
void controller.init();

window.addEventListener('beforeunload', () => {
  controller.dispose();
});
