/**
 * Dark / Light theme switcher using StorageStore.
 */

import type { StorageStore } from '../adapter/StorageAdapter';
import type { ThemeMode } from '../types/platform';

const THEME_STORAGE_KEY = 'mini-aicp-theme';

export function loadSavedTheme(store: StorageStore): ThemeMode {
  const saved = store.get(THEME_STORAGE_KEY);
  return saved === 'light' ? 'light' : 'dark';
}

export function applyTheme(mode: ThemeMode): void {
  if (typeof document !== 'undefined') {
    document.documentElement.setAttribute('data-theme', mode);
  }
}

export function toggleThemeMode(store: StorageStore): ThemeMode {
  const current = loadSavedTheme(store);
  const next: ThemeMode = current === 'dark' ? 'light' : 'dark';
  store.set(THEME_STORAGE_KEY, next);
  applyTheme(next);
  return next;
}
