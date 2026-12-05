/**
 * Browser storage adapter strictly scoped to UI theme preference.
 */

export interface StorageStore {
  get(key: string): string | null;
  set(key: string, value: string): void;
}

export const browserStorageStore: StorageStore = {
  get(key: string): string | null {
    try {
      return typeof localStorage === 'undefined' ? null : localStorage.getItem(key);
    } catch {
      return null;
    }
  },
  set(key: string, value: string): void {
    try {
      if (typeof localStorage !== 'undefined') {
        localStorage.setItem(key, value);
      }
    } catch {
      // Ignore storage quota / privacy mode errors
    }
  },
};
