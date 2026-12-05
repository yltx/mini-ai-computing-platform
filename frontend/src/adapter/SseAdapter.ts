/**
 * Server-Sent Events (SSE) adapter pushing cluster revision notifications.
 */

export interface SseHandlers {
  onClusterUpdated: (revision: number) => void;
  onConnectionChange: (connected: boolean) => void;
}

export interface SseSubscription {
  dispose(): void;
}

export function createSseSubscription(url: string, handlers: SseHandlers): SseSubscription {
  if (typeof EventSource === 'undefined') {
    handlers.onConnectionChange(false);
    return { dispose: () => undefined };
  }

  let disposed = false;
  const source = new EventSource(url);

  source.onopen = () => {
    if (!disposed) {
      handlers.onConnectionChange(true);
    }
  };

  source.onerror = () => {
    if (!disposed) {
      handlers.onConnectionChange(false);
    }
  };

  source.addEventListener('cluster_updated', (event: MessageEvent<string>) => {
    if (disposed) {
      return;
    }
    handlers.onConnectionChange(true);
    try {
      const payload = JSON.parse(event.data) as { cluster_revision?: number };
      if (typeof payload.cluster_revision === 'number') {
        handlers.onClusterUpdated(payload.cluster_revision);
      }
    } catch {
      // Ignore malformed SSE frame
    }
  });

  return {
    dispose(): void {
      if (disposed) {
        return;
      }
      disposed = true;
      source.close();
    },
  };
}
