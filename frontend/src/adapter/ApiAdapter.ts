/**
 * HTTP Transport Adapter isolating fetch, timeout, and structured error parsing.
 */

import type { ApiErrorEnvelopeDto } from '../types/platform';

export class ApiRequestError extends Error {
  readonly status: number;
  readonly code: string;

  constructor(status: number, code: string, message: string) {
    super(message);
    this.name = 'ApiRequestError';
    this.status = status;
    this.code = code;
  }
}

export interface HttpTransport {
  request<T>(method: string, path: string, body?: unknown, timeoutMs?: number): Promise<T>;
}

export function createHttpTransport(baseUrl = ''): HttpTransport {
  return {
    async request<T>(
      method: string,
      path: string,
      body?: unknown,
      timeoutMs = 10000,
    ): Promise<T> {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), timeoutMs);

      const init: RequestInit = {
        method,
        headers: body === undefined ? undefined : { 'Content-Type': 'application/json' },
        body: body === undefined ? undefined : JSON.stringify(body),
        signal: controller.signal,
      };

      try {
        const response = await fetch(`${baseUrl}${path}`, init);
        const rawText = await response.text();
        let parsed: unknown = null;
        if (rawText) {
          try {
            parsed = JSON.parse(rawText) as unknown;
          } catch {
            parsed = null;
          }
        }

        if (!response.ok) {
          const envelope = (parsed ?? {}) as ApiErrorEnvelopeDto;
          const code = envelope.error?.code ?? `HTTP_${response.status}`;
          const msg =
            envelope.error?.message ??
            (rawText || `请求失败（HTTP ${response.status}）`);
          throw new ApiRequestError(response.status, code, msg);
        }

        return parsed as T;
      } catch (err) {
        if (err instanceof ApiRequestError) {
          throw err;
        }
        if (err instanceof DOMException && err.name === 'AbortError') {
          throw new ApiRequestError(408, 'REQUEST_TIMEOUT', '后端接口响应超时，请检查服务状态。');
        }
        throw new ApiRequestError(
          0,
          'NETWORK_ERROR',
          '无法连接后端 API 服务，请确认 FastAPI 服务已启动。',
        );
      } finally {
        clearTimeout(timer);
      }
    },
  };
}
