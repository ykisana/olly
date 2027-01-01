import { OllyError } from './errors.js';

const FIRST_DELAY_MS = 500;
const MAX_DELAY_MS = 30_000;

/** Waits longer after every failure in a row, and never the same as other clients. */
export class Backoff {
  #failures = 0;

  reset(): void {
    this.#failures = 0;
  }

  nextDelayMs(cause?: unknown): number {
    const ceiling = Math.min(MAX_DELAY_MS, FIRST_DELAY_MS * 2 ** this.#failures++);
    const delay = ceiling * (0.5 + Math.random() / 2);
    return Math.max(delay, (cause instanceof OllyError && cause.retryAfterMs) || 0);
  }
}

/** Whether the same request can't succeed later. */
export function isPermanent(error: unknown): boolean {
  return error instanceof OllyError && error.status < 500 && error.status !== 429;
}

/** Waits for the value, but rejects as soon as the signal aborts. */
export function abortable<T>(value: T | Promise<T>, signal: AbortSignal): Promise<T> {
  return new Promise((resolve, reject) => {
    const abort = () => reject(signal.reason);
    if (signal.aborted) {
      abort();
    }
    signal.addEventListener('abort', abort);
    Promise.resolve(value)
      .then(resolve, reject)
      .finally(() => signal.removeEventListener('abort', abort));
  });
}

/** Resolves after the time, or as soon as the signal aborts. */
export function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    if (signal?.aborted) {
      resolve();
      return;
    }
    const done = () => {
      clearTimeout(timer);
      signal?.removeEventListener('abort', done);
      resolve();
    };
    const timer = setTimeout(done, ms);
    signal?.addEventListener('abort', done);
  });
}
