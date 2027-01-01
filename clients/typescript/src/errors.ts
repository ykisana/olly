import type { Problem } from './generated/index.js';

/** Olly answered a request with an error, or closed a room connection for good. */
export class OllyError extends Error {
  override readonly name = 'OllyError';

  constructor(
    /** The HTTP status, or the close code of the room connection. */
    readonly status: number,
    readonly title: string,
    message: string,
    /** How long Olly asked to wait before trying again. */
    readonly retryAfterMs?: number,
  ) {
    super(message);
  }

  static from(problem: Partial<Problem> | undefined, response: Response): OllyError {
    const title = problem?.title ?? response.statusText;
    const seconds = Number(response.headers.get('Retry-After') ?? NaN);
    return new OllyError(
      response.status,
      title,
      problem?.detail ?? title,
      Number.isFinite(seconds) ? seconds * 1000 : undefined,
    );
  }
}
