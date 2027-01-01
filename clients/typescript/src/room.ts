import type { OllyApi } from './generated/index.js';
import { OllyError } from './errors.js';
import { newId } from './ids.js';
import { Backoff, isPermanent, sleep } from './retry.js';

const TICKET_TIMEOUT_MS = 10_000;
const WELCOME_TIMEOUT_MS = 10_000;
const PING_INTERVAL_MS = 15_000;
/** Olly itself gives up on an input after 15 seconds. */
const INPUT_TIMEOUT_MS = 20_000;

const UUID = /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;

const POLICY_VIOLATION = 1008;
const UNAUTHORIZED = 4401;
const NOT_FOUND = 4404;

export interface RoomOptions {
  roomId: string;
  /** The `hostToken` of whoever opened the room, or a player's `resumeToken`. */
  roomToken: string;
  /** Gets what this viewer sees now, and again after every change. */
  onView(view: RoomView): void;
  onStatus?(status: RoomStatus): void;
  /** The room can't be reached any more. It isn't called after `close()`. */
  onClosed?(reason: OllyError): void;
}

export interface RoomView {
  version: number;
  /** When the game goes on by itself, if it does. */
  nextDeadline: string | null;
  /** Depends on the kind of session. */
  view: unknown;
}

export type RoomStatus = 'connecting' | 'open' | 'closed';

export interface RoomInput {
  inputId: string;
  kind: string;
  payload?: unknown;
}

/**
 * Why an input failed:
 *
 * - `NOT_SENT`: there was no connection.
 * - `UNCONFIRMED`: Olly may or may not have applied it. Look at the next view before you decide to
 *   send it again. With the same `inputId`, Olly ignores it if it has applied it lately.
 * - Anything else is Olly's answer, such as `BAD_REQUEST` or `CONFLICT`.
 */
export type RoomInputErrorCode = 'NOT_SENT' | 'UNCONFIRMED' | (string & {});

export class RoomInputError extends Error {
  override readonly name = 'RoomInputError';

  constructor(
    readonly code: RoomInputErrorCode,
    readonly input: RoomInput,
    message: string,
  ) {
    super(message);
  }
}

interface Waiting {
  input: RoomInput;
  answer: Promise<void>;
  resolve(): void;
  reject(error: RoomInputError): void;
  timer: ReturnType<typeof setTimeout>;
}

interface Frame {
  type: string;
  [field: string]: any;
}

/** One viewer's connection to a room. It reconnects by itself until it's closed. */
export class RoomConnection {
  readonly #api: OllyApi;
  readonly #url: string;
  readonly #options: RoomOptions;
  readonly #closed = new AbortController();
  readonly #waiting = new Map<string, Waiting>();
  #socket: WebSocket | undefined;
  #disconnect = () => {};
  #status: RoomStatus | undefined;
  #version = 0;

  /** @internal Use `Olly.connectRoom`. */
  constructor(api: OllyApi, url: string, options: RoomOptions) {
    this.#api = api;
    this.#url = url;
    this.#options = options;
    // Not before the caller has the connection that its callbacks may use.
    queueMicrotask(() => void this.#stayConnected());
  }

  get status(): RoomStatus {
    return this.#status ?? 'connecting';
  }

  /**
   * Resolves once Olly has applied the input, and rejects with a `RoomInputError` otherwise. While
   * an input waits for its answer, sending it again with the same id only waits for that too.
   */
  async send(kind: string, payload?: unknown, id = newId()): Promise<void> {
    const inputId = id.toLowerCase(); // As Olly writes it in its answer.
    if (!UUID.test(inputId)) {
      throw new TypeError('inputId must be a UUID.');
    }
    const input: RoomInput = { inputId, kind, payload };
    const frame = JSON.stringify({ type: 'input', ...input });
    if (this.#status !== 'open' || !this.#socket) {
      throw new RoomInputError('NOT_SENT', input, 'The room is not connected.');
    }
    const waiting = this.#waiting.get(inputId);
    if (waiting) {
      return waiting.answer;
    }
    let settle!: Pick<Waiting, 'resolve' | 'reject'>;
    const answer = new Promise<void>((resolve, reject) => (settle = { resolve, reject }));
    // On another connection, a late answer can't be mistaken for one to the same input sent again.
    const timer = setTimeout(() => this.#disconnect(), INPUT_TIMEOUT_MS);
    this.#waiting.set(inputId, { input, answer, ...settle, timer });
    this.#socket.send(frame);
    return answer;
  }

  close(): void {
    this.#closed.abort();
    this.#setStatus('closed');
  }

  async #stayConnected(): Promise<void> {
    const backoff = new Backoff();
    let refused = false;
    this.#setStatus('connecting');
    while (!this.#closed.signal.aborted) {
      let failure: unknown;
      try {
        const { data } = await this.#api.issueWsTicket({
          body: { roomId: this.#options.roomId, roomToken: this.#options.roomToken },
          signal: AbortSignal.any([this.#closed.signal, AbortSignal.timeout(TICKET_TIMEOUT_MS)]),
        });
        if (this.#closed.signal.aborted) {
          return;
        }
        const end = await this.#converse(data.ticket);
        if (end.welcomed) {
          backoff.reset();
          refused = false;
        }
        if (end.code === UNAUTHORIZED && !refused) {
          refused = true; // The ticket may have expired on the way.
        } else if ([UNAUTHORIZED, NOT_FOUND, POLICY_VIOLATION].includes(end.code)) {
          this.#fail(new OllyError(end.code, 'Room connection refused', end.reason));
          return;
        }
      } catch (error) {
        if (error instanceof OllyError && isPermanent(error)) {
          this.#fail(error);
          return;
        }
        failure = error;
      }
      this.#setStatus('connecting');
      await sleep(backoff.nextDelayMs(failure), this.#closed.signal);
    }
  }

  /** Runs one connection until it closes. */
  #converse(ticket: string): Promise<{ code: number; reason: string; welcomed: boolean }> {
    return new Promise((resolve) => {
      const socket = new WebSocket(this.#url);
      this.#socket = socket;
      let welcomed = false;
      let shown = false;
      let heard = true;
      let reason = '';
      let watchdog = setTimeout(() => finish(0), WELCOME_TIMEOUT_MS);
      const finish = (code: number) => {
        clearTimeout(watchdog);
        clearInterval(pings);
        this.#closed.signal.removeEventListener('abort', leave);
        socket.onopen = socket.onmessage = socket.onclose = null;
        socket.close();
        this.#socket = undefined;
        for (const [inputId, { input }] of [...this.#waiting]) {
          this.#settle(inputId)?.reject(
            new RoomInputError('UNCONFIRMED', input, 'The connection ended before Olly answered.'),
          );
        }
        resolve({ code, reason, welcomed });
      };
      const leave = () => finish(0);
      this.#disconnect = leave;
      const pings = setInterval(() => {
        if (!heard) {
          finish(0);
        } else if (welcomed) {
          heard = false;
          socket.send(JSON.stringify({ type: 'ping' }));
        }
      }, PING_INTERVAL_MS);
      this.#closed.signal.addEventListener('abort', leave);
      socket.onopen = () => socket.send(JSON.stringify({ type: 'hello', ticket }));
      socket.onclose = (event) => finish(event.code);
      socket.onmessage = (event) => {
        heard = true;
        const frame = JSON.parse(event.data as string) as Frame;
        switch (frame.type) {
          case 'welcome':
            welcomed = true;
            clearTimeout(watchdog);
            this.#setStatus('open');
            break;
          case 'view':
            // The first one may be the last one's again, which tells that an input wasn't applied.
            if (frame.version > this.#version || (!shown && frame.version === this.#version)) {
              shown = true;
              this.#version = frame.version;
              this.#options.onView({
                version: frame.version,
                nextDeadline: frame.nextDeadline ?? null,
                view: frame.view,
              });
            }
            break;
          case 'ack':
            this.#settle(frame.inputId)?.resolve();
            break;
          case 'error': {
            reason = frame.message;
            const waiting = this.#settle(frame.inputId);
            waiting?.reject(new RoomInputError(frame.code, waiting.input, frame.message));
            break;
          }
        }
      };
    });
  }

  #settle(inputId: string): Waiting | undefined {
    const waiting = this.#waiting.get(inputId);
    clearTimeout(waiting?.timer);
    this.#waiting.delete(inputId);
    return waiting;
  }

  #fail(reason: OllyError): void {
    if (!this.#closed.signal.aborted) {
      this.close();
      this.#options.onClosed?.(reason);
    }
  }

  #setStatus(status: RoomStatus): void {
    if (this.#status !== status && this.#status !== 'closed') {
      this.#status = status;
      this.#options.onStatus?.(status);
    }
  }
}
