import { OllyError } from './errors.js';
import { createClient, type Client } from './generated/client/index.js';
import { OllyApi, type Problem, type TallySnapshot } from './generated/index.js';
import { abortable } from './retry.js';
import { RoomConnection, type RoomOptions } from './room.js';
import { watchTally } from './tally.js';

export { OllyError } from './errors.js';
export type * from './generated/types.gen.js';
export { newId } from './ids.js';
export {
  RoomInputError,
  type RoomConnection,
  type RoomInput,
  type RoomInputErrorCode,
  type RoomOptions,
  type RoomStatus,
  type RoomView,
} from './room.js';

export interface OllyOptions {
  /** Where Olly runs, such as `https://olly.example.com`. In a browser, the page's own origin. */
  baseUrl?: string;
  /**
   * An API key, a participant token or an external JWT. Pass a function to get a new one when the
   * old one expires.
   */
  token?: string | (() => string | Promise<string>);
}

export class Olly {
  /** Every REST operation. They throw an `OllyError` when Olly answers with an error. */
  readonly api: OllyApi;
  readonly #client: Client;
  readonly #baseUrl: string;

  constructor({ baseUrl = globalThis.location?.origin, token }: OllyOptions = {}) {
    if (!baseUrl) {
      throw new TypeError('baseUrl is required outside a browser.');
    }
    this.#baseUrl = baseUrl.replace(/\/+$/, '');
    this.#client = createClient({ baseUrl: this.#baseUrl, throwOnError: true });
    if (token !== undefined) {
      this.#client.interceptors.request.use(async (request) => {
        const value =
          typeof token === 'function' ? await abortable(token(), request.signal) : token;
        request.headers.set('Authorization', `Bearer ${value}`);
        return request;
      });
    }
    this.#client.interceptors.error.use((error, response) =>
      // An answer that broke off isn't an error of Olly's.
      response && !response.ok ? OllyError.from(error as Partial<Problem>, response) : error,
    );
    this.api = new OllyApi({ client: this.#client });
  }

  /**
   * Yields an interaction's counts, starting with the current ones. It reconnects by itself, never
   * goes back to older counts, and ends when the signal aborts.
   */
  watchTally(
    interactionId: string,
    { signal }: { signal?: AbortSignal } = {},
  ): AsyncGenerator<TallySnapshot, void, undefined> {
    return watchTally(this.#client, interactionId, signal);
  }

  /** Joins a room's live connection, as its host or as a player. */
  connectRoom(options: RoomOptions): RoomConnection {
    const url = `${this.#baseUrl}/ws/rooms/${options.roomId}`.replace(/^http/, 'ws');
    return new RoomConnection(this.api, url, options);
  }
}
