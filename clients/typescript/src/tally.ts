import type { TallySnapshot } from './generated/index.js';
import type { Client } from './generated/client/index.js';
import { Backoff, isPermanent, sleep } from './retry.js';

/** Olly sends something at least every 15 seconds, so a silent connection is a dead one. */
const SILENCE_MS = 40_000;

export async function* watchTally(
  client: Client,
  interactionId: string,
  signal?: AbortSignal,
): AsyncGenerator<TallySnapshot, void, undefined> {
  const backoff = new Backoff();
  let newest = 0;
  while (!signal?.aborted) {
    let failure: unknown;
    try {
      for await (const data of events(client, interactionId, signal)) {
        if (signal?.aborted) {
          return;
        }
        backoff.reset();
        const tally = JSON.parse(data) as TallySnapshot;
        if (tally.seq > newest) {
          newest = tally.seq;
          yield tally;
        }
      }
    } catch (error) {
      if (isPermanent(error) && !signal?.aborted) {
        throw error;
      }
      failure = error;
    }
    await sleep(backoff.nextDelayMs(failure), signal);
  }
}

/** Opens one stream and yields the data of its events until it ends. */
async function* events(
  client: Client,
  interactionId: string,
  signal?: AbortSignal,
): AsyncGenerator<string, void, undefined> {
  const connection = new AbortController();
  const abort = () => connection.abort();
  signal?.addEventListener('abort', abort);
  let silence = setTimeout(abort, SILENCE_MS);
  try {
    const { data: body } = await client.get<{ 200: ReadableStream<BufferSource> }, unknown, true>({
      url: '/api/v1/interactions/{interactionId}/tally/stream',
      path: { interactionId },
      headers: { Accept: 'text/event-stream' },
      parseAs: 'stream',
      signal: connection.signal,
    });
    const reader = body.pipeThrough(new TextDecoderStream()).getReader();
    let unread = '';
    let data: string[] = [];
    for (;;) {
      const { done, value } = await reader.read();
      if (done) {
        return;
      }
      clearTimeout(silence);
      silence = setTimeout(abort, SILENCE_MS);
      const lines = (unread + value).split('\n');
      unread = lines.pop() ?? '';
      for (const line of lines) {
        if (line.startsWith('data:')) {
          data.push(line.slice('data:'.length));
        } else if (line === '' && data.length > 0) {
          yield data.join('\n');
          data = [];
        }
      }
    }
  } finally {
    clearTimeout(silence);
    signal?.removeEventListener('abort', abort);
    abort();
  }
}
