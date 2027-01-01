import assert from 'node:assert/strict';
import { test } from 'node:test';
import { newId, Olly, OllyError } from '../dist/index.js';
import { badNetwork, fakeOlly, openPoll, url } from './support.ts';

const olly = new Olly({ baseUrl: url });

test('throws the problem Olly answers with', async () => {
  await assert.rejects(
    olly.api.getSession({ path: { id: newId() } }),
    (error) =>
      error instanceof OllyError && error.status === 404 && error.title === 'Session not found',
  );
});

test('signs in with an API key', async () => {
  const { data: key } = await olly.api.createApiKey({ body: { name: 'sdk' } });
  const signedIn = new Olly({ baseUrl: url, token: async () => key.secretKey });

  const { data: principal } = await signedIn.api.getPrincipal();

  assert.equal(principal.keyId, key.id);
});

test('watches live counts through a lost connection', { timeout: 30_000 }, async (t) => {
  const network = await badNetwork(t);
  const poll = await openPoll(olly);
  const watcher = new AbortController();
  const vote = () =>
    olly.api.castVote({
      path: { interactionId: poll },
      body: { voteId: newId(), participantId: newId(), choice: '1' },
    });
  const seen: number[] = [];

  const { signal } = watcher;
  for await (const tally of new Olly({ baseUrl: network.url }).watchTally(poll, { signal })) {
    const votes = tally.counts['1']!;
    seen.push(votes);
    if (votes === 1) {
      network.cut();
    }
    if (votes === 2) {
      watcher.abort();
    } else {
      await vote();
    }
  }

  assert.deepEqual(seen, [0, 1, 2]);
});

test('stops watching an interaction that can never have counts', async () => {
  await assert.rejects(olly.watchTally('not-an-id').next(), { name: 'OllyError', status: 400 });
});

test('stops waiting for a token when the signal aborts', { timeout: 30_000 }, async () => {
  const watcher = new AbortController();
  const waiting = new Olly({
    baseUrl: url,
    token: () => {
      setTimeout(() => watcher.abort(), 100);
      return new Promise<string>(() => {});
    },
  });

  const { done } = await waiting.watchTally(newId(), { signal: watcher.signal }).next();

  assert.equal(done, true);
});

test('stops at once when the signal aborts', { timeout: 30_000 }, async (t) => {
  const fake = await fakeOlly(t, (_, response) => {
    const event = (seq: number) => `data:${JSON.stringify({ seq, counts: {} })}\n\n`;
    response.writeHead(200, { 'Content-Type': 'text/event-stream' }).write(event(1) + event(2));
  });
  const watcher = new AbortController();
  const seen: number[] = [];

  for await (const { seq } of fake.watchTally(newId(), { signal: watcher.signal })) {
    seen.push(seq);
    watcher.abort();
  }

  assert.deepEqual(seen, [1]);
});
