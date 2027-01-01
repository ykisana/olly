import assert from 'node:assert/strict';
import { test } from 'node:test';
import { newId, Olly, OllyError, RoomInputError, type RoomView } from '../dist/index.js';
import { badNetwork, fakeOlly, url } from './support.ts';

const olly = new Olly({ baseUrl: url });
const timeout = 30_000;

async function openRoom() {
  const { data: session } = await olly.api.createSession({ body: { kind: 'prompt' } });
  const { data: room } = await olly.api.openRoom({ path: { sessionId: session.id } });
  const join = async (displayName: string) =>
    (await olly.api.joinRoom({ body: { joinCode: room.joinCode, displayName } })).data;
  return { roomId: room.roomId, roomToken: room.hostToken, join };
}

/** Lets a test wait for a view that has what it needs. */
function views() {
  let latest: any;
  let check = () => {};
  return {
    onView: ({ view }: RoomView) => {
      latest = view;
      check();
    },
    until: (matches: (view: any) => boolean) =>
      new Promise<void>((resolve) => {
        check = () => latest && matches(latest) && resolve();
        check();
      }),
  };
}

test('catches up after a lost connection', { timeout }, async (t) => {
  const network = await badNetwork(t);
  const { join, ...room } = await openRoom();
  const { onView, until } = views();
  const statuses: string[] = [];
  const host = new Olly({ baseUrl: network.url }).connectRoom({
    ...room,
    onView,
    onStatus: (status) => statuses.push(status),
  });
  t.after(() => host.close());

  await until((view) => view.players.length === 0);
  await join('Alice');
  await until((view) => view.players.length === 1);
  network.cut();
  await join('Bob');
  await until((view) => view.players.length === 2);
  host.close();

  assert.deepEqual(statuses, ['connecting', 'open', 'connecting', 'open', 'closed']);
});

test('shows the view again after a lost connection', { timeout }, async (t) => {
  const network = await badNetwork(t);
  const { join, ...room } = await openRoom();
  const versions: number[] = [];

  await new Promise<void>((resolve) => {
    const host = new Olly({ baseUrl: network.url }).connectRoom({
      ...room,
      onView: ({ version }) => {
        versions.push(version);
        if (versions.length === 1) {
          network.cut();
        } else {
          resolve();
        }
      },
    });
    t.after(() => host.close());
  });

  assert.equal(versions[1], versions[0]);
});

test('tells what became of an input', { timeout }, async (t) => {
  const network = await badNetwork(t);
  const { join, ...room } = await openRoom();
  for (const name of ['Alice', 'Bob', 'Carol']) {
    await join(name);
  }
  const { onView, until } = views();
  const host = new Olly({ baseUrl: network.url }).connectRoom({ ...room, onView });
  t.after(() => host.close());

  await assert.rejects(host.send('start_round'), { code: 'NOT_SENT' });
  await until((view) => view.phase === 'LOBBY');
  const id = newId();
  const twice = [1, 2].map(() => host.send('start_round', { prompt: '' }, id));
  for (const sent of twice) {
    await assert.rejects(sent, { code: 'BAD_REQUEST' });
  }
  await host.send('start_round', { prompt: 'Best terrible invention?' }, newId().toUpperCase());
  await until((view) => view.phase === 'SUBMITTING');

  const unanswered = host.send('close_submissions');
  network.cut();
  await assert.rejects(
    unanswered,
    (error) =>
      error instanceof RoomInputError &&
      error.code === 'UNCONFIRMED' &&
      error.input.kind === 'close_submissions',
  );
});

test('gives up on a room it may not enter', { timeout }, async () => {
  const { roomId } = await openRoom();

  const reason = await new Promise<OllyError>((onClosed) => {
    olly.connectRoom({ roomId, roomToken: 'wrong', onView: () => {}, onClosed });
  });

  assert.equal(reason.status, 4401);
});

test('tries again when the answer to its first request breaks off', { timeout }, async (t) => {
  let requests = 0;
  const fake = await fakeOlly(t, (_, response) => {
    requests++;
    if (requests === 1) {
      const headers = { 'Content-Type': 'application/json', 'Content-Length': 100 };
      response.writeHead(200, headers).write('{');
      setTimeout(() => response.destroy(), 100);
    } else {
      response.writeHead(403).end('{"title":"Forbidden","status":403}');
    }
  });

  const reason = await new Promise<OllyError>((onClosed) => {
    fake.connectRoom({ roomId: newId(), roomToken: 'any', onView: () => {}, onClosed });
  });

  assert.equal(reason.status, 403);
  assert.equal(requests, 2);
});

test('opens no connection once it is closed', { timeout }, async (t) => {
  const { join, ...room } = await openRoom();
  const connections = t.mock.method(globalThis, 'WebSocket');
  const host = new Olly({ baseUrl: url });
  const getTicket = host.api.issueWsTicket.bind(host.api);
  const closed = new Promise<void>((resolve) => {
    t.mock.method(host.api, 'issueWsTicket', async (request: any) => {
      const ticket = await getTicket(request);
      connection.close();
      setTimeout(resolve, 100);
      return ticket;
    });
  });
  const connection = host.connectRoom({ ...room, onView: () => {} });
  await closed;

  assert.equal(connections.mock.callCount(), 0);
});
