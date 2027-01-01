import { createServer as createHttpServer, type RequestListener } from 'node:http';
import { connect, createServer, type AddressInfo, type Socket } from 'node:net';
import type { TestContext } from 'node:test';
import { Olly } from '../dist/index.js';

export const url = process.env.OLLY_URL ?? 'http://localhost:8080';

/** Passes connections on to Olly, and can break them all like a bad network does. */
export async function badNetwork(test: TestContext) {
  const target = new URL(url);
  const sockets = new Set<Socket>();
  const server = createServer((client) => {
    const upstream = connect(Number(target.port || 80), target.hostname);
    for (const [from, to] of [
      [client, upstream],
      [upstream, client],
    ] as const) {
      sockets.add(from);
      from.pipe(to);
      from.on('error', () => {});
      from.on('close', () => {
        sockets.delete(from);
        to.destroy();
      });
    }
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const cut = () => sockets.forEach((socket) => socket.destroy());
  test.after(() => {
    server.close();
    cut();
  });
  return { url: `http://127.0.0.1:${(server.address() as AddressInfo).port}`, cut };
}

/** Stands in for Olly where a test needs an answer that Olly only gives by accident. */
export async function fakeOlly(test: TestContext, answer: RequestListener): Promise<Olly> {
  const server = createHttpServer(answer);
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  test.after(() => {
    server.close();
    server.closeAllConnections();
  });
  return new Olly({ baseUrl: `http://127.0.0.1:${(server.address() as AddressInfo).port}` });
}

export async function openPoll(olly: Olly): Promise<string> {
  const { data: session } = await olly.api.createSession({ body: { kind: 'poll' } });
  const { data: poll } = await olly.api.createInteraction({
    path: { sessionId: session.id },
    body: { kind: 'poll', definition: { question: 'Tea or coffee?', options: ['Tea', 'Coffee'] } },
  });
  await olly.api.openInteraction({ path: { id: poll.id } });
  return poll.id;
}
