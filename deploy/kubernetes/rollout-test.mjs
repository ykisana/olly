// Replaces every Olly pod while people vote, watch and play, and checks that nobody notices.
// usage: rollout-test.mjs [base-url] [kubectl-context]. Needs the built TypeScript client.
import { execFileSync, spawn } from 'node:child_process';
import { once } from 'node:events';
import { newId, Olly } from '../../clients/typescript/dist/index.js';

const url = process.argv[2] ?? 'http://localhost:8080';
const olly = new Olly({ baseUrl: url });
const cluster = ['--context', process.argv[3] ?? 'k3d-olly', '--namespace', 'olly'];
const kubectl = (...args) => execFileSync('kubectl', [...cluster, ...args]).toString();
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function eventually(what, check) {
  for (const giveUpAt = Date.now() + 30_000; !check(); await sleep(100)) {
    if (Date.now() > giveUpAt) {
      throw new Error(`Never happened: ${what()}`);
    }
  }
}

const createSession = async (kind) =>
  (await olly.api.createSession({ body: { kind } })).data;
const session = await createSession('poll');
const { data: poll } = await olly.api.createInteraction({
  path: { sessionId: session.id },
  body: { kind: 'poll', definition: { question: 'Tea or coffee?', options: ['Tea', 'Coffee'] } },
});
await olly.api.openInteraction({ path: { id: poll.id } });
const total = ({ counts }) => Object.values(counts).reduce((sum, votes) => sum + votes, 0);

/** Streams of counts. */
const streams = Array.from({ length: 50 }, () => {
  const viewer = { votes: 0 };
  (async () => {
    for await (const tally of olly.watchTally(poll.id)) viewer.votes = total(tally);
  })();
  return viewer;
});

/** GraphQL subscribers, who connect again after a restart but not after their subscription ends. */
const subscribers = Array.from({ length: 20 }, () => {
  const viewer = { votes: 0, ended: false };
  const query = `subscription { tallyUpdated(interactionId: "${poll.id}") { counts } }`;
  const connect = () => {
    const socket = new WebSocket(`${url.replace('http', 'ws')}/graphql`, 'graphql-transport-ws');
    socket.onopen = () => socket.send(JSON.stringify({ type: 'connection_init' }));
    socket.onmessage = ({ data }) => {
      const { type, payload } = JSON.parse(data);
      if (type === 'connection_ack') {
        socket.send(JSON.stringify({ type: 'subscribe', id: '1', payload: { query } }));
      }
      if (type === 'next') viewer.votes = total(payload.data.tallyUpdated);
      if (type === 'complete') viewer.ended = true;
    };
    socket.onclose = () => viewer.ended || setTimeout(connect, 500 + Math.random() * 500);
  };
  connect();
  return viewer;
});

/** Hosts, who each see who's in their room. */
const hosts = await Promise.all(
  Array.from({ length: 10 }, async () => {
    const { id, joinCode } = await createSession('prompt');
    const { data: room } = await olly.api.openRoom({ path: { sessionId: id } });
    const host = { joinCode, players: undefined };
    olly.connectRoom({
      roomId: room.roomId,
      roomToken: room.hostToken,
      onView: ({ view }) => (host.players = view.players.length),
    });
    return host;
  }),
);

let accepted = 0;
const refused = [];
let voting = true;
async function vote() {
  const response = await fetch(`${url}/api/v1/interactions/${poll.id}/votes`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ voteId: newId(), participantId: newId(), choice: '1' }),
  }).catch((error) => ({ ok: false, status: error.message }));
  if (response.ok) accepted++;
  else refused.push(response.status);
}
const voters = Array.from({ length: 10 }, async () => {
  while (voting) {
    await vote();
    await sleep(100);
  }
});
const viewers = [...streams, ...subscribers];
await eventually(
  () => 'everyone is watching',
  () => viewers.every(({ votes }) => votes > 0) && hosts.every(({ players }) => players === 0),
);

const before = kubectl('get', 'pods', '-l', 'app.kubernetes.io/name=olly', '-o', 'name');
kubectl('rollout', 'restart', 'deployment', '-l', 'app.kubernetes.io/name=olly');
const rollouts = ['api', 'gateway', 'core'].map(async (role) => {
  const args = [...cluster, 'rollout', 'status', `deployment/olly-${role}`];
  const [code] = await once(
    spawn('kubectl', [...args, '--timeout=10m'], { stdio: ['ignore', 'ignore', 'inherit'] }),
    'exit',
  );
  if (code !== 0) throw new Error(`The rollout of ${role} failed.`);
});
await Promise.all(rollouts);
// The old pods are still sending people away.
await eventually(
  () => 'the old pods are gone',
  () => {
    const pods = kubectl('get', 'pods', '-l', 'app.kubernetes.io/name=olly', '-o', 'name');
    return !before.trim().split('\n').some((pod) => pods.includes(pod));
  },
);
voting = false;
await Promise.all(voters);
// Only someone who's connected again hears of these.
await vote();
for (const { joinCode } of hosts) {
  await olly.api.joinRoom({ body: { joinCode, displayName: 'Late' } });
}
const behind = () => viewers.filter(({ votes }) => votes !== accepted);
await eventually(
  () => `everyone sees ${accepted} votes; ${behind().length} don't`,
  () => behind().length === 0,
);
await eventually(
  () => 'every host sees who joined',
  () => hosts.every(({ players }) => players === 1),
);
if (refused.length > 0) {
  throw new Error(`${refused.length} votes were refused: ${[...new Set(refused)]}`);
}
console.log(`OK: ${accepted} votes, and everyone saw them all after every pod was replaced.`);
process.exit(0);
