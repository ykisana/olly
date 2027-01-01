// One poll with many voters and viewers. See README.md.
import { check, sleep } from 'k6';
import exec from 'k6/execution';
import { Counter, Rate, Trend } from 'k6/metrics';
import { clearTimeout, setTimeout } from 'k6/timers';
import { WebSocket } from 'k6/websockets';
import { body, get, number, post, postAsync, socketUrl } from './olly.js';

const votesPerSecond = number('VOTES_PER_SECOND', 200);
const viewers = number('VIEWERS', 100);
const seconds = number('SECONDS', 30);
const connectsPerSecond = number('CONNECTS_PER_SECOND', 200);
const votesToCast = votesPerSecond * seconds;

const VIEWERS_PER_VU = 50;
const PROBES = 4;
const CONNECT_SECONDS = Math.ceil(viewers / connectsPerSecond);
const START_SECONDS = CONNECT_SECONDS + 5;
const LOST_AFTER_MS = 10_000;

const CHOICES = ['1', '2'];
const PROBE_CHOICES = [...Array(PROBES)].map((_, i) => [`${3 + 2 * i}`, `${4 + 2 * i}`]);
const LAST_CHOICE = `${3 + 2 * PROBES}`;
const ALL_CHOICES = [...CHOICES, ...PROBE_CHOICES.flat(), LAST_CHOICE];

const accepted = new Counter('votes_accepted');
const limited = new Counter('votes_limited');
const failed = new Counter('votes_failed');
const miscounted = new Counter('votes_miscounted');
const accept = new Trend('vote_accept', true);
const visible = new Trend('vote_visible', true);
const lost = new Rate('vote_never_visible');
const catchUp = new Trend('catch_up', true);
const snapshots = new Counter('viewer_snapshots');
const served = new Counter('viewers_served');
const upToDate = new Counter('viewers_up_to_date');
const cutOff = new Counter('viewers_cut_off');

const watching = (vus) => ({
  executor: 'per-vu-iterations',
  vus,
  iterations: 1,
  maxDuration: `${START_SECONDS + seconds + 60}s`,
});

export const options = {
  scenarios: {
    voters: {
      executor: 'constant-arrival-rate',
      exec: 'vote',
      rate: votesPerSecond,
      timeUnit: '1s',
      startTime: `${START_SECONDS}s`,
      duration: `${seconds}s`,
      preAllocatedVUs: Math.max(100, votesPerSecond),
    },
    viewers: { ...watching(Math.ceil(viewers / VIEWERS_PER_VU)), exec: 'watch' },
    probes: { ...watching(PROBES), exec: 'probe' },
  },
  thresholds: {
    checks: ['rate==1'],
    dropped_iterations: ['count==0'],
    votes_accepted: [`count==${votesToCast}`],
    votes_failed: ['count==0'],
    votes_limited: ['count==0'],
    ...Object.fromEntries(
      ALL_CHOICES.map((choice) => [`votes_miscounted{choice:${choice}}`, ['count==0']]),
    ),
    viewers_served: [`count==${viewers + PROBES}`],
    viewers_up_to_date: [`count==${viewers + PROBES}`],
    viewers_cut_off: ['count==0'],
    vote_never_visible: ['rate==0'],
    vote_accept: ['p(99)<250'],
    vote_visible: ['p(99)<1000'],
  },
  summaryTrendStats: ['count', 'med', 'p(95)', 'p(99)', 'max'],
};

export function setup() {
  const session = body(post('sessions', { kind: 'poll' }));
  const poll = body(
    post(`sessions/${session.id}/interactions`, {
      kind: 'poll',
      definition: { question: 'Which one?', options: ALL_CHOICES.map((c) => `Option ${c}`) },
    }),
  );
  body(post(`interactions/${poll.id}/open`));
  // So that viewers have counts to get as soon as they connect.
  body(post(`interactions/${poll.id}/votes`, newVote(crypto.randomUUID(), CHOICES[0])));
  miscounted.add(1, { choice: CHOICES[0] });
  const startsAt = Date.now() + START_SECONDS * 1000;
  return { poll: poll.id, startsAt, endsAt: startsAt + seconds * 1000 };
}

export function vote({ poll }) {
  if (exec.scenario.iterationInTest >= votesToCast) {
    return; // k6 can start one more at the end.
  }
  const choice = CHOICES[Math.random() < 0.6 ? 0 : 1];
  const response = post(`interactions/${poll}/votes`, newVote(crypto.randomUUID(), choice));
  if (response.status === 202) {
    accepted.add(1);
    accept.add(response.timings.duration);
    miscounted.add(1, { choice });
  } else {
    (response.status === 429 ? limited : failed).add(1);
  }
}

const newVote = (participantId, choice) => ({
  voteId: crypto.randomUUID(),
  participantId,
  choice,
});

/** Many viewers, who connect one after another and stay until they see every vote. */
export function watch({ poll, startsAt, endsAt }) {
  const first = exec.scenario.iterationInTest * VIEWERS_PER_VU;
  for (let i = first; i < Math.min(first + VIEWERS_PER_VU, viewers); i++) {
    setTimeout(() => follow(poll, startsAt, endsAt), (i / viewers) * CONNECT_SECONDS * 1000);
  }
}

/**
 * A viewer who keeps changing their vote, and times how long the counts take to show it. The first
 * one also casts the last vote, once it has seen all the others.
 */
export function probe({ poll, startsAt, endsAt }) {
  const choices = PROBE_CHOICES[exec.scenario.iterationInTest];
  const participantId = crypto.randomUUID();
  let current;
  let waiting;
  let finished = false;
  let caughtUp = false;

  const onCounts = (counts) => {
    if (waiting && counts[waiting.choice] === 1) {
      visible.add(Date.now() - waiting.since);
      lost.add(false);
      clearTimeout(waiting.timer);
      waiting = undefined;
      changeSoon();
    }
    if (!caughtUp && hasEveryVote(counts)) {
      caughtUp = true;
      catchUp.add(Math.max(0, Date.now() - endsAt));
      if (choices === PROBE_CHOICES[0]) {
        cast(poll, crypto.randomUUID(), LAST_CHOICE);
      }
    }
    return finished;
  };
  // Olly sends counts to the first viewer first, so the last probe is also the last viewer.
  const joinsAfter = ((exec.scenario.iterationInTest + 1) / PROBES) * CONNECT_SECONDS * 1000;
  setTimeout(() => follow(poll, startsAt, endsAt, onCounts), joinsAfter);

  const change = () => {
    const previous = current;
    const choice = choices[previous === choices[0] ? 1 : 0];
    current = choice;
    const timer = setTimeout(() => {
      // It may still come, so another change would be ambiguous.
      lost.add(true);
      waiting = undefined;
      finished = true;
    }, LOST_AFTER_MS);
    waiting = { choice, since: Date.now(), timer };
    cast(poll, participantId, choice).then((accepted) => {
      if (accepted && previous) {
        miscounted.add(-1, { choice: previous });
      }
    });
  };
  // At random times, so as not to keep step with Olly's own timers.
  const changeSoon = () => {
    const delay = 200 + Math.random() * 600;
    if (Date.now() + delay < endsAt) {
      setTimeout(change, delay);
    } else {
      finished = true;
    }
  };
  setTimeout(change, startsAt - Date.now());
}

/** One of them was cast during the setup. */
const hasEveryVote = (counts) =>
  CHOICES.reduce((sum, choice) => sum + counts[choice], 0) === votesToCast + 1;

const cast = (poll, participantId, choice) =>
  postAsync(`interactions/${poll}/votes`, newVote(participantId, choice)).then(({ status }) => {
    if (status === 202) {
      miscounted.add(1, { choice });
    } else {
      (status === 429 ? limited : failed).add(1);
    }
    return status === 202;
  });

/**
 * Follows the counts until they show every vote and `onCounts` returns true. Without `onCounts`,
 * only the first and last ones are read, because reading them all would keep k6 too busy.
 */
function follow(poll, startsAt, endsAt, onCounts) {
  const socket = new WebSocket(`${socketUrl}/graphql`, ['graphql-transport-ws']);
  let gotCounts = false;
  let done = false;
  const leave = () => {
    done = true;
    clearTimeout(giveUp);
    socket.close();
  };
  const giveUp = setTimeout(leave, endsAt + 3 * LOST_AFTER_MS - Date.now());
  socket.onopen = () => socket.send('{"type":"connection_init"}');
  socket.onclose = () => done || cutOff.add(1);
  socket.onmessage = ({ data }) => {
    if (done) {
      return;
    }
    const last = data.includes(`"${LAST_CHOICE}":1`);
    const isCounts = data.includes('"type":"next"') && !data.includes('"errors"');
    if (isCounts && gotCounts && !onCounts && !last) {
      snapshots.add(1);
      return;
    }
    const message = JSON.parse(data);
    if (message.type === 'connection_ack') {
      const query = `subscription { tallyUpdated(interactionId: "${poll}") { counts } }`;
      socket.send(JSON.stringify({ id: '1', type: 'subscribe', payload: { query } }));
    } else if (message.type === 'ping') {
      socket.send('{"type":"pong"}');
    } else if (message.type === 'next' && !message.payload.errors) {
      const { counts } = message.payload.data.tallyUpdated;
      snapshots.add(1);
      if (!gotCounts) {
        gotCounts = true;
        if (Date.now() < startsAt) {
          served.add(1);
        }
      }
      const finished = !onCounts || onCounts(counts);
      if (finished && last && hasEveryVote(counts)) {
        upToDate.add(1);
        leave();
      }
    } else {
      cutOff.add(1);
    }
  };
}

/** Compares the result with the live counts, and with the votes that Olly accepted. */
export function teardown({ poll }) {
  const live = body(get(`interactions/${poll}/tally`)).counts;
  body(post(`interactions/${poll}/close`));
  let result;
  for (let i = 0; i < 60 && !result; i++) {
    sleep(1);
    const response = get(`interactions/${poll}/result`);
    result = response.status === 200 ? response.json().counts : undefined;
  }
  check(result, {
    'the result has the live counts': (counts) =>
      counts !== undefined &&
      ALL_CHOICES.every((choice) => live[choice] >= 0 && live[choice] === counts[choice]),
  });
  for (const [choice, count] of Object.entries(result || {})) {
    miscounted.add(-count, { choice });
  }
}
