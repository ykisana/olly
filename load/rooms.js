// Many prompt rooms that play round after round. See README.md.
import { Counter, Trend } from 'k6/metrics';
import { clearInterval, setInterval, setTimeout } from 'k6/timers';
import { WebSocket } from 'k6/websockets';
import { body, number, post, socketUrl } from './olly.js';

const rooms = number('ROOMS', 20);
const players = number('PLAYERS', 8);
const seconds = number('SECONDS', 30);

const LOST_AFTER_MS = 10_000;

const finished = new Counter('rooms_finished');
const rounds = new Counter('rounds_played');
const incomplete = new Counter('rounds_incomplete');
const joined = new Trend('room_join', true);
const acked = new Trend('input_ack', true);
const visible = new Trend('round_start_visible', true);
const refused = new Counter('inputs_refused');
const lost = new Counter('inputs_lost');
const cutOff = new Counter('viewers_cut_off');

export const options = {
  scenarios: {
    rooms: {
      executor: 'per-vu-iterations',
      vus: rooms,
      iterations: 1,
      maxDuration: `${seconds + 90}s`,
    },
  },
  thresholds: {
    checks: ['rate==1'],
    rooms_finished: [`count==${rooms}`],
    rounds_incomplete: ['count==0'],
    inputs_refused: ['count==0'],
    inputs_lost: ['count==0'],
    viewers_cut_off: ['count==0'],
    input_ack: ['p(99)<250'],
    round_start_visible: ['p(99)<500'],
  },
  summaryTrendStats: ['med', 'p(95)', 'p(99)', 'max'],
};

export default function () {
  const session = body(post('sessions', { kind: 'prompt' }));
  const room = body(post(`sessions/${session.id}/room`));
  const tokens = [];
  for (let i = 1; i <= players; i++) {
    const response = post('rooms/join', { joinCode: room.joinCode, displayName: `Player ${i}` });
    joined.add(response.timings.duration);
    tokens.push(body(response).resumeToken);
  }

  let watching = 0;
  let endsAt;
  let startedAt;
  const start = () => {
    startedAt = Date.now();
    host.send('start_round', { prompt: 'Best terrible invention?' });
  };
  const ready = () => {
    if (++watching === viewers.length) {
      endsAt = Date.now() + seconds * 1000;
      start();
    }
  };
  const host = connect(room.roomId, room.hostToken, (view) => {
    if (view.phase === 'LOBBY') {
      ready();
    } else if (view.phase === 'REVEAL') {
      rounds.add(1);
      const votes = view.submissions.reduce((sum, submission) => sum + submission.votes, 0);
      if (view.submissions.length !== players || votes !== players) {
        incomplete.add(1);
      }
      if (Date.now() < endsAt) {
        thinkThen(start);
      } else {
        finish(viewers);
      }
    }
  });
  const viewers = [
    host,
    ...tokens.map((token, i) =>
      connect(room.roomId, token, (view, send) => {
        if (view.phase === 'LOBBY') {
          ready();
        } else if (view.phase === 'SUBMITTING') {
          visible.add(Date.now() - startedAt);
          thinkThen(() => send('submit', { text: `Answer ${i} of round ${view.round}` }));
        } else if (view.phase === 'VOTING') {
          const others = view.submissions.filter(({ isOwn }) => !isOwn);
          const { id } = others[Math.floor(Math.random() * others.length)];
          thinkThen(() => send('vote', { submissionId: id }));
        }
      }),
    ),
  ];
}

const thinkThen = (action) => setTimeout(action, 200 + Math.random() * 1000);

/** Leaves the room once every input is answered. The last view can come before the last answer. */
function finish(viewers) {
  const giveUpAt = Date.now() + LOST_AFTER_MS;
  const unanswered = () => viewers.reduce((sum, { sentAt }) => sum + sentAt.size, 0);
  const waiting = setInterval(() => {
    if (unanswered() === 0 || Date.now() > giveUpAt) {
      clearInterval(waiting);
      lost.add(unanswered());
      viewers.forEach(({ close }) => close());
      finished.add(1);
    }
  }, 100);
}

/** Calls `onPhase` with the first view of each phase of a round. */
function connect(roomId, token, onPhase) {
  const socket = new WebSocket(`${socketUrl}/ws/rooms/${roomId}`);
  const sentAt = new Map();
  let version = 0;
  let phase;
  let closed = false;

  const send = (kind, payload) => {
    const inputId = crypto.randomUUID();
    sentAt.set(inputId, Date.now());
    socket.send(JSON.stringify({ type: 'input', inputId, kind, payload }));
  };
  socket.onopen = () => socket.send(JSON.stringify({ type: 'hello', token }));
  socket.onclose = () => closed || cutOff.add(1);
  socket.onmessage = ({ data }) => {
    const frame = JSON.parse(data);
    if (frame.type === 'ack') {
      acked.add(Date.now() - sentAt.get(frame.inputId));
      sentAt.delete(frame.inputId);
    } else if (frame.type === 'error') {
      refused.add(1);
      sentAt.delete(frame.inputId);
    } else if (frame.type === 'view' && frame.version > version) {
      version = frame.version;
      const { view } = frame;
      const current = `${view.round} ${view.phase}`;
      if (current !== phase) {
        phase = current;
        onPhase(view, send);
      }
    }
  };
  return {
    send,
    sentAt,
    close: () => {
      closed = true;
      socket.close();
    },
  };
}
