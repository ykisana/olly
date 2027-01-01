// <olly-poll interaction="...">: one live poll for any website. See "Embed a poll" in README.md.

const WAIT_FOR_OPEN_MS = 5_000;
const CHECK_STATE_MS = 30_000;
const TIMEOUT_MS = 10_000;
/** Olly sends something at least every 15 seconds, so a silent stream is a dead one. */
const SILENCE_MS = 40_000;
const RECONNECT_MS = 1_000;
const MAX_RECONNECT_MS = 30_000;

/** The seq of the counts that no vote can change anymore. */
const FINAL_SEQ = 2 ** 31 - 1;

const styles = new CSSStyleSheet();
styles.replaceSync(`
  :host { display: block; line-height: 1.4; --accent: var(--olly-accent, #2f6fde); }
  :host([hidden]) { display: none; }
  p { margin: 0 0 0.5rem; }
  #question { font-size: 1.25em; font-weight: 600; }
  #options { display: grid; gap: 0.5rem; margin-bottom: 0.5rem; }
  #status { min-height: 1.4em; font-size: 0.9em; opacity: 0.8; }
  button {
    display: flex; justify-content: space-between; align-items: center; gap: 1rem;
    min-height: 3rem; padding: 0.5rem 1rem;
    border: 1px solid var(--accent); border-radius: 0.5rem;
    background: linear-gradient(
      to right,
      color-mix(in srgb, var(--accent) 25%, transparent) var(--share, 0%),
      transparent var(--share, 0%)
    );
    color: inherit; font: inherit; text-align: start; cursor: pointer;
  }
  button[aria-pressed="true"] { font-weight: 600; box-shadow: inset 0 0 0 2px var(--accent); }
  button:focus-visible { outline: 3px solid var(--accent); outline-offset: 2px; }
  button:disabled { cursor: default; }
`);

class OllyPoll extends HTMLElement {
  static observedAttributes = ['interaction'];

  #question = element('p', { id: 'question' });
  #options = element('div', { id: 'options', role: 'group', 'aria-labelledby': 'question' });
  #status = element('p', { id: 'status', role: 'status' });
  #credentials;
  #attached = false;
  #following;

  #poll;
  #seq;
  #counts;
  #closed;
  #finished;
  #resultLost;
  #denied;
  #problem;

  #chosen;
  #vote;
  #sending;
  #voteProblem;

  constructor() {
    super();
    const root = this.attachShadow({ mode: 'open' });
    root.adoptedStyleSheets = [styles];
    root.append(this.#question, this.#options, this.#status);
    this.#reset();
  }

  /** What Olly answers to `POST /api/v1/auth/participant-token`, if it isn't open to everybody. */
  get credentials() {
    return this.#credentials;
  }

  set credentials(credentials) {
    if (credentials?.participantId !== this.#credentials?.participantId) {
      this.#reset();
    }
    this.#credentials = credentials;
    this.#denied = undefined;
    this.#render();
    this.#follow();
  }

  connectedCallback() {
    this.#attached = true;
    document.addEventListener('visibilitychange', this.#follow);
    // The page may have set them before this script was loaded.
    if (Object.hasOwn(this, 'credentials')) {
      const { credentials } = this;
      delete this.credentials;
      this.credentials = credentials;
    } else {
      this.#follow();
    }
  }

  disconnectedCallback() {
    this.#attached = false;
    document.removeEventListener('visibilitychange', this.#follow);
    this.#follow();
  }

  attributeChangedCallback(name, before, now) {
    if (now !== before) {
      this.#reset();
      this.#follow();
    }
  }

  #reset() {
    this.#poll = this.#counts = this.#closed = this.#finished = this.#resultLost = undefined;
    this.#chosen = this.#vote = this.#sending = this.#voteProblem = undefined;
    this.#denied = this.#problem = undefined;
    this.#seq = 0;
    this.#question.textContent = '';
    this.#options.replaceChildren();
    this.#render();
  }

  /** Starts again, or stops while nobody can see it. */
  #follow = () => {
    this.#following?.abort();
    this.#following = undefined;
    const id = this.getAttribute('interaction');
    if (this.#attached && !document.hidden && !this.#finished && id) {
      this.#following = new AbortController();
      this.#keepUpToDate(id, this.#following.signal);
    }
  };

  async #keepUpToDate(id, signal) {
    for (let failures = 0; !signal.aborted; failures++) {
      const startedAt = Date.now();
      let retryAfterMs = 0;
      try {
        await this.#refresh(id, signal);
        while (this.#poll.state === 'DRAFT') {
          await sleep(WAIT_FOR_OPEN_MS, signal);
          await this.#refresh(id, signal);
        }
        if (!this.#finished) {
          await this.#watch(id, signal);
        }
        if (this.#finished) {
          return;
        }
      } catch (error) {
        if (signal.aborted) {
          return;
        }
        const denied = isDenied(error);
        const missing = error.status === 400 || error.status === 404;
        this.#denied ||= denied;
        this.#problem = missing ? "This poll doesn't exist." : 'Reconnecting…';
        this.#render();
        if (denied || missing) {
          return; // Until it gets other credentials or another poll.
        }
        retryAfterMs = error.retryAfterMs || 0;
      }
      if (Date.now() - startedAt > MAX_RECONNECT_MS) {
        failures = 0;
      }
      const delay = Math.min(MAX_RECONNECT_MS, RECONNECT_MS * 2 ** failures);
      await sleep(Math.max(delay, retryAfterMs), signal).catch(() => {});
    }
  }

  /** Reads the question and whether it's open, and the result once there is one. */
  async #refresh(id, signal) {
    const poll = await this.#get(id, '', signal);
    signal.throwIfAborted();
    this.#poll = poll;
    this.#closed ||= poll.state === 'CLOSED';
    this.#problem = undefined;
    if (poll.state !== 'DRAFT' && !this.#options.hasChildNodes()) {
      this.#chosen = stored(this.#choiceKey);
      this.#question.textContent = poll.definition.question;
      this.#options.append(...poll.definition.options.map((option) => this.#button(option)));
    }
    this.#render();
    if (poll.state === 'CLOSED' && !this.#finished) {
      await this.#readResult(id, signal);
    }
  }

  async #readResult(id, signal) {
    let result;
    try {
      result = await this.#get(id, '/result', signal);
    } catch (error) {
      if (error.status === 404) {
        return; // It's still being counted.
      }
      if (error.status !== 410) {
        throw error;
      }
    }
    signal.throwIfAborted();
    if (!this.#finished) {
      this.#counts = result?.counts ?? this.#counts;
      this.#resultLost = !result;
      this.#finished = true;
      this.#render();
    }
  }

  /** Shows the live counts until the stream ends or voting has closed. */
  async #watch(id, signal) {
    const stream = new AbortController();
    const either = AbortSignal.any([signal, stream.signal]);
    try {
      await Promise.race([this.#readCounts(id, either, stream), this.#checkState(id, either)]);
    } finally {
      stream.abort();
    }
  }

  /** Voting may close without new counts. */
  async #checkState(id, signal) {
    while (!this.#finished) {
      await sleep(CHECK_STATE_MS, signal);
      await this.#refresh(id, signal);
    }
  }

  /** Reads the stream itself, because an EventSource can't send credentials. */
  async #readCounts(id, signal, stream) {
    let silence;
    const heard = () => {
      clearTimeout(silence);
      silence = setTimeout(() => stream.abort(new Error('The stream is silent')), SILENCE_MS);
    };
    signal.addEventListener('abort', () => clearTimeout(silence));
    heard();
    const response = await this.#request(id, '/tally/stream', { signal });
    const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
    for (let unread = ''; !this.#finished; ) {
      const { done, value } = await reader.read();
      if (done) {
        return;
      }
      heard();
      const lines = (unread + value).split('\n');
      unread = lines.pop();
      for (const line of lines) {
        signal.throwIfAborted();
        if (line.startsWith('data:')) {
          this.#show(JSON.parse(line.slice('data:'.length)));
        }
      }
    }
  }

  #show({ seq, counts }) {
    if (seq > this.#seq && !this.#finished) {
      this.#seq = seq;
      this.#counts = counts;
      this.#closed ||= seq === FINAL_SEQ;
      this.#finished = seq === FINAL_SEQ;
      this.#render();
    }
  }

  async #cast(choice) {
    if (this.#sending) {
      return;
    }
    // One that may still be on its way goes first, or it would replace this one. With its old id,
    // it only counts once.
    const votes = (this.#sending = this.#vote ? [this.#vote] : []);
    if (this.#vote?.choice !== choice) {
      votes.push({ voteId: uuid(), participantId: this.#participantId, choice });
    }
    const token = this.#credentials?.token;
    let failure;
    for (const vote of votes) {
      const isNew = vote !== this.#vote;
      this.#vote = vote;
      failure = await this.#send(vote).catch((error) => error);
      if (this.#sending !== votes) {
        return; // It shows another poll now.
      }
      // Olly didn't take it if it says so, unless it already had.
      if (!failure || (isNew && failure.status < 500)) {
        this.#vote = undefined;
      }
      if (failure) {
        break;
      }
      this.#chosen = vote.choice;
      store(this.#choiceKey, vote.choice);
    }
    this.#sending = this.#voteProblem = undefined;
    if (failure?.status === 409) {
      this.#closed = true;
      this.#follow();
    } else if (failure && isDenied(failure) && token === this.#credentials?.token) {
      this.#denied = true;
    } else if (failure) {
      this.#voteProblem = "We couldn't confirm your vote. Try again.";
    }
    this.#render();
  }

  async #send(vote) {
    await this.#request(this.#poll.id, '/votes', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(vote),
      signal: AbortSignal.timeout(TIMEOUT_MS),
    });
  }

  async #get(id, path, signal) {
    const limited = AbortSignal.any([signal, AbortSignal.timeout(TIMEOUT_MS)]);
    return (await this.#request(id, path, { signal: limited })).json();
  }

  async #request(id, path, options) {
    const url = new URL(`api/v1/interactions/${encodeURIComponent(id)}${path}`, import.meta.url);
    const headers = { ...options.headers };
    if (this.#credentials) {
      headers.Authorization = `Bearer ${this.#credentials.token}`;
    }
    const response = await fetch(url, { ...options, headers });
    if (!response.ok) {
      response.body?.cancel();
      throw Object.assign(new Error(`${url} answered ${response.status}`), {
        status: response.status,
        retryAfterMs: Number(response.headers.get('Retry-After')) * 1000,
      });
    }
    return response;
  }

  #button({ id, label }) {
    const button = element('button', { value: id }, element('span', {}, label), element('span'));
    button.addEventListener('click', () => this.#cast(id));
    return button;
  }

  #render() {
    // Only those who have voted see the counts, so as not to influence anybody.
    const counts = this.#closed || this.#chosen ? this.#counts : undefined;
    const total = Object.values(counts ?? {}).reduce((sum, count) => sum + count, 0);
    for (const button of this.#options.children) {
      const share = Math.round((100 * (counts?.[button.value] ?? 0)) / (total || 1));
      button.style.setProperty('--share', `${share}%`);
      button.lastChild.textContent = counts ? `${share}%` : '';
      button.setAttribute('aria-pressed', button.value === this.#chosen);
      button.disabled = this.#closed || this.#denied;
    }

    const message = this.#message();
    if (this.#status.textContent !== message) {
      this.#status.textContent = message;
    }
  }

  #message() {
    if (this.#closed) {
      return this.#resultLost ? 'Voting has closed, but the result was lost.' : 'Voting has closed.';
    }
    if (this.#denied) {
      return 'Reload the page to vote.';
    }
    if (this.#problem || !this.#poll) {
      return this.#problem ?? '';
    }
    if (this.#poll.state === 'DRAFT') {
      return "This poll hasn't started yet.";
    }
    return (
      this.#voteProblem ??
      (this.#chosen ? 'Thanks for voting. You can still change it.' : 'Pick your answer.')
    );
  }

  get #participantId() {
    return this.#credentials?.participantId ?? anonymousId();
  }

  get #choiceKey() {
    return `olly.choice.${this.#poll.id}.${this.#participantId}`;
  }
}

function isDenied({ status }) {
  return status === 401 || status === 403;
}

function element(tag, attributes = {}, ...children) {
  const created = document.createElement(tag);
  for (const [name, value] of Object.entries(attributes)) {
    created.setAttribute(name, value);
  }
  created.append(...children);
  return created;
}

let anonymous;

/** Kept between visits if the browser allows it, and the same for every poll on the page. */
function anonymousId() {
  anonymous ??= stored('olly.participantId') ?? uuid();
  store('olly.participantId', anonymous);
  return anonymous;
}

/** Without HTTPS there is no crypto.randomUUID. */
function uuid() {
  const bytes = crypto.getRandomValues(new Uint8Array(16));
  bytes[6] = (bytes[6] & 0x0f) | 0x40;
  bytes[8] = (bytes[8] & 0x3f) | 0x80;
  const hex = [...bytes].map((b) => b.toString(16).padStart(2, '0')).join('');
  return hex.replace(/^(.{8})(.{4})(.{4})(.{4})/, '$1-$2-$3-$4-');
}

function stored(key) {
  try {
    return localStorage.getItem(key) ?? undefined;
  } catch {
    return undefined; // The browser doesn't allow it.
  }
}

function store(key, value) {
  try {
    localStorage.setItem(key, value);
  } catch {
    // The browser doesn't allow it, or it's full.
  }
}

/** Waits up to half as long again, so that visitors don't all come back at once. */
async function sleep(ms, signal) {
  signal.throwIfAborted();
  return new Promise((resolve, reject) => {
    const abort = () => {
      clearTimeout(timer);
      reject(signal.reason);
    };
    const timer = setTimeout(() => {
      signal.removeEventListener('abort', abort);
      resolve();
    }, ms * (1 + Math.random() / 2));
    signal.addEventListener('abort', abort);
  });
}

if (!customElements.get('olly-poll')) {
  customElements.define('olly-poll', OllyPoll);
}
