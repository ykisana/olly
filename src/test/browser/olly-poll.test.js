// Needs an Olly that lets http://localhost:4000 in, see .github/workflows/ci.yml, and Chrome.
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { test } from 'node:test';
import { setTimeout } from 'node:timers/promises';
import { chromium } from 'playwright-core';

const olly = process.env.OLLY_URL ?? 'http://localhost:8080';
const key = process.env.OLLY_API_KEY;

test('another website shows a poll, and its visitors vote', { timeout: 60_000 }, async (t) => {
  const { poll, page, shows, button } = await visit(t);
  await shows("This poll hasn't started yet.");
  await post(`interactions/${poll.id}/open`);
  await button('Tea').click();
  await button('Tea 100%', { pressed: true }).waitFor();

  const other = await post('auth/participant-token', {});
  await vote(poll.id, other, poll.definition.options[1].id);
  await button('Coffee 50%', { pressed: false }).waitFor();
  const bar = await button('Coffee 50%').evaluate((it) => getComputedStyle(it).backgroundImage);
  assert.match(bar, / 50%/);

  await page.reload();
  await button('Tea 50%', { pressed: true }).waitFor();
  await button('Coffee 50%').click();
  await button('Coffee 100%', { pressed: true }).waitFor();

  await post(`interactions/${poll.id}/close`);
  await button('Coffee 100%', { pressed: true, disabled: true }).waitFor();
  await shows('Voting has closed.');
});

test('a visitor votes again with a renewed token', { timeout: 60_000 }, async (t) => {
  const { poll, visitor, page, shows, button } = await visit(t);
  await post(`interactions/${poll.id}/open`);
  await page.route(
    '**/votes',
    async (route) => {
      await setTimeout(1_000); // Two tokens from the same second are equal.
      const renewed = await post('auth/participant-token', { participantId: visitor.participantId });
      await page.evaluate((credentials) => {
        const element = document.querySelector('olly-poll');
        element.credentials = credentials;
        element.setAttribute('interaction', element.getAttribute('interaction'));
      }, renewed);
      await route.fulfill({ status: 401 });
    },
    { times: 1 },
  );

  await button('Tea').click();
  await shows("We couldn't confirm your vote. Try again.");
  const votes = [];
  page.on('request', (request) => request.url().endsWith('/votes') && votes.push(request));
  await button('Coffee').click();

  await button('Coffee 100%', { pressed: true }).waitFor();
  assert.equal(votes.length, 1); // Not also the one that Olly refused.
});

test('the last vote counts, even if an earlier one arrives later', { timeout: 60_000 }, async (t) => {
  const { poll, visitor, page, shows, button } = await visit(t);
  await post(`interactions/${poll.id}/open`);
  let arrive;
  const stall = (route) => {
    const stalled = route.request().postDataJSON();
    arrive = () => post(`interactions/${poll.id}/votes`, stalled, visitor.token);
    return route.abort();
  };
  await page.route('**/votes', stall, { times: 1 });

  await button('Tea').click();
  await shows("We couldn't confirm your vote. Try again.");
  await button('Coffee').click();
  await shows('Thanks for voting.');
  await arrive();
  await post(`interactions/${poll.id}/close`);
  await shows('Voting has closed.');

  await button('Coffee 100%', { pressed: true, disabled: true }).waitFor();
});

/** Opens a website with a new poll on it in Chrome. */
async function visit(t) {
  const session = await post('sessions', { kind: 'poll' });
  const poll = await post(`sessions/${session.id}/interactions`, {
    kind: 'poll',
    definition: { question: 'Tea or coffee?', options: ['Tea', 'Coffee'] },
  });
  const visitor = await post('auth/participant-token', {});
  await website(t, poll.id, visitor);

  const browser = await chromium.launch({ channel: 'chrome' });
  t.after(() => browser.close());
  const page = await browser.newPage();
  await page.goto('http://localhost:4000');
  return {
    poll,
    visitor,
    page,
    shows: (text) => page.getByText(text).waitFor(),
    button: (name, state = {}) => page.getByRole('button', { name, exact: true, ...state }),
  };
}

/** Serves a page that is as strict as possible about where scripts and styles come from. */
async function website(t, interaction, credentials) {
  const html = `<!doctype html>
    <script type="module" src="${olly}/olly-poll.js"></script>
    <olly-poll interaction="${interaction}"></olly-poll>
    <script nonce="page">
      document.querySelector('olly-poll').credentials = ${JSON.stringify(credentials)};
    </script>`;
  const server = createServer((_, response) => {
    response.setHeader('Content-Type', 'text/html');
    response.setHeader(
      'Content-Security-Policy',
      `default-src 'none'; script-src 'nonce-page' ${olly}; connect-src ${olly}`,
    );
    response.end(html);
  });
  await new Promise((resolve) => server.listen(4000, resolve));
  t.after(() => {
    server.close();
    server.closeAllConnections();
  });
}

function vote(interaction, { token, participantId }, choice) {
  const body = { voteId: crypto.randomUUID(), participantId, choice };
  return post(`interactions/${interaction}/votes`, body, token);
}

async function post(path, body, token = key) {
  const response = await fetch(`${olly}/api/v1/${path}`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${token}` },
    body: JSON.stringify(body),
  });
  if (!response.ok) {
    throw new Error(`${path}: ${response.status} ${await response.text()}`);
  }
  return response.json();
}
