// Needs an Olly with its own pages, see .github/workflows/ci.yml, and Chrome.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { setTimeout } from 'node:timers/promises';
import { chromium } from 'playwright-core';

const olly = process.env.OLLY_UI_URL ?? 'http://localhost:8080';

test('a host gets through a quiz while answers get lost', { timeout: 60_000 }, async (t) => {
  const { page, shows, button } = await visit(t, 'host.html');
  await button('Start a quiz session').click();
  await page.route('**/interactions', slow);
  const code = await page.locator('#join-code', { hasText: /\w/ }).innerText();
  await page.getByLabel('Question').fill('Tea or coffee?');
  await page.getByLabel('Options').fill('Tea\n\nCoffee\nWater');
  await page.getByLabel('Correct option').fill('3');
  await button('Create quiz question').click();
  await shows('Each quiz option must be non-blank text.');
  await page.getByLabel('Options').fill('Tea\nCoffee\nWater\n');
  const created = [];
  page.on('response', (response) => response.status() === 201 && created.push(response.url()));
  await button('Create quiz question').dblclick();
  await button('Open voting').waitFor();
  assert.equal(created.length, 1);

  await page.route('**/tally/stream', (route) => route.fulfill({ status: 503 }), { times: 1 });
  await page.route('**/open', loseAnswer, { times: 1 });
  await button('Open voting').click();
  await button('Close voting').waitFor();
  const { sessionByJoinCode: session } = await query(
    `{ sessionByJoinCode(code: "${code}") { latestInteraction { id } } }`,
  );
  const participantId = crypto.randomUUID();
  await query(`mutation { castVote(input: {interactionId: "${session.latestInteraction.id}",
    voteId: "${crypto.randomUUID()}", participantId: "${participantId}", choice: "3"}) { voteId } }`);
  await shows('1 vote');

  await page.route('**/close', loseAnswer, { times: 1 });
  await page.route('**/result', (route) => route.fulfill({ status: 503 }), { times: 1 });
  await button('Close voting').click();
  await shows('Voting closed. Water wins.');
  await shows(participantId.slice(0, 8));
});

test('a visitor votes with a bad connection', { timeout: 60_000 }, async (t) => {
  const { createSession: session } = await query(
    'mutation { createSession(input: {kind: "poll"}) { id joinCode } }',
  );
  const { page, shows, button } = await visit(t, `play.html?code=${session.joinCode}`);
  await shows('Waiting for the host to open a poll.');
  const { createInteraction: poll } = await query(
    `mutation { createInteraction(input: {sessionId: "${session.id}", kind: "poll",
      definition: {question: "Tea or coffee?", options: ["Tea", "Coffee"]}}) { id } }`,
  );
  await query(`mutation { openInteraction(id: "${poll.id}") { id } }`);

  await page.route('**/votes', loseAnswer, { times: 1 });
  await button('Tea').click();
  await shows("We couldn't confirm your vote. Try again.");
  await page.waitForResponse('**/graphql');
  await shows("We couldn't confirm your vote. Try again.");
  await button('Tea').click();
  await shows('You voted Tea.');

  await page.route('**/graphql', (route) => route.fulfill({ status: 503 }), { times: 1 });
  await shows('Reconnecting…');
  await shows('You voted Tea.');

  await page.route('**/votes', slow, { times: 1 });
  await button('Coffee').click();
  await button('Tea').click(); // It would arrive first, so the vote for coffee would count.
  await shows('You voted Coffee.');

  let arrive;
  const stall = (route) => {
    const request = route.request();
    arrive = () => fetch(request.url(), { ...json, body: request.postData() });
    return route.abort();
  };
  await page.route('**/votes', stall, { times: 1 });
  await button('Tea').click();
  await shows("We couldn't confirm your vote. Try again.");
  await button('Coffee').click();
  await shows('You voted Coffee.');
  await arrive();

  await query(`mutation { closeInteraction(id: "${poll.id}") { id } }`);
  await shows('Voting has closed.');
  assert.deepEqual(await resultOf(poll.id), { 1: 0, 2: 1 });
});

async function visit(t, path) {
  const browser = await chromium.launch({ channel: 'chrome' });
  t.after(() => browser.close());
  const page = await browser.newPage();
  await page.goto(`${olly}/${path}`);
  return {
    page,
    shows: (text) => page.getByText(text).waitFor(),
    button: (name) => page.getByRole('button', { name, exact: true }),
  };
}

async function slow(route) {
  await setTimeout(1_000);
  await route.continue();
}

/** Lets Olly do what the page asks for, but not the page know. */
async function loseAnswer(route) {
  await route.fetch();
  await route.abort();
}

async function resultOf(id) {
  for (;;) {
    const { result } = await query(`{ result(interactionId: "${id}") { counts } }`);
    if (result) {
      return result.counts;
    }
    await setTimeout(200);
  }
}

const json = { method: 'POST', headers: { 'Content-Type': 'application/json' } };

async function query(query) {
  const response = await fetch(`${olly}/graphql`, { ...json, body: JSON.stringify({ query }) });
  const { data, errors } = await response.json();
  if (errors) {
    throw new Error(JSON.stringify(errors));
  }
  return data;
}
