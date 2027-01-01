// Needs an Olly with its own pages, see .github/workflows/ci.yml, and Chrome.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { setTimeout } from 'node:timers/promises';
import { chromium } from 'playwright-core';

const olly = process.env.OLLY_UI_URL ?? 'http://localhost:8080';

test('friends play a round in a prompt room', { timeout: 60_000 }, async (t) => {
  const browser = await chromium.launch({ channel: 'chrome' });
  t.after(() => browser.close());
  const host = await browser.newPage();
  await loseFirst(host, 'start_round');
  await host.goto(`${olly}/room-host.html`);
  await host.getByRole('button', { name: 'Start a prompt room' }).click();
  const code = await host.locator('#join-code', { hasText: /\w/ }).innerText();
  const [ann, ben, cleo] = [
    await player(browser, code, 'Ann'),
    await player(browser, code, 'Ben'),
    await player(browser, code, 'Cleo', { losesAnswer: true }),
  ];
  await host.getByText('Cleo').waitFor();
  assert.deepEqual(await host.locator('#roster').locator('.pill').allInnerTexts(), [
    'Ann',
    'Ben',
    'Cleo',
  ]);

  await host.getByLabel('Prompt').fill('Best snack?');
  await host.getByRole('button', { name: 'Start round' }).click();
  await host.getByRole('button', { name: 'Start round' }).click();
  await ann.answer('Pretzels');
  await ann.shows('Answer saved.');
  await ann.answer('You bastard');
  await ann.shows('Submission was rejected by moderation.');
  await ben.answer('Popcorn');
  await host.getByText('2 of 3 players submitted').waitFor();
  await setTimeout(500);
  await ann.shows('Submission was rejected by moderation.');
  await ann.answer('Another bastard', 'Salty\npretzels');
  await ann.shows('Answer saved.');
  await ann.page.getByLabel('Your answer').fill('Popcorn');
  await ann.shows('Your answer is still “Salty pretzels”.');
});

/** Breaks the page's connection when it sends its first input of this kind. */
async function loseFirst(page, kind) {
  let lost = false;
  await page.routeWebSocket('**/ws/**', (socket) => {
    const olly = socket.connectToServer();
    socket.onMessage((message) => {
      if (!lost && message.includes(kind)) {
        lost = true;
        socket.close();
      } else {
        olly.send(message);
      }
    });
  });
}

/** Joins with a double click on a slow connection, and again if the first answer gets lost. */
async function player(browser, code, name, { losesAnswer = false } = {}) {
  const context = await browser.newContext();
  const page = await context.newPage();
  await page.route('**/rooms/join', async (route) => {
    await setTimeout(500);
    if (losesAnswer) {
      losesAnswer = false;
      await route.fetch();
      await route.abort();
      await page.getByRole('button', { name: 'Join room' }).click();
    } else {
      await route.continue();
    }
  });
  await page.goto(`${olly}/room-play.html?code=${code}`);
  await page.getByLabel('Your name').fill(name);
  await page.getByRole('button', { name: 'Join room' }).dblclick();
  await page.locator('#room-section').waitFor();
  return {
    page,
    shows: (text) => page.getByText(text).waitFor(),
    /** Submits one answer after the other, without waiting for what Olly says. */
    answer: async (...texts) => {
      await page.locator('#submit-form').waitFor();
      await page.evaluate((texts) => {
        for (const text of texts) {
          document.getElementById('answer-input').value = text;
          document.getElementById('submit-form').requestSubmit();
        }
      }, texts);
    },
  };
}
