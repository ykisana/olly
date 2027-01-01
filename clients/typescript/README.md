# Olly client for TypeScript

A typed client for [Olly](../../README.md), for browsers and Node.js 22 or newer.
It isn't on npm yet: run `npm install && npm run build` here and install it from this directory.

```ts
import { Olly } from '@ykisana/olly-client';

const olly = new Olly({ baseUrl: 'https://olly.example.com', token: 'olly_live_...' });

const { data: session } = await olly.api.createSession({ body: { kind: 'poll' } });
```

`olly.api` has every operation of the [REST API](../../docs/contracts/openapi.json). An error answer throws an `OllyError` with its `status` and `title`.

## Live counts

```ts
for await (const tally of olly.watchTally(interactionId)) {
  console.log(tally.counts);
}
```

It starts with the current counts, reconnects by itself and never goes back to older counts. Pass a `signal` to stop it from outside the loop.

## Rooms

```ts
const room = olly.connectRoom({
  roomId,
  roomToken, // the hostToken, or a player's resumeToken
  onView: ({ view }) => render(view),
  onStatus: (status) => (submit.disabled = status !== 'open'),
  onClosed: (reason) => alert(reason.message),
});

submit.onclick = () => room.send('submit', { text: answer.value }).catch(showError);
```

The connection comes back by itself, with the newest view. Inputs aren't sent again by themselves, because the game may have moved on.

`send` rejects with a `RoomInputError`. Its `code` is `NOT_SENT` if there was no connection, `UNCONFIRMED` if Olly didn't answer, and Olly's own answer otherwise.
An unconfirmed input may have been applied, so look at the next view before you send it again. With the same `inputId`, Olly ignores it if it has applied it lately.

## Development

`npm test` needs Node.js 22.18 or newer and a running Olly, at `OLLY_URL` or `http://localhost:8080`.
