# 0022. Read interaction state from the database instead of broadcasting it

- Status: Accepted
- Date: 2026-12-30

## Context

ADR 0020 sends interactions' opens and closes to every instance over a Kafka topic, and each instance repeats them as local events.
An instance that starts while an interaction is open has missed its open, so it refuses votes until the interaction is opened again, which never happens.
A failed broadcast is only logged, and leaves the instances disagreeing for as long as the interaction lives.
Every core instance repeats the events, so each one queues its own copy of the webhooks for them.
Session events aren't sent at all, so sessions created on an `api` instance never reach webhooks in cluster mode.
`vote_windows` (ADR 0021) already records every open and close in the same transaction as the interaction itself.

## Decision

An instance reads an interaction's state from `vote_windows` when a vote arrives, and remembers an open one for a second.
A quiz is read for every vote, because closing it shows the answer.
Each domain event stays on the instance where it happened.
Its webhook deliveries are queued in its own transaction, and that instance publishes the zero counts of a new interaction.
Live counts have no such event to retry, so a failed Kafka Streams thread is replaced, and exactly-once processing lets the new one continue from the last committed counts.
Spring Modulith marks events as failed when their listeners don't finish within 30 seconds, and any instance hands failed events to their listeners again.
The `<prefix>.interaction-events` topic and its producer and consumer are gone; this replaces that part of ADR 0020.

## Consequences

- Positive: An instance accepts votes as soon as it starts, and a vote right after the open is never refused.
- Positive: Each event is queued once for each webhook, however many instances run, and session events are queued too.
- Positive: An instance that stops right after a commit loses neither webhooks nor counts.
- Positive: One topic, consumer group and thread fewer on every instance.
- Neutral: Each API instance reads one row per second for each poll that is being voted on, and one row for each quiz vote.
- Neutral: Listeners can get an event twice, so they must be safe to repeat.
- Negative: For about a second after a poll closes, other API instances still accept votes, which count only if their clock runs behind.

## Alternatives considered

- **Reading the row for every vote:** no votes accepted after the close, but one read per vote.
- **Replaying the topic when an instance starts:** needs a compacted topic, and still leaves the instances disagreeing when a broadcast fails.
- **Broadcasting closes over pub/sub to clear the copies sooner:** saves less than a second, and needs the one-second limit anyway because messages can be lost.
