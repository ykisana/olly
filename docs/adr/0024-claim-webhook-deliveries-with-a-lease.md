# 0024. Claim webhook deliveries with a lease

- Status: Accepted
- Date: 2026-12-30

## Context

Every core instance looked for due webhook deliveries, so each one was sent once per instance.
Deliveries were sent one after the other on the thread that also runs the room timers.
A receiver that took ten seconds to answer held up every other webhook, and the rooms.

## Decision

An instance claims due deliveries with `SELECT ... FOR UPDATE SKIP LOCKED` and moves their `next_attempt_at` 30 seconds ahead in the same transaction, which is longer than sending can take.
If the instance stops, the delivery is due again after that, and any instance sends it.
The outcome is saved only if the delivery hasn't been claimed again meanwhile.
Each instance sends up to 50 deliveries at once, and up to 10 to the same webhook, so a slow receiver can't take every slot.
An outcome counts for the webhook's circuit breaker only if its request started while the circuit was closed.

## Consequences

- Positive: Instances share the deliveries, and a slow receiver holds up only its own.
- Positive: No new column or table.
- Neutral: A pending delivery's `nextAttemptAt` is up to 30 seconds ahead while it's being sent.
- Negative: Deliveries to one webhook can arrive out of order, and one can arrive twice if an instance stops while sending it, so receivers have to skip event ids they've already handled.

## Alternatives considered

- **One instance sends everything:** needs leader election, and doesn't spread the load.
- **Holding the row lock while sending:** no lease, but keeps a database connection for every request.
- **One delivery at a time for each webhook:** keeps the order, but a retry or a slow receiver holds up all of its later events.
