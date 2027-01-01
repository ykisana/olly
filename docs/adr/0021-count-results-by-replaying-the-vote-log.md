# 0021. Count results by replaying the vote log

- Status: Accepted
- Date: 2026-12-30

## Context

ADR 0014 counts a result from the votes that a core instance keeps in memory while an interaction is open.
In cluster mode the votes are spread over partitions, so each core instance holds only some of them, and it loses those when it stops or a rebalance moves its partitions.
Whichever instance finalized first saved its own share as the result.
An API instance can also stall between receiving a vote and storing it, and then acknowledge a vote that the result left out.
A wrong result looks the same as a right one, so nobody can tell that votes are missing.

## Decision

An acknowledged vote that was received at or before `closedAt` is in the result, or the interaction visibly gets no result.

`vote_windows` has a row for every opened interaction, written in the transaction that opens it and updated in the one that closes it.
The row records where the interaction's votes start in the log: the id of the votes topic and the end offset of each partition.
Once the grace period is over, any core instance locks a due row with `FOR UPDATE SKIP LOCKED` and reads every partition from the start of the votes to the current end.
It leaves out votes received after the close, then retries of votes it has already counted, and applies the rest in log order.
The result, the leaderboard points, the event that announces them and the row's final state are saved in one transaction.
If that fails, everything rolls back and the row becomes due again.

A vote is acknowledged if it was stored within half the grace period.
A slower one is acknowledged only if the interaction is still open in the database after it was stored; otherwise the client is told that the vote may not count.

If the topic no longer has all of the votes, or was replaced or repartitioned, the row becomes `UNAVAILABLE` and both APIs say that there will be no result.
The in-memory log follows the same rules, and has lost the votes of an interaction if the instance restarted.

## Consequences

- Positive: The result doesn't depend on which core instances ran while the interaction was open, or on how partitions were assigned.
- Positive: A core instance that stops halfway leaves nothing behind, and another one takes over.
- Neutral: Live counts still come from Kafka Streams or memory, and the result's snapshot replaces them.
- Negative: A replay reads the votes of every interaction that was open at the same time, so its time grows with the traffic since the interaction opened.
- Negative: A replay holds a database connection and a row lock until it ends.
- Negative: The clocks of API and core instances must agree to within half the grace period, and every instance needs the same `olly.voting.close-grace`.
- Negative: The votes topic must use the `delete` cleanup policy, keep votes for longer than any interaction stays open, and keep its partition count while interactions are open.

## Alternatives considered

- **Merging each instance's counts:** needs to know that every partition has been read up to the close, which is what the replay already does.
- **Using the Kafka Streams count:** it runs behind the log by an unknown amount, and includes votes received after the close.
- **A topic per interaction:** replays read only their own votes, but every interaction would create and delete partitions.
- **Storing every vote in PostgreSQL:** the database would take the full vote volume.
- **Checking the database after every vote:** no grace period or clock assumption, but one read per vote.
