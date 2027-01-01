# 0023. Show a room's round only once its points are saved

- Status: Accepted
- Date: 2026-12-30

## Context

A room's state is in the `RoomStateStore` and its players' points are on the leaderboard in PostgreSQL, so no transaction covers both.
The engine saved the state first and awarded the points afterwards.
If the instance stopped or the database failed in between, the points and the `RoomRoundRevealed` event were lost, because the state said that the round was over.
Players could also see the round before the leaderboard had its points.
Awarding first and saving the state afterwards loses nothing, but can award a round twice, or with other points than the ones shown, if the save fails and another command is handled next.

## Decision

A transition that awards points is saved in three steps:

1. The room is saved as it was, plus a pending award with an id, the points and the room after the transition.
   From here on the transition is certain, and only this award is ever retried, never the command.
2. The points and the event are saved in one transaction of their own, with the award's id in `leaderboard_awards`, or skipped if the id is already there.
3. The room after the transition is saved, and viewers are told.

A command or tick that the room hasn't handled yet finishes a pending award before anything else.
If the database fails, the room keeps its previous phase, commands are refused with a conflict, and the award is tried again every two seconds.
Until then a pending room's stored deadline is the time of the next attempt, so any core instance picks it up, and viewers still get the game's own deadline.

If a save finds that another instance has already saved a newer version, the command is handled again on that version.
Commands that the room has already handled are answered from its current state.
Games can't award points when a room opens or someone joins, because a player who has to join again would get a second seat.

## Consequences

- Positive: Points are awarded exactly once, and anyone who sees a round's result can also see its points.
- Positive: An instance that has lost a room can't award its points.
- Neutral: A transition with points takes two saves, and its room's version goes up by two.
- Negative: A round isn't shown while the database is down.
- Negative: A room still remembers only its last 500 inputs, so one that is delivered again later than that can be applied twice.
- Negative: If the state store loses writes that it had confirmed, as in a Valkey failover, a round can be played and awarded again.

## Alternatives considered

- **Awarding first, with the room's version as the key:** one save less, but another command can take that version if the save fails.
- **Keeping rooms in PostgreSQL:** one transaction for everything, but every action and tick would write to the database, which ADR 0015 avoids.
- **Storing the log offset with the room to skip repeated commands:** breaks when the topic is recreated or gets more partitions.
