# Load tests

[k6](https://k6.io) scripts that show how much one Olly or a cluster can take on your own hardware.
Each one also checks that nothing gets lost, and fails if it does or if Olly gets slow.

- `votes.js`: one poll with many voters and viewers. It checks that the result has every accepted vote.
- `rooms.js`: many prompt rooms that play round after round. It checks that each round has everybody's answer and vote.

## Run them

Against one instance:

```sh
docker build -t olly .
docker run --rm --name olly -e OLLY_LIMITS_PERIP=1000000 olly
docker run --rm --network container:olly -v "$PWD/load:/load:ro" grafana/k6:2.4.0 run /load/votes.js
```

Against the [cluster](../deploy/cluster/compose.yaml):

```sh
docker compose -f deploy/cluster/compose.yaml -f load/cluster.yaml up --wait
docker run --rm --network olly-cluster_default -e OLLY_URL=http://proxy \
  -v "$PWD/load:/load:ro" grafana/k6:2.4.0 run /load/votes.js
```

Everything comes from one address, so both raise the [rate limit](../README.md#rate-limits) for an address, and the cluster's proxy takes more connections from it.

[`scaling.yaml`](scaling.yaml) gives each gateway half a CPU, to see what another one adds:

```sh
GATEWAYS=2 docker compose -f deploy/cluster/compose.yaml -f load/cluster.yaml -f load/scaling.yaml up --wait
```

Run a script once to warm Olly up before you measure: just started, it takes several times as long.

k6 needs a lot of CPU itself. Run it on another computer to find out what Olly's limit is.

## Settings

Pass them with `-e`:

| Script | Setting | Default |
|---|---|---|
| both | `OLLY_URL` | `http://localhost:8080` |
| both | `SECONDS` | 30 |
| `votes.js` | `VOTES_PER_SECOND` | 200 |
| `votes.js` | `VIEWERS` | 100 |
| `votes.js` | `CONNECTS_PER_SECOND`: how fast the viewers come, before the votes start | 200 |
| `rooms.js` | `ROOMS` | 20 |
| `rooms.js` | `PLAYERS`, in each room | 8 |

## What they measure

- `vote_accept`: how long Olly takes to accept a vote.
- `vote_visible`: how long it takes from sending a vote until the counts show it, for four viewers who keep changing their vote.
- `viewers_served` and `viewers_up_to_date`: how many viewers had counts before the votes started, and how many saw every vote.
- `votes_miscounted`: for each choice, how many more votes were accepted than are in the result.
- `dropped_iterations`: votes that k6 was too busy to send, so the rate was lower than you asked for.
- `catch_up`: how long it takes after the voting until the counts show every vote.
- `rounds_incomplete`: rounds that ended without somebody's answer or vote.
- `input_ack`: how long it takes until a player knows that a room input was applied.
- `round_start_visible`: how long it takes from starting a round until a player sees it.

The viewers use GraphQL subscriptions, because k6 can't read server-sent events by itself. Both get their counts the same way.
