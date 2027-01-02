# olly
Olly (Open Live Interactions)

Status: Early development.

> [!NOTE]
> By default, `olly.auth.anonymous.enabled=true` lets anyone on your local network host sessions and vote in the built-in default tenant.
> For internet-facing or multi-tenant deployments, set `olly.auth.anonymous.enabled=false`, configure a persistent `olly.auth.participant-jwt.secret`, and authenticate callers with tenant API keys or external JWTs.

## Quick start

```sh
docker build -t olly .
docker run --rm -p 127.0.0.1:8080:8080 -v olly-data:/olly/data olly
```

Then create a session from another terminal:

```sh
curl -i -X POST localhost:8080/api/v1/sessions -H 'Content-Type: application/json' -d '{"kind":"poll"}'
```

To let phones on your network in, use `-p 8080:8080` instead.
To run Olly from source, use Java 25 and `./gradlew bootRun`.

The REST API is documented at `/swagger-ui.html` and in [docs/contracts/openapi.json](docs/contracts/openapi.json), and the GraphQL endpoint is `/graphql`.
[clients/typescript](clients/typescript/README.md) is a client for browsers and Node.js.
[load](load/README.md) has load tests.
[CONTRIBUTING.md](CONTRIBUTING.md) says how to change Olly.
A request body can have at most 64 KiB; larger ones get `413`.
Available session kinds are listed at `/api/v1/session-kinds` and by the `sessionKinds` GraphQL query.

## Run a live poll or quiz

1. Start Olly with `./gradlew bootRun`.
2. On your computer, open `http://<your-ip>:8080/host.html`, using its address on your network (on macOS, `ipconfig getifaddr en0`), so phones can reach the join link or scan the QR code.
3. Start a poll or quiz session and create a question.
4. On each phone, scan the QR code or open `http://<your-ip>:8080/play.html` and enter the join code.
5. Open voting, watch the bars move, then close voting to see the result and quiz leaderboard.

## Embed a poll

Any website can show a poll with a script from your Olly server and the poll's id:

```html
<script type="module" src="https://olly.example.com/olly-poll.js"></script>
<olly-poll interaction="0197f3a2-5c1e-7d3b-9a44-2f6b8c0d1e2f"></olly-poll>
```

It shows the question once you open the poll, and the live counts to everyone who has voted.
Add the website to `olly.auth.allowed-origins`, and set the CSS property `--olly-accent` to change the colour.

If anonymous access is off, have the website's own server get a [participant token](#authentication-and-multi-tenancy) for each visitor, and give the whole answer to the element.
Do that again before `expiresAt`, with the same `participantId`:

```js
document.querySelector('olly-poll').credentials = { token, participantId };
```

A browser only opens six connections to a server at a time with HTTP/1.1, and each visible poll keeps one, so use HTTP/2 for more than five polls on a page.

## Run a prompt room

1. Start Olly with `./gradlew bootRun`.
2. On your computer, open `http://<your-ip>:8080/room-host.html` and start a prompt room.
3. Have at least two friends scan the QR code or open `http://<your-ip>:8080/room-play.html`, enter the join code and choose a display name.
4. Start a round with a prompt. Players submit answers on their phones, vote on anonymized answers (never their own), and see the authors, winners and leaderboard revealed over WebSocket (`/ws/rooms/{roomId}`).
5. Reloading a phone reconnects automatically using the saved resume token.

## Authentication and multi-tenancy

Authentication methods are independently switchable under `olly.auth.*` and can be enabled side by side (see [ADR 0017](docs/adr/0017-authenticate-with-composable-methods-and-credential-scoped-tenants.md)):

- **API keys (`olly.auth.api-key.enabled=true`):** Manage per-tenant keys at `/api/v1/api-keys` (or GraphQL `createApiKey`/`revokeApiKey`). Keys carry an `olly_live_` prefix, are stored only as SHA-256 digests, and are accepted via `Authorization: Bearer <key>` or `X-Api-Key: <key>`.
  Without anonymous access, choose the first key yourself, for example `olly_live_$(openssl rand -hex 32)`, and start Olly with it as `OLLY_AUTH_APIKEY_INITIAL`.
  It stays valid until you revoke it, also when you change or remove the setting.
- **Participant JWTs (`olly.auth.participant-jwt.enabled=true`):** Operators mint short-lived HS256 audience tokens at `POST /api/v1/auth/participant-token`. Participant JWTs can read sessions/results, vote as their own `participantId`, and join/play rooms, but cannot manage API keys, webhooks, or host mutations.
- **External JWTs (`olly.auth.external-jwt.enabled=false`):** Verify HS256 JWTs signed by an external identity provider matching `issuer` and resolving `tenant_id` (UUID or tenant slug) against existing tenants.
- **WebSocket tickets (`POST /api/v1/auth/ws-ticket`):** Exchange HTTP credentials for a short-lived single-use ticket (`wst_...`) sent in the room WebSocket's first `hello` frame (never the query string). Required for multi-tenant rooms and whenever `olly.auth.anonymous.enabled=false`; see [docs/contracts/asyncapi.yaml](docs/contracts/asyncapi.yaml).
- **Credential-scoped tenants:** Olly always derives the active tenant strictly from verified credentials and never trusts client-supplied `X-Tenant-Id` headers.

## Headless mode

Set `olly.ui.enabled=false` (`OLLY_UI_ENABLED=false`) to disable the built-in static host and participant pages (returning `404`) while keeping REST (`/api/v1/**`), [`olly-poll.js`](#embed-a-poll), GraphQL (`/graphql`), WebSockets (`/ws/rooms/{roomId}`), OpenAPI, and `/actuator/health` serving for embedded deployments.

## Lists

API keys, webhooks, webhook deliveries and a session's interactions are returned in pages, `{ "items": [...], "nextCursor": "..." }`.
Pass `nextCursor` as `after` to get the next page, until it's `null`.
`limit` sets the size of a page, from 1 to 100 (50 by default).
GraphQL has the same arguments and fields.
Each page shows the data as it is when you ask for it, and a row saved late, after you have passed its place, is left out.

## Webhooks and CloudEvents

Tenants can register outbound webhooks at `/api/v1/webhooks` (or GraphQL `createWebhook` / `updateWebhook` / `deleteWebhook`) and inspect delivery history at `/api/v1/webhooks/{id}/deliveries` (`webhookDeliveries`).

- Payloads follow [CNCF CloudEvents v1.0](docs/contracts/cloudevents/README.md) (`application/cloudevents+json`), with JSON Schemas published under `docs/contracts/cloudevents/`.
- Each delivery is signed with `X-Olly-Signature: t=<epoch>,v1=<hex-hmac-sha256>` over `<epoch>.<body>` using the webhook's `whsec_` signing secret (returned once at creation), along with `X-Olly-Timestamp` and `X-Olly-Webhook-Id`.
- SSRF protection enforces `https://` and globally routable IPv4/IPv6 addresses both on registration and immediately before connecting, with HTTP redirects disabled (`Redirect.NEVER`). Set `olly.integration.allow-private-webhook-urls=true` only in local development or tests.
- Deliveries can arrive more than once and out of order, so skip events whose CloudEvent `id` you've already handled.
- With Kafka, `olly.integration.kafka-topic` also sends the [same events](docs/contracts/cloudevents/README.md#kafka) of every tenant to a topic.
- Failed deliveries retry with exponential backoff and trip a per-webhook circuit breaker after repeated failures without stalling other webhooks (see [ADR 0018](docs/adr/0018-deliver-cloudevents-over-signed-webhooks.md)).

## Configuration

With no configuration, Olly runs as a single standalone instance:
Every role runs in one process, pub/sub and the event log are in memory.

Set these as properties (`olly.*`) or as environment variables.

| Property | Environment variable | Default | Values |
|---|---|---|---|
| `olly.mode` | `OLLY_MODE` | `standalone` | `standalone`, `cluster` |
| `olly.node.roles` | `OLLY_NODE_ROLES` | `api,core,gateway` | any of `api`, `core`, `gateway` |
| `olly.pubsub.type` | `OLLY_PUBSUB_TYPE` | `in-memory` | `in-memory`, `redis` |
| `olly.pubsub.redis.uri` | `OLLY_PUBSUB_REDIS_URI` | `redis://localhost:6379` | Redis 7+ or Valkey connection URI when `olly.pubsub.type=redis` |
| `olly.pubsub.redis.key-prefix` | `OLLY_PUBSUB_REDIS_KEYPREFIX` | `olly` | prefix for Redis keys and sharded pub/sub channels |
| `olly.event-log.type` | `OLLY_EVENTLOG_TYPE` | `in-memory` | `in-memory`, `kafka` |
| `olly.event-log.kafka.bootstrap-servers` | `OLLY_EVENTLOG_KAFKA_BOOTSTRAPSERVERS` | `localhost:9092` | comma-separated Kafka broker addresses when `olly.event-log.type=kafka` |
| `olly.event-log.kafka.topic-prefix` | `OLLY_EVENTLOG_KAFKA_TOPICPREFIX` | `olly` | prefix for `<prefix>.votes` and `<prefix>.room-inputs` |
| `olly.event-log.kafka.consumer-group` | `OLLY_EVENTLOG_KAFKA_CONSUMERGROUP` | `olly-core` | base consumer group shared by `core` instances |
| `olly.event-log.kafka.partitions` | `OLLY_EVENTLOG_KAFKA_PARTITIONS` | `6` | default partition count when creating missing Olly topics |
| `olly.event-log.kafka.replication-factor` | `OLLY_EVENTLOG_KAFKA_REPLICATIONFACTOR` | `1` | replication factor when creating missing Olly topics |
| `olly.voting.close-grace` | `OLLY_VOTING_CLOSEGRACE` | `2s` | how long after a close to wait for votes still on their way; use the same value on every instance, and keep their clocks within half of it |
| `olly.room.blocked-words` | `OLLY_ROOM_BLOCKEDWORDS` | *(empty)* | extra comma-separated words rejected by prompt room moderation |
| `olly.gateway.drain` | `OLLY_GATEWAY_DRAIN` | `0s` | how long a stopping instance takes to send its viewers and room players away, a few at a time, so that they don't all come back to the other instances at once; keep it well below `spring.lifecycle.timeout-per-shutdown-phase` (30 seconds) |
| `olly.ui.enabled` | `OLLY_UI_ENABLED` | `true` | serve built-in static UI pages (`false` for headless API-only mode) |
| `olly.auth.anonymous.enabled` | `OLLY_AUTH_ANONYMOUS_ENABLED` | `true` | allow unauthenticated access in the default tenant |
| `olly.auth.api-key.enabled` | `OLLY_AUTH_APIKEY_ENABLED` | `true` | accept tenant API keys via `Authorization: Bearer` or `X-Api-Key` |
| `olly.auth.api-key.initial` | `OLLY_AUTH_APIKEY_INITIAL` | *(empty)* | an API key of the default tenant that Olly creates at startup: `olly_live_` and at least 32 letters, digits, `-` or `_` after it |
| `olly.auth.participant-jwt.enabled` | `OLLY_AUTH_PARTICIPANTJWT_ENABLED` | `true` | accept short-lived participant JWTs minted by Olly |
| `olly.auth.participant-jwt.secret` | `OLLY_AUTH_PARTICIPANTJWT_SECRET` | *(ephemeral)* | HS256 signing secret (>= 32 chars) for participant JWTs |
| `olly.auth.participant-jwt.ttl` | `OLLY_AUTH_PARTICIPANTJWT_TTL` | `2h` | lifetime of minted participant JWTs |
| `olly.auth.external-jwt.enabled` | `OLLY_AUTH_EXTERNALJWT_ENABLED` | `false` | accept externally signed HS256 JWTs |
| `olly.auth.external-jwt.issuer` | `OLLY_AUTH_EXTERNALJWT_ISSUER` | *(empty)* | required `iss` claim when external JWT auth is enabled |
| `olly.auth.external-jwt.hmac-secret` | `OLLY_AUTH_EXTERNALJWT_HMACSECRET` | *(empty)* | HS256 verification secret (>= 32 chars) for external JWTs |
| `olly.auth.external-jwt.tenant-claim` | `OLLY_AUTH_EXTERNALJWT_TENANTCLAIM` | `tenant_id` | JWT claim holding the target tenant UUID or slug |
| `olly.auth.ws-ticket.ttl` | `OLLY_AUTH_WSTICKET_TTL` | `30s` | lifetime of single-use WebSocket tickets |
| `olly.auth.allowed-origins` | `OLLY_AUTH_ALLOWEDORIGINS` | *(empty)* | comma-separated allowed CORS and WebSocket origins |
| `olly.limits.per-ip` | `OLLY_LIMITS_PERIP` | `500` | requests a second that each instance takes from one IPv4 address or IPv6 /64 network |
| `olly.limits.per-participant` | `OLLY_LIMITS_PERPARTICIPANT` | `5` | requests a second that each instance takes with one participant's JWT, and messages a second on one room WebSocket |
| `olly.limits.per-caller` | `OLLY_LIMITS_PERCALLER` | `500` | requests a second that each instance takes with one API key, or with external JWTs of one subject |
| `olly.integration.allow-private-webhook-urls` | `OLLY_INTEGRATION_ALLOWPRIVATEWEBHOOKURLS` | `false` | allow `http://` and private/loopback webhook URLs (dev/tests only) |
| `olly.integration.retry-base-delay` | `OLLY_INTEGRATION_RETRYBASEDELAY` | `1s` | base exponential backoff delay for failed webhook retries |
| `olly.integration.max-delivery-attempts` | `OLLY_INTEGRATION_MAXDELIVERYATTEMPTS` | `5` | maximum delivery attempts before marking a delivery `FAILED` |
| `olly.integration.circuit-failure-threshold` | `OLLY_INTEGRATION_CIRCUITFAILURETHRESHOLD` | `5` | consecutive failures before opening a webhook's circuit breaker |
| `olly.integration.circuit-cooldown` | `OLLY_INTEGRATION_CIRCUITCOOLDOWN` | `5m` | how long an open webhook circuit breaker skips delivery attempts |
| `olly.integration.delivery-retention` | `OLLY_INTEGRATION_DELIVERYRETENTION` | *(keep all)* | how long to keep a webhook delivery after it's delivered or given up, such as `30d` |
| `olly.integration.kafka-topic` | `OLLY_INTEGRATION_KAFKATOPIC` | *(none)* | Kafka topic that gets every tenant's CloudEvents too; needs `olly.event-log.type=kafka` |

### Rate limits

Each instance refuses requests that come faster than `olly.limits.*` with `429` and `Retry-After`, after letting up to four seconds' worth through at once (see [ADR 0025](docs/adr/0025-limit-requests-on-each-instance.md)).
An SSE stream or WebSocket counts once, when it's opened, and so does each operation on a GraphQL WebSocket.
A room WebSocket that sends messages faster than `olly.limits.per-participant` is closed, and so is one that doesn't say `hello` within 10 seconds.
A GraphQL operation can do about as much as five REST requests, and a GraphQL WebSocket can have 8 subscriptions at a time.
Everyone on the same Wi-Fi usually shares one address, and a page of the built-in UI asks for news every 2 seconds, so raise `olly.limits.per-ip` for audiences of more than about 1000 in one place.

Behind a reverse proxy, set `SERVER_REQUEST_HEADER_FORWARDED_STRATEGY=web-server`, or everyone shares the proxy's address.
Olly then takes the client's address from `X-Forwarded-For` of requests that come from any private address, or only from those in `SERVER_TOMCAT_REMOTEIP_INTERNALPROXIES` if you set it.
Have the proxy replace that header instead of appending to it, set or remove `X-Forwarded-Proto`, `X-Forwarded-Host` and `X-Forwarded-Port` too, and let nobody else reach the instances.
Traefik sets `X-Forwarded-Proto` to `wss` for WebSockets over HTTPS, so have it send `https` instead, as [ingress.yaml](deploy/kubernetes/k3s/ingress.yaml) does.

Olly doesn't limit how many connections one address keeps open.
On the internet, let the proxy do that, as [nginx.conf](deploy/cluster/nginx.conf) does with `limit_conn`.

An open SSE stream or GraphQL subscription takes about 100 KB of Java's heap. The heap gets 60% of the container's memory in the Docker image.
That's enough for about 4000 streams in a container with 1 GB, and in one with 2 GB for 8000 streams or subscriptions, which is about as many connections as an instance accepts (8192).
In a smaller container, set the heap yourself, for example to 384 MB of 768 MB with `JAVA_TOOL_OPTIONS="-Xmx384m -XX:+ExitOnOutOfMemoryError"`.

### Modes

- **standalone**: one instance runs every role.
  Use this for local development and small self-hosted setups.
  In-memory pub/sub and event log are allowed.
- **cluster**: roles are split across instances (`api`, `core`, `gateway`).
  Pub/sub must be `redis` (Valkey or Redis 7+) and the event log must be `kafka` (Apache Kafka), sharing a PostgreSQL database (see [ADR 0019](docs/adr/0019-use-valkey-sharded-pubsub-and-redis-lua-state.md) and [ADR 0020](docs/adr/0020-shard-votes-and-rooms-with-kafka-and-kafka-streams.md)).

Olly refuses to start if the settings don't fit together.
For example, a standalone instance without all three roles, or a cluster using in-memory pub/sub or the H2 database, fails at startup with a message naming the property to fix.

### Running in cluster mode

To try a whole cluster on one computer, with 2 api, 3 gateway and 2 core nodes behind nginx, give Docker at least 8 GB of memory and run:

```sh
docker compose -f deploy/cluster/compose.yaml up --build --wait
deploy/smoke-test.sh
```

Only your computer can reach it, unless you set `OLLY_ADDRESS=0.0.0.0`.

`./gradlew clusterTest` stops containers of this cluster one at a time while people vote and join rooms, and checks that Olly goes on without them and loses nothing.

To watch it in Grafana at <http://localhost:3000/d/olly>, and look at traces under Explore, Tempo, add the monitoring file, which needs another 1 GB of memory:

```sh
docker compose -f deploy/cluster/compose.yaml -f deploy/cluster/monitoring.yaml up --build --wait
```

Send live connections (`/api/v1/interactions/{id}/tally/stream`, `/ws/` and WebSockets on `/graphql`) to `gateway` nodes and everything else to `api` nodes, as [nginx.conf](deploy/cluster/nginx.conf) does.
GraphQL subscriptions over server-sent events end up at an `api` node that way, which has none, so use a WebSocket for them.

To run the nodes yourself, point them all at the same PostgreSQL database, Valkey/Redis 7+ server (with one primary, not a Redis Cluster), Apache Kafka cluster, and persistent `OLLY_AUTH_PARTICIPANTJWT_SECRET`, then start each role independently:

```sh
# Common environment for every node
export OLLY_MODE=cluster
export OLLY_PUBSUB_TYPE=redis
export OLLY_PUBSUB_REDIS_URI=redis://valkey:6379
export OLLY_EVENTLOG_TYPE=kafka
export OLLY_EVENTLOG_KAFKA_BOOTSTRAPSERVERS=kafka:9092
export SPRING_DATASOURCE_URL=jdbc:postgresql://postgres:5432/olly
export SPRING_DATASOURCE_USERNAME=olly
export SPRING_DATASOURCE_PASSWORD=olly
export OLLY_AUTH_PARTICIPANTJWT_SECRET="replace-with-a-32-char-or-longer-secret"

# Start stateful core processors (scale horizontally across Kafka partitions)
OLLY_NODE_ROLES=core SERVER_PORT=8081 java -jar olly.jar

# Start stateless HTTP API nodes (REST + GraphQL queries/mutations)
OLLY_NODE_ROLES=api SERVER_PORT=8080 java -jar olly.jar

# Start stateless gateway nodes (SSE, GraphQL subscriptions, raw room WebSockets)
OLLY_NODE_ROLES=gateway SERVER_PORT=8082 java -jar olly.jar
```

### Running on Kubernetes

To try a whole cluster in Kubernetes on your computer, give Docker at least 8 GB of memory, install [k3d](https://k3d.io) and run:

```sh
k3d cluster create olly --port 127.0.0.1:8080:80@loadbalancer
docker build -t olly .
k3d image import olly --cluster olly
for crd in ingressroutes.traefik.io middlewares.traefik.io; do
  kubectl wait --for=create --timeout=5m "crd/$crd"
  kubectl wait --for=condition=Established "crd/$crd"
done
kubectl apply -k deploy/kubernetes/try
kubectl -n olly rollout status deployment -l app.kubernetes.io/name=olly --timeout=10m
deploy/smoke-test.sh
```

`node deploy/kubernetes/rollout-test.mjs` replaces every pod while people vote, watch and play, and checks that nobody misses anything.
It needs the [TypeScript client](clients/typescript), built with `npm ci` and `npm run build`.

For real use, push the image to your registry and write your own `kustomization.yaml` on top of [deploy/kubernetes/k3s](deploy/kubernetes/k3s) (see [ADR 0026](docs/adr/0026-deploy-to-kubernetes-with-kustomize.md)):

```yaml
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
namespace: olly
resources:
  - https://github.com/ykisana/olly//deploy/kubernetes/k3s?ref=main
images:
  - name: olly
    newName: registry.example.com/olly
    newTag: "1"
configMapGenerator:
  - name: olly
    behavior: merge
    literals:
      - OLLY_AUTH_ANONYMOUS_ENABLED=false
      - OLLY_EVENTLOG_KAFKA_BOOTSTRAPSERVERS=kafka-1.example.com:9092,kafka-2.example.com:9092,kafka-3.example.com:9092
      - OLLY_PUBSUB_REDIS_URI=redis://valkey.example.com:6379
      - SPRING_DATASOURCE_URL=jdbc:postgresql://postgres.example.com:5432/olly
secretGenerator:
  - name: olly
    # OLLY_AUTH_APIKEY_INITIAL, OLLY_AUTH_PARTICIPANTJWT_SECRET, SPRING_DATASOURCE_USERNAME and
    # SPRING_DATASOURCE_PASSWORD
    envs: [secret.env]
```

With fewer than three Kafka brokers, also set `OLLY_EVENTLOG_KAFKA_REPLICATIONFACTOR`.
Then create the namespace and apply it with `kubectl create namespace olly` and `kubectl apply -k .`.
Before you open it to the internet:

- Give the `olly-https` route your host name and certificate, and take the `web` route away or redirect it. As they are, the routes serve every host name, over plain HTTP too, and with a certificate that browsers don't trust.
- Make sure that Traefik sees the addresses of clients, or they all share one address's limits. On k3s, [traefik.yaml](deploy/kubernetes/k3s/traefik.yaml) does that. It replaces settings that you already have for Traefik, so merge them, and nodes without a Traefik pod stop answering.
- Set `minReplicas` of the `olly-gateway` autoscaler to what your audience needs with one gateway gone. A gateway accepts 8192 connections, which stay where they are when another one starts, and the route takes 2048 from one address.

With another ingress controller, start from [deploy/kubernetes/base](deploy/kubernetes/base) and send the same requests to `olly-gateway` as [ingress.yaml](deploy/kubernetes/k3s/ingress.yaml) does.
Metrics are on port 8081 of each pod.

While Kafka, Valkey or PostgreSQL can't answer, for example until Kafka elects new leaders for a dead broker's partitions, requests that need them get `503` with `Retry-After` (`SERVICE_UNAVAILABLE` in GraphQL).
Reading, voting and room inputs with the same id are safe to repeat.
Another request may have worked although it failed, if PostgreSQL's answer got lost.
So that repeating it can't leave you with two, send something you can repeat:
- To create a session or an interaction, an `Idempotency-Key` (`idempotencyKey` in GraphQL): a new UUID for each. With the same key, you get the one it already created.
- To open or join a room, a room token of your own in `X-Room-Token` (`hostToken` or `resumeToken` in GraphQL): 32 random bytes in Base64 for URLs, without padding. With the same token, you get the same room or seat.

In GraphQL, a mutation has worked if the `path` of the error goes on after its name: then only a field of its result failed.
A room command that may already have been stored gets `409` instead, so check the room before repeating it.

When `olly.pubsub.type=redis` or `olly.event-log.type=kafka` is enabled, `/actuator/health` automatically registers `redis` and `kafka` health indicators (omitted in standalone mode so local setups start no Redis or Kafka clients).

### Roles

| Role | Responsibility |
|---|---|
| `api` | Handles HTTP requests (REST and GraphQL). |
| `gateway` | Holds client WebSocket connections and fans out live updates. |
| `core` | Runs game logic, owns room state, and processes each room's events in order. |

### Data

A standalone instance keeps its data in an H2 database file at `./data/olly`, relative to where it's started, so sessions and results survive a restart.
H2 is for trying Olly out.
For real use, point it at PostgreSQL with `SPRING_DATASOURCE_URL`, `SPRING_DATASOURCE_USERNAME` and `SPRING_DATASOURCE_PASSWORD`.

In standalone mode, votes and active room snapshots are held in memory; an interaction open during a restart loses its votes and gets no result, while scores already awarded to a session's leaderboard survive restarts.
In cluster mode, votes flow through Kafka (`<prefix>.votes`). Kafka Streams aggregates live counts across partitions into Valkey/Redis (`RedisTallyView`), and results are counted from the topic after the close (see [ADR 0021](docs/adr/0021-count-results-by-replaying-the-vote-log.md)), so the topic must use `cleanup.policy=delete` and keep votes until the result is saved: while the interaction is open, for `olly.voting.close-grace` after that, and for as long as Kafka, PostgreSQL or all `core` nodes may then be down or behind. Olly leaves the time and size limits to the brokers, which by default delete votes after 7 days. If some are gone, or the topic's number of partitions has changed, the interaction gets no result. Kafka Streams uses transactions, so brokers in a cluster of fewer than three need lower `offsets.topic.replication.factor` and `transaction.state.log.replication.factor` settings, and a single broker also needs `transaction.state.log.min.isr=1`. Active room snapshots and absolute deadlines are persisted in Valkey/Redis (`RedisRoomStateStore`) so rooms survive `core` failover, and single-use WebSocket tickets minted on `api` nodes are redeemed atomically on `gateway` nodes via `GETDEL`.

### Metrics

Every node has its own metrics at `/actuator/prometheus` for Prometheus to scrape, and at `/actuator/metrics`. Both need an operator API key when anonymous access is disabled.

| Metric | Measures |
|---|---|
| `olly.auth.requests` | HTTP authentication decisions, tagged `method` and `outcome` (`authenticated`, `rejected`) |
| `olly.limits.rejected` | requests refused, tagged `limit`: too many at once (`ip`, `participant`, `caller`), or a GraphQL operation that asks for too much (`complexity`) |
| `olly.votes.accepted` | votes appended to the vote log |
| `olly.votes.accept.duration` | time to accept a vote, until it is in the vote log |
| `olly.votes.rejected` | votes refused, tagged `reason` `not_open`, `invalid` (not one of the choices, or in somebody else's name), `not_confirmed` (stored too late to be sure that it counts), `unavailable` (the vote log or the database can't be reached) or `failed` (any other error) |
| `olly.votes.append` | time until Kafka has stored a vote |
| `olly.tally.delay` | time from receiving a vote to publishing live counts with it |
| `olly.tally.snapshots` | tally snapshots published |
| `olly.tally.snapshots.skipped` | snapshots that a slow viewer or a busy gateway didn't send on, because a newer one replaced them or the viewer left first |
| `olly.tally.viewers` | currently open streams of live counts (SSE and GraphQL) |
| `olly.tally.viewers.connected` | streams of live counts opened |
| `olly.rooms.opened` | rooms opened by core |
| `olly.rooms.transitions` | room state transitions persisted, tagged `type` (`open`, `join`, `input`, `tick`) |
| `olly.rooms.command` | time until a room command is answered, tagged `type` |
| `olly.rooms.send`, `olly.rooms.process` | parts of it in cluster mode: storing the command in Kafka, and handling it on core |
| `olly.rooms.inputs.rejected` | room inputs refused, tagged `reason` (`invalid`, `unauthorized`, `not_found`) |
| `olly.rooms.ws.connections` | currently open room WebSocket connections |
| `olly.rooms.ws.connected` | room WebSocket connections opened |
| `olly.rooms.ws.disconnected` | room WebSockets closed by the gateway, tagged `reason` |
| `olly.webhooks.deliveries` | webhook delivery outcomes, tagged `outcome` (`delivered`, `retried`, `failed`, `circuit_open`, `blocked`) |
| `olly.webhooks.delivery.duration` | outbound webhook HTTP request latency |

### Traces

Olly can send OpenTelemetry traces, which show where a slow request spent its time, also when a room command goes from an `api` or `gateway` node to a `core` node.
Set `MANAGEMENT_OPENTELEMETRY_TRACING_EXPORT_OTLP_ENDPOINT` to a collector's address, such as `http://localhost:4318/v1/traces`.
One in ten requests is traced, unless you change `MANAGEMENT_TRACING_SAMPLING_PROBABILITY` or the request has a W3C `traceparent` header that decides it.
Log lines written during a request show its trace id.

### Objectives

Over 30 days:

| Objective | Target |
|---|---|
| Requests | 99.9% of HTTP requests are answered without a server error |
| Votes stored | 99.9% of valid votes are stored in time |
| Vote time | 99% of accepted votes are accepted within 250 ms |
| Live count delay | 99% of live counts are published within 1 s of the oldest vote they add |

[rules.yaml](deploy/cluster/monitoring/rules.yaml) has Prometheus alerts for errors that use up an objective's budget too fast, a role without a running node, and live counts that stop.

At startup, Olly logs one line naming its mode, roles, enabled auth methods, UI mode, adapters and database.
