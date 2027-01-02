# CloudEvents v1.0 Contracts

Olly publishes outbound integration events in [CNCF CloudEvents v1.0](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md) JSON structured format (`application/cloudevents+json`).

## Envelope

Every event conforms to [envelope.schema.json](envelope.schema.json) with:

- `specversion`: `"1.0"`
- `id`: UUIDv7 event identifier
- `source`: `/tenants/{tenantId}`
- `type`: reverse-DNS event type below
- `time`: RFC 3339 UTC timestamp
- `datacontenttype`: `"application/json"`
- `subject`: resource path within the tenant (`sessions/{id}`, `interactions/{id}`, `rooms/{id}`)
- `data`: event-specific JSON payload matching its schema below

## Event Catalog

| Type | Subject | Schema |
|---|---|---|
| `io.github.olly.session.created.v1` | `sessions/{sessionId}` | [session.created.v1.schema.json](session.created.v1.schema.json) |
| `io.github.olly.session.closed.v1` | `sessions/{sessionId}` | [session.closed.v1.schema.json](session.closed.v1.schema.json) |
| `io.github.olly.interaction.opened.v1` | `interactions/{interactionId}` | [interaction.opened.v1.schema.json](interaction.opened.v1.schema.json) |
| `io.github.olly.interaction.closed.v1` | `interactions/{interactionId}` | [interaction.closed.v1.schema.json](interaction.closed.v1.schema.json) |
| `io.github.olly.interaction.result-finalized.v1` | `interactions/{interactionId}` | [interaction.result-finalized.v1.schema.json](interaction.result-finalized.v1.schema.json) |
| `io.github.olly.room.round-revealed.v1` | `rooms/{roomId}` | [room.round-revealed.v1.schema.json](room.round-revealed.v1.schema.json) |

## Kafka

With `olly.integration.kafka-topic` set, Olly also sends every tenant's events to that topic, and creates the topic if it's missing.
Each record is one event as the JSON above, with the `subject` as its key and the header `content-type: application/cloudevents+json; charset=UTF-8`, as in the [Kafka binding](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/kafka-protocol-binding.md) for CloudEvents.

- The topic has the events of all tenants, so only trusted consumers should be able to read it. The `source` says whose event it is.
- Events can arrive more than once and out of order, so skip those whose `id` you've already handled.
- An event that also goes to a webhook has the same `id` there.
- Every `api` and `core` instance needs the setting, because each saves the events of what it does. One without it saves none for Kafka.
- Events that haven't been sent wait in Olly's database. They go to the topic that's set on the instance that sends them. To change the topic without a mix of both, stop every instance once the table `kafka_events` is empty, and start them with the new setting. Before you move to another Kafka cluster, every interaction must also be closed and have its result, because the votes stay in the old one.
- A quiz with more than about 20,000 scoring participants needs a higher `max.message.bytes` on the topic than Kafka's default of 1 MB. Olly logs an error and leaves out an event that's too large for the topic, or larger than 32 MiB.
