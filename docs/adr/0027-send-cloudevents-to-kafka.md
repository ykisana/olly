# 0027. Send CloudEvents to Kafka from an outbox table

- Status: Accepted
- Date: 2027-01-01

## Context

Webhooks suit tenants, who each want their own events at an address of their own.
Whoever runs Olly often wants all of them in one place, such as a data warehouse, and a cluster has a Kafka already.
An event must not get lost when Kafka is away, and must not be sent for a change that was rolled back.

## Decision

`olly.integration.kafka-topic` names a topic that gets every tenant's events.
Each event is turned into a CloudEvent once, in the transaction it happened in, and is saved there both for the webhooks and for Kafka, so that it has the same id everywhere.
The copy for Kafka is a row in `kafka_events`.
Core instances claim rows with a lease, as they do with webhook deliveries ([0024](0024-claim-webhook-deliveries-with-a-lease.md)), and delete them once Kafka has the events.
Records are keyed by the event's subject.

## Consequences

- Positive: Saving and sending events adds no call to Kafka to any request.
- Positive: Events that Kafka refuses are repeated on their own, so they hold up nothing else that Olly repeats.
- Neutral: Events can arrive twice and out of order, as they can with webhooks.
- Negative: When Kafka doesn't take an event, it and those claimed with it that Kafka hasn't confirmed are sent a minute after the claim at the earliest.
- Negative: An event that is too large for the topic is logged and left out, because repeating it would never help.

## Alternatives considered

- **Spring Modulith's publication registry:** saves a table, but repeats only the 100 oldest failures of any kind, so refused events could hold up final results.
- **Spring Modulith's `@Externalized`:** needs Spring for Apache Kafka, which Olly doesn't use, and would make another CloudEvent with an id of its own from the domain event.
- **Kafka as another kind of webhook:** gives each tenant a topic, but the retries, signatures and limits of webhooks make no sense for a broker of one's own.
- **Capturing changes from the database:** works without any code in Olly, but ties consumers to its tables.
