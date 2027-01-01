# 0025. Limit requests on each instance

- Status: Accepted
- Date: 2026-12-31

## Context

Nothing stopped one client from sending requests as fast as it could, and every request with a credential costs a database lookup before Olly knows whether it's valid.
A limit must still let a whole audience in, and hundreds of people in one room often share one IP address.

## Decision

Each instance keeps a token bucket in memory for every IP address, participant and API key, and answers `429` with `Retry-After` when it's empty.
The address is checked before the credential, and who the caller is after it.
Addresses of the same IPv6 /64 network share a bucket, because one device can use all of them.
Anonymous callers are only limited by address, since any other id they send could be made up.
The limits are on everywhere, and set high enough for an audience of about 1000 behind one address.

## Consequences

- Positive: No network call for a request, and limits keep working while Valkey is down.
- Neutral: With N instances behind a load balancer, a client can send up to N times as much. The limits protect instances; they aren't quotas.
- Negative: Behind a proxy that Olly isn't told about, everyone shares one bucket. Olly logs a warning when it sees that.

## Alternatives considered

- **Counting in Valkey:** one limit for the whole cluster, but costs a call for every request, which is what a limit should save.
- **Leaving it to the proxy:** knows nothing about participants or API keys, and a standalone instance often has no proxy.
- **Counting anonymous participants by the id they send:** lets one client use as many buckets as it likes.
