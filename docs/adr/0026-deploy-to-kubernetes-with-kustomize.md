# 0026. Deploy to Kubernetes with Kustomize

- Status: Accepted
- Date: 2026-12-31

## Context

A cluster of Olly has three roles that need different things from Kubernetes.
Gateways hold thousands of connections and use memory more than CPU, core nodes move votes and rooms between them when one comes or goes, and api nodes keep nothing.
People already have their own PostgreSQL, Valkey and Kafka, or a preferred way to run them.

## Decision

`deploy/kubernetes/base` has a Deployment for each role and nothing that Olly depends on, `k3s` adds routes for Traefik, and `try` adds single PostgreSQL, Valkey and Kafka servers.
People write a kustomization of their own on top, with their image, addresses and secrets.

Only gateways scale by themselves, by CPU.
A gateway has memory for the 8192 connections it accepts, and while it's full it fails its readiness check, so that new viewers go to others.
Its liveness check is on another port, which still answers then, so a full gateway isn't restarted.
That port also has the metrics, and no Service or route leads to it.

## Consequences

- Positive: `kubectl` and Metrics Server, which k3s comes with, are all it takes, and the whole setup can run on one computer and in CI.
- Neutral: Other ingress controllers need routes of their own, because a plain Ingress can't tell GraphQL subscriptions from queries.
- Negative: Connections stay where they are when a gateway is added, so a sudden audience needs enough gateways beforehand.

## Alternatives considered

- **A Helm chart:** its templates and values are one more interface to keep stable, for settings that Olly already reads from environment variables.
- **Scaling gateways by connections:** fits better than CPU, but needs something in every cluster that provides custom metrics, such as Prometheus with an adapter.
- **StatefulSets for core nodes:** they keep nothing on disk, and Kafka already decides who does what.
