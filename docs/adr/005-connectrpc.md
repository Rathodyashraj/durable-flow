# ADR-005: ConnectRPC for the API

- **Status:** Accepted
- **Date:** 2026-11-16

## Context

Workers need efficient long polls and binary payloads; humans and scripts
want to `curl` the API; a browser UI needs to call it without a proxy that
translates protocols.

## Decision

The API is defined in Protobuf (`api/proto`) and served with ConnectRPC. One
handler speaks gRPC (workers, over h2c), gRPC-Web, and the Connect protocol
(HTTP/1.1 or 2, JSON or binary). The UI calls it with plain `fetch` and JSON.
Code is generated with `buf`; `make gen-check` fails CI if generated code is
stale.

## Alternatives

- **grpc-go + grpc-gateway**: two servers or a translating proxy for JSON;
  more generated code.
- **REST/JSON by hand**: no schema-first contracts, no streaming story, every
  client hand-written.

## Consequences

- `curl -H 'Content-Type: application/json' -d '{...}' localhost:7233/durableflow.v1.WorkflowService/DescribeWorkflowExecution` just works.
- Standard `net/http` server: middleware, `/metrics`, health checks and h2c
  live on one port.
- Envoy can load-balance it as ordinary HTTP/2.
