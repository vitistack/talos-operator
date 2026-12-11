# 0003: Consumer-owned interfaces; one operator per provider

Accepted, 2026-12.

**Context:** v1 mixed Talos, Kubernetes, and reconcile logic. Another OS or
Kubernetes distribution may be wanted later.

**Decision:** `internal/controller/vitistack` declares the interfaces and
domain types it uses. `internal/talos` and `internal/workload` implement them
and depend inward; `cmd/main.go` wires them. depguard in `make lint` enforces
the import rules. Another provider gets its own operator, selected by
`spec.cluster.provider`; shared code moves to `vitistack/common` when a second
operator needs it.

**Consequences:** The controller can keep Talos names. `internal/workload`
stays free of Talos so it can move to `common` later, together with
`RetryError` and `RejectedError`.
