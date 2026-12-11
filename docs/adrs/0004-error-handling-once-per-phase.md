# 0004: Errors handled once per phase

Accepted, 2026-12.

**Context:** Checking `RetryError`, `RejectedError`, and other errors at each
adapter call repeated the same three branches at every step.

**Decision:** A failing step returns a `*stepError` with the condition reason,
a human message, and the wrapped error. `errorResult` turns it into the
condition and `ctrl.Result` once, at the phase boundary. Waiting is not an
error and stays explicit at the call site.

**Consequences:** One `if err != nil` per call. A call site no longer shows
what it returns; an error not wrapped in `stepError` gets a generic message.
