# v3 API Semantics and State Machines

This document freezes the behavioral contract for `zeroring::v3::Queue<T, Traits>`.
It is intended to be implementation-facing: if code and this document disagree, code is wrong.

## 1. Core Model

- `reserve*` claims capacity only; it does not construct `T` objects.
- Producer-side object lifetime begins at `Reservation::emplace_back(...)` or `Reservation::construct_at(...)`.
- Consumer-side object lifetime ends at `Batch::release()`.
- Visibility boundary is `Reservation::commit(k)`: items in the committed prefix become consumer-visible.
- Reuse boundary is `Batch::release()`: only after release can producer reclaim those slots.

## 2. Memory Ordering Contract

- Producer writes object payload before `commit(k)` publish.
- `commit(k)` performs a release publish.
- Consumer `read*()` observes committed entries with acquire semantics.
- `Batch::release()` performs release semantics for capacity reclamation.
- Producer reserve path observes released capacity with acquire semantics.

Resulting happens-before chain:

1. Producer constructs/writes `T`.
2. Producer `commit(k)` (release).
3. Consumer `read*()` (acquire) sees committed data.
4. Consumer processes `T` and calls `release()` (release).
5. Producer `reserve*()` (acquire) may reclaim released slots.

## 3. Reservation State Machine

States:

- `Invalid`: default/null handle, no claim owned.
- `Active`: claim owned, writable region available.
- `Committed`: prefix published, reservation closed.
- `Cancelled`: unpublished region dropped, reservation closed.

Transitions:

- `Invalid -> Active`: successful `Producer::reserve*`.
- `Active -> Committed`: `commit(k)`.
- `Active -> Cancelled`: `cancel()`.
- `Active -> Cancelled`: `~Reservation()` (RAII fallback).
- `Committed -> (terminal)`.
- `Cancelled -> (terminal)`.

Rules:

- `commit(k)` is one-shot; second commit is invalid.
- `k <= capacity()`.
- `k <= constructed_count` for object path.
- Constructed but uncommitted elements are destroyed by `cancel()`/destructor.
- `cancel()` is idempotent.

## 4. Batch State Machine

States:

- `Invalid`: default/null handle, no readable claim owned.
- `Active`: readable claim owned, possibly multi-chunk.
- `Released`: claim returned, batch closed.

Transitions:

- `Invalid -> Active`: successful `Consumer::read*`.
- `Active -> Released`: `release()`.
- `Active -> Released`: `~Batch()` (RAII fallback).
- `Released -> (terminal)`.

Rules:

- `next()` is valid only while `Active`.
- `next()` returns empty chunk when exhausted.
- `release()` is one-shot and idempotent.
- Object destruction for consumed elements occurs in `release()`.

## 5. Producer API Semantics

For `Producer` methods:

- `reserve(count)`:
  - non-blocking;
  - returns invalid `Reservation` on full/closed/claim failure.
- `reserve_for` / `reserve_until`:
  - bounded wait;
  - timeout returns invalid `Reservation`.
- `try_emplace(args...)`:
  - equivalent to `reserve(1) + emplace_back + commit(1)`;
  - returns `false` on reserve failure.
- `emplace(args...)`:
  - blocking/policy-driven variant;
  - may spin/yield/park based on `QueueOptions::wait_strategy`.
- `try_push`/`push`:
  - convenience forms of `emplace` with copy/move source.
- `flush(timeout)`:
  - ensures all producer-published items before the call become observable by queue policy;
  - does not imply consumer processing completion.

## 6. Consumer API Semantics

For `Consumer` methods:

- `read()`:
  - non-blocking;
  - returns invalid `Batch` when queue appears empty.
- `read_for` / `read_until`:
  - bounded wait;
  - timeout returns invalid `Batch`.
- `try_pop(out)`:
  - non-blocking single-item move-out;
  - returns `false` on empty/closed-without-data.
- `pop_for(out, timeout)`:
  - bounded wait single-item variant.
- `pop(out)`:
  - blocking/policy-driven single-item variant.

For all pop APIs, move-out source object lifetime still ends on internal release path.

## 7. close()/shutdown Contract

After `Queue::close()`:

- New `reserve*` attempts fail.
- Existing active reservations may still `commit` or `cancel`.
- Consumers may continue `read*`/`pop*` until all committed items are drained.
- Once drained, `read*`/`pop*` return empty/failure consistently.
- `close()` is idempotent.

## 8. Exception Safety

Target guarantees:

- `cancel()` and `release()` are `noexcept` and idempotent.
- `~Reservation()` and `~Batch()` are `noexcept`.
- Constructor failures during `emplace_back/construct_at` leave reservation active and consistent.
- Partial construction in a reservation is tracked so cleanup destroys exactly constructed elements.

## 9. Trait-Specific Notes

- Fixed traits may expose one contiguous chunk per reservation/batch.
- Variable traits may expose segmented chunks (`Batch::next()` repeated calls).
- `QueueOptions::meta_capacity` and `payload_capacity` interpretation is trait-defined but must remain deterministic.

## 10. Conformance Checklist (Implementation)

Any v3 implementation must satisfy all items:

- No eager construction of full `T` storage at queue creation.
- Commit publishes prefix only.
- Cancel destroys uncommitted constructed elements.
- Release is the only reclamation point for producer reuse.
- RAII destructors perform safe fallback (`cancel`/`release`).
- close/drain behavior is deterministic and race-safe.
- Acquire/release ordering creates the happens-before chain defined above.

Companion test files in this repository:

- `tests/v3_api_surface_test.cc`: freezes top-level API signatures and option defaults.
- `tests/v3_semantics_spec_test.cc`: freezes key noexcept/time-bounded semantic surface.
- `tests/v3_behavior_contract_test.cc`: runtime behavior contract checks (currently validated on the implemented `spsc_fixed` path).

