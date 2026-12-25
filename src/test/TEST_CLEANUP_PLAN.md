# Unit-test cleanup record

## 2026-12-24

The baseline includes the local production edits and all tests present at the
start of the review, including untracked files. Both clean builds used JDK 25
and the configured Java 21 release. The [test guide](README.md) maps every
class to its behavior and records coverage.

| Measure | Before | After |
| --- | ---: | ---: |
| Discovered test classes | 45 | 56 |
| Ordinary test methods | 335 | 317 |
| Parameterized test methods | 131 | 145 |
| Total test methods | 466 | 462 |
| Test invocations | 694 | 828 |

### Invocation changes

JUnit now reports 133 previously grouped scenarios individually. One additional
case checks the named sticky query against an empty store.

| Change | Additional invocations |
| --- | ---: |
| Proxy type-binding interface orders and separate marker-only behavior | 65 |
| Proxy signature and bridge-target orderings | 17 |
| Missing-type proxy orders, each with an isolated loader | 41 |
| Generated bridge stub orders, conflicting adapters and generic text and batch implementations | 8 |
| Separate concrete and proxy cases for reordered intersection bounds | 1 |
| Separate named and uncast-null factory calls | 1 |
| Empty named sticky snapshot | 1 |
| **Total increase** | **134** |

### Moves and consolidations

- Moved shared query snapshots, primitive and void matching, null type
  validation and unqualified channel behavior out of the individual query,
  routing and sticky classes. The subscriber and sticky snapshot tests keep
  their distinct mutation and identity checks.
- Separated annotation validation from registration overloads, and registration
  rollback from storage compaction. Allocation failure tests check the injected
  error message as well as the resulting registration, filter or snapshot state.
- Grouped registration-time replay in `EventBusStickyReplayTest`. Matching and
  mismatching named channels now use one data table. Live delivery, reentrant
  removals, replacement, queued callbacks and concurrent replay remain distinct.
- Moved cross-channel handoff to registry concurrency, raw-superclass cases to
  raw-type resolution and cache inspections to handler metadata. Shared callback
  factories cover lambdas, method references and anonymous classes without
  sharing mutable lists between invocations.
- Split missing proxy types and bridge fallback from general linkage tests.
  Parameterized equivalent override, missing-bound, lost-variable and
  conflicting-signature cases. Kept distinct failing and successful bridge paths.
- Separated direct dispatch from reservation state, debug logging from failure
  diagnostics and thread-group selection from worker isolation. Three malformed
  exception-wrapper chains now use one parameterized test. Tests that depend on
  a prior delivery, rejection, release or overlapping submission still exercise
  the complete sequence.
- The starting tree had already retired the general regression, delivery,
  concurrency, generic and reflection files. Their behaviors remain grouped by
  discovery, posting, interruption, rollback, filtering and concurrency contracts.
  No scenario was dropped as a duplicate.

### Checks

- `mvn clean test jacoco:report` passed before and after. Per-line counts of
  covered and missed instructions and branches were identical.
- `mvn clean -Dtest=AbacusEventBusTestSuite test` selected the same invocations
  as default discovery in each version. The final suite also used random class
  and method ordering with seed `20261224`. No run had a failure, error or skip.
- The suite selector, inherited tags, exclusions, production sources and POM
  were unchanged. The existing security manager probes still ran in child JVMs.

## Earlier cleanup

The following figures and class locations describe the earlier, smaller suite.
For current ownership use the [test guide](README.md).

### Baseline and result

| Measure | Before | After |
| --- | --- | --- |
| Test methods | 180 | 163 |
| Executed test cases | 220 | 222 |
| Line coverage | 552 / 559 (98.7%) | 552 / 559 (98.7%) |
| Branch coverage | 351 / 367 (95.6%) | 351 / 367 (95.6%) |
| Method coverage | 71 / 71 (100%) | 71 / 71 (100%) |

### Implemented steps

- [x] Capture the original test inventory and coverage baseline. Account for every original test method through retention, movement, or an identified consolidated replacement.
- [x] Consolidate repeated registration overloads, callback forms, visibility/arity validation, ID overrides, and removal/idempotency checks. Keep all four annotated overloads and expand callback registration to six named form/mode combinations.
- [x] Consolidate equivalent routing bodies and overlapping sticky-removal scenarios. Preserve wrong-channel, repeated-removal, multi-event, payload identity, subscriber-form, and unaffected-channel/type assertions.
- [x] Move all nine internal dispatch/reservation tests into `EventBusReservationTest`. Keep public asynchronous posting in `EventBusAsyncDispatchTest`; group tests by operation and put fixtures before helpers/providers.
- [x] Standardize imports, fixture names, and parameter descriptions. Reuse bounded `TestBase` concurrency and monitor-wait helpers; remove duplicate workers and unused fixture state.
- [x] Strengthen complete payload and query-result assertions. Add invalid replacement preservation, named subscriber snapshots, and both sticky snapshot overloads. Query missing IDs against a populated store.
- [x] Fix the shutdown-hook test's initialization-order dependency found by randomized validation. Initialize the shared runtime before measuring hooks added by factory calls.
- [x] Update the ownership and consolidation guide, validate both suite entry points, and compare coverage against the baseline.

### Validation

- `mvn clean test jacoco:report`: 222 passed on Java 25, zero failures/errors/skips.
- Explicit `AbacusEventBusTestSuite` on Java 21 with random class/method ordering and seed `15102026`: the same 222 unique cases passed.
- The shutdown-hook factory test passed when selected alone in a fresh Java 21 JVM.
- All covered instruction and branch counts were preserved on every source line; aggregate coverage is unchanged.
- `git diff --check` passed. Changes are confined to tests and their documentation.
