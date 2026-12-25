# Unit tests

Run `mvn clean test jacoco:report` on JDK 25 for the full suite and open
`target/site/jacoco/index.html` for coverage. The project compiles with
`--release 21`. Maven supplies the JVM module options for the shutdown-hook tests.

Run `mvn -Dtest=AbacusEventBusTestSuite test` to use the JUnit Platform package
suite instead. Selecting both the suite and individual classes in one invocation
runs the cases twice. Test classes in `com.landawn.abacus.eventbus` use the
`unit` tag and inherit `base-test` from `TestBase`.

## Where to find a test

Each row names the test class responsible for a method or behavior. The EventBus
sections follow the production source. Related overloads stay together, and
contracts that span methods have a separate owner. Source order helps readers.
Tests run independently without `@Order`.

### Production types

| Class | Scope |
| --- | --- |
| `BridgeTargetTest` | Resolving a forwarding method from bytecode, ambiguous targets and invalid resources |
| `CapturedTypeVariableTest` | Detecting lost variables in enclosing declarations, including stripped and mismatched class files |
| `SubscribeTest` | Javadoc visibility, retention, target, annotation defaults and configured values |
| `SubscriberTest` | Generic callback shape and direct invocation, including null |

### EventBus creation and worker lifetime

| Class | Scope |
| --- | --- |
| `EventBusExecutorLifecycleTest` | Tracking executor services by identity, weak references, registry capacity and orderly termination |
| `EventBusWorkerIsolationTest` | Default worker priority, request context, thread group and class-loader retention |
| `EventBusThreadGroupTest` | Selecting a regular top-level group, including virtual threads and application-defined groups |
| `EventBusShutdownHookTest` | Hook installation, in-flight work, interruption and bus creation while the JVM is shutting down |
| `EventBusSecurityManagerTest` | Restricted workers, shutdown hooks, thread groups and denied reflective access |
| `EventBusTest` | Default singleton, factory overloads, identifiers and string representation |
| `EventBusExecutorContractTest` | Executor selection, supported modes, annotation defaults and registration overrides |

### Queries and shared API contracts

| Class | Scope |
| --- | --- |
| `EventBusSubscriberQueryTest` | Subscriber lists, counts, identity and channel-specific versus all-channel membership |
| `EventBusSnapshotContractTest` | Empty results and independent mutable snapshots across subscriber and sticky queries |
| `EventBusQueryTypeContractTest` | Primitive boxing, array identity, void and null types across queries and sticky removal |
| `EventBusUnqualifiedChannelTest` | Null and empty IDs across subscriber lookup, posting, sticky replay, queries and removal |

### Registration, discovery and removal

| Class | Scope |
| --- | --- |
| `EventBusRegistrationTest` | Registration overloads, callback forms, ID overrides, validation, identity, replacement and removal |
| `EventBusRegistrationRollbackTest` | Route and handler allocation failures, retry, partial insertion and preservation of prior filter history |
| `EventBusStickyReplayTest` | Registration-time replay, filtering, reentrant changes and previously queued callbacks |
| `EventBusHandlerValidationTest` | Missing handlers, static methods, visibility, private interface helpers and arity |
| `EventBusHandlerMetadataTest` | Cached handler immutability, direct dispatch and choice of narrower method |
| `EventBusHandlerInheritanceTest` | Inherited handlers, overrides, overloads and annotation conflicts |
| `EventBusInterfaceContractTest` | Inherited interface annotations, equivalent metadata and conflicting sibling declarations |
| `EventBusInterfaceAdapterTest` | Generated proxy, lambda, method-reference and method-handle implementations |
| `EventBusNamedModuleTest` | Reflective access through open, exported and closed module packages |
| `EventBusBridgeResolutionTest` | Selecting bridge targets, visibility and inherited methods across package boundaries |
| `EventBusCompilerBridgeTest` | Compiler-generated forwarding methods and bytecode shapes outside ordinary javac output |
| `EventBusBridgeFallbackTest` | Lost type arguments, competing overloads and unavailable bridge bytecode |
| `EventBusProxySignatureTest` | Shared erased proxy methods, generic overloads, matching and conflicting settings |
| `EventBusGenericTypeTest` | Generic listener resolution, array components and type bounds |
| `EventBusIntersectionBoundTest` | Enforcing all applicable bounds and handling reordered bounds |
| `EventBusRawTypeTest` | Raw superclasses, erased overrides and overloads |
| `EventBusProxyTypeBindingTest` | Merging raw, specialized, compatible and conflicting proxy interfaces in different orders |
| `EventBusEnclosingTypeTest` | Generic owners, nested listeners, rebinding and dependent wildcards |
| `EventBusEnclosingMemberTest` | Listener registration when enclosing method or constructor metadata is unavailable |
| `EventBusMissingTypeTest` | Unavailable type arguments, erased parameters and recovery from concrete callbacks |
| `EventBusMissingBoundTest` | Unavailable bounds, overriding parameter types and unrecoverable constraints |
| `EventBusProxyMissingTypeTest` | Missing proxy type information, interface order and preservation of the original failure |
| `EventBusClassLoaderTest` | Missing owners, synthetic classes and interfaces changed after compilation |
| `EventBusClassLoaderRetentionTest` | Collection of subscriber and event class loaders |
| `EventBusCompatibilityTest` | Runtime dependency changes, including new thread modes, incompatible subscriber methods and missing ASM |
| `EventBusRegistryStorageTest` | Registration and route compaction, table replacement and consistency after failed copies |
| `EventBusRegistryConcurrencyTest` | Atomic publication of counts, registrations, routes and sticky snapshots |

### Posting, filtering and sticky storage

| Class | Scope |
| --- | --- |
| `EventBusRoutingTest` | Sequential delivery, channel selection, payload identity, type matching, broadcast and failure isolation |
| `EventBusLookupCacheTest` | Warm and cold lookups, invalidation, event-ID retention and concurrent posts |
| `EventBusDispatchConcurrencyTest` | Concurrent delivery, reentrancy, filtering and deadlock regressions |
| `EventBusStickyTest` | Live delivery, retained identities, removal by identity or type, clearing and querying channels |
| `EventBusStickyStorageTest` | Retention across compaction, release of peak capacity and snapshot invalidation on allocation failure |
| `EventBusAsyncDispatchTest` | Public asynchronous delivery, filtering before execution, sticky callbacks and unregistration |
| `EventBusSubmissionRollbackTest` | Executor rejection, nested and overlapping submissions, reentrant and concurrent equality checks |
| `EventBusDispatchTest` | Direct dispatch, throwable identity, late execution and completion races |
| `EventBusFilteringTest` | Interval expiry, consecutive duplicates and reentrant equality |
| `EventBusDiagnosticsTest` | Formatting and logging failures during error reporting |
| `EventBusInterruptStatusTest` | Interrupt restoration, exception wrappers and sticky replay |
| `EventBusDebugLoggingTest` | Debug logging through registration, delivery, suppression and removal |
| `EventBusReservationTest` | Commit and release, shared decisions, history retention and exhaustive overlapping submissions |
| `EventBusSubIdentifierTest` | Synthetic interval boundaries, filter allocation, type eligibility and registration identity |

## Organization and assertions

- Name tests `operation_whenCondition_expectedResult`. Keep test and lifecycle
  methods package-private. Public subscriber methods, fixture constructors and
  cross-package visibility can affect discovery.
- Put ordinary cases before boundaries and failures, then fixtures and providers.
  Use a fresh bus per test and clean up singleton registrations in `finally`.
  Share fixture definitions when several tests need an identical handler shape.
  Keep mutable recorders specific to an invocation.
- Parameterize equivalent cases that differ only in data. Name interface orders,
  overloads and callback variants so a failure identifies its inputs. Keep
  multi-step transitions and races together when later observations depend on
  earlier state.
- Assert complete delivered values, identity where contractual and exact counts.
  Sticky replay and subscriber queries do not specify ordering. Avoid relying on
  cross-subscriber callback order.
- Direct `Subscriber.on(null)` may accept null. The bus rejects null events.
- Before removing a duplicate, compare inputs, execution path, observable behavior
  and failure conditions. A shared fixture alone does not imply equivalent coverage.

## Threading and lifecycle

Use queued executors to inspect accepted work before running callbacks. Reserve
real workers for threading, shutdown and concurrency contracts. Record observations
in handlers and assert them on the JUnit thread because the bus can catch callback
failures. Keep waits and joins bounded.

Use `TestBase.runConcurrently` for start-barrier races, `awaitBlocked` for monitor
interleavings and `shutdownAndAwaitTermination` for test-owned executors. Interval
expiry checks wait only for a minimum interval. Exact boundaries use synthetic
timestamps. Collection tests require a JVM permitting explicit GC.

Tests that change the EventBus logger share the `eventbus-logger` resource lock
and restore its configuration. Tests that inspect or change the shared shutdown
registry use `eventbus-shutdown-hooks`. Initialize the shared runtime before
measuring hook counts. Keep executors strongly reachable while invoking the hook
body to check termination, failure isolation and interrupt preservation.

A bounded child JVM initializes EventBus inside a real shutdown hook to exercise
the fallback executor. It initializes the common utility dependency before
shutdown, inherits the JaCoCo agent when present and explicitly dumps coverage
after the assertions. The security manager tests use isolated JDK 21 child
processes. They skip on JDK 25 if a sibling JDK 21 is unavailable.

## Coverage

The clean runs on 2026-12-24 used JDK 25, Java release 21, abacus-common 8.3.6
and JaCoCo 0.8.15. Both runs recorded the same instruction and branch counts
on every executable source line. See the [cleanup record](TEST_CLEANUP_PLAN.md)
for the invocation counts, case migrations and historical baseline.

| Measure | Before | After | Coverage |
| --- | ---: | ---: | ---: |
| Lines | 1,754 / 1,760 | 1,754 / 1,760 | 99.7% |
| Instructions | 8,619 / 8,644 | 8,619 / 8,644 | 99.7% |
| Branches | 1,451 / 1,492 | 1,451 / 1,492 | 97.3% |
| Methods | 219 / 220 | 219 / 220 | 99.5% |
| Classes | 28 / 28 | 28 / 28 | 100% |

All six uncovered lines are in `EventBus.java`. Two handle an unexpected failure
to look up a public method already found in the class hierarchy. Four are
fallbacks in generic type and wildcard resolution. The only unexecuted method
is the empty task of a virtual thread created to identify its thread group.
The bus never starts that thread.
