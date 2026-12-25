package com.landawn.abacus.eventbus;

import static com.landawn.abacus.eventbus.EventBusLogCapture.withLogs;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.InvocationTargetException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.appender.AppenderLoggingException;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.eventbus.DiagnosticFixtures.Collector;
import com.landawn.abacus.eventbus.DiagnosticFixtures.ThrowingText;
import com.landawn.abacus.util.ThreadMode;

/** Failure reporting for sticky replay, executor submission, filtering and subscriber invocation. */
@Tag("unit")
@ResourceLock("eventbus-logger")
public class EventBusDiagnosticsTest extends TestBase {

    // Replay and submission failures

    @Test
    void register_whenStickyReplayDiagnosticsFail_keepsRegistrationUsable() {
        withLogs(Level.INFO, logs -> {
            EventBus bus = EventBus.create("sticky", task -> {
                throw new RejectedExecutionException("expected rejection");
            });
            ThrowingText event = new ThrowingText();
            bus.postSticky("id", event);
            assertDoesNotThrow(() -> bus.register(new Collector(), "id", ThreadMode.THREAD_POOL_EXECUTOR));
            assertDoesNotThrow(() -> bus.register(new BrokenHandlerText(), "id"));
            Collector healthy = new Collector();
            assertDoesNotThrow(() -> bus.register(healthy, "id"));
            assertEquals(1, healthy.events.size());
            assertSame(event, healthy.events.get(0));
            assertEquals(2, logs.size());
            assertTrue(logs.stream()
                    .anyMatch(log -> log.getMessage().getFormattedMessage().startsWith("Failed to post sticky event:")
                            && log.getMessage().getFormattedMessage().contains(ThrowingText.class.getName() + "@")
                            && log.getThrown() instanceof RejectedExecutionException));
            assertTrue(logs.stream()
                    .anyMatch(log -> log.getMessage().getFormattedMessage().contains(ThrowingText.class.getName() + "@")
                            && log.getMessage().getFormattedMessage().contains(BrokenHandlerText.class.getName() + "@")
                            && log.getThrown() instanceof IllegalArgumentException));
        });
    }

    @Test
    void register_whenSynchronousStickyDeduplicationThrows_logsStickyFailureWithEventId() {
        withLogs(Level.INFO, logs -> {
            EventBus bus = EventBus.create();
            BrokenEquality first = new BrokenEquality("first");
            BrokenEquality second = new BrokenEquality("second");
            // Replay order is unspecified: whichever replays first has no previousEvent and succeeds;
            // whichever replays second calls incoming.equals(previous) and fails deterministically.
            bus.postSticky("sticky-id", first).postSticky("sticky-id", second);

            List<BrokenEquality> received = new ArrayList<>();
            Object subscriber = new Object() {
                @Subscribe(eventId = "sticky-id", sticky = true, deduplicate = true)
                public void onEvent(BrokenEquality event) {
                    received.add(event);
                }
            };

            assertDoesNotThrow(() -> bus.register(subscriber));
            assertEquals(1, received.size());
            Throwable expectedFailure = received.get(0) == first ? second.failure : first.failure;
            assertTrue(logs.stream()
                    .anyMatch(log -> log.getMessage().getFormattedMessage().contains("Failed to post sticky event:")
                            && log.getMessage().getFormattedMessage().contains("with eventId: sticky-id") && log.getThrown() == expectedFailure));
        });
    }

    @Test
    void post_whenExecutorRejects_logsFailureAndContinuesSynchronousDelivery() {
        withLogs(Level.INFO, logs -> {
            EventBus bus = EventBus.create("reject", task -> {
                throw new RejectedExecutionException("expected rejection");
            });
            Collector healthy = new Collector();
            bus.register(new Collector(), "id", ThreadMode.THREAD_POOL_EXECUTOR).register(healthy, "id");
            ThrowingText event = new ThrowingText();
            assertDoesNotThrow(() -> bus.post("id", event));
            assertEquals(1, healthy.events.size());
            assertSame(event, healthy.events.get(0));
            assertTrue(logs.stream().anyMatch(log -> log.getThrown() instanceof RejectedExecutionException));
        });
    }

    @Test
    void post_whenExecutorThrowsError_propagatesUnloggedAndStopsRemainingHandlers() {
        withLogs(Level.INFO, logs -> {
            AssertionError failure = new AssertionError("executor failure");
            EventBus bus = EventBus.create("error-executor", task -> {
                throw failure;
            });
            Collector healthy = new Collector();
            bus.register(new Collector(), "id", ThreadMode.THREAD_POOL_EXECUTOR).register(healthy, "id");

            assertSame(failure, assertThrows(AssertionError.class, () -> bus.post("id", "event")));

            assertTrue(healthy.events.isEmpty(), "An Error from the executor must stop delivery to remaining handlers");
            assertTrue(logs.stream().noneMatch(log -> log.getThrown() == failure), "An Error from the executor propagates instead of being logged");
        });
    }

    @ParameterizedTest
    @EnumSource(value = ThreadMode.class, names = { "DEFAULT", "THREAD_POOL_EXECUTOR" })
    void post_whenEqualityThrows_logsFailureAndAllowsRetry(ThreadMode mode) {
        withLogs(Level.INFO, logs -> {
            List<Runnable> queued = new ArrayList<>();
            EventBus bus = EventBus.create("broken-equality", queued::add);
            List<BrokenEquality> filtered = new ArrayList<>();
            Object subscriber = new Object() {
                @Subscribe(deduplicate = true)
                public void onEvent(BrokenEquality event) {
                    filtered.add(event);
                }
            };
            Collector healthy = new Collector();
            bus.register(subscriber, mode).register(healthy);
            BrokenEquality first = new BrokenEquality("first");
            BrokenEquality next = new BrokenEquality("next");
            bus.post(first);
            queued.forEach(Runnable::run);
            queued.clear();

            assertDoesNotThrow(() -> bus.post(next));

            assertTrue(queued.isEmpty(), "A failed equality check must not enqueue a callback");
            assertEquals(1, filtered.size());
            assertSame(first, filtered.get(0));
            assertEquals(2, healthy.events.size());
            assertSame(next, healthy.events.get(1));
            // Deduplication asks the posted event, so its equals() is the one that failed.
            assertTrue(logs.stream().anyMatch(log -> log.getThrown() == next.failure));

            next.fail = false;
            bus.post(next).post(next);
            queued.forEach(Runnable::run);
            assertEquals(2, filtered.size(), "Failed filtering must leave the previous accepted event intact");
            assertSame(next, filtered.get(1));
            assertEquals(4, healthy.events.size());
        });
    }

    @ParameterizedTest
    @EnumSource(value = ThreadMode.class, names = { "DEFAULT", "THREAD_POOL_EXECUTOR" })
    void post_whenEqualityThrowsError_propagatesUnloggedAndKeepsPreviousEvent(ThreadMode mode) {
        withLogs(Level.INFO, logs -> {
            List<Runnable> queued = new ArrayList<>();
            EventBus bus = EventBus.create("error-equality", queued::add);
            List<ErrorEquality> filtered = new ArrayList<>();
            Object subscriber = new Object() {
                @Subscribe(deduplicate = true)
                public void onEvent(ErrorEquality event) {
                    filtered.add(event);
                }
            };
            Collector second = new Collector();
            bus.register(subscriber, mode).register(second);
            ErrorEquality first = new ErrorEquality("first");
            ErrorEquality next = new ErrorEquality("next");
            next.fail = true;
            bus.post(first);
            queued.forEach(Runnable::run);
            queued.clear();
            second.events.clear();

            assertSame(next.failure, assertThrows(AssertionError.class, () -> bus.post(next)));

            assertTrue(queued.isEmpty(), "A failed equality check must not enqueue a callback");
            assertTrue(second.events.isEmpty(), "An Error from equals() must stop delivery to remaining handlers");
            assertTrue(logs.stream().noneMatch(log -> log.getThrown() == next.failure), "An Error from equals() propagates instead of being logged");

            next.fail = false;
            bus.post(next).post(next);
            queued.forEach(Runnable::run);
            // Had the failed attempt replaced the previous event, the first retry would be dropped as a duplicate.
            assertEquals(2, filtered.size(), "Failed filtering must leave the previous accepted event intact");
            assertSame(first, filtered.get(0));
            assertSame(next, filtered.get(1));
            assertEquals(2, second.events.size());
        });
    }

    // Handler failures and diagnostic formatting

    @Test
    void post_whenDirectSubscriberThrowsInvocationTargetException_logsTheActualCallbackFailure() {
        withLogs(Level.INFO, logs -> {
            InvocationTargetException failure = new InvocationTargetException(new IllegalStateException("target"), "callback failure");
            EventBus bus = EventBus.create().register((Subscriber<String>) event -> throwUnchecked(failure), "id");

            bus.post("id", "event");

            assertTrue(logs.stream().anyMatch(log -> log.getThrown() == failure));
        });
    }

    @Test
    void post_whenLambdaSubscriberThrowsError_logsItAndContinuesDelivery() {
        withLogs(Level.INFO, logs -> {
            EventBus bus = EventBus.create();
            List<Object> received = new ArrayList<>();
            AssertionError failure = new AssertionError("lambda failure");
            bus.register((Subscriber<String>) event -> {
                throw failure;
            }, "id");
            bus.register((Subscriber<String>) received::add, "id");

            assertDoesNotThrow(() -> bus.post("id", "event"));

            assertEquals(List.of("event"), received);
            assertTrue(logs.stream().anyMatch(log -> log.getThrown() == failure));
        });
    }

    @Test
    void post_whenEventDescriptionThrows_preservesFailureAndHealthyDelivery() {
        withLogs(Level.INFO, logs -> {
            EventBus bus = EventBus.create();
            Collector healthy = new Collector();
            bus.register(new FailingHandler(), "\u4e8b\u4ef6\ud83d\ude80").register(healthy, "\u4e8b\u4ef6\ud83d\ude80");
            ThrowingText event = new ThrowingText();
            assertDoesNotThrow(() -> bus.post("\u4e8b\u4ef6\ud83d\ude80", event));
            assertEquals(1, healthy.events.size());
            assertSame(event, healthy.events.get(0));
            assertTrue(logs.stream()
                    .anyMatch(log -> log.getMessage().getFormattedMessage().contains(ThrowingText.class.getName() + "@")
                            && log.getThrown() instanceof IllegalArgumentException && "original handler failure".equals(log.getThrown().getMessage())));
        });
    }

    @ParameterizedTest(name = "linkageFailure={0}")
    @ValueSource(booleans = { false, true })
    void post_whenDescribingFailureThrowsError_deliversToNextHandler(boolean linkageFailure) {
        withLogs(Level.ERROR, logs -> {
            EventBus bus = EventBus.create();
            Object payload = new Object() {
                @Override
                public String toString() {
                    if (linkageFailure) {
                        throw new NoClassDefFoundError("missing formatter");
                    }
                    throw new AssertionError("invalid diagnostic state");
                }
            };
            List<Object> received = new ArrayList<>();
            bus.register((Subscriber<Object>) event -> {
                throw new IllegalStateException("handler failed");
            }, "id");
            bus.register((Subscriber<Object>) received::add, "id");

            assertDoesNotThrow(() -> bus.post("id", payload));

            assertEquals(1, received.size());
            assertSame(payload, received.getFirst());
            assertTrue(logs.stream()
                    .anyMatch(log -> log.getMessage().getFormattedMessage().contains(payload.getClass().getName() + "@")
                            && log.getThrown() instanceof IllegalStateException && "handler failed".equals(log.getThrown().getMessage())));
        });
    }

    @Test
    void post_whenFailedEventDescriptionOverflows_continuesHealthyDelivery() {
        withLogs(Level.INFO, logs -> {
            EventBus bus = EventBus.create();
            Collector healthy = new Collector();
            bus.register(new FailingHandler(), "cyclic").register(healthy, "cyclic");
            List<Object> cyclic = new ArrayList<>();
            cyclic.add(cyclic); // describing a self-containing collection overflows the stack

            assertDoesNotThrow(() -> bus.post("cyclic", cyclic));

            assertEquals(1, healthy.events.size());
            assertSame(cyclic, healthy.events.get(0));
            assertTrue(logs.stream().anyMatch(log -> log.getMessage().getFormattedMessage().contains(ArrayList.class.getName() + "@")));
        });
    }

    @Test
    void post_whenSubscriberDescriptionThrows_preservesEmptyAndUnicodeDelivery() {
        withLogs(Level.INFO, logs -> {
            EventBus bus = EventBus.create();
            Collector healthy = new Collector();
            bus.register(new BrokenHandlerText()).register(healthy);
            assertDoesNotThrow(() -> bus.post("").post("\ud83d\ude80"));
            assertEquals(List.of("", "\ud83d\ude80"), healthy.events);
            assertTrue(logs.stream().anyMatch(log -> log.getMessage().getFormattedMessage().contains(BrokenHandlerText.class.getName() + "@")));
        });
    }

    @ParameterizedTest
    @EnumSource(value = ThreadMode.class, names = { "DEFAULT", "THREAD_POOL_EXECUTOR" })
    void post_whenDeliveryFailureLoggingThrows_propagatesOnceAndStopsRemainingHandlers(ThreadMode mode) {
        withLogs(Level.ERROR, Level.ERROR, logs -> {
            EventBus bus = EventBus.create("inline-failing-log", Runnable::run);
            Collector second = new Collector();
            bus.register(new FailingHandler(), "id", mode).register(second, "id", mode);

            assertThrows(AppenderLoggingException.class, () -> bus.post("id", "event"));

            assertEquals(1, logs.size(), "A logging failure must not be caught and logged a second time");
            assertTrue(second.events.isEmpty(), "A delivery-logging exception must stop remaining handlers");
        });
    }

    @ParameterizedTest
    @EnumSource(value = ThreadMode.class, names = { "DEFAULT", "THREAD_POOL_EXECUTOR" })
    void register_whenStickyReplayFailureLoggingThrows_propagatesOnceAndStopsRemainingReplays(ThreadMode mode) {
        withLogs(Level.ERROR, Level.ERROR, logs -> {
            EventBus bus = EventBus.create("inline-failing-sticky-log", Runnable::run);
            bus.postSticky("id", "first").postSticky("id", "second");

            assertThrows(AppenderLoggingException.class, () -> bus.register(new FailingHandler(), "id", mode));

            assertEquals(1, logs.size(), "A sticky replay logging failure must not be caught and logged a second time");
        });
    }

    @Test
    void post_whenAsyncWorkerDeliveryLoggingThrows_rethrowsOnWorkerWithoutFailingPoster() {
        withLogs(Level.ERROR, Level.ERROR, logs -> {
            ExecutorService worker = Executors.newSingleThreadExecutor(runnable -> {
                Thread thread = new Thread(runnable, "eventbus-failing-log-worker");
                thread.setDaemon(true);
                return thread;
            });
            try {
                CountDownLatch completed = new CountDownLatch(1);
                AtomicReference<Throwable> workerFailure = new AtomicReference<>();
                EventBus bus = EventBus.create("async-failing-log", task -> worker.execute(() -> {
                    try {
                        task.run();
                    } catch (Throwable t) {
                        workerFailure.set(t);
                    } finally {
                        completed.countDown();
                    }
                }));
                bus.register(new FailingHandler(), "id", ThreadMode.THREAD_POOL_EXECUTOR);

                assertDoesNotThrow(() -> bus.post("id", "event"));
                try {
                    assertTrue(completed.await(5, TimeUnit.SECONDS), "Worker task did not complete");
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }

                assertTrue(workerFailure.get() instanceof AppenderLoggingException,
                        "Expected AppenderLoggingException on worker thread, got: " + workerFailure.get());
                assertEquals(1, logs.size());
            } finally {
                worker.shutdownNow();
                try {
                    worker.awaitTermination(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        });
    }

    private static final class BrokenEquality {
        final String value;
        final IllegalStateException failure = new IllegalStateException("broken event equality");
        boolean fail = true;

        BrokenEquality(String value) {
            this.value = value;
        }

        @Override
        public boolean equals(Object other) {
            if (fail) {
                throw failure;
            }
            return other instanceof BrokenEquality event && value.equals(event.value);
        }

        @Override
        public int hashCode() {
            return value.hashCode();
        }
    }

    private static final class ErrorEquality {
        final String value;
        final AssertionError failure = new AssertionError("broken event equality");
        boolean fail;

        ErrorEquality(String value) {
            this.value = value;
        }

        @Override
        public boolean equals(Object other) {
            if (fail) {
                throw failure;
            }
            return other instanceof ErrorEquality event && value.equals(event.value);
        }

        @Override
        public int hashCode() {
            return value.hashCode();
        }
    }

    public static class FailingHandler {
        @Subscribe(sticky = true)
        public void on(Object event) {
            throw new IllegalArgumentException("original handler failure");
        }
    }

    public static class BrokenHandlerText extends FailingHandler {
        @Override
        public String toString() {
            throw new IllegalStateException("broken subscriber diagnostic");
        }
    }

    // A callback implemented in another JVM language can propagate a checked exception directly.
    @SuppressWarnings("unchecked")
    private static <E extends Throwable> void throwUnchecked(Throwable failure) throws E {
        throw (E) failure;
    }
}
