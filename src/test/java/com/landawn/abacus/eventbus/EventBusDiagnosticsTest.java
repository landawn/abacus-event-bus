package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.UndeclaredThrowableException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.appender.AppenderLoggingException;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;
import org.apache.logging.log4j.core.filter.AbstractFilter;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.util.ThreadMode;

@Tag("unit")
@ResourceLock("eventbus-logger")
public class EventBusDiagnosticsTest extends TestBase {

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
            assertTrue(logs.stream().anyMatch(log -> log.getMessage().getFormattedMessage().startsWith("Failed to post sticky event:")));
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
            assertTrue(logs.stream().anyMatch(log -> log.getMessage().getFormattedMessage().contains(ThrowingText.class.getName() + "@")));
            assertTrue(logs.stream().anyMatch(log -> log.getThrown() != null && "original handler failure".equals(log.getThrown().getMessage())));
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
    void post_whenDebugEventDescriptionOverflows_stillDeliversEvent() {
        withLogs(Level.DEBUG, logs -> {
            EventBus bus = EventBus.create();
            Collector healthy = new Collector();
            bus.register(healthy);
            List<Object> cyclic = new ArrayList<>();
            cyclic.add(cyclic);

            assertDoesNotThrow(() -> bus.post(cyclic));

            assertEquals(1, healthy.events.size());
            assertSame(cyclic, healthy.events.get(0));
        });
    }

    /** An appender configured with ignoreExceptions=false throws out of the logging call. */
    @Test
    void lifecycle_whenDebugAppenderThrows_registersFiltersAndUnregisters() {
        withLogs(Level.DEBUG, Level.DEBUG, logs -> {
            EventBus bus = EventBus.create();
            List<Object> received = new ArrayList<>();
            Object subscriber = new Object() {
                @Subscribe(deduplicate = true)
                public void on(String event) {
                    received.add(event);
                }
            };

            assertDoesNotThrow(() -> bus.register(subscriber));
            assertDoesNotThrow(() -> bus.post("event").post("event"));
            assertDoesNotThrow(() -> bus.unregister(subscriber));
            bus.post("after removal");

            assertEquals(List.of("event"), received);
            assertEquals(0, bus.countOfSubscribers());
            assertTrue(logs.stream().noneMatch(log -> log.getLevel() == Level.ERROR), "A suppressed event is not a failure");
            assertTrue(logs.stream().anyMatch(log -> log.getMessage().getFormattedMessage().startsWith("Unregistering subscriber:")));
        });
    }

    @Test
    void lifecycle_whenDebugLevelCheckThrows_registersFiltersAndUnregisters() {
        withLogs(Level.DEBUG, logs -> {
            final var config = ((LoggerContext) LogManager.getContext(false)).getConfiguration();
            final var filter = new AbstractFilter() {
                int failures;

                @Override
                public Result filter(org.apache.logging.log4j.core.Logger logger, Level level, org.apache.logging.log4j.Marker marker, String message,
                        Object... params) {
                    if (level == Level.DEBUG && EventBus.class.getName().equals(logger.getName())) {
                        failures++;
                        throw new IllegalStateException("debug level check");
                    }
                    return Result.NEUTRAL;
                }
            };
            config.addFilter(filter);
            try {
                List<String> received = new ArrayList<>();
                Object listener = new Object() {
                    @Subscribe(deduplicate = true)
                    public void on(String event) {
                        received.add(event);
                    }
                };
                EventBus bus = EventBus.create().register(listener).post("first").post("first").unregister(listener);
                assertEquals(List.of("first"), received);
                assertEquals(0, bus.countOfSubscribers());
                assertTrue(filter.failures >= 4);
                assertTrue(logs.stream().noneMatch(log -> log.getLevel() == Level.ERROR));
            } finally {
                config.removeFilter(filter);
            }
        });
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void post_whenWrapperCausesFormACycle_continuesWithoutInterrupting(boolean selfReference) {
        // Disable backend exception formatting to exercise only the bus's cause traversal.
        withLogs(Level.OFF, logs -> {
            var failure = new UndeclaredThrowableException(null) {
                private static final long serialVersionUID = 1L;
                final Throwable next = selfReference ? this : new InvocationTargetException(this);
                int reads;

                @Override
                public Throwable getCause() {
                    if (++reads > 20) {
                        throw new AssertionError("Unbounded traversal");
                    }
                    return next;
                }
            };
            List<String> received = new ArrayList<>();
            EventBus.create().register((Subscriber<String>) event -> {
                throw failure;
            }, "id").register((Subscriber<String>) received::add, "id").post("id", "event");
            assertFalse(Thread.interrupted());
            assertEquals(List.of("event"), received);
        });
    }

    @Test
    void post_whenWrapperCauseThrows_continuesWithoutInterrupting() {
        // Disable backend exception formatting so only the bus inspects the wrapper.
        withLogs(Level.OFF, logs -> {
            var failure = new UndeclaredThrowableException(null) {
                private static final long serialVersionUID = 1L;

                @Override
                public Throwable getCause() {
                    throw new AssertionError("broken cause");
                }
            };
            List<String> received = new ArrayList<>();
            EventBus bus = EventBus.create().register((Subscriber<String>) event -> {
                throw failure;
            }, "id").register((Subscriber<String>) received::add, "id");

            assertDoesNotThrow(() -> bus.post("id", "event"));
            assertFalse(Thread.interrupted());
            assertEquals(List.of("event"), received);
        });
    }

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
    void register_whenRejectedReplayHasUnreadableCause_allowsRetry() {
        // Only the bus should inspect the wrapper. An appender may also call getCause() when logging is enabled.
        withLogs(Level.OFF, logs -> {
            var rejection = new UndeclaredThrowableException(new RejectedExecutionException()) {
                private static final long serialVersionUID = 1L;

                @Override
                public Throwable getCause() {
                    throw new IllegalStateException("unreadable cause");
                }
            };
            AtomicInteger submissions = new AtomicInteger();
            EventBus bus = EventBus.create("replay", task -> {
                if (submissions.incrementAndGet() == 1) {
                    throw rejection;
                }
                task.run();
            }).postSticky("event");
            List<String> received = new ArrayList<>();
            bus.register(new Object() {
                @Subscribe(sticky = true, deduplicate = true, threadMode = ThreadMode.THREAD_POOL_EXECUTOR)
                public void on(String event) {
                    received.add(event);
                }
            });

            assertFalse(Thread.interrupted());
            assertTrue(received.isEmpty());
            bus.post("event");
            assertEquals(2, submissions.get());
            assertEquals(List.of("event"), received);
        });
    }

    // A callback implemented in another JVM language can propagate a checked exception directly.
    @SuppressWarnings("unchecked")
    private static <E extends Throwable> void throwUnchecked(Throwable failure) throws E {
        throw (E) failure;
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
            bus.register(subscriber, mode);
            ErrorEquality first = new ErrorEquality("first");
            ErrorEquality next = new ErrorEquality("next");
            next.fail = true;
            bus.post(first);
            queued.forEach(Runnable::run);
            queued.clear();

            assertSame(next.failure, assertThrows(AssertionError.class, () -> bus.post(next)));

            assertTrue(queued.isEmpty(), "A failed equality check must not enqueue a callback");
            assertTrue(logs.stream().noneMatch(log -> log.getThrown() == next.failure), "An Error from equals() propagates instead of being logged");

            next.fail = false;
            bus.post(next).post(next);
            queued.forEach(Runnable::run);
            // Had the failed attempt replaced the previous event, the first retry would be dropped as a duplicate.
            assertEquals(2, filtered.size(), "Failed filtering must leave the previous accepted event intact");
            assertSame(first, filtered.get(0));
            assertSame(next, filtered.get(1));
        });
    }

    @Test
    void diagnostics_whenIntervalSuppressesEvent_logsSafelyWithDeduplicationEnabled() {
        withLogs(Level.DEBUG, logs -> {
            EventBus bus = EventBus.create();
            List<Object> received = new ArrayList<>();
            Object subscriber = new Object() {
                @Subscribe(intervalMillis = Long.MAX_VALUE, deduplicate = true)
                public void onEvent(Object event) {
                    received.add(event);
                }

                @Override
                public String toString() {
                    throw new IllegalStateException("broken subscriber diagnostic");
                }
            };
            bus.register(subscriber);
            ThrowingText first = new ThrowingText();
            ThrowingText suppressed = new ThrowingText();

            assertDoesNotThrow(() -> bus.post(first).post(suppressed));

            assertEquals(1, received.size());
            assertSame(first, received.get(0));
            assertTrue(logs.stream()
                    .anyMatch(log -> log.getLevel() == Level.DEBUG && log.getMessage().getFormattedMessage().contains("because it is within the interval:")
                            && log.getMessage().getFormattedMessage().contains(ThrowingText.class.getName() + "@")));
        });
    }

    @Test
    void diagnostics_whenDebugDescriptionsThrow_preservesSubscriberLifecycle() {
        withLogs(Level.DEBUG, logs -> {
            EventBus bus = EventBus.create();
            BrokenCollectorText handler = new BrokenCollectorText();
            assertDoesNotThrow(() -> bus.register(handler));
            ThrowingText event = new ThrowingText();
            assertDoesNotThrow(() -> bus.post((String) null, event).post("", "\ud83d\ude80").post(""));
            assertEquals(3, handler.events.size());
            assertSame(event, handler.events.get(0));
            assertEquals(List.of("\ud83d\ude80", ""), handler.events.subList(1, 3));
            assertThrows(IllegalArgumentException.class, () -> bus.post((Object) null));
            assertDoesNotThrow(() -> bus.unregister(handler));
            assertEquals(0, bus.countOfSubscribers());
            assertTrue(logs.stream().anyMatch(log -> log.getMessage().getFormattedMessage().contains("Posting event: \ud83d\ude80")));
            assertTrue(logs.stream().anyMatch(log -> log.getMessage().getFormattedMessage().startsWith("Unregistering subscriber:")));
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

    public static class ThrowingText {
        @Override
        public String toString() {
            throw new IllegalStateException("broken event diagnostic");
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

    public static class Collector {
        final List<Object> events = new ArrayList<>();

        @Subscribe(sticky = true)
        public void on(Object event) {
            events.add(event);
        }
    }

    public static class BrokenCollectorText extends Collector {
        @Override
        public String toString() {
            throw new IllegalStateException("broken subscriber diagnostic");
        }
    }

    private static void withLogs(Level level, Consumer<List<LogEvent>> test) {
        withLogs(level, null, test);
    }

    /** Captures the log. If {@code failingLevel} is not null, logging at that level throws from the caller's logging statement. */
    private static void withLogs(Level level, Level failingLevel, Consumer<List<LogEvent>> test) {
        LoggerContext context = (LoggerContext) LogManager.getContext(false);
        var configuration = context.getConfiguration();
        String name = EventBus.class.getName();
        LoggerConfig previous = configuration.getLoggers().get(name);
        List<LogEvent> events = new ArrayList<>();
        AbstractAppender appender = new AbstractAppender("eventbus-test-log-capture", null, null, false, Property.EMPTY_ARRAY) {
            @Override
            public void append(LogEvent event) {
                events.add(event.toImmutable());
                if (event.getLevel() == failingLevel) {
                    throw new AppenderLoggingException("expected appender failure");
                }
            }
        };
        appender.start();
        LoggerConfig config = new LoggerConfig(name, level, false);
        config.addAppender(appender, null, null);
        configuration.removeLogger(name);
        configuration.addLogger(name, config);
        context.updateLoggers();
        try {
            test.accept(events);
        } finally {
            configuration.removeLogger(name);
            if (previous != null) {
                configuration.addLogger(name, previous);
            }
            context.updateLoggers();
            appender.stop();
        }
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
}
