package com.landawn.abacus.eventbus;

import static com.landawn.abacus.eventbus.EventBusLogCapture.withLogs;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.lang.reflect.UndeclaredThrowableException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.appender.AppenderLoggingException;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.util.ThreadMode;

/** Interrupt propagation through sticky replay, synchronous delivery, worker callbacks and failed submissions. */
@Tag("unit")
@Timeout(60)
@ResourceLock("eventbus-logger")
public class EventBusInterruptStatusTest extends TestBase {

    @ParameterizedTest
    @EnumSource(value = ThreadMode.class, names = { "DEFAULT", "THREAD_POOL_EXECUTOR" })
    void register_whenStickyReplayIsInterrupted_restoresStatusAndFinishesReplay(ThreadMode mode) {
        EventBus bus = EventBus.create("inline", Runnable::run).postSticky("first").postSticky("second");
        List<Boolean> statuses = new ArrayList<>();
        Object subscriber = new Object() {
            @Subscribe(sticky = true)
            public void on(String event) throws InterruptedException {
                statuses.add(Thread.currentThread().isInterrupted());
                throw new InterruptedException("cancelled");
            }
        };
        boolean interrupted;
        try {
            bus.register(subscriber, mode);
        } finally {
            interrupted = Thread.interrupted();
        }
        assertTrue(interrupted, "The registering thread must still observe its interruption");
        assertEquals(List.of(false, true), statuses, "Later replays run with the restored status");
    }

    /** The bus restores the status once. A later handler on the same thread may consume it, like any other code. */
    @Test
    void register_whenLaterReplayClearsInterruptStatus_doesNotRestoreItAgain() {
        EventBus bus = EventBus.create("inline", Runnable::run).postSticky("first").postSticky("second");
        List<Boolean> consumed = new ArrayList<>();
        boolean interrupted;
        try {
            bus.register(new Object() {
                @Subscribe(sticky = true)
                public void on(String event) throws InterruptedException {
                    consumed.add(Thread.interrupted());
                    if (consumed.size() == 1) {
                        throw new InterruptedException("cancelled");
                    }
                }
            });
        } finally {
            interrupted = Thread.interrupted();
        }
        assertEquals(List.of(false, true), consumed);
        assertFalse(interrupted);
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

    @ParameterizedTest(name = "direct={0}")
    @ValueSource(booleans = { false, true })
    void post_whenHandlerIsInterrupted_restoresInterruptStatusForPosterAndLaterHandlers(boolean direct) {
        EventBus bus = EventBus.create();
        List<Boolean> statuses = new ArrayList<>();
        // Handler order is unspecified, so observe on both sides of the interrupted handler. Only it can set the status,
        // so whichever observers run after it must see it, and those before must not.
        bus.register(new InterruptObserver(statuses));
        bus.register(direct ? new InterruptedSubscriber() : new InterruptedHandler());
        bus.register(new InterruptObserver(statuses));
        List<Object> order = bus.subscribers(String.class);

        boolean interrupted;
        try {
            bus.post("event");
        } finally {
            // Clear the status even after a failure so it cannot reach another test.
            interrupted = Thread.interrupted();
        }

        assertTrue(interrupted, "The posting thread must still observe its interruption");
        List<Boolean> expected = new ArrayList<>();
        boolean after = false;
        for (Object subscriber : order) {
            if (subscriber instanceof InterruptObserver) {
                expected.add(after);
            } else {
                after = true;
            }
        }
        assertEquals(2, expected.size());
        assertEquals(expected, statuses);
    }

    /** A proxy has to wrap a checked exception that its interface does not declare. */
    @ParameterizedTest(name = "reflectiveTarget={0}, subscriberContract={1}")
    @CsvSource({ "false, false", "false, true", "true, false", "true, true" })
    void post_whenProxyHandlerIsInterrupted_restoresInterruptStatus(boolean reflectiveTarget, boolean subscriberContract) {
        Class<?> contract = subscriberContract ? Subscriber.class : InterruptibleListener.class;
        Object proxy = Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] { contract }, (self, method, args) -> {
            if (method.getDeclaringClass() == Object.class) {
                return "proxy"; // Only toString() is called, to describe the failed handler.
            }
            InterruptedException failure = new InterruptedException("cancelled");
            throw reflectiveTarget ? new InvocationTargetException(failure) : failure;
        });
        EventBus bus = EventBus.create().register(proxy, "id");
        boolean interrupted;
        try {
            bus.post("id", "event");
        } finally {
            interrupted = Thread.interrupted();
        }
        assertTrue(interrupted);
    }

    @Test
    void post_whenExecutorHandlerIsInterrupted_restoresStatusOnWorkerOnly() throws Exception {
        AtomicBoolean workerInterrupted = new AtomicBoolean();
        List<Thread> workers = new ArrayList<>();
        EventBus bus = EventBus.create("threads", task -> {
            Thread worker = new Thread(() -> {
                task.run();
                workerInterrupted.set(Thread.currentThread().isInterrupted());
            }, "eventbus-interrupt-worker");
            worker.setDaemon(true);
            workers.add(worker);
            worker.start();
        });
        bus.register(new InterruptedSubscriber(), "id", ThreadMode.THREAD_POOL_EXECUTOR);

        bus.post("id", "event");

        assertEquals(1, workers.size());
        workers.getFirst().join(30_000);
        assertFalse(workers.getFirst().isAlive());
        assertTrue(workerInterrupted.get(), "The thread that ran the handler must observe the interruption");
        assertFalse(Thread.interrupted(), "The posting thread was never interrupted");
    }

    @Test
    @ResourceLock("eventbus-shutdown-hooks")
    void post_whenPooledHandlerIsInterrupted_leavesPosterAndNextTaskUninterrupted() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(1);
        try {
            EventBus bus = EventBus.create("pooled", executor);
            AtomicBoolean interrupted = new AtomicBoolean(true);
            CountDownLatch finished = new CountDownLatch(1);
            bus.register(new InterruptedSubscriber(), "failing", ThreadMode.THREAD_POOL_EXECUTOR);
            bus.register((Subscriber<Object>) event -> {
                interrupted.set(Thread.currentThread().isInterrupted());
                finished.countDown();
            }, "next", ThreadMode.THREAD_POOL_EXECUTOR);

            bus.post("failing", "event").post("next", "event");

            assertTrue(finished.await(30, TimeUnit.SECONDS));
            assertFalse(interrupted.get(), "ThreadPoolExecutor clears the restored status before its next task");
            assertFalse(Thread.interrupted());
        } finally {
            shutdownAndAwaitTermination(executor);
        }
    }

    /** The status is restored in a finally block because describing or logging the failure can itself fail. */
    @Test
    void post_whenDescribingInterruptedHandlerThrowsError_stillRestoresInterruptStatus() {
        EventBus bus = EventBus.create().register(new Object() {
            @Subscribe
            public void on(String event) throws InterruptedException {
                throw new InterruptedException("cancelled");
            }

            @Override
            public String toString() {
                throw new OutOfMemoryError("simulated"); // Not among the failures that diagnostics absorb.
            }
        });
        boolean interrupted;
        OutOfMemoryError err;
        try {
            err = assertThrows(OutOfMemoryError.class, () -> bus.post("event"));
        } finally {
            interrupted = Thread.interrupted();
        }
        assertEquals("simulated", err.getMessage());
        assertTrue(interrupted);
    }

    @Test
    void post_whenHandlerThrowsInterruptedException_logsBeforeRestoringInterruptStatus() {
        withLogs(Level.ERROR, logs -> {
            List<Boolean> interruptedDuringAppend = new ArrayList<>();
            AbstractAppender observer = new AbstractAppender("eventbus-interrupt-observer", null, null, false, Property.EMPTY_ARRAY) {
                @Override
                public void append(LogEvent event) {
                    interruptedDuringAppend.add(Thread.currentThread().isInterrupted());
                }
            };
            observer.start();
            LoggerContext context = (LoggerContext) LogManager.getContext(false);
            LoggerConfig loggerConfig = context.getConfiguration().getLoggerConfig(EventBus.class.getName());
            loggerConfig.addAppender(observer, Level.ERROR, null);
            context.updateLoggers();
            boolean interrupted;
            try {
                EventBus bus = EventBus.create().register(new InterruptedHandler());
                bus.post("event");
            } finally {
                interrupted = Thread.interrupted();
                loggerConfig.removeAppender(observer.getName());
                context.updateLoggers();
                observer.stop();
            }
            assertEquals(List.of(false), interruptedDuringAppend, "Interrupt status must be clear while logging the failure");
            assertTrue(interrupted, "Interrupt status must be restored after logging");
            assertEquals(1, logs.size());
        });
    }

    @ParameterizedTest
    @EnumSource(value = ThreadMode.class, names = { "DEFAULT", "THREAD_POOL_EXECUTOR" })
    void post_whenInterruptedHandlerLoggingThrows_propagatesWithoutLoggingWhileInterrupted(ThreadMode mode) {
        withLogs(Level.ERROR, logs -> {
            List<Boolean> interruptedDuringAppend = new ArrayList<>();
            AbstractAppender failing = new AbstractAppender("eventbus-failing-interrupt-observer", null, null, false, Property.EMPTY_ARRAY) {
                @Override
                public void append(LogEvent event) {
                    interruptedDuringAppend.add(Thread.currentThread().isInterrupted());
                    throw new IllegalStateException("appender failure");
                }
            };
            failing.start();
            LoggerContext context = (LoggerContext) LogManager.getContext(false);
            LoggerConfig loggerConfig = context.getConfiguration().getLoggerConfig(EventBus.class.getName());
            loggerConfig.addAppender(failing, Level.ERROR, null);
            context.updateLoggers();
            boolean interrupted;
            try {
                EventBus bus = EventBus.create("inline", Runnable::run).register(new InterruptedHandler(), mode);
                assertThrows(AppenderLoggingException.class, () -> bus.post("event"));
            } finally {
                interrupted = Thread.interrupted();
                loggerConfig.removeAppender(failing.getName());
                context.updateLoggers();
                failing.stop();
            }
            assertEquals(List.of(false), interruptedDuringAppend, "Logging must run once with interrupt status clear, never re-logged while interrupted");
            assertTrue(interrupted, "Interrupt status must still be restored after the logging failure");
            assertEquals(1, logs.size());
        });
    }

    @ParameterizedTest(name = "callback failure={0}")
    @MethodSource("nonInterruptingFailures")
    void post_whenHandlerThrowsOrdinaryException_leavesInterruptStatusClear(IllegalStateException failure) {
        EventBus.create().register((Subscriber<Object>) event -> {
            throw failure;
        }, "id").post("id", "event");

        assertFalse(Thread.interrupted());
    }

    @ParameterizedTest
    @EnumSource(WrapperCause.class)
    void post_whenWrapperCauseIsMalformed_continuesWithoutInterrupting(WrapperCause behavior) {
        // Disable backend exception formatting so only the bus inspects the wrapper.
        withLogs(Level.OFF, logs -> {
            var failure = new UndeclaredThrowableException(null) {
                private static final long serialVersionUID = 1L;
                final Throwable next = behavior == WrapperCause.TWO_WRAPPER_CYCLE ? new InvocationTargetException(this) : this;
                int reads;

                @Override
                public Throwable getCause() {
                    if (behavior == WrapperCause.THROWS) {
                        throw new AssertionError("broken cause");
                    }
                    if (++reads > 20) {
                        throw new AssertionError("Unbounded traversal");
                    }
                    return next;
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

    /** A blocking executor or equals() can throw it too, without declaring it, from Kotlin or a sneaky throw. */
    @ParameterizedTest(name = "replay={0}, fromEquals={1}")
    @CsvSource({ "false, false", "false, true", "true, false", "true, true" })
    void post_whenSubmissionOrEqualityIsInterrupted_restoresInterruptStatus(boolean replay, boolean fromEquals) {
        EventBus bus = EventBus.create("interrupted", task -> {
            if (!fromEquals) {
                InterruptedSubscriber.throwUnchecked(new InterruptedException("submission cancelled"));
            }
            task.run();
        });
        Object subscriber = new Object() {
            @Subscribe(sticky = true, deduplicate = true)
            public void on(InterruptedEquality event) {
            }
        };
        if (replay) {
            // The second replayed event is compared with the first, whichever order they arrive in.
            bus.postSticky(new InterruptedEquality()).postSticky(new InterruptedEquality());
        } else {
            bus.register(subscriber, ThreadMode.THREAD_POOL_EXECUTOR);
        }
        boolean interrupted;
        try {
            if (replay) {
                bus.register(subscriber, ThreadMode.THREAD_POOL_EXECUTOR);
            } else {
                bus.post(new InterruptedEquality()).post(new InterruptedEquality());
            }
        } finally {
            interrupted = Thread.interrupted();
        }
        assertTrue(interrupted, "The dispatching thread must still observe its interruption");
    }

    private enum WrapperCause {
        SELF_REFERENCE, TWO_WRAPPER_CYCLE, THROWS
    }

    public static class InterruptObserver {
        private final List<Boolean> statuses;

        InterruptObserver(List<Boolean> statuses) {
            this.statuses = statuses;
        }

        @Subscribe
        public void on(String event) {
            statuses.add(Thread.currentThread().isInterrupted());
        }
    }

    public static class InterruptedHandler {
        @Subscribe
        public void on(String event) throws InterruptedException {
            throw new InterruptedException("cancelled");
        }
    }

    public static class InterruptedSubscriber implements Subscriber<String> {
        @Override
        public void on(String event) {
            throwUnchecked(new InterruptedException("cancelled"));
        }

        @SuppressWarnings("unchecked")
        private static <E extends Throwable> void throwUnchecked(Throwable failure) throws E {
            throw (E) failure;
        }
    }

    private static final class InterruptedEquality {
        @Override
        public boolean equals(Object other) {
            InterruptedSubscriber.throwUnchecked(new InterruptedException("comparison cancelled"));
            return false;
        }

        @Override
        public int hashCode() {
            return 1;
        }
    }

    public interface InterruptibleListener {
        @Subscribe
        void on(String event);
    }

    private static Stream<IllegalStateException> nonInterruptingFailures() {
        return Stream.of(new IllegalStateException("handler failed"), new IllegalStateException(new InterruptedException("handled by the callback")));
    }
}
