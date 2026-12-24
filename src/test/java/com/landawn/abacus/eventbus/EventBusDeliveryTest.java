package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.util.ThreadMode;

@Tag("unit")
public class EventBusDeliveryTest extends TestBase {

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void post_whenDescribingFailureThrowsError_deliversToNextHandler(boolean linkageFailure) {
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

    /** The bus restores the status once. A later handler on the same thread may consume it, like any other code. */
    @Test
    void post_whenLaterHandlerClearsInterruptStatus_doesNotRestoreItAgain() {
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

    @Test
    void post_whenHandlerThrowsOrdinaryException_leavesInterruptStatusClear() {
        EventBus.create().register((Subscriber<Object>) event -> {
            throw new IllegalStateException("handler failed");
        }, "id").post("id", "event");

        assertFalse(Thread.interrupted());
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

    @ParameterizedTest(name = "inlineExecutor={0}")
    @ValueSource(booleans = { false, true })
    void register_whenStickyReplayIsInterrupted_restoresStatusAndFinishesReplay(boolean inlineExecutor) {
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
            bus.register(subscriber, inlineExecutor ? ThreadMode.THREAD_POOL_EXECUTOR : ThreadMode.DEFAULT);
        } finally {
            interrupted = Thread.interrupted();
        }
        assertTrue(interrupted, "The registering thread must still observe its interruption");
        assertEquals(List.of(false, true), statuses, "Later replays run with the restored status");
    }

    @Test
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
            assertFalse(Thread.currentThread().isInterrupted());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void post_whenInterruptedExceptionIsOnlyACause_leavesInterruptStatusClear() {
        EventBus.create().register((Subscriber<Object>) event -> {
            throw new IllegalStateException(new InterruptedException("handled by the callback"));
        }, "id").post("id", "event");

        assertFalse(Thread.interrupted());
    }

    /** A blocking executor or equals() can throw it too, without declaring it, from Kotlin or a sneaky throw. */
    @ParameterizedTest(name = "replay={0}, fromEquals={1}")
    @CsvSource({ "false, false", "false, true", "true, false", "true, true" })
    void dispatch_whenSubmissionOrEqualityIsInterrupted_restoresInterruptStatus(boolean replay, boolean fromEquals) {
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
        try {
            assertThrows(OutOfMemoryError.class, () -> bus.post("event"));
        } finally {
            interrupted = Thread.interrupted();
        }
        assertTrue(interrupted);
    }

    @ParameterizedTest
    @EnumSource(value = ThreadMode.class, names = { "DEFAULT", "THREAD_POOL_EXECUTOR" })
    void post_whenEqualityRepostsChangedPreviousInstance_rechecksForDuplicates(ThreadMode mode) {
        EventBus bus = EventBus.create("reentrant", Runnable::run);
        List<Integer> received = new ArrayList<>();
        bus.register(new Object() {
            @Subscribe(deduplicate = true)
            public void on(MutableEvent event) {
                received.add(event.value);
            }
        }, mode);
        MutableEvent first = new MutableEvent(1);
        MutableEvent incoming = new MutableEvent(2);
        incoming.onCompare = () -> {
            // Restore the original reference with a different value while equals() runs outside the lock.
            bus.post(new MutableEvent(3));
            first.value = 2;
            bus.post(first);
        };

        bus.post(first).post(incoming);

        assertEquals(List.of(1, 3, 2), received);
    }

    @Test
    void primitiveQueries_whenGivenArraysOrVoid_preserveArrayTypesAndExcludeVoid() {
        EventBus bus = EventBus.create();
        List<int[]> received = new ArrayList<>();
        bus.register(new Object() {
            @Subscribe
            public void on(int[] event) {
                received.add(event);
            }
        });
        int[] primitive = { 1 };
        Integer[] boxed = { 2 };
        bus.postSticky(primitive).postSticky(boxed);

        assertEquals(1, received.size());
        assertSame(primitive, received.getFirst());
        assertSame(primitive, bus.stickyEvents(int[].class).getFirst());
        assertSame(boxed, bus.stickyEvents(Integer[].class).getFirst());
        assertTrue(bus.hasSubscribers(null, int[].class));
        assertFalse(bus.hasSubscribers("", Integer[].class));
        assertFalse(bus.hasSubscribers(Integer[].class));

        bus.register((Subscriber<Object>) event -> {
        }, "all");
        assertTrue(bus.hasAnySubscribers(Void.class));
        assertTrue(bus.hasSubscribers("all", Void.class));
        assertFalse(bus.hasSubscribers(Void.class));
        assertFalse(bus.hasAnySubscribers(void.class));
        assertFalse(bus.hasSubscribers(void.class));
        assertFalse(bus.hasSubscribers("all", void.class));
        assertTrue(bus.subscribers("all", void.class).isEmpty());
        assertTrue(bus.stickyEvents(void.class).isEmpty());
        assertFalse(bus.removeStickyEvents(void.class));
        assertTrue(bus.removeStickyEvents(int[].class));
        assertTrue(bus.stickyEvents(int[].class).isEmpty());
        assertSame(boxed, bus.stickyEvents(Integer[].class).getFirst());
    }

    private static final class MutableEvent {
        int value;
        Runnable onCompare;

        MutableEvent(int value) {
            this.value = value;
        }

        @Override
        public boolean equals(Object other) {
            boolean equal = other instanceof MutableEvent event && value == event.value;
            Runnable action = onCompare;
            if (action != null) {
                onCompare = null;
                action.run();
            }
            return equal;
        }

        @Override
        public int hashCode() {
            return value;
        }
    }
}
