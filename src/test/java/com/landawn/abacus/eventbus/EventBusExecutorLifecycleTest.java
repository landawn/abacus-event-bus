package com.landawn.abacus.eventbus;

import static com.landawn.abacus.eventbus.EventBusJvmProbe.assertProbeSucceeds;
import static com.landawn.abacus.eventbus.EventBusJvmProbe.dumpCoverageIfEnabled;
import static com.landawn.abacus.eventbus.EventBusJvmProbe.invokeShutdownHook;
import static com.landawn.abacus.eventbus.EventBusJvmProbe.shutdownProbe;
import static com.landawn.abacus.eventbus.EventBusJvmProbe.trackedExecutors;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.ref.Reference;
import java.lang.ref.WeakReference;
import java.lang.reflect.Field;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.util.ThreadMode;

/** Weak registration of caller-supplied executors and their coordinated shutdown. */
@Tag("unit")
@Timeout(90)
@ResourceLock("eventbus-shutdown-hooks")
public class EventBusExecutorLifecycleTest extends TestBase {

    @Test
    void create_whenExecutorNeedsNoLifecycleManagement_addsNoShutdownHook() throws Exception {
        // Initialize the shared runtime before measuring hooks added by individual factory calls.
        EventBus.getDefault();
        final int before = applicationShutdownHookCount();

        EventBus.create("plain-executor", Runnable::run);
        EventBus.create();
        EventBus.create("default-executor");

        assertEquals(before, applicationShutdownHookCount());
    }

    @Test
    void create_whenExecutorIsCommonPool_doesNotTrackIt() throws Exception {
        List<WeakReference<ExecutorService>> hooked = trackedExecutors();

        // Tracking it would make the shutdown hook await quiescence of the whole common pool at exit.
        EventBus.create("common-pool", ForkJoinPool.commonPool());

        synchronized (hooked) {
            assertTrue(hooked.stream().noneMatch(ref -> ref.get() == ForkJoinPool.commonPool()));
        }
    }

    @Test
    void create_whenBusesShareExecutors_registersAtMostOneShutdownHook() throws Exception {
        final ExecutorService shared = Executors.newSingleThreadExecutor();
        final ExecutorService other = Executors.newSingleThreadExecutor();
        try {
            // Installs the single process-wide hook if this JVM has not done so yet.
            EventBus.create("hook-warmup", shared);
            final int before = applicationShutdownHookCount();

            for (int i = 0; i < 25; i++) {
                EventBus.create("hook-" + i, shared);
            }

            assertEquals(before, applicationShutdownHookCount(), "one process-wide hook, not one hook per bus");

            // A second, distinct executor service joins the same hook.
            EventBus.create("hook-other", other);
            assertEquals(before, applicationShutdownHookCount());
        } finally {
            shutdownAndAwaitTermination(shared);
            shutdownAndAwaitTermination(other);
        }
    }

    @Test
    void create_whenDistinctExecutorServicesAreEqual_tracksEachByIdentity() throws Exception {
        ValueEqualExecutor first = new ValueEqualExecutor("equal-key");
        ValueEqualExecutor second = new ValueEqualExecutor("equal-key");
        EventBus firstBus = EventBus.create("equal-first", first);
        EventBus secondBus = EventBus.create("equal-second", second);

        invokeShutdownHook();

        assertNotSame(firstBus, secondBus);
        assertTrue(first.isShutdown());
        assertTrue(second.isShutdown(), "Executor services must be tracked by identity, not equals()");
    }

    @Test
    void create_whenBusAndExecutorAreDiscarded_allowsExecutorCollection() throws Exception {
        final WeakReference<ExecutorService> ref = createBusOverUnreferencedExecutorAndDropIt();

        awaitCollected(ref);
    }

    @ParameterizedTest(name = "alreadyTracked={0}")
    @ValueSource(booleans = { false, true })
    void create_whenTrackedExecutorWasCollected_dropsClearedReference(boolean alreadyTracked) throws Exception {
        List<WeakReference<ExecutorService>> hooked = trackedExecutors();
        WeakReference<ExecutorService> cleared = new WeakReference<>(null);
        LifecycleExecutor next = new LifecycleExecutor();
        try {
            if (alreadyTracked) {
                // Put the cleared reference after the live one to exercise cleanup on the duplicate path.
                EventBus.create("already-tracked", next);
            }
            synchronized (hooked) {
                hooked.add(cleared);
            }

            EventBus.create("after-cleared-reference", next);

            synchronized (hooked) {
                assertFalse(hooked.contains(cleared), "A cleared executor reference must be removed on the next registration");
                assertEquals(1, hooked.stream().filter(ref -> ref.get() == next).count());
            }
        } finally {
            shutdownAndAwaitTermination(next);
        }
    }

    @Test
    void create_whenCollectedExecutorsLeaveRegistry_releasesItsPeakCapacity(@TempDir Path directory) throws Exception {
        assertProbeSucceeds(directory, "EVENTBUS_REGISTRY_CAPACITY_OK", Path.of(System.getProperty("java.home")),
                List.of("--add-opens", "java.base/java.util=ALL-UNNAMED"), true, RegistryCapacityProbe.class);
    }

    @ParameterizedTest(name = "illegalStateFailure={0}")
    @ValueSource(booleans = { true, false })
    void create_whenCallerHasThrowingInheritableThreadLocal_stillTracksExecutor(boolean illegalStateFailure) throws Exception {
        ExecutorService warmup = Executors.newSingleThreadExecutor();
        LifecycleExecutor tracked = new LifecycleExecutor();
        AtomicInteger childValueCalls = new AtomicInteger();
        List<WeakReference<ExecutorService>> hooked = trackedExecutors();
        Field probeField = accessibleField(EventBus.class, "shutdownProbe");
        Object previousProbe = null;
        boolean resetProbe = false;
        InheritableThreadLocal<Object> requestContext = new InheritableThreadLocal<>() {
            @Override
            protected Object childValue(Object parentValue) {
                childValueCalls.incrementAndGet();
                // IllegalStateException is also what the shutdown probe reports once the JVM is exiting.
                throw illegalStateFailure ? new IllegalStateException("expected childValue failure")
                        : new UnsupportedOperationException("expected childValue failure");
            }
        };
        try {
            // Installs the process-wide hook first, so the next registration takes the shutdown-probe path.
            EventBus.create("probe-warmup", warmup);
            synchronized (hooked) {
                previousProbe = probeField.get(null);
                probeField.set(null, null);
                resetProbe = true;
            }
            requestContext.set("request");
            try {
                assertDoesNotThrow(() -> EventBus.create("inheriting-caller", tracked));
            } finally {
                requestContext.remove();
            }
            synchronized (hooked) {
                assertNotNull(probeField.get(null), "The registration should have created a fresh shutdown probe");
            }

            invokeShutdownHook();

            assertEquals(0, childValueCalls.get(), "No application thread-local callback may run under the registry lock");
            assertTrue(tracked.isShutdown(), "The executor must still be tracked for shutdown");
        } finally {
            if (resetProbe && previousProbe != null) {
                synchronized (hooked) {
                    probeField.set(null, previousProbe);
                }
            }
            shutdownAndAwaitTermination(warmup);
            shutdownAndAwaitTermination(tracked);
        }
    }

    @Test
    void shutdownProbe_whenRun_leavesProbeUnstarted() throws Exception {
        Thread probe = shutdownProbe();
        assertEquals(Thread.State.NEW, probe.getState());
        Object holder = accessibleField(Thread.class, "holder").get(probe);
        Runnable task = (Runnable) accessibleField(holder.getClass(), "task").get(holder);

        assertDoesNotThrow(task::run);

        assertEquals(Thread.State.NEW, probe.getState(), "The probe body must not start the thread removeShutdownHook depends on");
        assertFalse(Runtime.getRuntime().removeShutdownHook(probe), "The probe is a detector, not a registered hook");
    }

    @Test
    void shutdownTrackedExecutors_whenExecutorHasAcceptedCallbacks_completesThemAndTerminatesExecutor() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            EventBus bus = EventBus.create("shutdown-contract", executor);
            AtomicInteger delivered = new AtomicInteger();
            Subscriber<Integer> subscriber = event -> delivered.incrementAndGet();
            bus.register(subscriber, "work", ThreadMode.THREAD_POOL_EXECUTOR);
            for (int event = 0; event < 32; event++) {
                bus.post("work", event);
            }

            // Exercise the hook while the executor is strongly reachable, without terminating the test JVM.
            invokeShutdownHook();

            assertTrue(executor.isShutdown());
            assertTrue(executor.isTerminated(), "The hook must await accepted callbacks");
            assertEquals(32, delivered.get());
        } finally {
            shutdownAndAwaitTermination(executor);
        }
    }

    @Test
    void shutdownTrackedExecutors_whenExecutorIsPrivateForkJoinPool_shutsItDown() throws Exception {
        try (ForkJoinPool pool = new ForkJoinPool(1)) {
            EventBus.create("private-fork-join", pool);
            assertFalse(pool.isShutdown());

            invokeShutdownHook();

            assertTrue(pool.isTerminated(), "Only the shared common pool is exempt from shutdown");
        }
    }

    @ParameterizedTest(name = "error={0}")
    @ValueSource(booleans = { false, true })
    void shutdownTrackedExecutors_whenOneExecutorThrows_continuesShuttingDownAndAwaitingOthers(boolean error) throws InterruptedException {
        LifecycleExecutor failing = new LifecycleExecutor();
        LifecycleExecutor healthy = new LifecycleExecutor();
        failing.failShutdown = true;
        failing.failWithError = error;
        EventBus.create("failing-shutdown", failing);
        EventBus.create("healthy-shutdown", healthy);
        try {
            assertDoesNotThrow(EventBusJvmProbe::invokeShutdownHook);

            assertEquals(1, failing.shutdownCalls);
            assertEquals(1, healthy.shutdownCalls);
            assertEquals(1, failing.awaitCalls);
            assertEquals(1, healthy.awaitCalls);
            assertTrue(healthy.isTerminated());
        } finally {
            shutdownAndAwaitTermination(failing);
            shutdownAndAwaitTermination(healthy);
        }
    }

    @Test
    void shutdownTrackedExecutors_whenAwaitIsInterrupted_restoresInterruptAfterShuttingDownEveryExecutor() throws Exception {
        LifecycleExecutor interrupted = new LifecycleExecutor();
        LifecycleExecutor healthy = new LifecycleExecutor();
        interrupted.interruptAwait = true;
        EventBus.create("interrupted-shutdown", interrupted);
        EventBus.create("other-shutdown", healthy);
        assertFalse(Thread.currentThread().isInterrupted());
        try {
            invokeShutdownHook();

            assertTrue(Thread.currentThread().isInterrupted(), "The shutdown hook must preserve the interrupt signal");
            assertTrue(interrupted.isShutdown());
            assertTrue(healthy.isShutdown(), "All executors must be shut down before waiting starts");
            assertEquals(1, interrupted.awaitCalls);
            assertEquals(0, healthy.awaitCalls);
        } finally {
            Thread.interrupted();
            shutdownAndAwaitTermination(interrupted);
            shutdownAndAwaitTermination(healthy);
        }
    }

    @ParameterizedTest(name = "error={0}")
    @ValueSource(booleans = { false, true })
    void shutdownTrackedExecutors_whenAwaitTerminationThrows_stillAwaitsOtherExecutors(boolean error) throws InterruptedException {
        LifecycleExecutor failing = new LifecycleExecutor();
        failing.failAwait = true;
        failing.failWithError = error;
        List<LifecycleExecutor> healthy = new ArrayList<>();
        EventBus.create("failing-await", failing);
        for (int i = 0; i < 4; i++) {
            LifecycleExecutor executor = new LifecycleExecutor();
            healthy.add(executor);
            EventBus.create("healthy-await-" + i, executor);
        }
        try {
            assertDoesNotThrow(EventBusJvmProbe::invokeShutdownHook);

            assertEquals(1, failing.awaitCalls);
            for (LifecycleExecutor executor : healthy) {
                assertEquals(1, executor.shutdownCalls);
                assertEquals(1, executor.awaitCalls, "A throwing awaitTermination must not end the wait for the others");
            }
        } finally {
            shutdownAndAwaitTermination(failing);
            for (LifecycleExecutor executor : healthy) {
                shutdownAndAwaitTermination(executor);
            }
        }
    }

    /** Needs its own JVM because only the length of the list's internal array shows whether it was trimmed. */
    public static final class RegistryCapacityProbe {
        public static void main(String[] args) throws Exception {
            List<WeakReference<ExecutorService>> hooked = trackedExecutors();
            Field array = accessibleField(ArrayList.class, "elementData");
            ExecutorService survivor = Executors.newFixedThreadPool(1);
            ExecutorService next = Executors.newFixedThreadPool(1);
            try {
                EventBus.create("survivor", survivor);
                Object before;
                synchronized (hooked) {
                    hooked.add(new WeakReference<>(null));
                    before = array.get(hooked);
                }
                EventBus.create("next", next);
                synchronized (hooked) {
                    if (array.get(hooked) != before || hooked.size() != 2) {
                        throw new AssertionError("Replacing one cleared executor should reuse the existing backing array");
                    }
                    for (int i = 0; i < 1_000; i++) {
                        hooked.add(new WeakReference<>(null)); // As left behind by a collected executor.
                    }
                }

                EventBus.create("duplicate", next); // Even a duplicate must compact the registry after a burst.

                int capacity;
                synchronized (hooked) {
                    capacity = ((Object[]) array.get(hooked)).length;
                    if (hooked.size() == 2 && capacity <= 16) {
                        System.out.println("EVENTBUS_REGISTRY_CAPACITY_OK");
                    } else {
                        System.out.println("size=" + hooked.size() + " capacity=" + capacity);
                    }
                }
                Reference.reachabilityFence(survivor);
                Reference.reachabilityFence(next);
                dumpCoverageIfEnabled();
            } finally {
                shutdownAndAwaitTermination(survivor);
                shutdownAndAwaitTermination(next);
            }
        }
    }

    /** Value equality, as a record-style executor wrapper would have. */
    private static final class ValueEqualExecutor extends AbstractExecutorService {
        private final String key;
        private volatile boolean shutdown;

        ValueEqualExecutor(String key) {
            this.key = key;
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof ValueEqualExecutor executor && executor.key.equals(key);
        }

        @Override
        public int hashCode() {
            return key.hashCode();
        }

        @Override
        public void shutdown() {
            shutdown = true;
        }

        @Override
        public List<Runnable> shutdownNow() {
            shutdown = true;
            return List.of();
        }

        @Override
        public boolean isShutdown() {
            return shutdown;
        }

        @Override
        public boolean isTerminated() {
            return shutdown;
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit) {
            return shutdown;
        }

        @Override
        public void execute(Runnable command) {
            command.run();
        }
    }

    private static final class LifecycleExecutor extends AbstractExecutorService {
        boolean failShutdown;
        boolean failAwait;
        /** Fail with a LinkageError, as a lifecycle callback does once its application's classes are gone. */
        boolean failWithError;
        boolean interruptAwait;
        boolean shutdown;
        int shutdownCalls;
        int awaitCalls;

        @Override
        public void shutdown() {
            shutdownCalls++;
            if (failShutdown) {
                failIfError();
                throw new RejectedExecutionException("expected shutdown failure");
            }
            shutdown = true;
        }

        @Override
        public List<Runnable> shutdownNow() {
            failShutdown = false;
            failAwait = false;
            interruptAwait = false;
            shutdown();
            return List.of();
        }

        @Override
        public boolean isShutdown() {
            return shutdown;
        }

        @Override
        public boolean isTerminated() {
            return shutdown;
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
            awaitCalls++;
            if (interruptAwait) {
                throw new InterruptedException("expected termination interruption");
            }
            if (failAwait) {
                failIfError();
                throw new IllegalStateException("expected await failure: lifecycle managed elsewhere");
            }
            return isTerminated();
        }

        private void failIfError() {
            if (failWithError) {
                throw new NoClassDefFoundError("expected lifecycle failure");
            }
        }

        @Override
        public void execute(Runnable command) {
            if (shutdown) {
                throw new RejectedExecutionException("executor is shut down");
            }
            command.run();
        }
    }

    private static int applicationShutdownHookCount() throws Exception {
        final Class<?> hooksClass = Class.forName("java.lang.ApplicationShutdownHooks");
        final Field hooksField = accessibleField(hooksClass, "hooks");
        synchronized (hooksClass) {
            return ((Map<?, ?>) hooksField.get(null)).size();
        }
    }

    private static WeakReference<ExecutorService> createBusOverUnreferencedExecutorAndDropIt() {
        final ExecutorService executor = new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>());
        EventBus.create("discarded-" + System.nanoTime(), executor);
        return new WeakReference<>(executor);
    }
}
