package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.File;
import java.lang.management.ManagementFactory;
import java.lang.ref.WeakReference;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.AccessControlContext;
import java.security.AccessControlException;
import java.security.AccessController;
import java.security.Permission;
import java.security.Permissions;
import java.security.PrivilegedAction;
import java.security.ProtectionDomain;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.PropertyPermission;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import javax.tools.JavaCompiler;
import javax.tools.ToolProvider;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.util.ThreadMode;

@Tag("unit")
@Timeout(90)
@ResourceLock("eventbus-shutdown-hooks")
public class EventBusExecutorContractTest extends TestBase {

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
    void create_whenBusAndExecutorAreDiscarded_allowsExecutorCollection() throws Exception {
        final WeakReference<ExecutorService> ref = createBusOverUnreferencedExecutorAndDropIt();

        awaitCollected(ref);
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

    @ParameterizedTest(name = "illegalStateFailure={0}")
    @ValueSource(booleans = { true, false })
    void create_whenCallerHasThrowingInheritableThreadLocal_stillTracksExecutor(boolean illegalStateFailure) throws Exception {
        ExecutorService warmup = Executors.newSingleThreadExecutor();
        LifecycleExecutor tracked = new LifecycleExecutor();
        AtomicInteger childValueCalls = new AtomicInteger();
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
            requestContext.set("request");
            try {
                assertDoesNotThrow(() -> EventBus.create("inheriting-caller", tracked));
            } finally {
                requestContext.remove();
            }

            invokeShutdownHook();

            assertEquals(0, childValueCalls.get(), "No application thread-local callback may run under the registry lock");
            assertTrue(tracked.isShutdown(), "The executor must still be tracked for shutdown");
        } finally {
            shutdownAndAwaitTermination(warmup);
            shutdownAndAwaitTermination(tracked);
        }
    }

    @Test
    void create_whenExecutorIsProvided_dispatchesThroughThatExecutor() throws InterruptedException {
        ExecutorService executor = Executors.newSingleThreadExecutor(task -> {
            Thread worker = new Thread(task, "eventbus-custom-executor");
            worker.setDaemon(true);
            return worker;
        });
        try {
            EventBus bus = EventBus.create("custom", executor);
            AtomicReference<Thread> callbackThread = new AtomicReference<>();
            AtomicReference<String> received = new AtomicReference<>();
            CountDownLatch delivered = new CountDownLatch(1);
            Object subscriber = new Object() {
                @Subscribe(threadMode = ThreadMode.THREAD_POOL_EXECUTOR)
                public void onEvent(String event) {
                    received.set(event);
                    callbackThread.set(Thread.currentThread());
                    delivered.countDown();
                }
            };
            bus.register(subscriber);
            bus.post("payload");

            assertTrue(delivered.await(5, TimeUnit.SECONDS), "Custom executor did not deliver the event");
            assertEquals("custom", bus.identifier());
            assertEquals("payload", received.get());
            assertNotSame(Thread.currentThread(), callbackThread.get());
            assertEquals("eventbus-custom-executor", callbackThread.get().getName());
        } finally {
            shutdownAndAwaitTermination(executor);
        }
    }

    @Test
    void create_whenJvmIsAlreadyShuttingDown_keepsDefaultAndCustomExecutorsUsable(@TempDir Path directory) throws Exception {
        List<String> command = new ArrayList<>();
        command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
        command.add("-Xmx128m");
        // The child must dump coverage after the work inside its shutdown hook, not at hook entry.
        ManagementFactory.getRuntimeMXBean()
                .getInputArguments()
                .stream()
                .filter(argument -> argument.startsWith("-javaagent:") && argument.contains("jacoco"))
                .map(argument -> argument + ",dumponexit=false,append=true")
                .forEach(command::add);
        command.add("-cp");
        command.add(System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")));
        command.add(ShutdownProbe.class.getName());
        Path output = directory.resolve("shutdown-probe.log");
        Process process = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(output.toFile()).start();
        try {
            assertTrue(process.waitFor(60, TimeUnit.SECONDS), "Child JVM did not complete shutdown");
            String diagnostics = Files.readString(output);
            assertEquals(0, process.exitValue(), diagnostics);
            assertTrue(diagnostics.lines().anyMatch("EVENTBUS_SHUTDOWN_OK"::equals), diagnostics);
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
                assertTrue(process.waitFor(5, TimeUnit.SECONDS), "Child JVM did not terminate after cancellation");
            }
        }
    }

    @Test
    void shutdown_whenDefaultExecutorHasRunningDelivery_drainsItBeforeExit(@TempDir Path directory) throws Exception {
        assertProbeSucceeds(directory, "EVENTBUS_DEFAULT_DRAIN_OK", DefaultExecutorDrainProbe.class);
    }

    @Test
    void create_whenShutdownHookIsAlreadyRunning_leavesExecutorSuppliedDuringShutdownUsable(@TempDir Path directory) throws Exception {
        assertProbeSucceeds(directory, "EVENTBUS_LATE_EXECUTOR_OK", InstalledHookShutdownProbe.class);
    }

    @ParameterizedTest(name = "hook={0}")
    @ValueSource(strings = { "tracked-executor-hook", "default-executor-hook" })
    void shutdownHook_whenInstalledFromApplicationThread_doesNotPinItsClassLoader(String hook, @TempDir Path directory) throws Exception {
        assertProbeSucceeds(directory, "EVENTBUS_HOOK_LOADER_OK", HookClassLoaderProbe.class, hook);
    }

    @Test
    void post_whenApplicationThreadStartsFirstDefaultWorker_runsWorkerInTopLevelGroup(@TempDir Path directory) throws Exception {
        assertProbeSucceeds(directory, "EVENTBUS_WORKER_GROUP_OK", DefaultWorkerGroupProbe.class);
    }

    @Test
    void create_whenSecurityManagerGuardsSystemGroup_stillUsesTopLevelThreadGroup(@TempDir Path directory) throws Exception {
        // JDK 24 and later refuse to start with a security manager enabled, so this branch runs on JDK 21.
        Path javaHome = securityManagerJavaHome();
        assumeTrue(javaHome != null, "JDK 21 is required to install a security manager");
        assertProbeSucceeds(directory, "EVENTBUS_SECURITY_MANAGER_GROUP_OK", javaHome, List.of("-Djava.security.manager=allow"), true,
                SecurityManagerThreadGroupProbe.class);
    }

    @Test
    void post_whenSecurityManagerIsActive_firstWorkerRetainsOnlyPermissionRestrictions(@TempDir Path directory) throws Exception {
        Path javaHome = securityManagerJavaHome();
        assumeTrue(javaHome != null, "JDK 21-23 is required to install a security manager");
        assertProbeSucceeds(directory, "EVENTBUS_WORKER_PERMISSIONS_OK", javaHome, List.of("-Djava.security.manager=allow"), true,
                WorkerPermissionsProbe.class);
    }

    @ParameterizedTest
    @NullSource
    @EnumSource(value = ThreadMode.class, names = { "DEFAULT", "THREAD_POOL_EXECUTOR" })
    void register_whenThreadModeOverridesAnnotation_usesSelectedExecutorPolicy(ThreadMode override) {
        List<Runnable> queued = new ArrayList<>();
        EventBus bus = EventBus.create("mode-override", queued::add);
        Listener listener = new Listener();
        bus.register(listener, override);

        bus.post("payload");

        assertTrue(override == null || EventBus.isSupportedThreadMode(override));
        assertFalse(EventBus.isSupportedThreadMode(null));
        if (override == ThreadMode.DEFAULT) {
            assertTrue(queued.isEmpty());
            assertEquals("payload", listener.value);
        } else {
            assertNull(listener.value);
            assertEquals(1, queued.size());
            queued.get(0).run();
            assertEquals("payload", listener.value);
        }
    }

    @Test
    void post_whenExecutorRunsInline_deliversOnPostingThread() {
        final EventBus bus = EventBus.create("direct-contract", Runnable::run);
        final Listener listener = new Listener();
        bus.register(listener);
        try {
            bus.post("你好🙂");
            assertSame(Thread.currentThread(), listener.thread);
            assertEquals("你好🙂", listener.value);
        } finally {
            bus.unregister(listener);
        }
    }

    @ParameterizedTest(name = "lambdaSubscriber={0}")
    @ValueSource(booleans = { false, true })
    void post_whenDefaultExecutorIsSelected_usesDaemonNormalPriorityWorker(boolean lambdaSubscriber) throws InterruptedException {
        EventBus bus = EventBus.create();
        CountDownLatch delivered = new CountDownLatch(1);
        AtomicReference<Thread> callbackThread = new AtomicReference<>();
        AtomicReference<String> received = new AtomicReference<>();
        Subscriber<String> callback = event -> {
            received.set(event);
            callbackThread.set(Thread.currentThread());
            delivered.countDown();
        };
        Object subscriber;
        if (lambdaSubscriber) {
            subscriber = callback;
            bus.register(callback, "worker", ThreadMode.THREAD_POOL_EXECUTOR);
        } else {
            subscriber = new Object() {
                @Subscribe(threadMode = ThreadMode.THREAD_POOL_EXECUTOR)
                public void onEvent(String event) {
                    callback.on(event);
                }
            };
            bus.register(subscriber, "worker");
        }
        bus.post("worker", "daemon-check \u03bb");

        assertTrue(delivered.await(5, TimeUnit.SECONDS), "Default executor did not deliver the event");
        Thread worker = callbackThread.get();
        assertNotNull(worker);
        assertNotSame(Thread.currentThread(), worker);
        assertTrue(worker.isDaemon(), "Default executor worker must be a daemon: " + worker.getName());
        assertEquals(Thread.NORM_PRIORITY, worker.getPriority());
        assertEquals("daemon-check \u03bb", received.get());
        bus.unregister(subscriber);
    }

    @Test
    void post_whenDefaultBusUsesMixedModes_honorsEachHandlerMode() throws InterruptedException {
        final EventBus bus = EventBus.getDefault();
        final CountDownLatch latch = new CountDownLatch(1);
        final AtomicReference<Thread> asyncThread = new AtomicReference<>();
        final AtomicReference<Thread> syncThread = new AtomicReference<>();
        final Object subscriber = new Object() {
            @Subscribe(threadMode = ThreadMode.THREAD_POOL_EXECUTOR, eventId = "daemon-async")
            public void onAsync(String event) {
                asyncThread.set(Thread.currentThread());
                latch.countDown();
            }

            @Subscribe(eventId = "daemon-sync")
            public void onSync(String event) {
                syncThread.set(Thread.currentThread());
            }
        };

        try {
            bus.register(subscriber);
            bus.post("daemon-sync", "s");
            bus.post("daemon-async", "a");

            assertTrue(latch.await(5, TimeUnit.SECONDS));
            assertTrue(asyncThread.get().isDaemon());
            // Regression guard: DEFAULT mode is unaffected by the executor change.
            assertEquals(Thread.currentThread(), syncThread.get());
        } finally {
            bus.unregister(subscriber);
        }
    }

    @Test
    void shutdown_whenExecutorHasAcceptedCallbacks_completesThemAndTerminatesExecutor() throws Exception {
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

    @ParameterizedTest(name = "error={0}")
    @ValueSource(booleans = { false, true })
    void shutdown_whenOneExecutorThrows_continuesShuttingDownAndAwaitingOthers(boolean error) throws InterruptedException {
        LifecycleExecutor failing = new LifecycleExecutor();
        LifecycleExecutor healthy = new LifecycleExecutor();
        failing.failShutdown = true;
        failing.failWithError = error;
        EventBus.create("failing-shutdown", failing);
        EventBus.create("healthy-shutdown", healthy);
        try {
            assertDoesNotThrow(EventBusExecutorContractTest::invokeShutdownHook);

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
    void shutdown_whenAwaitIsInterrupted_restoresInterruptAfterShuttingDownEveryExecutor() throws Exception {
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
        } finally {
            Thread.interrupted();
            shutdownAndAwaitTermination(interrupted);
            shutdownAndAwaitTermination(healthy);
        }
    }

    @ParameterizedTest(name = "error={0}")
    @ValueSource(booleans = { false, true })
    void shutdown_whenAwaitTerminationThrows_stillAwaitsOtherExecutors(boolean error) throws InterruptedException {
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
            assertDoesNotThrow(EventBusExecutorContractTest::invokeShutdownHook);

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

    @Test
    void post_whenWorkerIsCreatedFromNonNormalPriority_normalizesPriority() throws Exception {
        Method factory = EventBus.class.getDeclaredMethod("newDefaultWorker", Runnable.class);
        factory.setAccessible(true);
        AtomicReference<Thread> created = new AtomicReference<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread creator = new Thread(() -> {
            int original = Thread.currentThread().getPriority();
            Thread.currentThread().setPriority(Thread.MAX_PRIORITY);
            try {
                if (Thread.currentThread().getPriority() == Thread.NORM_PRIORITY) {
                    throw new AssertionError("The creating thread kept normal priority, so the factory branch cannot be observed");
                }
                Thread worker = (Thread) factory.invoke(null, (Runnable) () -> {
                });
                created.set(worker);
            } catch (Throwable error) {
                failure.set(error);
            } finally {
                Thread.currentThread().setPriority(original);
            }
        }, "eventbus-priority-creator");
        creator.setPriority(Thread.MAX_PRIORITY);
        creator.start();
        creator.join(5000);

        assertNull(failure.get());
        Thread worker = created.get();
        assertNotNull(worker);
        assertFalse(worker.isAlive(), "The factory must be observable without starting a pool worker");
        assertTrue(worker.isDaemon());
        assertTrue(worker.getName().startsWith("EventBus-worker-"), worker.getName());
        assertEquals(Thread.NORM_PRIORITY, worker.getPriority());
    }

    @Test
    void defaultWorker_whenCreatedByApplicationThread_doesNotInheritRequestContext() throws Exception {
        Method factory = EventBus.class.getDeclaredMethod("newDefaultWorker", Runnable.class);
        factory.setAccessible(true);
        InheritableThreadLocal<Object> request = new InheritableThreadLocal<>() {
            @Override
            protected Object childValue(Object parentValue) {
                throw new IllegalStateException("Copying this request into a shared worker would abort submission");
            }
        };
        ClassLoader original = Thread.currentThread().getContextClassLoader();
        try {
            Thread.currentThread().setContextClassLoader(new ClassLoader(original) {
            });
            request.set(new Object());
            Thread worker = (Thread) factory.invoke(null, (Runnable) () -> {
            });
            assertSame(ClassLoader.getSystemClassLoader(), worker.getContextClassLoader());
        } finally {
            request.remove();
            Thread.currentThread().setContextClassLoader(original);
        }
    }

    @ParameterizedTest(name = "alreadyTracked={0}")
    @ValueSource(booleans = { false, true })
    void create_whenTrackedExecutorWasCollected_dropsClearedReference(boolean alreadyTracked) throws Exception {
        Field registry = EventBus.class.getDeclaredField("HOOKED_EXECUTORS");
        registry.setAccessible(true);
        @SuppressWarnings("unchecked")
        List<WeakReference<ExecutorService>> hooked = (List<WeakReference<ExecutorService>>) registry.get(null);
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
        assertProbeSucceeds(directory, "EVENTBUS_REGISTRY_CAPACITY_OK", List.of("--add-opens", "java.base/java.util=ALL-UNNAMED"), RegistryCapacityProbe.class);
    }

    /** Needs its own JVM because only the length of the list's internal array shows whether it was trimmed. */
    public static final class RegistryCapacityProbe {
        public static void main(String[] args) throws Exception {
            Field registry = EventBus.class.getDeclaredField("HOOKED_EXECUTORS");
            registry.setAccessible(true);
            @SuppressWarnings("unchecked")
            List<WeakReference<ExecutorService>> hooked = (List<WeakReference<ExecutorService>>) registry.get(null);
            Field array = ArrayList.class.getDeclaredField("elementData");
            array.setAccessible(true);
            ExecutorService survivor = Executors.newFixedThreadPool(1);
            EventBus.create("survivor", survivor);
            Object before;
            synchronized (hooked) {
                hooked.add(new WeakReference<>(null));
                before = array.get(hooked);
            }
            ExecutorService next = Executors.newFixedThreadPool(1);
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
            java.lang.ref.Reference.reachabilityFence(survivor);
            java.lang.ref.Reference.reachabilityFence(next);
        }
    }

    @Test
    void create_whenExecutorIsCommonPool_doesNotTrackIt() throws Exception {
        Field registry = EventBus.class.getDeclaredField("HOOKED_EXECUTORS");
        registry.setAccessible(true);
        @SuppressWarnings("unchecked")
        List<WeakReference<ExecutorService>> hooked = (List<WeakReference<ExecutorService>>) registry.get(null);

        // Tracking it would make the shutdown hook await quiescence of the whole common pool at exit.
        EventBus.create("common-pool", ForkJoinPool.commonPool());

        synchronized (hooked) {
            assertTrue(hooked.stream().noneMatch(ref -> ref.get() == ForkJoinPool.commonPool()));
        }
    }

    @Test
    void post_whenOnlySynchronousDeliveryIsUsed_installsNoDefaultExecutorHook(@TempDir Path directory) throws Exception {
        assertProbeSucceeds(directory, "EVENTBUS_LAZY_DEFAULT_HOOK_OK", Path.of(System.getProperty("java.home")),
                List.of("--add-opens", "java.base/java.lang=ALL-UNNAMED"), true, LazyDefaultHookProbe.class);
    }

    @Test
    void create_whenSecurityManagerDeniesShutdownHooks_keepsBusUsable(@TempDir Path directory) throws Exception {
        // JDK 24 and later refuse to start with a security manager enabled, so this branch runs on JDK 21.
        Path javaHome = securityManagerJavaHome();
        assumeTrue(javaHome != null, "JDK 21 is required to install a security manager");
        assertProbeSucceeds(directory, "EVENTBUS_SHUTDOWN_HOOKS_DENIED_OK", javaHome, List.of("-Djava.security.manager=allow"), true,
                ShutdownHooksDeniedProbe.class);
    }

    @Test
    void register_whenHandlerCannotBeMadeAccessible_reportsFirstFailureWithFallbackSuppressed(@TempDir Path directory) throws Exception {
        // A security manager denying suppressAccessChecks makes both setAccessible attempts fail without JPMS setup.
        Path javaHome = securityManagerJavaHome();
        assumeTrue(javaHome != null, "JDK 21 is required to install a security manager");
        assertProbeSucceeds(directory, "EVENTBUS_ACCESS_FAILURE_OK", javaHome, List.of("-Djava.security.manager=allow"), true, AccessChecksDeniedProbe.class);
    }

    @Test
    void shutdownProbe_whenRun_leavesProbeUnstarted() throws Exception {
        Method probeMethod = EventBus.class.getDeclaredMethod("shutdownProbe");
        probeMethod.setAccessible(true);
        Field registryField = EventBus.class.getDeclaredField("HOOKED_EXECUTORS");
        registryField.setAccessible(true);
        Thread probe;
        synchronized (registryField.get(null)) {
            probe = (Thread) probeMethod.invoke(null);
        }
        assertEquals(Thread.State.NEW, probe.getState());
        Field holderField = Thread.class.getDeclaredField("holder");
        holderField.setAccessible(true);
        Object holder = holderField.get(probe);
        Field taskField = holder.getClass().getDeclaredField("task");
        taskField.setAccessible(true);
        Runnable task = (Runnable) taskField.get(holder);

        assertDoesNotThrow(task::run);

        assertEquals(Thread.State.NEW, probe.getState(), "The probe body must not start the thread removeShutdownHook depends on");
        assertFalse(Runtime.getRuntime().removeShutdownHook(probe), "The probe is a detector, not a registered hook");
    }

    @Test
    void topLevelThreadGroup_whenCallerIsOutsideMainGroup_returnsDocumentedGroup() throws Exception {
        Method topLevel = EventBus.class.getDeclaredMethod("topLevelThreadGroup");
        topLevel.setAccessible(true);
        ThreadGroup fromTestThread = (ThreadGroup) topLevel.invoke(null);
        ThreadGroup system = fromTestThread;
        while (system.getParent() != null) {
            system = system.getParent();
        }
        assertNotSame(system, fromTestThread);

        AtomicReference<ThreadGroup> fromSystem = new AtomicReference<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread inSystem = new Thread(system, () -> invokeTopLevel(topLevel, fromSystem, failure), "eventbus-system-group");
        inSystem.start();
        inSystem.join(5000);
        assertNull(failure.get());
        assertSame(fromTestThread, fromSystem.get(), "A caller in the system group must resolve to a regular child group below system");

        ThreadGroup nested = new ThreadGroup(fromTestThread, "eventbus-nested");
        ThreadGroup deeper = new ThreadGroup(nested, "eventbus-deeper");
        AtomicReference<ThreadGroup> fromDeeper = new AtomicReference<>();
        Thread inDeeper = new Thread(deeper, () -> invokeTopLevel(topLevel, fromDeeper, failure), "eventbus-deeper-caller");
        inDeeper.start();
        inDeeper.join(5000);
        assertNull(failure.get());
        assertSame(fromTestThread, fromDeeper.get(), "The walk must climb to the group directly under the system group");
    }

    @Test
    void shutdown_whenDefaultExecutorAwaitIsInterrupted_preservesInterrupt(@TempDir Path directory) throws Exception {
        assertProbeSucceeds(directory, "EVENTBUS_DEFAULT_INTERRUPT_OK", Path.of(System.getProperty("java.home")),
                List.of("--add-opens", "java.base/java.lang=ALL-UNNAMED"), true, DefaultExecutorInterruptProbe.class);
    }

    @Test
    void create_whenVendorReportsAndroid_usesAndroidThreadPool(@TempDir Path directory) throws Exception {
        Path classes = Files.createDirectories(directory.resolve("classes"));
        Path source = Files.createDirectories(directory.resolve("src/android/os")).resolve("AsyncTask.java");
        Files.writeString(source, """
                package android.os;
                import java.util.concurrent.Executor;
                import java.util.concurrent.Executors;
                public class AsyncTask {
                    public static final Executor SERIAL_EXECUTOR = Runnable::run;
                    public static final Executor THREAD_POOL_EXECUTOR = Executors.newFixedThreadPool(2, runnable -> {
                        Thread thread = new Thread(runnable, "android-stub-worker");
                        thread.setDaemon(true);
                        return thread;
                    });
                }
                """);
        JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
        assertNotNull(compiler, "This test requires a JDK");
        assertEquals(0, compiler.run(null, null, null, "-d", classes.toString(), source.toString()));

        assertProbeSucceeds(directory, "EVENTBUS_ANDROID_EXECUTOR_OK", Path.of(System.getProperty("java.home")), List.of(), true, classes,
                AndroidVendorProbe.class);
    }

    public static class Listener {
        Thread thread;
        String value;

        @Subscribe(threadMode = ThreadMode.THREAD_POOL_EXECUTOR)
        public void receive(String event) {
            thread = Thread.currentThread();
            value = event;
        }
    }

    /** Loads EventBus for the first time inside a real shutdown hook in a separate JVM. */
    public static final class ShutdownProbe {
        public static void main(String[] args) throws ClassNotFoundException {
            // Initialize the common utility runtime before shutdown; only EventBus is loaded late.
            Class.forName("com.landawn.abacus.util.N");
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                try {
                    verifyDispatch(EventBus.create(), true);
                    ExecutorService custom = Executors.newSingleThreadExecutor();
                    try {
                        verifyDispatch(EventBus.create("during-shutdown", custom), false);
                    } finally {
                        custom.shutdownNow();
                        if (!custom.awaitTermination(5, TimeUnit.SECONDS)) {
                            throw new AssertionError("Custom executor did not terminate");
                        }
                    }
                    dumpCoverageIfEnabled();
                    System.out.println("EVENTBUS_SHUTDOWN_OK");
                } catch (Throwable failure) {
                    failure.printStackTrace();
                }
            }, "eventbus-shutdown-probe"));
        }

        private static void verifyDispatch(EventBus bus, boolean requireDaemon) throws InterruptedException {
            CountDownLatch delivered = new CountDownLatch(1);
            AtomicReference<Thread> worker = new AtomicReference<>();
            AtomicReference<String> received = new AtomicReference<>();
            Subscriber<String> subscriber = event -> {
                worker.set(Thread.currentThread());
                received.set(event);
                delivered.countDown();
            };
            bus.register(subscriber, "shutdown", ThreadMode.THREAD_POOL_EXECUTOR);
            bus.post("shutdown", "accepted during shutdown");
            if (!delivered.await(5, TimeUnit.SECONDS)) {
                throw new AssertionError("Event was not delivered during shutdown");
            }
            if (!"accepted during shutdown".equals(received.get()) || worker.get() == Thread.currentThread()) {
                throw new AssertionError("Incorrect asynchronous delivery during shutdown");
            }
            if (requireDaemon && !worker.get().isDaemon()) {
                throw new AssertionError("Fallback default executor must use daemon threads");
            }
        }

        private static void dumpCoverageIfEnabled() throws ReflectiveOperationException {
            final Class<?> runtime;
            try {
                runtime = Class.forName("org.jacoco.agent.rt.RT");
            } catch (ClassNotFoundException noCoverageAgent) {
                return;
            }
            Object agent = runtime.getMethod("getAgent").invoke(null);
            Class.forName("org.jacoco.agent.rt.IAgent").getMethod("dump", boolean.class).invoke(agent, false);
        }
    }

    /**
     * Exits while a default-executor delivery is still running. Its worker is a daemon thread, so only the default
     * executor's shutdown hook keeps the JVM alive long enough for the delivery to finish and print the marker.
     */
    public static final class DefaultExecutorDrainProbe {
        public static void main(String[] args) throws InterruptedException {
            CountDownLatch started = new CountDownLatch(1);
            Subscriber<String> slow = event -> {
                started.countDown();
                try {
                    TimeUnit.MILLISECONDS.sleep(500);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
                System.out.println("EVENTBUS_DEFAULT_DRAIN_OK");
            };
            EventBus.create().register(slow, "drain", ThreadMode.THREAD_POOL_EXECUTOR).post("drain", "accepted before exit");
            if (!started.await(5, TimeUnit.SECONDS)) {
                throw new AssertionError("Delivery did not start");
            }
            System.exit(0);
        }
    }

    /**
     * Installs the EventBus hook normally, then supplies a new executor service while the JVM is shutting down and
     * before that hook has snapshotted its registry (forced by holding the registry monitor until the hook blocks on it).
     */
    public static final class InstalledHookShutdownProbe {
        public static void main(String[] args) throws Exception {
            ExecutorService appExecutor = Executors.newSingleThreadExecutor(InstalledHookShutdownProbe::daemon);
            EventBus.create("installs-hook", appExecutor);
            java.lang.reflect.Field registry = EventBus.class.getDeclaredField("HOOKED_EXECUTORS");
            registry.setAccessible(true);
            Object registryMonitor = registry.get(null);
            ExecutorService lateExecutor = Executors.newSingleThreadExecutor(InstalledHookShutdownProbe::daemon);
            AtomicReference<Thread> eventBusHook = new AtomicReference<>();
            AtomicReference<Throwable> failure = new AtomicReference<>();
            CountDownLatch holdingMonitor = new CountDownLatch(1);
            Thread lateCreator = new Thread(() -> {
                try {
                    synchronized (registryMonitor) {
                        holdingMonitor.countDown();
                        Thread hook = awaitThread("EventBus-shutdown");
                        eventBusHook.set(hook);
                        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                        while (hook.getState() != Thread.State.BLOCKED) {
                            if (System.nanoTime() > deadline) {
                                throw new AssertionError("EventBus hook never blocked on its registry");
                            }
                            Thread.onSpinWait();
                        }
                        EventBus.create("created-during-shutdown", lateExecutor);
                    }
                } catch (Throwable t) {
                    failure.set(t);
                }
            }, "late-creator");
            lateCreator.setDaemon(true);
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                try {
                    lateCreator.join(5000);
                    Thread hook = eventBusHook.get();
                    if (hook != null) {
                        hook.join(5000);
                    }
                    if (failure.get() != null) {
                        failure.get().printStackTrace();
                    } else if (lateExecutor.isShutdown()) {
                        System.out.println("Executor supplied during shutdown was shut down by the EventBus hook");
                    } else {
                        System.out.println("EVENTBUS_LATE_EXECUTOR_OK");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }, "late-executor-observer"));
            lateCreator.start();
            holdingMonitor.await();
            System.exit(0);
        }

        private static Thread awaitThread(String name) {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (System.nanoTime() < deadline) {
                for (Thread thread : Thread.getAllStackTraces().keySet()) {
                    if (name.equals(thread.getName())) {
                        return thread;
                    }
                }
                Thread.onSpinWait();
            }
            throw new AssertionError("Thread not found: " + name);
        }

        private static Thread daemon(Runnable task) {
            Thread thread = new Thread(task);
            thread.setDaemon(true);
            return thread;
        }
    }

    /**
     * Installs one of EventBus's process-wide hooks from a thread whose context class loader, inheritable
     * thread-local and thread group (an instance of a {@code ThreadGroup} subclass) belong to a discarded
     * "application", with a class defined by that application's loader on the stack (its protection domain is what
     * JDK 21-23 threads capture), then checks that nothing EventBus keeps retains that loader.
     */
    public static final class HookClassLoaderProbe {
        private static final InheritableThreadLocal<Object> REQUEST_CONTEXT = new InheritableThreadLocal<>();

        public static void main(String[] args) throws Exception {
            boolean defaultExecutorHook = "default-executor-hook".equals(args[0]);
            // Initialize the common utility runtime on the main thread; only the hook under test is installed by the application.
            Class.forName("com.landawn.abacus.util.N");
            if (!defaultExecutorHook) {
                EventBus.getDefault();
            }
            WeakReference<ClassLoader> applicationLoader = runApplication(defaultExecutorHook);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (applicationLoader.get() != null && System.nanoTime() < deadline) {
                System.gc();
                TimeUnit.MILLISECONDS.sleep(20);
            }
            System.out.println(applicationLoader.get() == null ? "EVENTBUS_HOOK_LOADER_OK" : "Application class loader is still retained");
        }

        private static WeakReference<ClassLoader> runApplication(boolean defaultExecutorHook) throws Exception {
            ApplicationLoader loader = new ApplicationLoader(HookClassLoaderProbe.class.getClassLoader());
            Method applicationEntry = loader.defineFromClassPath(ApplicationCode.class).getMethod("run", boolean.class, ExecutorService.class);
            ThreadGroup applicationGroup = (ThreadGroup) loader.defineFromClassPath(ApplicationThreadGroup.class)
                    .getConstructor(String.class)
                    .newInstance("application");
            Object requestScoped = new Object[] { loader };
            ExecutorService executor = Executors.newSingleThreadExecutor();
            AtomicReference<Throwable> failure = new AtomicReference<>();
            Thread applicationThread = new Thread(applicationGroup, () -> {
                try {
                    REQUEST_CONTEXT.set(requestScoped);
                    applicationEntry.invoke(null, defaultExecutorHook, executor);
                } catch (Throwable t) {
                    failure.set(t);
                } finally {
                    REQUEST_CONTEXT.remove();
                }
            }, "application-thread");
            applicationThread.setContextClassLoader(loader);
            applicationThread.start();
            applicationThread.join(5000);
            executor.shutdownNow();
            if (!executor.awaitTermination(5, TimeUnit.SECONDS) || failure.get() != null) {
                throw new AssertionError("Application thread failed", failure.get());
            }
            return new WeakReference<>(loader);
        }
    }

    /**
     * Checks that the default executor waits for the first asynchronous submission before installing
     * its shutdown hook. The hook keeps the library's class loader reachable until exit.
     */
    public static final class LazyDefaultHookProbe {
        public static void main(String[] args) throws Exception {
            List<String> received = new ArrayList<>();
            Subscriber<String> inline = received::add;
            EventBus.getDefault().register(inline, "sync").post("sync", "inline");
            if (!received.equals(List.of("inline")) || hasShutdownHook("EventBus-default-executor-shutdown")) {
                System.out.println("Synchronous delivery installed the default-executor hook: " + received);
                return;
            }
            CountDownLatch delivered = new CountDownLatch(1);
            Subscriber<String> async = event -> delivered.countDown();
            EventBus.getDefault().register(async, "async", ThreadMode.THREAD_POOL_EXECUTOR).post("async", "queued");
            if (!delivered.await(5, TimeUnit.SECONDS)) {
                System.out.println("Asynchronous event was not delivered");
            } else if (!hasShutdownHook("EventBus-default-executor-shutdown")) {
                System.out.println("The first default submission did not install the default-executor hook");
            } else {
                dumpCoverageIfEnabled();
                System.out.println("EVENTBUS_LAZY_DEFAULT_HOOK_OK");
            }
        }
    }

    /**
     * Initializes EventBus under a security manager that denies {@code RuntimePermission("shutdownHooks")}. Without a
     * hook, asynchronous delivery and custom executors must still work instead of failing class initialization.
     */
    public static final class ShutdownHooksDeniedProbe {
        @SuppressWarnings("removal")
        public static void main(String[] args) throws Exception {
            // Initialize the common utility and logging runtimes first: they may register shutdown hooks of their own.
            Class.forName("com.landawn.abacus.util.N");
            com.landawn.abacus.logging.LoggerFactory.getLogger(ShutdownHooksDeniedProbe.class);
            System.setSecurityManager(new SecurityManager() {
                @Override
                public void checkPermission(java.security.Permission permission) {
                    if (permission instanceof RuntimePermission && "shutdownHooks".equals(permission.getName())) {
                        throw new SecurityException("expected: shutdown hooks are denied");
                    }
                }

                @Override
                public void checkPermission(java.security.Permission permission, Object context) {
                    checkPermission(permission);
                }
            });
            CountDownLatch delivered = new CountDownLatch(1);
            Subscriber<String> async = event -> delivered.countDown();
            EventBus.getDefault().register(async, "async", ThreadMode.THREAD_POOL_EXECUTOR).post("async", "queued");
            if (!delivered.await(5, TimeUnit.SECONDS)) {
                System.out.println("Asynchronous event was not delivered without a default-executor hook");
                return;
            }
            ExecutorService executor = Executors.newSingleThreadExecutor(task -> {
                Thread thread = new Thread(task);
                thread.setDaemon(true);
                return thread;
            });
            EventBus.create("hooks-denied", executor);
            java.lang.reflect.Field registry = EventBus.class.getDeclaredField("HOOKED_EXECUTORS");
            registry.setAccessible(true);
            List<?> hooked = (List<?>) registry.get(null);
            synchronized (hooked) {
                if (hooked.stream().anyMatch(ref -> ((WeakReference<?>) ref).get() == executor)) {
                    System.out.println("Executor was tracked although no shutdown hook could be registered");
                    return;
                }
            }
            dumpCoverageIfEnabled();
            System.out.println("EVENTBUS_SHUTDOWN_HOOKS_DENIED_OK");
        }
    }

    /**
     * Registers a subscriber while a security manager denies {@code suppressAccessChecks}, so both the direct and
     * the abacus-common {@code setAccessible} attempts fail: the first failure must propagate with the second suppressed.
     */
    public static final class AccessChecksDeniedProbe {
        @SuppressWarnings("removal")
        public static void main(String[] args) throws Exception {
            Class.forName("com.landawn.abacus.util.N");
            com.landawn.abacus.logging.LoggerFactory.getLogger(AccessChecksDeniedProbe.class);
            EventBus bus = EventBus.create();
            System.setSecurityManager(new SecurityManager() {
                @Override
                public void checkPermission(java.security.Permission permission) {
                    if (permission instanceof java.lang.reflect.ReflectPermission && "suppressAccessChecks".equals(permission.getName())
                            && calledByEventBusOrClassUtil()) {
                        throw new SecurityException("expected: access checks cannot be suppressed");
                    }
                }

                /** Denies only those library calls: the JDK itself suppresses access checks while parsing annotations. */
                private boolean calledByEventBusOrClassUtil() {
                    return StackWalker.getInstance()
                            .walk(frames -> frames.map(StackWalker.StackFrame::getClassName)
                                    .dropWhile(name -> !name.equals("java.lang.reflect.AccessibleObject"))
                                    .dropWhile(name -> name.startsWith("java.lang.reflect."))
                                    .findFirst()
                                    .map(name -> name.startsWith(EventBus.class.getName()) || name.equals("com.landawn.abacus.util.ClassUtil"))
                                    .orElse(false));
                }

                @Override
                public void checkPermission(java.security.Permission permission, Object context) {
                    checkPermission(permission);
                }
            });
            try {
                // Public exported handlers work without suppressAccessChecks.
                bus.register(new PublicAccessibleSubscriber());
                bus.post("ok");
                bus.register(new AccessDeniedSubscriber());
                System.out.println("Registration succeeded although the handler could not be made accessible");
            } catch (SecurityException e) {
                Throwable[] suppressed = e.getSuppressed();
                if (suppressed.length == 1 && suppressed[0] instanceof SecurityException && suppressed[0] != e) {
                    dumpCoverageIfEnabled();
                    System.out.println("EVENTBUS_ACCESS_FAILURE_OK");
                } else {
                    System.out.println("Fallback failure was not suppressed: " + java.util.Arrays.toString(suppressed));
                }
            }
        }
    }

    public static final class PublicAccessibleSubscriber {
        @Subscribe
        public void onEvent(String event) {
        }
    }

    static final class AccessDeniedSubscriber {
        @Subscribe
        public void onEvent(String event) {
        }
    }

    /**
     * Starts the first default-executor worker from a thread in an application's own group: the worker must still
     * join the top-level group rather than the group of whichever thread happened to post first.
     */
    public static final class DefaultWorkerGroupProbe {
        public static void main(String[] args) throws Exception {
            System.out.println(describeFirstWorkerGroup(Thread.currentThread().getThreadGroup()));
        }

        static String describeFirstWorkerGroup(ThreadGroup expected) throws InterruptedException {
            EventBus bus = EventBus.create();
            AtomicReference<ThreadGroup> workerGroup = new AtomicReference<>();
            CountDownLatch delivered = new CountDownLatch(1);
            Subscriber<String> recorder = event -> {
                workerGroup.set(Thread.currentThread().getThreadGroup());
                delivered.countDown();
            };
            bus.register(recorder, "group", ThreadMode.THREAD_POOL_EXECUTOR);
            // In a fresh JVM no default worker exists yet, so this post creates one from the application thread.
            Thread poster = new Thread(new ThreadGroup("application"), () -> bus.post("group", "first"), "application-poster");
            poster.start();
            poster.join(5000);
            if (!delivered.await(5, TimeUnit.SECONDS)) {
                return "Event was not delivered";
            }
            return workerGroup.get() == expected ? "EVENTBUS_WORKER_GROUP_OK" : "Worker joined group " + workerGroup.get().getName();
        }
    }

    /**
     * Initializes EventBus on an application-group thread under a security manager that, like the default one
     * without {@code modifyThreadGroup}, guards only the system group; hooks and workers must still use "main".
     */
    public static final class SecurityManagerThreadGroupProbe {
        @SuppressWarnings("removal")
        public static void main(String[] args) throws Exception {
            Class.forName("com.landawn.abacus.util.N"); // initialize the common utility runtime before the security manager
            ThreadGroup main = Thread.currentThread().getThreadGroup();
            System.setSecurityManager(new SecurityManager() {
                @Override
                public void checkPermission(java.security.Permission permission) {
                    if (permission instanceof RuntimePermission && "modifyThreadGroup".equals(permission.getName())) {
                        throw new SecurityException("expected: the system thread group is guarded");
                    }
                }

                @Override
                public void checkPermission(java.security.Permission permission, Object context) {
                    checkPermission(permission);
                }
            });
            AtomicReference<String> workerResult = new AtomicReference<>();
            AtomicReference<Throwable> failure = new AtomicReference<>();
            // EventBus is first initialized, and its first default worker started, on this application-group thread.
            Thread application = new Thread(new ThreadGroup("application"), () -> {
                try {
                    workerResult.set(DefaultWorkerGroupProbe.describeFirstWorkerGroup(main));
                } catch (Throwable t) {
                    failure.set(t);
                }
            }, "application-initializer");
            application.start();
            application.join(10000);
            if (failure.get() != null) {
                failure.get().printStackTrace();
                return;
            }
            // The application thread above sits one level under main, so its walk hits the parent-access denial.
            // This call sits in main itself, directly under the system group, so the first getParent() is denied.
            java.lang.reflect.Method topLevel = EventBus.class.getDeclaredMethod("topLevelThreadGroup");
            topLevel.setAccessible(true);
            if (topLevel.invoke(null) != main) {
                System.out.println("Caller in the main group resolved a different group");
                return;
            }
            java.lang.reflect.Method probeMethod = EventBus.class.getDeclaredMethod("shutdownProbe");
            probeMethod.setAccessible(true);
            java.lang.reflect.Field registryField = EventBus.class.getDeclaredField("HOOKED_EXECUTORS");
            registryField.setAccessible(true);
            Thread probeThread;
            synchronized (registryField.get(null)) {
                probeThread = (Thread) probeMethod.invoke(null);
            }
            ThreadGroup hookGroup = probeThread.getThreadGroup();
            if (hookGroup != main) {
                System.out.println("Hook thread joined group " + hookGroup.getName());
            } else if (!"EVENTBUS_WORKER_GROUP_OK".equals(workerResult.get())) {
                System.out.println(workerResult.get());
            } else {
                dumpCoverageIfEnabled();
                System.out.println("EVENTBUS_SECURITY_MANAGER_GROUP_OK");
            }
        }
    }

    /** Verifies per-task ACC isolation on shared default workers: guaranteed reuse with no escalation or contamination. */
    @SuppressWarnings("removal")
    public static final class WorkerPermissionsProbe {
        private static final Permission READ_VERSION = new PropertyPermission("java.version", "read");

        public static void main(String[] args) throws Exception {
            EventBus bus = EventBus.create();
            InheritableThreadLocal<String> request = new InheritableThreadLocal<>();
            int poolSize = Math.max(8, Runtime.getRuntime().availableProcessors());
            CountDownLatch allUnrestrictedStarted = new CountDownLatch(poolSize);
            CountDownLatch releaseUnrestricted = new CountDownLatch(1);
            CountDownLatch unrestrictedDone = new CountDownLatch(poolSize);
            CountDownLatch allRestrictedStarted = new CountDownLatch(poolSize);
            CountDownLatch releaseRestricted = new CountDownLatch(1);
            CountDownLatch restrictedDone = new CountDownLatch(poolSize);
            CountDownLatch allFollowUpStarted = new CountDownLatch(poolSize);
            CountDownLatch releaseFollowUp = new CountDownLatch(1);
            CountDownLatch followUpDone = new CountDownLatch(poolSize);
            java.util.Set<Thread> unrestrictedWorkers = java.util.concurrent.ConcurrentHashMap.newKeySet();
            java.util.Set<Thread> restrictedWorkers = java.util.concurrent.ConcurrentHashMap.newKeySet();
            java.util.Set<Thread> followUpWorkers = java.util.concurrent.ConcurrentHashMap.newKeySet();
            AtomicReference<String> failure = new AtomicReference<>();

            Subscriber<String> listener = event -> {
                Thread worker = Thread.currentThread();
                if (request.get() != null || worker.getContextClassLoader() != ClassLoader.getSystemClassLoader()) {
                    failure.compareAndSet(null, "The worker inherited the application context");
                }
                if ("unrestricted-warmup".equals(event)) {
                    if (!canReadVersion()) {
                        failure.compareAndSet(null, "Unrestricted warmup task lost permission");
                    }
                    unrestrictedWorkers.add(worker);
                    allUnrestrictedStarted.countDown();
                    try {
                        if (!releaseUnrestricted.await(5, TimeUnit.SECONDS)) {
                            failure.compareAndSet(null, "Timed out waiting to release warmup workers");
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        failure.compareAndSet(null, "Warmup worker interrupted");
                    } finally {
                        unrestrictedDone.countDown();
                    }
                } else if ("restricted".equals(event)) {
                    if (canReadVersion()) {
                        failure.compareAndSet(null, "Restricted post escalated to a privileged worker's permissions");
                    }
                    restrictedWorkers.add(worker);
                    allRestrictedStarted.countDown();
                    try {
                        if (!releaseRestricted.await(5, TimeUnit.SECONDS)) {
                            failure.compareAndSet(null, "Timed out waiting to release restricted workers");
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        failure.compareAndSet(null, "Restricted worker interrupted");
                    } finally {
                        restrictedDone.countDown();
                    }
                } else if ("unrestricted-after".equals(event)) {
                    if (!canReadVersion()) {
                        failure.compareAndSet(null, "Unrestricted post lost permission on a reused worker");
                    }
                    followUpWorkers.add(worker);
                    allFollowUpStarted.countDown();
                    try {
                        if (!releaseFollowUp.await(5, TimeUnit.SECONDS)) {
                            failure.compareAndSet(null, "Timed out waiting to release follow-up workers");
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        failure.compareAndSet(null, "Follow-up worker interrupted");
                    } finally {
                        followUpDone.countDown();
                    }
                }
            };
            bus.register(listener, "probe", ThreadMode.THREAD_POOL_EXECUTOR);
            System.setSecurityManager(new SecurityManager() {
                @Override
                public void checkPermission(Permission permission) {
                    if (READ_VERSION.equals(permission)) {
                        AccessController.checkPermission(permission);
                    }
                }
            });
            if (!canReadVersion()) {
                throw new AssertionError("The unrestricted application must have the test permission");
            }
            Thread.currentThread().setContextClassLoader(new ClassLoader() {
            });
            request.set("request");

            // 1. Spawn all core workers simultaneously under the unrestricted context so subsequent posts must reuse them.
            for (int i = 0; i < poolSize; i++) {
                bus.post("probe", "unrestricted-warmup");
            }
            if (!allUnrestrictedStarted.await(5, TimeUnit.SECONDS)) {
                throw new AssertionError("Core workers did not all start during unrestricted warmup");
            }
            releaseUnrestricted.countDown();
            if (!unrestrictedDone.await(5, TimeUnit.SECONDS)) {
                throw new AssertionError("Warmup tasks did not complete");
            }

            // 2. Hold all poolSize restricted tasks concurrently so every warmup worker must run a restricted task.
            AccessControlContext restricted = new AccessControlContext(new ProtectionDomain[] { new ProtectionDomain(null, new Permissions()) });
            AccessController.doPrivileged((PrivilegedAction<Void>) () -> {
                if (canReadVersion()) {
                    throw new AssertionError("The posting context must lack the test permission");
                }
                for (int i = 0; i < poolSize; i++) {
                    bus.post("probe", "restricted");
                }
                return null;
            }, restricted);
            if (!allRestrictedStarted.await(5, TimeUnit.SECONDS)) {
                throw new AssertionError("Core workers did not all run restricted tasks");
            }
            releaseRestricted.countDown();
            if (!restrictedDone.await(5, TimeUnit.SECONDS)) {
                throw new AssertionError("The worker did not deliver restricted events");
            }
            if (!restrictedWorkers.equals(unrestrictedWorkers)) {
                throw new AssertionError("Restricted tasks did not reuse the exact pool created by the unrestricted context");
            }

            // 3. Hold all poolSize follow-up unrestricted tasks concurrently so every restricted worker is reused and verified.
            for (int i = 0; i < poolSize; i++) {
                bus.post("probe", "unrestricted-after");
            }
            if (!allFollowUpStarted.await(5, TimeUnit.SECONDS)) {
                throw new AssertionError("Core workers did not all run follow-up unrestricted tasks");
            }
            releaseFollowUp.countDown();
            if (!followUpDone.await(5, TimeUnit.SECONDS)) {
                throw new AssertionError("Unrestricted workers did not deliver follow-up events");
            }
            if (!followUpWorkers.equals(restrictedWorkers)) {
                throw new AssertionError("Follow-up unrestricted tasks did not reuse the exact workers that ran restricted tasks");
            }
            if (failure.get() != null) {
                throw new AssertionError(failure.get());
            }
            dumpCoverageIfEnabled();
            System.out.println("EVENTBUS_WORKER_PERMISSIONS_OK");
        }

        private static boolean canReadVersion() {
            try {
                System.getProperty("java.version");
                return true;
            } catch (AccessControlException denied) {
                return false;
            }
        }
    }

    /**
     * Interrupts the default executor's shutdown hook while it is waiting for a still-running delivery, then records
     * coverage after that hook has preserved the interrupt and returned.
     */
    public static final class DefaultExecutorInterruptProbe {
        public static void main(String[] args) throws Exception {
            CountDownLatch started = new CountDownLatch(1);
            CountDownLatch interrupted = new CountDownLatch(1);
            AtomicReference<Throwable> failure = new AtomicReference<>();
            AtomicReference<Thread> hookRef = new AtomicReference<>();
            Subscriber<String> blocker = event -> {
                try {
                    // Resolve the hook before exit. It is installed before the first default worker exists, so it is
                    // registered by now; a name scan during shutdown can miss it because the hook returns as soon as
                    // this task interrupts it.
                    Thread hook = findShutdownHook("EventBus-default-executor-shutdown");
                    hookRef.set(hook);
                    started.countDown();
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                    while (hook.getState() != Thread.State.TIMED_WAITING) {
                        if (hook.getState() == Thread.State.TERMINATED || System.nanoTime() > deadline) {
                            throw new AssertionError("Default executor hook never waited for termination: " + hook.getState());
                        }
                        Thread.onSpinWait();
                    }
                    hook.interrupt();
                    interrupted.countDown();
                } catch (Throwable error) {
                    failure.set(error);
                    interrupted.countDown();
                }
            };
            EventBus.create().register(blocker, "interrupt", ThreadMode.THREAD_POOL_EXECUTOR).post("interrupt", "block");
            if (!started.await(5, TimeUnit.SECONDS)) {
                throw new AssertionError("Delivery did not start");
            }
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                try {
                    if (!interrupted.await(5, TimeUnit.SECONDS)) {
                        throw new AssertionError("Default executor hook was not interrupted");
                    }
                    if (failure.get() != null) {
                        failure.get().printStackTrace();
                        return;
                    }
                    Thread hook = hookRef.get();
                    hook.join(5000);
                    if (hook.isAlive()) {
                        System.out.println("Default executor hook is still alive");
                        return;
                    }
                    if (!hook.isInterrupted()) {
                        System.out.println("Default executor hook lost the interrupt status");
                        return;
                    }
                    dumpCoverageIfEnabled();
                    System.out.println("EVENTBUS_DEFAULT_INTERRUPT_OK");
                } catch (Throwable error) {
                    error.printStackTrace();
                }
            }, "default-executor-interrupt-observer"));
            System.exit(0);
        }
    }

    /**
     * Loads EventBus with the vendor properties that select the Android executor and a stand-in {@code AsyncTask}
     * pool on the classpath. The desktop branch is what every other test runs.
     */
    public static final class AndroidVendorProbe {
        public static void main(String[] args) throws Exception {
            // The launcher overwrites -Djava.vendor, so set it before IOUtil reads the flag.
            System.setProperty("java.vendor", "Android");
            System.setProperty("java.vm.vendor", "Android");
            if (!com.landawn.abacus.util.IOUtil.IS_PLATFORM_ANDROID) {
                throw new AssertionError("java.vendor did not select the Android platform branch: " + System.getProperty("java.vendor"));
            }
            CountDownLatch delivered = new CountDownLatch(1);
            AtomicReference<Thread> worker = new AtomicReference<>();
            AtomicReference<String> received = new AtomicReference<>();
            Subscriber<String> subscriber = event -> {
                worker.set(Thread.currentThread());
                received.set(event);
                delivered.countDown();
            };
            EventBus.create().register(subscriber, "android", ThreadMode.THREAD_POOL_EXECUTOR).post("android", "delivered");
            if (!delivered.await(5, TimeUnit.SECONDS)) {
                throw new AssertionError("Android executor did not deliver the event");
            }
            if (!"delivered".equals(received.get()) || worker.get() == Thread.currentThread() || !worker.get().isDaemon()) {
                throw new AssertionError("Incorrect Android executor delivery: " + received.get() + " on " + worker.get());
            }
            dumpCoverageIfEnabled();
            System.out.println("EVENTBUS_ANDROID_EXECUTOR_OK");
        }
    }

    /** Application code; {@link HookClassLoaderProbe} runs a copy defined by a discarded application loader. */
    public static final class ApplicationCode {
        public static void run(boolean defaultExecutorHook, ExecutorService executor) {
            if (defaultExecutorHook) {
                // Calling the factory initializes DefaultExecutor and installs its hook.
                // Leave the worker unstarted so the test isolates the hook's class-loader lifetime.
                try {
                    java.lang.reflect.Method factory = EventBus.class.getDeclaredMethod("newDefaultWorker", Runnable.class);
                    factory.setAccessible(true);
                    factory.invoke(null, (Runnable) () -> {
                    });
                } catch (ReflectiveOperationException e) {
                    throw new IllegalStateException(e);
                }
            } else {
                EventBus.create("application-bus", executor); // the first tracked executor installs that hook
            }
        }
    }

    /** An application's own thread group type; {@link HookClassLoaderProbe} runs its thread in a copy defined by the discarded loader. */
    public static final class ApplicationThreadGroup extends ThreadGroup {
        public ApplicationThreadGroup(String name) {
            super(name);
        }
    }

    /** Defines its own copy of a class-path class, as a web application's loader would for application code. */
    private static final class ApplicationLoader extends ClassLoader {
        ApplicationLoader(ClassLoader parent) {
            super(parent);
        }

        Class<?> defineFromClassPath(Class<?> type) throws java.io.IOException {
            try (java.io.InputStream in = type.getResourceAsStream(type.getName().substring(type.getPackageName().length() + 1) + ".class")) {
                byte[] bytes = in.readAllBytes();
                return defineClass(type.getName(), bytes, 0, bytes.length);
            }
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

    /** Runs a probe's main method in a bounded child JVM and requires its success marker line. */
    private static void assertProbeSucceeds(Path directory, String successLine, Class<?> probe, String... args) throws Exception {
        assertProbeSucceeds(directory, successLine, List.of(), probe, args);
    }

    private static void assertProbeSucceeds(Path directory, String successLine, List<String> jvmOptions, Class<?> probe, String... args) throws Exception {
        assertProbeSucceeds(directory, successLine, Path.of(System.getProperty("java.home")), jvmOptions, false, null, probe, args);
    }

    private static void assertProbeSucceeds(Path directory, String successLine, Path javaHome, List<String> jvmOptions, boolean recordCoverage, Class<?> probe,
            String... args) throws Exception {
        assertProbeSucceeds(directory, successLine, javaHome, jvmOptions, recordCoverage, null, probe, args);
    }

    private static void assertProbeSucceeds(Path directory, String successLine, Path javaHome, List<String> jvmOptions, boolean recordCoverage,
            Path classpathPrefix, Class<?> probe, String... args) throws Exception {
        String executable = System.getProperty("os.name").startsWith("Windows") ? "java.exe" : "java";
        List<String> command = new ArrayList<>();
        command.add(javaHome.resolve("bin").resolve(executable).toString());
        command.add("-Xmx128m");
        if (recordCoverage) {
            command.addAll(jacocoAgentArguments());
        }
        command.addAll(jvmOptions);
        command.add("-cp");
        String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        if (classpathPrefix != null) {
            classpath = classpathPrefix + File.pathSeparator + classpath;
        }
        command.add(classpath);
        command.add(probe.getName());
        command.addAll(List.of(args));
        Path output = directory.resolve(probe.getSimpleName() + ".log");
        Process process = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(output.toFile()).start();
        try {
            // JVM startup alone can take over 15 seconds on a fully loaded machine.
            assertTrue(process.waitFor(60, TimeUnit.SECONDS), "Child JVM did not complete");
            String diagnostics = Files.readString(output);
            assertEquals(0, process.exitValue(), diagnostics);
            assertTrue(diagnostics.lines().anyMatch(successLine::equals), diagnostics);
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
                assertTrue(process.waitFor(5, TimeUnit.SECONDS), "Child JVM did not terminate after cancellation");
            }
        }
    }

    /** JDK 21 can still install a security manager. Later JDKs use a sibling JDK 21 when one is installed. */
    private static Path securityManagerJavaHome() {
        if (Runtime.version().feature() < 24) {
            return Path.of(System.getProperty("java.home"));
        }
        Path sibling = Path.of(System.getProperty("java.home")).getParent();
        if (sibling == null) {
            return null;
        }
        Path home = sibling.resolve("jdk-21");
        String executable = System.getProperty("os.name").startsWith("Windows") ? "java.exe" : "java";
        return Files.isRegularFile(home.resolve("bin").resolve(executable)) ? home : null;
    }

    private static List<String> jacocoAgentArguments() {
        return ManagementFactory.getRuntimeMXBean()
                .getInputArguments()
                .stream()
                .filter(argument -> argument.startsWith("-javaagent:") && argument.contains("jacoco"))
                .map(argument -> argument + ",dumponexit=false,append=true")
                .toList();
    }

    private static void dumpCoverageIfEnabled() throws ReflectiveOperationException {
        final Class<?> runtime;
        try {
            runtime = Class.forName("org.jacoco.agent.rt.RT");
        } catch (ClassNotFoundException noCoverageAgent) {
            return;
        }
        Object agent = runtime.getMethod("getAgent").invoke(null);
        Class.forName("org.jacoco.agent.rt.IAgent").getMethod("dump", boolean.class).invoke(agent, false);
    }

    private static void invokeTopLevel(Method topLevel, AtomicReference<ThreadGroup> group, AtomicReference<Throwable> failure) {
        try {
            group.set((ThreadGroup) topLevel.invoke(null));
        } catch (Throwable error) {
            failure.set(error);
        }
    }

    private static void invokeShutdownHook() throws ReflectiveOperationException {
        Method shutdown = EventBus.class.getDeclaredMethod("shutdownTrackedExecutors");
        shutdown.setAccessible(true);
        shutdown.invoke(null);
    }

    private static boolean hasShutdownHook(String name) throws Exception {
        try {
            findShutdownHook(name);
            return true;
        } catch (AssertionError absent) {
            return false;
        }
    }

    private static Thread findShutdownHook(String name) throws Exception {
        Class<?> hooksClass = Class.forName("java.lang.ApplicationShutdownHooks");
        Field hooksField = hooksClass.getDeclaredField("hooks");
        hooksField.setAccessible(true);
        synchronized (hooksClass) {
            Map<?, ?> hooks = (Map<?, ?>) hooksField.get(null);
            for (Object hook : hooks.keySet()) {
                if (hook instanceof Thread thread && name.equals(thread.getName())) {
                    return thread;
                }
            }
        }
        throw new AssertionError("Shutdown hook was not registered: " + name);
    }

    private static int applicationShutdownHookCount() throws Exception {
        final Class<?> hooksClass = Class.forName("java.lang.ApplicationShutdownHooks");
        final java.lang.reflect.Field hooksField = hooksClass.getDeclaredField("hooks");
        hooksField.setAccessible(true);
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
