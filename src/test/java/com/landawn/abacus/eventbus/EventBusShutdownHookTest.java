package com.landawn.abacus.eventbus;

import static com.landawn.abacus.eventbus.EventBusJvmProbe.assertProbeSucceeds;
import static com.landawn.abacus.eventbus.EventBusJvmProbe.dumpCoverageIfEnabled;
import static com.landawn.abacus.eventbus.EventBusJvmProbe.findShutdownHook;

import java.io.IOException;
import java.io.InputStream;
import java.lang.ref.WeakReference;
import java.lang.reflect.Method;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.util.ThreadMode;

/** Default pool startup, JVM exit and application loader lifetime, each in a fresh JVM. */
@Tag("unit")
@Timeout(90)
@ResourceLock("eventbus-shutdown-hooks")
public class EventBusShutdownHookTest extends TestBase {

    @Test
    void post_whenSwitchingFromSyncToAsync_installsDefaultHookOnFirstAsyncPost(@TempDir Path directory) throws Exception {
        assertProbeSucceeds(directory, "EVENTBUS_LAZY_DEFAULT_HOOK_OK", Path.of(System.getProperty("java.home")),
                List.of("--add-opens", "java.base/java.lang=ALL-UNNAMED"), true, LazyDefaultHookProbe.class);
    }

    @Test
    void shutdown_whenDefaultExecutorHasRunningDelivery_drainsItBeforeExit(@TempDir Path directory) throws Exception {
        assertProbeSucceeds(directory, "EVENTBUS_DEFAULT_DRAIN_OK", DefaultExecutorDrainProbe.class);
    }

    @Test
    void shutdown_whenDefaultExecutorAwaitIsInterrupted_preservesInterrupt(@TempDir Path directory) throws Exception {
        assertProbeSucceeds(directory, "EVENTBUS_DEFAULT_INTERRUPT_OK", Path.of(System.getProperty("java.home")),
                List.of("--add-opens", "java.base/java.lang=ALL-UNNAMED"), true, DefaultExecutorInterruptProbe.class);
    }

    @Test
    void create_whenJvmIsAlreadyShuttingDown_keepsDefaultAndCustomExecutorsUsable(@TempDir Path directory) throws Exception {
        // The child dumps coverage after delivery inside its shutdown hook.
        assertProbeSucceeds(directory, "EVENTBUS_SHUTDOWN_OK", Path.of(System.getProperty("java.home")), List.of(), true, ShutdownProbe.class);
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
     * Interrupts the default executor's shutdown hook while it is waiting for a still-running delivery, then records
     * coverage after that hook has preserved the interrupt and returned.
     */
    public static final class DefaultExecutorInterruptProbe {
        public static void main(String[] args) throws Exception {
            CountDownLatch started = new CountDownLatch(1);
            CountDownLatch interrupted = new CountDownLatch(1);
            AtomicReference<Throwable> failure = new AtomicReference<>();
            Subscriber<String> blocker = event -> {
                try {
                    // Resolve the hook before exit. It is installed before the first default worker exists, so it is
                    // registered by now; a name scan during shutdown can miss it because the hook returns as soon as
                    // this task interrupts it.
                    Thread hook = findShutdownHook("EventBus-default-executor-shutdown");
                    started.countDown();
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                    while (hook.getState() != Thread.State.TIMED_WAITING) {
                        if (hook.getState() == Thread.State.TERMINATED || System.nanoTime() > deadline) {
                            throw new AssertionError("Default executor hook never waited for termination: " + hook.getState());
                        }
                        Thread.onSpinWait();
                    }
                    hook.interrupt();
                    // Keep the worker busy until the hook exits. Otherwise pool termination can win the
                    // race with the interrupt and awaitTermination can return normally with the flag set.
                    hook.join(5000);
                    if (hook.isAlive()) {
                        throw new AssertionError("Default executor hook is still alive");
                    }
                    if (!hook.isInterrupted()) {
                        throw new AssertionError("Default executor hook lost the interrupt status");
                    }
                } catch (Throwable error) {
                    failure.set(error);
                } finally {
                    interrupted.countDown();
                }
            };
            EventBus.create().register(blocker, "interrupt", ThreadMode.THREAD_POOL_EXECUTOR).post("interrupt", "block");
            if (!started.await(5, TimeUnit.SECONDS)) {
                throw new AssertionError("Delivery did not start");
            }
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                try {
                    if (!interrupted.await(15, TimeUnit.SECONDS)) {
                        throw new AssertionError("Default executor hook was not interrupted");
                    }
                    if (failure.get() != null) {
                        failure.get().printStackTrace();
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
    }

    /**
     * Installs the EventBus hook normally, then supplies a new executor service while the JVM is shutting down and
     * before that hook has snapshotted its registry (forced by holding the registry monitor until the hook blocks on it).
     */
    public static final class InstalledHookShutdownProbe {
        public static void main(String[] args) throws Exception {
            ExecutorService appExecutor = Executors.newSingleThreadExecutor(InstalledHookShutdownProbe::daemon);
            EventBus.create("installs-hook", appExecutor);
            Object registryMonitor = EventBusJvmProbe.trackedExecutors();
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
                    } else if (lateCreator.isAlive() || hook == null || hook.isAlive()) {
                        throw new AssertionError("The creator and shutdown hook must finish before checking the late executor");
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
            if (!holdingMonitor.await(5, TimeUnit.SECONDS)) {
                throw new AssertionError("The creator did not acquire the executor registry monitor");
            }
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
            if (!executor.awaitTermination(5, TimeUnit.SECONDS) || applicationThread.isAlive() || failure.get() != null) {
                throw new AssertionError("Application thread failed", failure.get());
            }
            return new WeakReference<>(loader);
        }
    }

    /** Application code; {@link HookClassLoaderProbe} runs a copy defined by a discarded application loader. */
    public static final class ApplicationCode {
        public static void run(boolean defaultExecutorHook, ExecutorService executor) {
            if (defaultExecutorHook) {
                // Calling the factory initializes DefaultExecutor and installs its hook.
                // Leave the worker unstarted so the test isolates the hook's class-loader lifetime.
                try {
                    Method factory = EventBus.class.getDeclaredMethod("newDefaultWorker", Runnable.class);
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

        Class<?> defineFromClassPath(Class<?> type) throws IOException {
            try (InputStream in = type.getResourceAsStream(type.getName().substring(type.getPackageName().length() + 1) + ".class")) {
                byte[] bytes = in.readAllBytes();
                return defineClass(type.getName(), bytes, 0, bytes.length);
            }
        }
    }

    private static boolean hasShutdownHook(String name) throws Exception {
        try {
            findShutdownHook(name);
            return true;
        } catch (AssertionError absent) {
            return false;
        }
    }
}
