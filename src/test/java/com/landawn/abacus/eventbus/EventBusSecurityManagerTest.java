package com.landawn.abacus.eventbus;

import static com.landawn.abacus.eventbus.EventBusJvmProbe.assertProbeSucceeds;
import static com.landawn.abacus.eventbus.EventBusJvmProbe.dumpCoverageIfEnabled;
import static com.landawn.abacus.eventbus.EventBusJvmProbe.findShutdownHook;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.lang.reflect.Method;
import java.lang.reflect.ReflectPermission;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.AccessControlContext;
import java.security.AccessControlException;
import java.security.AccessController;
import java.security.Permission;
import java.security.Permissions;
import java.security.PrivilegedAction;
import java.security.ProtectionDomain;
import java.util.Arrays;
import java.util.List;
import java.util.PropertyPermission;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.util.ThreadMode;

/** Worker, shutdown and subscriber access restrictions in JVMs that support a security manager. */
@Tag("unit")
@Timeout(90)
@ResourceLock("eventbus-shutdown-hooks")
public class EventBusSecurityManagerTest extends TestBase {

    @Test
    void create_whenSecurityManagerDeniesShutdownHooks_keepsBusUsable(@TempDir Path directory) throws Exception {
        assertProbeSucceeds(directory, "EVENTBUS_SHUTDOWN_HOOKS_DENIED_OK", requireSecurityManagerJavaHome(), List.of("-Djava.security.manager=allow"), true,
                ShutdownHooksDeniedProbe.class);
    }

    @Test
    void post_whenDefaultWorkersAreReused_appliesEachPostersPermissionsOnlyToItsTasks(@TempDir Path directory) throws Exception {
        assertProbeSucceeds(directory, "EVENTBUS_WORKER_PERMISSIONS_OK", requireSecurityManagerJavaHome(), List.of("-Djava.security.manager=allow"), true,
                WorkerPermissionsProbe.class);
    }

    @Test
    void create_whenSecurityManagerGuardsSystemGroup_stillUsesTopLevelThreadGroup(@TempDir Path directory) throws Exception {
        assertProbeSucceeds(directory, "EVENTBUS_SECURITY_MANAGER_GROUP_OK", requireSecurityManagerJavaHome(),
                List.of("-Djava.security.manager=allow", "--add-opens", "java.base/java.lang=ALL-UNNAMED"), true, SecurityManagerThreadGroupProbe.class);
    }

    @Test
    void register_whenHandlerCannotBeMadeAccessible_reportsFirstFailureWithFallbackSuppressed(@TempDir Path directory) throws Exception {
        // A security manager denying suppressAccessChecks makes both setAccessible attempts fail without JPMS setup.
        assertProbeSucceeds(directory, "EVENTBUS_ACCESS_FAILURE_OK", requireSecurityManagerJavaHome(), List.of("-Djava.security.manager=allow"), true,
                AccessChecksDeniedProbe.class);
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
                public void checkPermission(Permission permission) {
                    if (permission instanceof RuntimePermission && "shutdownHooks".equals(permission.getName())) {
                        throw new SecurityException("expected: shutdown hooks are denied");
                    }
                }

                @Override
                public void checkPermission(Permission permission, Object context) {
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
            var hooked = EventBusJvmProbe.trackedExecutors();
            synchronized (hooked) {
                if (hooked.stream().anyMatch(ref -> ref.get() == executor)) {
                    System.out.println("Executor was tracked although no shutdown hook could be registered");
                    return;
                }
            }
            dumpCoverageIfEnabled();
            System.out.println("EVENTBUS_SHUTDOWN_HOOKS_DENIED_OK");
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
            WorkerBatch warmup = new WorkerBatch(poolSize);
            WorkerBatch restrictedPosts = new WorkerBatch(poolSize);
            WorkerBatch followUp = new WorkerBatch(poolSize);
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
                    warmup.holdWorker(failure, "Timed out waiting to release warmup workers", "Warmup worker interrupted");
                } else if ("restricted".equals(event)) {
                    if (canReadVersion()) {
                        failure.compareAndSet(null, "Restricted post escalated to a privileged worker's permissions");
                    }
                    restrictedPosts.holdWorker(failure, "Timed out waiting to release restricted workers", "Restricted worker interrupted");
                } else if ("unrestricted-after".equals(event)) {
                    if (!canReadVersion()) {
                        failure.compareAndSet(null, "Unrestricted post lost permission on a reused worker");
                    }
                    followUp.holdWorker(failure, "Timed out waiting to release follow-up workers", "Follow-up worker interrupted");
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
            warmup.releaseWhenFull("Core workers did not all start during unrestricted warmup", "Warmup tasks did not complete");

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
            restrictedPosts.releaseWhenFull("Core workers did not all run restricted tasks", "The worker did not deliver restricted events");
            if (!restrictedPosts.workers.equals(warmup.workers)) {
                throw new AssertionError("Restricted tasks did not reuse the exact pool created by the unrestricted context");
            }

            // 3. Hold all poolSize follow-up unrestricted tasks concurrently so every restricted worker is reused and verified.
            for (int i = 0; i < poolSize; i++) {
                bus.post("probe", "unrestricted-after");
            }
            followUp.releaseWhenFull("Core workers did not all run follow-up unrestricted tasks", "Unrestricted workers did not deliver follow-up events");
            if (!followUp.workers.equals(restrictedPosts.workers)) {
                throw new AssertionError("Follow-up unrestricted tasks did not reuse the exact workers that ran restricted tasks");
            }
            if (failure.get() != null) {
                throw new AssertionError(failure.get());
            }
            dumpCoverageIfEnabled();
            System.out.println("EVENTBUS_WORKER_PERMISSIONS_OK");
        }

        /** Each phase occupies the full pool so the next phase must reuse exactly those workers. */
        private static final class WorkerBatch {
            private final Set<Thread> workers = ConcurrentHashMap.newKeySet();
            private final CountDownLatch started;
            private final CountDownLatch release = new CountDownLatch(1);
            private final CountDownLatch done;

            WorkerBatch(int size) {
                started = new CountDownLatch(size);
                done = new CountDownLatch(size);
            }

            void holdWorker(AtomicReference<String> failure, String timedOut, String interrupted) {
                workers.add(Thread.currentThread());
                started.countDown();
                try {
                    if (!release.await(5, TimeUnit.SECONDS)) {
                        failure.compareAndSet(null, timedOut);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    failure.compareAndSet(null, interrupted);
                } finally {
                    done.countDown();
                }
            }

            void releaseWhenFull(String startupFailure, String completionFailure) throws InterruptedException {
                try {
                    if (!started.await(5, TimeUnit.SECONDS)) {
                        throw new AssertionError(startupFailure);
                    }
                } finally {
                    release.countDown();
                }
                if (!done.await(5, TimeUnit.SECONDS)) {
                    throw new AssertionError(completionFailure);
                }
            }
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
     * Initializes EventBus on an application-group thread under a security manager that, like the default one
     * without {@code modifyThreadGroup}, guards only the system group; hooks and workers must still use "main".
     */
    public static final class SecurityManagerThreadGroupProbe {
        @SuppressWarnings("removal")
        public static void main(String[] args) throws Exception {
            Class.forName("com.landawn.abacus.util.N"); // initialize the common utility runtime before the security manager
            ThreadGroup main = Thread.currentThread().getThreadGroup();
            ThreadGroup system = main.getParent();
            if (system == null) {
                throw new AssertionError("Expected system thread group above main");
            }
            ThreadGroup customTop = new ThreadGroup(system, "custom-top") {
            };
            AtomicReference<Thread> denyShutdown = new AtomicReference<>();
            AtomicBoolean denyEnumerateOnly = new AtomicBoolean();
            System.setSecurityManager(new SecurityManager() {
                @Override
                public void checkPermission(Permission permission) {
                    if (permission instanceof RuntimePermission && "modifyThreadGroup".equals(permission.getName())) {
                        if (!denyEnumerateOnly.get() || calledFromThreadGroupEnumerate()) {
                            throw new SecurityException("expected: the system thread group is guarded");
                        }
                    }
                    if (permission instanceof RuntimePermission && "modifyThread".equals(permission.getName())
                            && denyShutdown.compareAndSet(Thread.currentThread(), null)) {
                        throw new SecurityException("expected: default worker shutdown is denied");
                    }
                }

                private boolean calledFromThreadGroupEnumerate() {
                    return StackWalker.getInstance()
                            .walk(frames -> frames
                                    .anyMatch(frame -> frame.getClassName().equals("java.lang.ThreadGroup") && frame.getMethodName().equals("enumerate")));
                }

                @Override
                public void checkPermission(Permission permission, Object context) {
                    checkPermission(permission);
                }
            });
            AtomicReference<String> workerResult = new AtomicReference<>();
            AtomicReference<Throwable> failure = new AtomicReference<>();
            // EventBus is first initialized, and its first default worker started, on this application-group thread.
            Thread application = new Thread(new ThreadGroup("application"), () -> {
                try {
                    workerResult.set(EventBusWorkerIsolationTest.DefaultWorkerGroupProbe.describeFirstWorkerGroup(main));
                } catch (Throwable t) {
                    failure.set(t);
                }
            }, "application-initializer");
            application.start();
            application.join(10000);
            if (application.isAlive()) {
                throw new AssertionError("Application initialization did not finish");
            }
            if (failure.get() != null) {
                failure.get().printStackTrace();
                return;
            }
            // The application thread above sits one level under main, so its walk hits the parent-access denial.
            // This call sits in main itself, directly under the system group, so the first getParent() is denied.
            Method topLevel = EventBus.class.getDeclaredMethod("topLevelThreadGroup");
            topLevel.setAccessible(true);
            if (topLevel.invoke(null) != main) {
                System.out.println("Caller in the main group resolved a different group");
                return;
            }
            Thread probeThread = EventBusJvmProbe.shutdownProbe();
            ThreadGroup hookGroup = probeThread.getThreadGroup();
            if (hookGroup != main) {
                System.out.println("Hook thread joined group " + hookGroup.getName());
            } else if (!"EVENTBUS_WORKER_GROUP_OK".equals(workerResult.get())) {
                System.out.println(workerResult.get());
            } else {
                // Exercise the real hook body while the child JVM is still running. Deny only this
                // attempt so the JVM can shut the pool down normally on exit.
                Thread hook = findShutdownHook("EventBus-default-executor-shutdown");
                denyShutdown.set(Thread.currentThread());
                hook.run();
                if (denyShutdown.get() != null) {
                    throw new AssertionError("The hook never attempted to shut down the pool");
                }
                // Walk up to the system group from a custom ThreadGroup subclass directly below it while
                // denying only ThreadGroup.enumerate, so regularChildGroup returns null and topLevelThreadGroup
                // falls back to top.
                AtomicReference<ThreadGroup> customFallback = new AtomicReference<>();
                AtomicReference<Throwable> customFailure = new AtomicReference<>();
                denyEnumerateOnly.set(true);
                try {
                    Thread customThread = new Thread(customTop, () -> {
                        try {
                            customFallback.set((ThreadGroup) topLevel.invoke(null));
                        } catch (Throwable t) {
                            customFailure.set(t);
                        }
                    }, "custom-top-level-probe");
                    customThread.start();
                    customThread.join(10000);
                    if (customThread.isAlive()) {
                        throw new AssertionError("Custom top-level group probe did not finish");
                    }
                } finally {
                    denyEnumerateOnly.set(false);
                }
                if (customFailure.get() != null) {
                    customFailure.get().printStackTrace();
                    return;
                }
                if (customFallback.get() != customTop) {
                    System.out.println("Expected fallback to custom top-level group, got " + customFallback.get());
                    return;
                }
                dumpCoverageIfEnabled();
                System.out.println("EVENTBUS_SECURITY_MANAGER_GROUP_OK");
            }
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
                public void checkPermission(Permission permission) {
                    if (permission instanceof ReflectPermission && "suppressAccessChecks".equals(permission.getName()) && calledByEventBusOrClassUtil()) {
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
                public void checkPermission(Permission permission, Object context) {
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
                    System.out.println("Fallback failure was not suppressed: " + Arrays.toString(suppressed));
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

    private static Path requireSecurityManagerJavaHome() {
        Path javaHome = securityManagerJavaHome();
        assumeTrue(javaHome != null, "Installing a security manager requires JDK 21-23 or a sibling JDK 21");
        return javaHome;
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
}
