/*
 * Copyright (C) 2016 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License
 * is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
 * or implied. See the License for the specific language governing permissions and limitations under
 * the License.
 */

package com.landawn.abacus.eventbus;

import java.lang.ref.WeakReference;
import java.lang.reflect.GenericArrayType;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Proxy;
import java.lang.reflect.Type;
import java.lang.reflect.TypeVariable;
import java.lang.reflect.WildcardType;
import java.security.AccessControlContext;
import java.security.AccessController;
import java.security.PrivilegedAction;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import com.landawn.abacus.annotation.SuppressFBWarnings;
import com.landawn.abacus.logging.Logger;
import com.landawn.abacus.logging.LoggerFactory;
import com.landawn.abacus.util.AndroidUtil;
import com.landawn.abacus.util.ClassUtil;
import com.landawn.abacus.util.IOUtil;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.Strings;
import com.landawn.abacus.util.ThreadMode;
import com.landawn.abacus.util.cs;

/**
 * Routes events to {@link Subscriber} instances and public instance methods annotated with
 * {@link Subscribe}. A handler must accept the runtime event type and match the event ID exactly.
 * A {@code null} or empty ID selects handlers without an ID. Registrations and sticky events belong
 * to one bus, even when several buses share the same {@link #identifier() label}.
 *
 * <p>Type queries treat primitive value types as their wrappers. For example, {@code int.class}
 * matches the same events as {@code Integer.class}. Array types retain their component types,
 * so {@code int[]} and {@code Integer[]} are distinct. The special type {@code void.class}
 * never matches a handler or a retained event.</p>
 *
 * <pre>{@code
 * record Status(String value) {}
 *
 * class Listener {
 *     @Subscribe(eventId = "service", sticky = true)
 *     public void onStatus(Status status) {
 *         System.out.println(status.value());
 *     }
 * }
 *
 * EventBus bus = EventBus.create();
 * Listener listener = new Listener();
 * Status initial = new Status("starting");
 * bus.postSticky("service", initial);
 * bus.register(listener);                     // prints "starting" during replay
 * bus.post("service", new Status("ready"));   // prints "ready"
 * bus.unregister(listener);
 * bus.removeStickyEvent("service", initial);  // removal uses object identity
 * }</pre>
 *
 * <p>Delivery is synchronous by default. Use {@link Subscribe} for executor delivery, strict type
 * matching, sticky replay, throttling or deduplication. A registration can override the event ID and
 * thread mode of every handler on one subscriber.</p>
 *
 * <p>This class is thread-safe. Each post uses a snapshot of the handlers for its ID. Concurrent
 * posts can invoke the same handler concurrently. Executor callbacks can also overlap or run out
 * of order when all posts come from one thread. Callback failures are logged as described in
 * {@link #post(String, Object)}. If a diagnostic description throws an exception, assertion error,
 * linkage error or stack overflow, logging falls back to the class name and identity hash.</p>
 *
 * <p>Discovery resolves generic parameters through superclasses and interfaces. Parameterized
 * event types match by raw class, and intersection type bounds require every bound to match.
 * An overridden handler is registered once using the most specific annotated declaration. Class
 * declarations take precedence over interfaces. If unrelated interfaces specify different settings
 * or resolved event types for one handler, an annotated override must resolve the conflict.
 * Compiler bridges and unannotated overloads of {@link Subscriber#on(Object)} add no handlers. For
 * JDK dynamic proxies, equivalent callback declarations inherited from multiple interfaces use the
 * same rules as a concrete implementation.</p>
 *
 * @see Subscriber
 * @see Subscribe
 */
public final class EventBus {

    private static final Logger logger = LoggerFactory.getLogger(EventBus.class);

    private static final SubIdentifier[] NO_SUBS = {};

    private static final StickyEvent[] NO_STICKY_EVENTS = {};

    private static final Method SUBSCRIBER_ON_METHOD;
    private static final List<SubIdentifier> UNTYPED_SUBSCRIBER_PROTOTYPE;

    static {
        try {
            SUBSCRIBER_ON_METHOD = Subscriber.class.getMethod("on", Object.class);
        } catch (final NoSuchMethodException e) {
            throw new AssertionError(e);
        }
        UNTYPED_SUBSCRIBER_PROTOTYPE = List.of(new SubIdentifier(SUBSCRIBER_ON_METHOD, SUBSCRIBER_ON_METHOD, Object.class, null, true));
    }

    // Tie reflective metadata to the subscriber class's lifetime instead of pinning its loader in a global map.
    private static final ClassValue<List<SubIdentifier>> classMetaSubMap = new ClassValue<>() {
        @Override
        protected List<SubIdentifier> computeValue(final Class<?> subscriberClass) {
            return discoverSubscriberMethods(subscriberClass);
        }
    };

    private static final Executor DEFAULT_EXECUTOR = IOUtil.IS_PLATFORM_ANDROID ? AndroidUtil.getThreadPoolExecutor() : EventBus::executeOnDefaultPool;

    /**
     * The first default submission creates the pool and installs its drain hook before starting a worker.
     * Synchronous and custom-executor users avoid allocating this pool. They also avoid its shutdown hook,
     * which would keep the library's class loader reachable until JVM exit.
     */
    private static final class DefaultExecutor {
        static final ThreadGroup WORKER_GROUP = privilegedTopLevelThreadGroup();
        static final AtomicInteger WORKER_NUMBER = new AtomicInteger();
        static final ThreadPoolExecutor POOL;

        static {
            // An unbounded queue never grows the pool past its core size.
            final int workers = Math.max(8, IOUtil.CPU_CORES);
            POOL = new ThreadPoolExecutor(workers, workers, 180L, TimeUnit.SECONDS, new LinkedBlockingQueue<>(), EventBus::newDefaultWorker);
            POOL.allowCoreThreadTimeOut(true);

            try {
                Runtime.getRuntime().addShutdownHook(newShutdownHookThread(() -> {
                    try {
                        POOL.shutdown();
                        //noinspection ResultOfMethodCallIgnored
                        POOL.awaitTermination(120, TimeUnit.SECONDS);
                    } catch (final InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } catch (final RuntimeException e) {
                        // Ignore SecurityException or lifecycle rejections during JVM shutdown.
                    }
                }, "EventBus-default-executor-shutdown"));
            } catch (final IllegalStateException | SecurityException e) {
                // The JVM is exiting or denies shutdown hooks. Keep the pool usable without a drain guarantee.
            }
        }
    }

    private final String identifier;
    private final Executor executor;

    /**
     * This monitor guards registration, route changes and sticky retention. Selecting a live
     * sticky delivery and selecting replay both use this lock, so a concurrently registered handler
     * is considered exactly once. All callbacks, including executor submission, run outside the lock.
     * Ordinary posts and queries can read published snapshots or observe absent channels lock-free.
     */
    private final Object registryLock = new Object();
    private volatile Map<String, Route> routes = new ConcurrentHashMap<>();
    /** Largest size of the current {@link #routes} map. Guarded by {@code registryLock}. */
    private int routesPeak;
    private final Route unqualifiedRoute = new Route(NO_SUBS);
    private Map<Object, SubIdentifier[]> registrations = new IdentityHashMap<>(4);
    /** Largest size of the current {@link #registrations} map. Guarded by {@code registryLock}. */
    private int registrationsPeak;
    private volatile int subscriberCount;
    private volatile SubIdentifier[] allHandlersSnapshot = NO_SUBS;

    /** Keeping the snapshot with its handlers avoids a second map and a second lookup on an absent ID. */
    private static final class Route {
        Set<SubIdentifier> handlers = new LinkedHashSet<>(2);
        /** Largest size of the current {@link #handlers} set. */
        int peak;
        volatile SubIdentifier[] snapshot;

        Route() {
        }

        Route(final SubIdentifier[] initialSnapshot) {
            snapshot = initialSnapshot;
        }
    }

    /**
     * Identity token for one uninterrupted retention on a channel. Deliberately a plain class (not a record)
     * so object identity governs token comparison and application {@code equals()} is never called under lock.
     */
    private static final class StickyEvent {
        final Object event;

        StickyEvent(final Object event) {
            this.event = event;
        }
    }

    /** Per-channel sticky retention store and lock-free snapshot, guarded for mutation by {@code registryLock}. */
    private static final class StickyChannel {
        Map<Object, StickyEvent> events = new IdentityHashMap<>(2);
        /** Largest size of the current {@link #events} map. */
        int peak;
        volatile StickyEvent[] snapshot = NO_STICKY_EVENTS;

        StickyEvent[] retainedEvents() {
            StickyEvent[] current = snapshot;
            if (current == null) {
                current = events.values().toArray(NO_STICKY_EVENTS);
                snapshot = current;
            }
            return current;
        }

        /** Drops all events together with the peak-sized table that {@code clear()} would keep. */
        void reset() {
            events = new IdentityHashMap<>(0);
            peak = 0;
            snapshot = NO_STICKY_EVENTS;
        }
    }

    /**
     * Returns whether a collection that once held {@code peak} entries should release its excess capacity.
     * The JDK's hash tables never shrink, so one entry surviving a burst would otherwise pin the largest table.
     * Iterating an {@link IdentityHashMap} also costs O(capacity), which would slow every later snapshot. A copy happens only after the size
     * fell to an eighth of the peak, which keeps the amortized cost of a removal constant.
     */
    private static boolean isSparse(final int size, final int peak) {
        return peak >= 64 && size <= peak >> 3;
    }

    private volatile Map<String, StickyChannel> stickyChannels = new ConcurrentHashMap<>();
    /** Largest size of the current {@link #stickyChannels} map. Guarded by {@code registryLock}. */
    private int stickyChannelsPeak;
    private final StickyChannel unqualifiedSticky = new StickyChannel();

    /**
     * Caller-supplied {@link ExecutorService}s to shut down at JVM exit, compared by identity. Held weakly so a
     * discarded bus does not pin its executor. A pool such as {@link ThreadPoolExecutor} stays strongly
     * reachable through its live workers, but a decorator such as {@code Executors.newSingleThreadExecutor()}
     * does not, so it can be collected (and dropped from here) while the pool behind it still runs deliveries;
     * holding it strongly instead would defeat the JDK's collection-triggered shutdown of such decorators.
     * Guarded by its own monitor.
     */
    private static final ArrayList<WeakReference<ExecutorService>> HOOKED_EXECUTORS = new ArrayList<>();

    /** Largest registry size since the last trim. Guarded by {@code HOOKED_EXECUTORS}. */
    private static int hookedExecutorsPeak;

    /** Whether the single process-wide shutdown hook is registered. Guarded by {@code HOOKED_EXECUTORS}. */
    private static boolean shutdownHookInstalled;

    /**
     * Lazily allocated, never-started thread used only with {@code Runtime.removeShutdownHook(..)} to detect
     * whether JVM shutdown has already begun without registering a new hook. Lazy creation avoids thread
     * allocation and {@code SecurityException} failures during {@code EventBus} class initialization.
     * Guarded by {@code HOOKED_EXECUTORS}.
     */
    private static Thread shutdownProbe;

    private static final EventBus INSTANCE = new EventBus("default", DEFAULT_EXECUTOR);

    private EventBus(final String identifier, final Executor executor) {
        this.identifier = identifier;
        this.executor = executor;

        // The common pool cannot be shut down, and on JDK 19+ its awaitTermination is awaitQuiescence: the hook thread
        // would run unrelated common-pool tasks itself and hold up JVM exit until the whole pool went idle.
        // Guard with instanceof ForkJoinPool first so custom ThreadPoolExecutors never eagerly initialize commonPool().
        if (executor != DEFAULT_EXECUTOR && executor instanceof ExecutorService executorService
                && !(executorService instanceof ForkJoinPool && executorService == ForkJoinPool.commonPool())) {
            trackForShutdown(executorService);
        }
    }

    /**
     * Registers a caller-supplied executor service for shutdown at JVM exit, installing a single
     * process-wide hook on first use so discarded buses never leak hook threads or pin executors.
     */
    private static void trackForShutdown(final ExecutorService executorService) {
        synchronized (HOOKED_EXECUTORS) {
            hookedExecutorsPeak = Math.max(hookedExecutorsPeak, HOOKED_EXECUTORS.size());
            HOOKED_EXECUTORS.removeIf(ref -> ref.refersTo(null));
            addShutdownExecutorIfAbsent(executorService);

            // Trim after adding the replacement. Trimming on every removal copies the array twice during steady churn.
            if (isSparse(HOOKED_EXECUTORS.size(), hookedExecutorsPeak)) {
                HOOKED_EXECUTORS.trimToSize();
                hookedExecutorsPeak = HOOKED_EXECUTORS.size();
            }
        }
    }

    /** Called under the {@code HOOKED_EXECUTORS} monitor. */
    private static void addShutdownExecutorIfAbsent(final ExecutorService executorService) {
        // Match by identity so distinct but equal services are tracked without calling application code under the lock.
        for (final WeakReference<ExecutorService> ref : HOOKED_EXECUTORS) {
            if (ref.refersTo(executorService)) {
                return;
            }
        }

        try {
            if (shutdownHookInstalled) {
                // Without this probe, an executor supplied during shutdown (say, by another shutdown hook) would
                // be shut down underneath its bus by our running hook.
                Runtime.getRuntime().removeShutdownHook(shutdownProbe());
            } else {
                Runtime.getRuntime().addShutdownHook(newShutdownHookThread(EventBus::shutdownTrackedExecutors, "EventBus-shutdown"));
                shutdownHookInstalled = true;
            }
        } catch (final IllegalStateException | SecurityException e) {
            // IllegalStateException: the JVM is already shutting down, so there is nothing left to wait for.
            // SecurityException: a security manager denies RuntimePermission("shutdownHooks") or thread-group access.
            // Shutdown at exit is best effort, so leave the executor untracked instead of failing create.
            return;
        }

        HOOKED_EXECUTORS.add(new WeakReference<>(executorService));
    }

    /** Called under the {@code HOOKED_EXECUTORS} monitor. */
    private static Thread shutdownProbe() {
        if (shutdownProbe == null) {
            shutdownProbe = newShutdownHookThread(() -> {
            }, "EventBus-shutdown-probe");
        }
        return shutdownProbe;
    }

    /**
     * Submits a task to the shared default pool. When a {@link SecurityManager} is active (JDK 21-23),
     * captures the posting thread's {@link AccessControlContext} per task instead of per worker so pooled
     * workers cannot escalate or contaminate privileges across callers or pin application class loaders.
     */
    @SuppressWarnings("removal")
    private static void executeOnDefaultPool(final Runnable task) {
        if (System.getSecurityManager() == null) {
            DefaultExecutor.POOL.execute(task);
            return;
        }
        final AccessControlContext context = AccessController.getContext();
        DefaultExecutor.POOL.execute(() -> AccessController.doPrivileged((PrivilegedAction<Void>) () -> {
            task.run();
            return null;
        }, context));
    }

    /**
     * Builds a daemon worker for {@link #DEFAULT_EXECUTOR}. A non-daemon worker would prevent the JVM
     * from reaching the shutdown hook that drains the pool.
     */
    private static Thread newDefaultWorker(final Runnable task) {
        final ThreadGroup group = DefaultExecutor.WORKER_GROUP;
        final String name = "EventBus-worker-" + DefaultExecutor.WORKER_NUMBER.incrementAndGet();
        // Workers are shared across callers and buses; per-task ACC propagation (when a SecurityManager is
        // active) enforces poster permissions without pinning any poster's loader on the worker itself.
        // Configure daemon/priority inside doPrivileged so a SecurityManager checking modifyThread on
        // the posting stack cannot abort worker creation.
        return newIsolatedThread(group, task, name, true);
    }

    /**
     * Creates a JVM shutdown-hook thread without inheriting the creating thread's context class loader,
     * inheritable thread-local values or access-control context. A registered hook lives until JVM
     * exit, so inheriting them would pin, for example, the class loader of whichever web application first touched
     * this class. Not inheriting also means constructing the thread runs no application
     * {@link InheritableThreadLocal#childValue(Object)} callbacks. The JDK gives a non-inheriting thread the system
     * class loader as its context class loader, which the hook bodies never use; setting one explicitly would need
     * {@code RuntimePermission("setContextClassLoader")} under a security manager.
     */
    private static Thread newShutdownHookThread(final Runnable task, final String name) {
        return newIsolatedThread(privilegedTopLevelThreadGroup(), task, name, false);
    }

    @SuppressWarnings("removal")
    private static ThreadGroup privilegedTopLevelThreadGroup() {
        return AccessController.doPrivileged((PrivilegedAction<ThreadGroup>) EventBus::topLevelThreadGroup);
    }

    @SuppressWarnings("removal")
    private static Thread newIsolatedThread(final ThreadGroup group, final Runnable task, final String name, final boolean daemon) {
        // On JDK 21-23 every thread also captures the access-control context of the creating stack, even without a
        // security manager. Limit capture to the library's protection domain. Only construct/configure the thread
        // inside doPrivileged, never run the task there. From JDK 24 doPrivileged simply runs the action.
        return AccessController.doPrivileged((PrivilegedAction<Thread>) () -> {
            final Thread t = new Thread(group, task, name, 0, false);
            if (daemon) {
                t.setDaemon(true);
                if (t.getPriority() != Thread.NORM_PRIORITY) {
                    t.setPriority(Thread.NORM_PRIORITY);
                }
            }
            return t;
        });
    }

    /**
     * Returns a top-level thread group below the system group (normally {@code "main"}), for threads this class
     * keeps for the life of the JVM or of the default executor. Using the current thread's group instead would
     * retain it permanently, and with it the class loader of an application-defined {@code ThreadGroup} subclass.
     * The system group itself is avoided whenever a regular child group is accessible, because a security manager
     * guards thread creation in the system group.
     */
    private static ThreadGroup topLevelThreadGroup() {
        ThreadGroup ancestor = Thread.currentThread().getThreadGroup();
        ThreadGroup top = ancestor;

        try {
            for (ThreadGroup parent = ancestor.getParent(); parent != null; parent = ancestor.getParent()) {
                top = ancestor;
                ancestor = parent;
            }
        } catch (final SecurityException e) {
            // getParent checks access to the parent. If the system group is guarded, we are already below it.
            return ancestor;
        }

        // The caller can already be in the system group (top == ancestor). A virtual thread is, and a platform thread
        // can be, below the synthetic virtual-thread group. A container can also put a ThreadGroup subclass directly
        // below the system group, pinning its defining loader through the shared pool and hooks. Prefer a regular
        // child of the system group, such as "main", in all three cases.
        // Android before API 36 lacks the virtual-thread builder that isVirtualThreadGroup uses.
        if (top == ancestor || top.getClass() != ThreadGroup.class || (!IOUtil.IS_PLATFORM_ANDROID && isVirtualThreadGroup(top))) {
            final ThreadGroup child = regularChildGroup(ancestor);
            return child == null ? top : child;
        }

        return top;
    }

    /** Returns whether {@code group} is the JDK's synthetic thread group of virtual threads. */
    private static boolean isVirtualThreadGroup(final ThreadGroup group) {
        // The name test keeps ordinary groups free of allocation; the identity test rejects an application group that
        // merely shares the name. The unstarted virtual thread inherits nothing, so building it runs no application code.
        return "VirtualThreads".equals(group.getName()) && group == Thread.ofVirtual().inheritInheritableThreadLocals(false).unstarted(() -> {
        }).getThreadGroup();
    }

    /**
     * Finds a plain platform thread group directly below {@code systemGroup}, preferring {@code "main"},
     * then a group permitting {@link Thread#NORM_PRIORITY}, then any other plain group.
     * Returns {@code null} if none can be found or a security manager denies enumeration.
     */
    private static ThreadGroup regularChildGroup(final ThreadGroup systemGroup) {
        try {
            // Grow the buffer until enumerate() does not fill it, preventing silent truncation under concurrent creation.
            int capacity = Math.max(4, systemGroup.activeGroupCount() + 4);
            ThreadGroup[] children;
            int count;
            for (;;) {
                children = new ThreadGroup[capacity];
                count = systemGroup.enumerate(children, false);
                if (count < capacity || capacity >= (1 << 16)) {
                    break;
                }
                capacity <<= 1;
            }

            ThreadGroup preferredFallback = null;
            ThreadGroup anyFallback = null;

            for (int i = 0; i < count; i++) {
                final ThreadGroup candidate = children[i];
                if (candidate.getClass() == ThreadGroup.class && (IOUtil.IS_PLATFORM_ANDROID || !isVirtualThreadGroup(candidate))) {
                    if ("main".equals(candidate.getName())) {
                        return candidate;
                    }

                    if (preferredFallback == null && candidate.getMaxPriority() >= Thread.NORM_PRIORITY) {
                        preferredFallback = candidate;
                    } else if (anyFallback == null) {
                        anyFallback = candidate;
                    }
                }
            }

            return preferredFallback != null ? preferredFallback : anyFallback;
        } catch (final SecurityException e) {
            return null;
        }
    }

    /**
     * Shutdown-hook body: shuts down every still-reachable registered executor service, then waits up
     * to 60 seconds in total for them to terminate.
     */
    private static void shutdownTrackedExecutors() {
        // No logging here: the logging backend installs its own shutdown hook, so logging from a hook is undefined.
        final List<ExecutorService> snapshot;

        synchronized (HOOKED_EXECUTORS) {
            snapshot = new ArrayList<>(HOOKED_EXECUTORS.size());
            for (final WeakReference<ExecutorService> ref : HOOKED_EXECUTORS) {
                final ExecutorService executorService = ref.get();

                if (executorService != null) {
                    snapshot.add(executorService);
                }
            }
        }

        for (final ExecutorService executorService : snapshot) {
            try {
                executorService.shutdown();
            } catch (final RuntimeException e) {
                // One misbehaving executor must not stop the others from being shut down.
            }
        }

        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);

        for (final ExecutorService executorService : snapshot) {
            try {
                //noinspection ResultOfMethodCallIgnored
                executorService.awaitTermination(Math.max(0L, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (final RuntimeException e) {
                // An executor whose lifecycle is managed elsewhere may refuse awaitTermination; the hook thread
                // must survive it to keep waiting for the others.
            }
        }
    }

    /**
     * Returns the default {@code EventBus} instance.
     * This is a singleton instance with identifier {@code "default"} that can be used throughout the application.
     *
     * <p>Asynchronous ({@link ThreadMode#THREAD_POOL_EXECUTOR}) deliveries run on the shared default executor.
     * On a standard JVM its worker threads are daemon threads: they never keep the JVM alive, and deliveries
     * still queued when the JVM exits may be abandoned. A shutdown hook installed on the first submission
     * to the default executor gives them up to 120 seconds to drain. No hook is installed if that happens while
     * the JVM is already shutting down or while a security manager denies {@code RuntimePermission("shutdownHooks")}.
     * Calling {@link System#exit(int)} from an asynchronous subscriber therefore delays exit by that full timeout,
     * because the hook waits for the very task that is blocked in {@code System.exit}. Once that hook has shut
     * the executor down, an asynchronous post (for example from another shutdown hook) is rejected; the
     * {@link RejectedExecutionException} is logged and the event is not delivered to that handler. On Android
     * the shared default executor is provided by {@code AndroidUtil.getThreadPoolExecutor()} (normally
     * {@code AsyncTask.THREAD_POOL_EXECUTOR}); {@code EventBus} neither configures its threads nor installs a
     * shutdown hook for it.</p>
     *
     * <p>On a standard JVM the shared workers start with the system context class loader and do not inherit
     * the posting thread's {@link InheritableThreadLocal} values. The pool and its shutdown hook avoid
     * application-defined thread groups when a regular top-level group is accessible. Workers are reused
     * across buses and time out after 180 idle seconds. Callbacks should restore any thread state they
     * change. With an active security manager on JDK 21-23, each submitted task runs under the posting
     * thread's access-control context without pinning that context on the pooled worker. Applications
     * requiring a particular thread context or lifecycle should supply their own executor through
     * {@link #create(String, Executor)} and shut it down when the application stops.</p>
     *
     * <p>When installed, a JVM shutdown hook keeps this library's class loader reachable until exit.
     * An application that bundles this library and must be unloadable should deliver only synchronously,
     * supply a plain {@link Executor} or {@link ForkJoinPool#commonPool()} via
     * {@link #create(String, Executor)}, or load the library from a shared class loader.</p>
     *
     * <pre>{@code
     * EventBus bus = EventBus.getDefault();
     * bus.post("Hello World");
     * }</pre>
     *
     * @return the default {@code EventBus} instance
     */
    @SuppressFBWarnings("MS_EXPOSE_REP")
    public static EventBus getDefault() {
        return INSTANCE;
    }

    /**
     * Creates a new {@code EventBus} instance with a randomly generated identifier.
     * This {@code EventBus} uses the default executor for asynchronous event delivery; on a standard JVM its
     * worker threads are daemon threads, so queued asynchronous deliveries never keep the JVM alive (see
     * {@link #getDefault()} for shutdown, worker-thread and Android behavior).
     *
     * <pre>{@code
     * EventBus bus = EventBus.create();
     * }</pre>
     *
     * @return a new {@code EventBus} instance
     */
    public static EventBus create() {
        return create(Strings.uuidWithoutHyphens());
    }

    /**
     * Creates a new {@code EventBus} instance with the specified identifier.
     * This {@code EventBus} uses the default executor for asynchronous event delivery; on a standard JVM its
     * worker threads are daemon threads, so queued asynchronous deliveries never keep the JVM alive (see
     * {@link #getDefault()} for shutdown, worker-thread and Android behavior).
     *
     * <pre>{@code
     * EventBus bus = EventBus.create("myEventBus");
     * }</pre>
     *
     * @param identifier a label for this {@code EventBus}, returned by {@link #identifier()}; it need not be unique and may be {@code null}
     * @return a new {@code EventBus} instance with the given identifier
     */
    public static EventBus create(final String identifier) {
        return new EventBus(identifier, DEFAULT_EXECUTOR);
    }

    /**
     * Creates a new {@code EventBus} instance with the specified identifier and executor.
     * The executor is used for asynchronous event delivery when {@link ThreadMode#THREAD_POOL_EXECUTOR} is specified.
     * If the supplied executor is an {@link ExecutorService} other than the shared default executor or
     * {@link ForkJoinPool#commonPool()}, it is registered, by identity, with a single process-wide JVM shutdown hook. At JVM exit that hook calls
     * {@code shutdown()} on every registered executor service that is still reachable and then waits up to
     * 60 seconds in total for them to terminate. Creating many buses over one executor service adds no further
     * hooks, and creating a bus while the JVM is already shutting down, or while a security manager denies
     * {@code RuntimePermission("shutdownHooks")}, registers nothing. A plain {@link Executor} is never shut down
     * by the bus, and neither is {@link ForkJoinPool#commonPool()}, which cannot be shut down and is never
     * registered (waiting for it at exit would wait for every unrelated task in the common pool). A wrapper around
     * the common pool is not recognized as such, so do not pass one.
     *
     * <p>Registration is weak, so a discarded bus does not pin its executor service. Once the object passed here
     * becomes unreachable, the hook neither shuts it down nor waits for it. That can happen to a decorator over a
     * pool, such as {@code Executors.newSingleThreadExecutor()}, while the pool behind it is still running queued
     * deliveries; keep a reference to such an executor service, or shut it down yourself, when those deliveries
     * must complete at exit. Installing the shutdown hook keeps this library's class loader reachable until JVM exit
     * (see {@link #getDefault()} for unloadable-application guidance). Calling {@link System#exit(int)} from a
     * subscriber running on a registered executor delays exit by the full 60 seconds, because the hook waits for
     * the very task that is blocked in {@code System.exit}. Once the hook has shut a registered executor service
     * down, an asynchronous post to it (from another shutdown hook, say) is normally rejected, logged and not delivered.</p>
     *
     * <pre>{@code
     * ExecutorService executor = Executors.newFixedThreadPool(4);
     * EventBus bus = EventBus.create("myEventBus", executor);
     * }</pre>
     *
     * @param identifier a label for this {@code EventBus}, returned by {@link #identifier()}; it need not be unique and may be {@code null}
     * @param executor the executor to use for asynchronous event delivery; must not be {@code null}
     * @return a new {@code EventBus} instance with the given identifier and executor
     * @throws IllegalArgumentException if {@code executor} is {@code null}
     */
    public static EventBus create(final String identifier, final Executor executor) {
        N.checkArgNotNull(executor, cs.executor);

        return new EventBus(identifier, executor);
    }

    /**
     * Returns the identifier this {@code EventBus} was created with. Identifiers are labels and need not be
     * unique: buses created with the same identifier are independent. Returns {@code null} if the bus was
     * created with a {@code null} identifier.
     *
     * <pre>{@code
     * EventBus bus = EventBus.create("myBus");
     * String id = bus.identifier();   // returns "myBus"
     * }</pre>
     *
     * @return the identifier of this {@code EventBus}, possibly {@code null}
     */
    public String identifier() {
        return identifier;
    }

    /**
     * Returns a short string representation of this bus including its {@link #identifier()}.
     *
     * @return a diagnostic string for this {@code EventBus}
     */
    @Override
    public String toString() {
        return "EventBus{identifier=" + identifier + "}";
    }

    /**
     * Returns subscribers with at least one handler for the given type and no effective event ID.
     * Equivalent to {@link #subscribers(String, Class) subscribers(null, eventType)}.
     *
     * @param eventType the proposed runtime type of an event, with primitive value types treated as their wrappers
     * @return a snapshot in unspecified order, with each subscriber instance included at most once
     * @throws IllegalArgumentException if {@code eventType} is {@code null}
     */
    public List<Object> subscribers(final Class<?> eventType) {
        return subscribers(null, eventType);
    }

    /**
     * Returns subscribers whose handlers match the ID and accept the given type. A handler accepts
     * its resolved parameter type and, unless {@link Subscribe#strictEventType()} is set, its subtypes
     * (and all additional bounds for an intersection type parameter). Primitive value types match their
     * wrappers; {@code void.class} never matches. A lambda targeting {@link Subscriber} directly accepts
     * every non-void event type on its ID because the type argument is erased.
     *
     * <p>This query ignores throttling, deduplication and executor availability. To check only whether
     * a match exists, use {@link #hasSubscribers(String, Class)}.</p>
     *
     * @param eventId the ID to match, or {@code null} or empty for handlers without an ID
     * @param eventType the proposed runtime type of an event, with primitive value types treated as their wrappers
     * @return a snapshot in unspecified order, with each subscriber instance included at most once
     * @throws IllegalArgumentException if {@code eventType} is {@code null}
     */
    public List<Object> subscribers(final String eventId, final Class<?> eventType) {
        N.checkArgNotNull(eventType, cs.eventType);

        final SubIdentifier[] subs = resolveSubscribers(normalizeEventId(eventId));
        if (subs.length == 0) {
            return new ArrayList<>(0);
        }

        final Class<?> matchType = wrapIfPrimitive(eventType);
        final List<Object> eventSubs = new ArrayList<>();
        Object lastMatch = null;

        for (final SubIdentifier sub : subs) {
            // A registration inserts all its handlers together into each LinkedHashSet. Replacement
            // removes the whole group first, so matching an instance once suffices for its entire run.
            if (sub.instance != lastMatch && sub.acceptsType(matchType)) {
                lastMatch = sub.instance;
                eventSubs.add(lastMatch);
            }
        }

        return eventSubs;
    }

    /**
     * Returns a snapshot of all registered subscriber instances in unspecified order.
     * Distinct instances that compare equal are included separately.
     *
     * @return a list independent of subsequent registrations and removals
     */
    public List<Object> allSubscribers() {
        if (subscriberCount == 0) {
            return new ArrayList<>(0);
        }

        synchronized (registryLock) {
            return new ArrayList<>(registrations.keySet());
        }
    }

    /**
     * Counts distinct registered instances. A subscriber with several handlers counts once.
     *
     * @return the number of registered subscribers
     * @see #allSubscribers()
     */
    public int countOfSubscribers() {
        return subscriberCount;
    }

    /**
     * Checks whether a handler without an event ID accepts the given type.
     * Equivalent to {@link #hasSubscribers(String, Class) hasSubscribers(null, eventType)} and
     * {@code !subscribers(eventType).isEmpty()}. To check across all event IDs, use
     * {@link #hasAnySubscribers(Class)}.
     *
     * @param eventType the proposed runtime type of an event, with primitive value types treated as their wrappers
     * @return {@code true} if at least one unqualified handler accepts the type
     * @throws IllegalArgumentException if {@code eventType} is {@code null}
     * @see #hasSubscribers(String, Class)
     * @see #hasAnySubscribers(Class)
     * @see #subscribers(Class)
     */
    public boolean hasSubscribers(final Class<?> eventType) {
        return hasSubscribers(null, eventType);
    }

    /**
     * Checks for a handler matching both the event ID and type. This is equivalent to
     * {@code !subscribers(eventId, eventType).isEmpty()} and stops at the first match.
     * The result is a snapshot and does not account for throttling or deduplication.
     *
     * <pre>{@code
     * if (bus.hasSubscribers("orders", OrderPlaced.class)) {
     *     bus.post("orders", new OrderPlaced(orderId));
     * }
     * }</pre>
     *
     * @param eventId the ID to match, or {@code null} or empty for handlers without an ID
     * @param eventType the proposed runtime type of an event, with primitive value types treated as their wrappers
     * @return {@code true} if a handler on this ID accepts the type
     * @throws IllegalArgumentException if {@code eventType} is {@code null}
     * @see #hasSubscribers(Class)
     * @see #hasAnySubscribers(Class)
     * @see #subscribers(String, Class)
     */
    public boolean hasSubscribers(final String eventId, final Class<?> eventType) {
        N.checkArgNotNull(eventType, cs.eventType);

        final SubIdentifier[] subs = resolveSubscribers(normalizeEventId(eventId));
        if (subs.length == 0) {
            return false;
        }

        final Class<?> matchType = wrapIfPrimitive(eventType);
        for (final SubIdentifier sub : subs) {
            if (sub.acceptsType(matchType)) {
                return true;
            }
        }

        return false;
    }

    /**
     * Checks whether a handler on any event ID accepts the given type. A matching handler may
     * require a specific ID. Use {@link #hasSubscribers(Class)} to check unqualified handlers or
     * {@link #hasSubscribers(String, Class)} to check one specific ID. As with
     * {@link #subscribers(String, Class)}, the result is a snapshot of routing eligibility and
     * ignores delivery filters.
     *
     * @param eventType the proposed runtime type of an event, with primitive value types treated as their wrappers
     * @return {@code true} if at least one handler accepts the type, regardless of ID
     * @throws IllegalArgumentException if {@code eventType} is {@code null}
     * @see #hasSubscribers(Class)
     * @see #hasSubscribers(String, Class)
     * @see #subscribers(String, Class)
     */
    public boolean hasAnySubscribers(final Class<?> eventType) {
        N.checkArgNotNull(eventType, cs.eventType);

        final SubIdentifier[] all = resolveAllHandlers();
        if (all.length == 0) {
            return false;
        }

        final Class<?> matchType = wrapIfPrimitive(eventType);
        for (final SubIdentifier sub : all) {
            if (sub.acceptsType(matchType)) {
                return true;
            }
        }

        return false;
    }

    /**
     * Returns an immutable snapshot of all registered handlers across every event ID.
     * Built atomically under the {@code registryLock} monitor so a handoff between IDs cannot be missed.
     */
    private SubIdentifier[] resolveAllHandlers() {
        SubIdentifier[] snapshot = allHandlersSnapshot;
        if (snapshot != null) {
            return snapshot;
        }

        synchronized (registryLock) {
            snapshot = allHandlersSnapshot;
            if (snapshot != null) {
                return snapshot;
            }
            int total = 0;
            for (final SubIdentifier[] subs : registrations.values()) {
                total += subs.length;
            }
            snapshot = new SubIdentifier[total];
            int offset = 0;
            for (final SubIdentifier[] subs : registrations.values()) {
                System.arraycopy(subs, 0, snapshot, offset, subs.length);
                offset += subs.length;
            }
            allHandlersSnapshot = snapshot;
            return snapshot;
        }
    }

    private static String normalizeEventId(final String eventId) {
        return eventId == null || eventId.isEmpty() ? null : eventId;
    }

    /**
     * Registers a {@link Subscriber} or an object with public, single-argument {@link Subscribe}
     * instance methods. Each handler keeps its declared event ID and thread mode. Registration can
     * invoke sticky handlers before this method returns.
     *
     * <p>An unannotated {@link Subscriber#on(Object)} whose event type resolves to {@code Object}
     * requires a non-empty ID. This includes lambdas targeting {@code Subscriber<E>} directly,
     * implementations of {@code Subscriber<Object>}, raw implementations and unbounded generic
     * implementations. Use {@link #register(Subscriber, String)} for these subscribers or annotate
     * the handler. A lambda targeting a subinterface such as
     * {@code interface TextListener extends Subscriber<String> {}} retains its event type and can
     * register here.</p>
     *
     * @param subscriber the subscriber to register
     * @return this bus
     * @throws IllegalArgumentException if {@code subscriber} is {@code null}, has no handlers, has an
     *         invalid {@link Subscribe} declaration or unresolved bridge target, inherits conflicting handler settings or event
     *         types, or has an unannotated {@link Subscriber#on(Object)} resolving to {@code Object}
     * @throws TypeNotPresentException if a handler depends on generic type information from a
     *         supertype whose type arguments or their bounds cannot be loaded and cannot be unambiguously recovered
     * @throws RuntimeException if a handler cannot be made accessible
     * @see #register(Object, String, ThreadMode)
     */
    public EventBus register(final Object subscriber) {
        return register(subscriber, null, null);
    }

    /**
     * Registers all handlers with an optional event ID override, preserving their thread modes.
     * A non-empty ID replaces every handler's annotated ID.
     *
     * @param subscriber the subscriber to register
     * @param eventId the override, or {@code null} or empty to keep each handler's ID
     * @return this bus
     * @throws IllegalArgumentException if {@code subscriber} is {@code null}, has no handlers, has an
     *         invalid {@link Subscribe} declaration or unresolved bridge target, inherits conflicting handler settings or event
     *         types, or has an unannotated {@link Subscriber#on(Object)} resolving to {@code Object}
     *         when {@code eventId} is {@code null} or empty
     * @throws TypeNotPresentException if a handler depends on generic type information from a
     *         supertype whose type arguments or their bounds cannot be loaded and cannot be unambiguously recovered
     * @throws RuntimeException if a handler cannot be made accessible
     * @see #register(Object, String, ThreadMode)
     */
    public EventBus register(final Object subscriber, final String eventId) {
        return register(subscriber, eventId, null);
    }

    /**
     * Registers all handlers with an optional thread mode override, preserving their event IDs.
     * {@link ThreadMode#THREAD_POOL_EXECUTOR} submits deliveries to this bus's executor, which
     * may run them inline. For subscribers that require an ID use {@link #register(Subscriber, String, ThreadMode)}.
     *
     * @param subscriber the subscriber to register
     * @param threadMode the override, or {@code null} to keep each handler's mode
     * @return this bus
     * @throws IllegalArgumentException if {@code subscriber} is {@code null}, has no handlers, has an
     *         invalid {@link Subscribe} declaration or unresolved bridge target, inherits conflicting handler settings or event
     *         types, has an unannotated {@link Subscriber#on(Object)} resolving to {@code Object},
     *         or {@code threadMode} is unsupported
     * @throws TypeNotPresentException if a handler depends on generic type information from a
     *         supertype whose type arguments or their bounds cannot be loaded and cannot be unambiguously recovered
     * @throws RuntimeException if a handler cannot be made accessible
     * @see #register(Object, String, ThreadMode)
     */
    public EventBus register(final Object subscriber, final ThreadMode threadMode) {
        return register(subscriber, null, threadMode);
    }

    /**
     * Registers an object by identity. A non-empty ID and a non-{@code null} thread mode override the
     * corresponding {@link Subscribe} settings on every handler. Sticky replay, strict type matching,
     * throttling and deduplication are configured through the annotation.
     *
     * <p>Registering the same instance again replaces its handlers, resets their filter history
     * and starts a new sticky replay. Deliveries already selected or queued may still run.
     * The bus retains the subscriber until {@link #unregister(Object)} removes it.</p>
     *
     * <p>Each sticky handler considers matching retained events on its effective channel in unspecified
     * order, using its effective thread mode and filters. Synchronous replay runs on the registering
     * thread. A custom executor may also run submitted tasks inline. Removing an event from that channel
     * before its turn skips that replay even if the same object is posted again. Unregistering or
     * replacing the subscriber stops the rest of that registration's replay. Callbacks already selected
     * for dispatch, including queued tasks, can still run.</p>
     *
     * <p>Failures follow {@link #post(String, Object)}. An {@link Error} from the executor or
     * a deduplication comparison can interrupt replay after the subscriber has been registered.</p>
     *
     * <pre>{@code
     * bus.register(mySubscriber, "userEvents", ThreadMode.THREAD_POOL_EXECUTOR);
     * }</pre>
     *
     * @param subscriber the subscriber to register
     * @param eventId the override, or {@code null} or empty to keep each handler's ID
     * @param threadMode the override, or {@code null} to keep each handler's mode
     * @return this bus
     * @throws IllegalArgumentException if {@code subscriber} is {@code null}, has no handlers, has an
     *         invalid {@link Subscribe} declaration or unresolved bridge target, inherits conflicting handler settings or event
     *         types, has an unannotated {@link Subscriber#on(Object)} resolving to {@code Object}
     *         when {@code eventId} is {@code null} or empty, or {@code threadMode} is unsupported
     * @throws TypeNotPresentException if a handler depends on generic type information from a
     *         supertype whose type arguments or their bounds cannot be loaded and cannot be unambiguously recovered
     * @throws RuntimeException if a handler cannot be made accessible
     * @see #register(Object)
     */
    public EventBus register(final Object subscriber, final String eventId, final ThreadMode threadMode) {
        N.checkArgNotNull(subscriber, cs.subscriber);

        if (threadMode != null && !isSupportedThreadMode(threadMode)) {
            throw new IllegalArgumentException("Unsupported thread mode: " + threadMode);
        }

        final Class<?> subscriberClass = subscriber.getClass();
        final List<SubIdentifier> subIdentifiers = classMetaSubMap.get(subscriberClass);

        if (subIdentifiers.isEmpty()) {
            throw new IllegalArgumentException("No subscriber method found in class: " + ClassUtil.getCanonicalClassName(subscriberClass));
        }

        final String normalizedEventId = normalizeEventId(eventId);
        final SubIdentifier[] registration = new SubIdentifier[subIdentifiers.size()];
        boolean hasStickySub = false;

        for (int i = 0; i < registration.length; i++) {
            final SubIdentifier sub = subIdentifiers.get(i);
            if (sub.isUnannotatedSubscriberContract() && sub.parameterType == Object.class && sub.additionalBounds == null && normalizedEventId == null) {
                throw new IllegalArgumentException("An unannotated Subscriber.on resolving to Object requires a non-empty event ID");
            }

            registration[i] = new SubIdentifier(sub, subscriber, normalizedEventId, threadMode);
            hasStickySub |= sub.sticky;
        }

        if (logger.isDebugEnabled()) {
            logger.debug("Registering subscriber: {} with eventId: {} and thread mode: {}", diagnosticString(subscriber), eventId, threadMode);
        }

        StickyChannel[] replayChannels = null;
        StickyEvent[][] replaySnapshots = null;
        synchronized (registryLock) {
            final SubIdentifier[] previous = registrations.put(subscriber, registration);
            replaceHandlers(previous, registration);
            allHandlersSnapshot = null;
            // Publish the updated count only after routes and cached snapshots are invalidated so lock-free
            // readers observing countOfSubscribers() cannot read a stale empty snapshot.
            if (previous == null) {
                subscriberCount = registrations.size();
                registrationsPeak = Math.max(registrationsPeak, subscriberCount);
            }

            if (hasStickySub) {
                for (int i = 0; i < registration.length; i++) {
                    final SubIdentifier sub = registration[i];
                    if (!sub.sticky) {
                        continue;
                    }
                    final StickyChannel channel = stickyChannelFor(sub.eventId);
                    if (channel != null && !channel.events.isEmpty()) {
                        if (replayChannels == null) {
                            replayChannels = new StickyChannel[registration.length];
                            replaySnapshots = new StickyEvent[registration.length][];
                        }
                        replayChannels[i] = channel;
                        replaySnapshots[i] = channel.retainedEvents();
                    }
                }
            }

            if (previous != null) {
                compactRoutes(previous); // Registering a burst again under another ID empties the old route.
            }
        }

        if (replayChannels != null) {
            replayStickyEvents(registration, replayChannels, replaySnapshots);
        }

        return this;
    }

    private void replayStickyEvents(final SubIdentifier[] registration, final StickyChannel[] replayChannels, final StickyEvent[][] replaySnapshots) {
        for (int i = 0; i < registration.length; i++) {
            final StickyEvent[] snapshot = replaySnapshots[i];
            if (snapshot == null) {
                continue;
            }

            final SubIdentifier sub = registration[i];
            final StickyChannel channel = replayChannels[i];

            for (final StickyEvent retained : snapshot) {
                if (!sub.acceptsType(retained.event.getClass())) {
                    continue;
                }

                synchronized (registryLock) {
                    if (registrations.get(sub.instance) != registration) {
                        return; // A replacement registration performs its own replay.
                    }
                    // Compare tokens, not events: a callback can remove the event and post the same instance again.
                    // A channel is always emptied before it is dropped, so a detached one holds no token either.
                    if (channel.events.get(retained.event) != retained) {
                        continue;
                    }
                }

                try {
                    dispatch(sub, retained.event);
                } catch (final Exception e) {
                    logger.error("Failed to post sticky event: " + diagnosticString(retained.event) + " with eventId: " + sub.eventId + " to subscriber: "
                            + diagnosticString(sub), e);
                }
            }
        }
    }

    /**
     * Discovers the handler prototypes shared by all buses for this subscriber class. Grouping uses
     * the method that receives a virtual call, while event matching uses the selected declaration's
     * generic parameter resolved in the concrete subscriber's context.
     */
    private static List<SubIdentifier> discoverSubscriberMethods(final Class<?> subscriberClass) {
        // Dynamic proxies, lambdas/method references, and MethodHandleProxies adapters implement
        // interfaces via generated stubs that lack generic signatures and may omit ACC_BRIDGE
        // (for example, LambdaMetafactory.altMetafactory bridges on JDK 21 or MethodHandleProxies
        // hidden wrappers on JDK 22+). Resolve signatures from the interface contracts instead.
        final boolean isProxy = Proxy.isProxyClass(subscriberClass);
        final boolean isAdapter = usesInterfaceSignatures(subscriberClass, isProxy);
        // Fast path for the overwhelmingly common plain lambda / method reference targeting Subscriber<E> directly.
        if (isAdapter && !isProxy && isUntypedSubscriber(subscriberClass)) {
            return UNTYPED_SUBSCRIBER_PROTOTYPE;
        }

        final Map<HandlerSignature, List<Candidate>> annotatedMethods = new LinkedHashMap<>();
        final TypeBindings eventBindings = typeBindings(subscriberClass, false);
        final InterfaceSignatures interfaceSignatures = isAdapter ? new InterfaceSignatures(subscriberClass) : null;

        for (final var entry : eventBindings.map.entrySet()) {
            final Class<?> supertype = entry.getKey();
            final boolean isInterface = supertype.isInterface();
            final Map<TypeVariable<?>, Type> bindings = entry.getValue();

            for (final Method method : supertype.getDeclaredMethods()) {
                if (method.isSynthetic() || !method.isAnnotationPresent(Subscribe.class)) {
                    continue;
                }

                final int modifiers = method.getModifiers();
                if (Modifier.isStatic(modifiers)) {
                    if (isInterface) {
                        continue; // Static interface methods are never inherited.
                    }

                    throw new IllegalArgumentException("Subscriber method must not be static: " + method);
                }

                if (!Modifier.isPublic(modifiers)) {
                    if (isInterface) {
                        continue; // Private interface helper methods are never inherited (JLS 9.4.1).
                    }

                    throw new IllegalArgumentException("Subscriber method must be public: " + method);
                }

                if (method.getParameterCount() != 1) {
                    throw new IllegalArgumentException(method + " has " + method.getParameterCount() + " parameters. Subscriber methods require exactly one.");
                }

                final Class<?> erasedType = method.getParameterTypes()[0];
                final ResolvedType resolved = resolvedHandlerParameter(subscriberClass, method, erasedType, bindings, eventBindings,
                        interfaceSignatures != null);
                final HandlerSignature signature = handlerSignature(subscriberClass, method, erasedType, interfaceSignatures);
                annotatedMethods.computeIfAbsent(signature, key -> new ArrayList<>(1)).add(new Candidate(method, erasedType, resolved));
            }
        }

        final boolean isSubscriber = Subscriber.class.isAssignableFrom(subscriberClass);
        final HandlerSignature subscriberSignature = isSubscriber ? handlerSignature(subscriberClass, SUBSCRIBER_ON_METHOD, Object.class, interfaceSignatures)
                : null;

        // Making a method accessible can fail in a named module. Only attempt it for selected declarations.
        final List<SubIdentifier> handlers = new ArrayList<>(annotatedMethods.size() + 1);
        boolean subscriberHandled = false;

        for (final var entry : annotatedMethods.entrySet()) {
            final HandlerSignature signature = entry.getKey();
            final Candidate selected = mostSpecificSubscriber(entry.getValue());
            final boolean matchesSubscriberSlot = isSubscriber && signature.equals(subscriberSignature);

            if (matchesSubscriberSlot) {
                subscriberHandled = true;
                // On a proxy/interface adapter, an unrelated annotated interface can collide on Subscriber.on's
                // erased stub with an incompatible event type (for example Subscriber<String> vs Listener<Integer>).
                if (interfaceSignatures != null) {
                    // Unlike a class, a proxy can implement Subscriber<String> and Subscriber<Integer>. Resolving the
                    // contract rejects that, so do it even if the annotated method belongs to one of them.
                    final ResolvedType subscriberEventType = subscriberEventType(subscriberClass, eventBindings, true);
                    if (!Subscriber.class.isAssignableFrom(selected.method.getDeclaringClass())
                            && !equivalentType(selected.resolvedType, subscriberEventType)) {
                        throw new IllegalArgumentException(
                                "Conflicting @Subscribe and Subscriber declarations: " + selected.method + " (" + selected.resolvedType.primary.getTypeName()
                                        + ") and " + SUBSCRIBER_ON_METHOD + " (" + subscriberEventType.primary.getTypeName() + ")");
                    }
                }
            }

            final ResolvedType effectiveType = interfaceSignatures == null
                    ? implementationType(subscriberClass, selected.method, selected.resolvedType, signature, eventBindings)
                    : selected.resolvedType;
            // Non-proxy implementations of Subscriber can invoke Subscriber.on(Object) directly without
            // reflection or JPMS opens; proxies keep Method.invoke so InvocationHandler receives the narrower Method.
            final boolean directSubscriber = matchesSubscriberSlot && !isProxy;
            final Method invocable = directSubscriber || isProxy ? selected.method
                    : resolveInvocableMethod(subscriberClass, selected.method, signature, interfaceSignatures, eventBindings.map.keySet());
            handlers.add(new SubIdentifier(selected.method, invocable, effectiveType.primary, effectiveType.additionalBounds, directSubscriber));
        }

        // Invoke the interface contract unless its implementation already has subscription metadata. Resolve its event
        // type only here: failing because it is unknown would reject subscribers whose annotated method supplies it.
        if (isSubscriber && !subscriberHandled) {
            final ResolvedType subscriberEventType = subscriberEventType(subscriberClass, eventBindings, interfaceSignatures != null);
            final ResolvedType effectiveType = interfaceSignatures == null
                    ? implementationType(subscriberClass, SUBSCRIBER_ON_METHOD, subscriberEventType, subscriberSignature, eventBindings)
                    : subscriberEventType;
            handlers.add(new SubIdentifier(SUBSCRIBER_ON_METHOD, SUBSCRIBER_ON_METHOD, effectiveType.primary, effectiveType.additionalBounds, true));
        }

        return List.copyOf(handlers);
    }

    private static ResolvedType subscriberEventType(final Class<?> subscriberClass, final TypeBindings eventBindings, final boolean interfaceAdapter) {
        return resolvedHandlerParameter(subscriberClass, SUBSCRIBER_ON_METHOD, Object.class, eventBindings.map.getOrDefault(Subscriber.class, Map.of()),
                eventBindings, interfaceAdapter);
    }

    /** Returns whether an interface adapter implements only the raw {@link Subscriber}, as a lambda targeting it directly does. */
    private static boolean isUntypedSubscriber(final Class<?> adapter) {
        try {
            final Type[] interfaces = genericInfo(adapter::getGenericInterfaces);
            return interfaces.length == 1 && interfaces[0] == Subscriber.class;
        } catch (final TypeNotPresentException e) {
            return false;
        }
    }

    private static boolean usesInterfaceSignatures(final Class<?> subscriberClass, final boolean isProxy) {
        if (isProxy) {
            return true;
        }
        if (!subscriberClass.isSynthetic() || subscriberClass.getSuperclass() != Object.class || subscriberClass.getInterfaces().length == 0) {
            return false;
        }
        for (final Method method : subscriberClass.getDeclaredMethods()) {
            if (!method.isSynthetic() && method.isAnnotationPresent(Subscribe.class)) {
                return false;
            }
        }
        return true;
    }

    /**
     * A bridge can narrow an inherited handler beyond its recoverable generic bounds. Use its target's
     * parameter before applying delivery filters, even if only the inherited method has an annotation.
     * When a concrete subclass extends a raw supertype and overrides an inherited handler with a broader
     * erased parameter (for example {@code on(Object)} without {@code @Subscribe}), widen the accepted
     * type to match the actual overriding implementation. Non-raw overrides (or overrides sitting at/above
     * a raw intermediate superclass, or methods using method-level type parameters) preserve the annotated
     * declaration's bounds.
     */
    private static ResolvedType implementationType(final Class<?> subscriberClass, final Method declaration, final ResolvedType resolved,
            final HandlerSignature signature, final TypeBindings eventBindings) {
        final Class<?> parameter = wrapIfPrimitive((Class<?>) signature.parameterType);
        if (parameter != resolved.primary && resolved.primary.isAssignableFrom(parameter)) {
            return new ResolvedType(parameter, resolved.additionalBounds);
        }

        final Class<?> declaring = declaration.getDeclaringClass();
        if (!eventBindings.rawDerived.contains(declaring) || declaration.getTypeParameters().length > 0) {
            return resolved;
        }
        final Method concrete = inheritedMethod(subscriberClass, declaration);
        // Follow visibility bridges on public subclasses of non-public raw overrides so widening still applies.
        final Method target = concrete.isBridge() ? bridgeTarget(concrete) : concrete;
        final Class<?> targetClass = target.getDeclaringClass();
        if (target.isBridge() || target.equals(declaration) || targetClass.isAssignableFrom(declaring)
                || (targetClass != subscriberClass && !typeBindings(targetClass, false).rawDerived.contains(declaring))) {
            return resolved;
        }

        final Class<?> targetErased = target.getParameterTypes()[0];
        final ResolvedType targetResolved = resolvedParameter(target, targetErased, eventBindings.map.getOrDefault(targetClass, Map.of()));
        if (isStrictlyWider(targetResolved, resolved)) {
            return targetResolved;
        }
        return resolved;
    }

    private static boolean isStrictlyWider(final ResolvedType candidate, final ResolvedType current) {
        return satisfies(current, candidate) && !satisfies(candidate, current);
    }

    /** Returns whether every runtime value satisfying {@code narrower} also satisfies {@code wider}. */
    private static boolean satisfies(final ResolvedType narrower, final ResolvedType wider) {
        if (!isSatisfiedBy(wider.primary, narrower)) {
            return false;
        }
        if (wider.additionalBounds != null) {
            for (final Class<?> bound : wider.additionalBounds) {
                if (!isSatisfiedBy(bound, narrower)) {
                    return false;
                }
            }
        }
        return true;
    }

    private static boolean equivalentType(final ResolvedType first, final ResolvedType second) {
        return first.equals(second) || (satisfies(first, second) && satisfies(second, first));
    }

    private static boolean isSatisfiedBy(final Class<?> requiredBound, final ResolvedType type) {
        if (requiredBound.isAssignableFrom(type.primary)) {
            return true;
        }
        if (type.additionalBounds != null) {
            for (final Class<?> bound : type.additionalBounds) {
                if (requiredBound.isAssignableFrom(bound)) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Picks an already publicly accessible {@link Method} for reflective dispatch when the annotated declaration sits
     * on a non-public class: a visibility bridge in a public subclass, or a public superclass or interface method that
     * the handler implements. All of them have the handler's signature, so a virtual call reaches the same body, and
     * modules that only export the package need not open it for {@code setAccessible(true)}.
     */
    private static Method resolveInvocableMethod(final Class<?> subscriberClass, final Method declaration, final HandlerSignature signature,
            final InterfaceSignatures interfaceSignatures, final Set<Class<?>> supertypes) {
        if (isPubliclyAccessible(declaration)) {
            return declaration;
        }
        for (final Class<?> supertype : supertypes) {
            for (final Method candidate : supertype.getDeclaredMethods()) {
                if (candidate.getName().equals(signature.name) && candidate.getParameterCount() == 1 && !Modifier.isStatic(candidate.getModifiers())
                        && isPubliclyAccessible(candidate)
                        && handlerSignature(subscriberClass, candidate, candidate.getParameterTypes()[0], interfaceSignatures).equals(signature)) {
                    return candidate;
                }
            }
        }
        return declaration;
    }

    private static boolean isPubliclyAccessible(final Method method) {
        if (!Modifier.isPublic(method.getModifiers())) {
            return false;
        }
        final Class<?> declaring = method.getDeclaringClass();
        if (!Modifier.isPublic(declaring.getModifiers())) {
            return false;
        }
        return declaring.getModule().isExported(declaring.getPackageName(), EventBus.class.getModule());
    }

    private record HandlerSignature(String name, Type parameterType) {
        static HandlerSignature erased(final Method method) {
            return new HandlerSignature(method.getName(), method.getParameterTypes()[0]);
        }
    }

    private static HandlerSignature handlerSignature(final Class<?> subscriberClass, final Method declaration, final Class<?> erasedType,
            final InterfaceSignatures interfaceSignatures) {
        if (interfaceSignatures != null) {
            return interfaceSignatures.representative(new HandlerSignature(declaration.getName(), erasedType));
        }
        // resolveInvocableMethod also asks about bridges. One declared by the subscriber class itself stands for its target:
        // it can be the only public entry to a final method that the class inherits from a non-public one.
        if (declaration.getDeclaringClass() == subscriberClass && !declaration.isBridge()) {
            return new HandlerSignature(declaration.getName(), erasedType);
        }

        final Method method = inheritedMethod(subscriberClass, declaration);
        return HandlerSignature.erased(method.isBridge() ? bridgeTarget(method) : method);
    }

    private static Method inheritedMethod(final Class<?> type, final Method declaration) {
        try {
            return type.getMethod(declaration.getName(), declaration.getParameterTypes());
        } catch (final NoSuchMethodException e) {
            // Every caller supplies a public method declared by the class or one of its supertypes.
            throw new AssertionError(e);
        }
    }

    /** Resolves interface-adapter callbacks once per subscriber class, independently of interface order. */
    private static final class InterfaceSignatures {
        private final Class<?>[] contracts;
        private final Map<Class<?>, Map<TypeVariable<?>, Type>> bindings;
        private final Set<HandlerSignature> rawDeclarations = new HashSet<>();
        private final Map<HandlerSignature, HandlerSignature> aliases = new HashMap<>();

        InterfaceSignatures(final Class<?> adapter) {
            contracts = adapter.getInterfaces();
            bindings = typeBindings(adapter, true).map;
            final List<Method> callbacks = new ArrayList<>();
            // A sibling interface can supply the raw subsignature (JLS 8.4.2), even without a bridge.
            // Index actual declarations before resolving any annotated callbacks or implicit Subscriber.on.
            for (final var entry : bindings.entrySet()) {
                final Class<?> contract = entry.getKey();
                if (!contract.isInterface()) {
                    continue;
                }
                final Map<TypeVariable<?>, Type> contractBindings = entry.getValue();
                for (final Method method : contract.getDeclaredMethods()) {
                    if (method.isSynthetic() || method.getParameterCount() != 1) {
                        continue;
                    }
                    final int modifiers = method.getModifiers();
                    if (!Modifier.isPublic(modifiers) || Modifier.isStatic(modifiers)) {
                        continue;
                    }
                    if (contract == Subscriber.class || method.isAnnotationPresent(Subscribe.class)) {
                        callbacks.add(method);
                    }
                    try {
                        // The raw type may also be supplied by a contract such as Subscriber<List>.
                        if (signatureType(genericParameter(method), contractBindings, method, null) instanceof Class<?> parameter) {
                            rawDeclarations.add(new HandlerSignature(method.getName(), parameter));
                        }
                    } catch (final TypeNotPresentException ignored) {
                        // Missing optional type information cannot establish a raw declaration.
                    }
                }
            }

            // Declarations with the same erased parameters invoke one adapter stub, regardless of
            // generic arguments. Different stubs can still implement the same specialized callback.
            // Join them before picking annotations so the result is independent of interface order.
            final Map<HandlerSignature, HandlerSignature> stubBySignature = new HashMap<>();
            for (final Method callback : callbacks) {
                final HandlerSignature stub = HandlerSignature.erased(callback);
                final HandlerSignature signature = new HandlerSignature(callback.getName(), parameter(callback, stub));
                final HandlerSignature previous = stubBySignature.putIfAbsent(signature, stub);
                if (previous != null) {
                    join(previous, stub);
                }
            }
        }

        private void join(final HandlerSignature left, final HandlerSignature right) {
            final HandlerSignature first = representative(left);
            final HandlerSignature second = representative(right);
            if (!first.equals(second)) {
                aliases.put(second, first);
            }
        }

        HandlerSignature representative(HandlerSignature stub) {
            HandlerSignature parent;
            while ((parent = aliases.get(stub)) != null) {
                stub = parent;
            }
            return stub;
        }

        private Type parameter(final Method declaration, final HandlerSignature stub) {
            // Only subinterfaces of this declaration can override it. Unrelated interfaces may
            // expose the same erased proxy stub with completely different type arguments.
            final Class<?> declaring = declaration.getDeclaringClass();
            Type override = null;
            for (final Class<?> contract : contracts) {
                if (contract == declaring || !declaring.isAssignableFrom(contract)) {
                    continue;
                }
                final Method inherited = inheritedMethod(contract, declaration);
                if (inherited.equals(declaration) || !declaring.isAssignableFrom(inherited.getDeclaringClass())) {
                    continue;
                }
                // An unannotated override contributes no metadata, but its bridge still connects
                // the parent's erased method to the adapter method shared with sibling interfaces.
                final Method target = inherited.isBridge() ? bridgeTarget(inherited) : inherited;
                join(stub, HandlerSignature.erased(target));
                final Type parameter = normalizedParameter(target);
                if (override != null && !override.equals(parameter)) {
                    throw new IllegalArgumentException("Conflicting interface overrides of " + declaration);
                }
                override = parameter;
            }
            return override == null ? normalizedParameter(declaration) : override;
        }

        private Type normalizedParameter(final Method method) {
            final Map<TypeVariable<?>, Type> methodBindings = bindings.getOrDefault(method.getDeclaringClass(), Map.of());
            final Type parameter = signatureParameter(method, methodBindings);
            if (parameter instanceof ParameterizedSignature || parameter instanceof ArraySignature) {
                // Without an actual on(List), on(List<Integer>) and an inherited on(T) specialized
                // to List<String> remain independent overloads.
                final Class<?> erasure = eventType(parameter, methodBindings);
                if (rawDeclarations.contains(new HandlerSignature(method.getName(), erasure))) {
                    return erasure;
                }
            }
            return parameter;
        }
    }

    private static Method bridgeTarget(final Method method) {
        // Resolve in the class that generated the bridge. For example, Mid<U extends Number> may override
        // Base<U>.on(U) with on(Number). A later subclass fixing U to Integer still invokes on(Number).
        final Class<?> bridgeOwner = method.getDeclaringClass();
        final String name = method.getName();
        final Class<?> erasedType = method.getParameterTypes()[0];
        final TypeBindings typeBindings = typeBindings(bridgeOwner, true);
        final Map<Class<?>, Map<TypeVariable<?>, Type>> bindings = typeBindings.map;
        final List<Method> implementations = new ArrayList<>();
        boolean hasPrimitive = false;
        Type bridgedType = null;
        Map<TypeVariable<?>, Type> bridgedBindings = Map.of();

        for (final var entry : bindings.entrySet()) {
            final Class<?> supertype = entry.getKey();
            final Map<TypeVariable<?>, Type> supertypeBindings = entry.getValue();
            for (final Method member : supertype.getDeclaredMethods()) {
                if (!member.getName().equals(name) || member.getParameterCount() != 1 || member.isBridge()) {
                    continue;
                }
                final int modifiers = member.getModifiers();
                if (Modifier.isStatic(modifiers) || !isOverridableFrom(member, modifiers, bridgeOwner)) {
                    continue;
                }

                if (bridgedType == null && member.getParameterTypes()[0] == erasedType) {
                    bridgedType = signatureParameter(member, supertypeBindings);
                    bridgedBindings = supertypeBindings;
                }
                if (!Modifier.isAbstract(modifiers) || supertype == bridgeOwner) {
                    // Classes are visited most-specific first. A visibility bridge can forward to the
                    // same erased signature in a hidden superclass. Excluding that implementation would
                    // redirect it back to the generic ancestor and split one override into two handlers.
                    implementations.add(member);
                    hasPrimitive |= member.getParameterTypes()[0].isPrimitive();
                }
            }
        }

        // A raw List parameter can override List<String> by erasure, but List<Integer> cannot.
        if (bridgedType == null) {
            return method;
        }
        final Class<?> erasure = eventType(bridgedType, bridgedBindings);
        if (hasPrimitive && !(bridgedType instanceof TypeVariable<?>)) {
            // Kotlin can implement Subscriber<Integer> with on(int) alongside on(Integer). javac targets
            // the boxed overload instead. Scala can even erase Subscriber[Int] to Subscriber<Object>.
            // Only the bridge body distinguishes competing targets. A single unboxing target needs no I/O.
            Method unboxing = null;
            boolean hasReference = false;
            for (final Method implementation : implementations) {
                final Class<?> param = implementation.getParameterTypes()[0];
                if (!param.isPrimitive()) {
                    // An inherited on(N extends Number) can implement Subscriber<Integer> even though
                    // its descriptor still takes Number. Compare the specialized signature as well.
                    hasReference |= erasure.isAssignableFrom(param)
                            || bridgedType.equals(signatureParameter(implementation, bindings.get(implementation.getDeclaringClass())));
                } else if (!erasure.isAssignableFrom(wrapIfPrimitive(param))) {
                    continue;
                } else if (unboxing == null) {
                    unboxing = implementation;
                } else if (unboxing.getParameterTypes()[0] != param) {
                    return BridgeTarget.resolve(method, implementations);
                }
            }
            if (unboxing != null) {
                return hasReference ? BridgeTarget.resolve(method, implementations) : unboxing;
            }
        }
        for (final Method implementation : implementations) {
            final Type parameter = signatureParameter(implementation, bindings.getOrDefault(implementation.getDeclaringClass(), Map.of()));
            if (parameter.equals(bridgedType) || (!(bridgedType instanceof TypeVariable<?>) && parameter == erasure)) {
                return implementation;
            }
        }
        // If getGenericInterfaces() threw TypeNotPresentException on an unrelated interface, the superinterface's
        // generic argument was erased. Recover the bridge target if a unique narrower concrete implementation exists.
        if (typeBindings.degraded && erasure == erasedType) {
            Method uniqueNarrower = null;
            for (final Method implementation : implementations) {
                final Class<?> param = implementation.getParameterTypes()[0];
                if (param != erasedType && erasedType.isAssignableFrom(param)) {
                    if (uniqueNarrower != null && uniqueNarrower.getParameterTypes()[0] != param) {
                        return method;
                    }
                    if (uniqueNarrower == null) {
                        uniqueNarrower = implementation;
                    }
                }
            }
            if (uniqueNarrower != null) {
                return uniqueNarrower;
            }
        }
        return method;
    }

    // A public override can widen access. Its non-public ancestor explains the bridge even
    // though only public methods can contribute subscription metadata.
    // Per JLS 8.4.8.1, a package-private method is inherited only if every class along the chain
    // from owner up to member's declaring class resides in the same runtime package.
    private static boolean isOverridableFrom(final Method member, final int modifiers, final Class<?> owner) {
        if (Modifier.isPublic(modifiers) || Modifier.isProtected(modifiers)) {
            return true;
        }
        if (Modifier.isPrivate(modifiers)) {
            return false;
        }
        final Class<?> declaring = member.getDeclaringClass();
        for (Class<?> current = owner; current != null && current != declaring; current = current.getSuperclass()) {
            if (!sameRuntimePackage(current, declaring)) {
                return false;
            }
        }
        return declaring.isAssignableFrom(owner);
    }

    private static boolean sameRuntimePackage(final Class<?> first, final Class<?> second) {
        return first.getClassLoader() == second.getClassLoader() && first.getPackageName().equals(second.getPackageName());
    }

    // These structural keys are used only during discovery. Type arguments distinguish overloads
    // even though both handlers will ultimately route events by the same raw class.
    private record ParameterizedSignature(Class<?> rawType, Type owner, List<Type> arguments) implements Type {
    }

    private record ArraySignature(Type component) implements Type {
    }

    /** Captures wildcard shape plus any JLS 5.1.10 capture-conversion upper bound from the type parameter. */
    private record WildcardSignature(boolean lowerBounded, Type bound, Class<?> upperBound) implements Type {
    }

    /** Position-indexed method type parameter so alpha-equivalent generic methods compare equal. */
    private record MethodTypeVariableSignature(int index, List<Type> bounds) implements Type {
    }

    /** Cycle-breaking back-reference for F-bounded method type parameters such as {@code <T extends Comparable<T>>}. */
    private record MethodTypeVariableRef(int index) implements Type {
    }

    private static Type signatureParameter(final Method method, final Map<TypeVariable<?>, Type> bindings) {
        try {
            final Type parameter = signatureType(genericParameter(method), bindings, method, null);
            // If the bounds are unavailable, erasing T and U to Object would let whichever overload reflection
            // lists first claim Subscriber<T>. The signature still identifies the variable that implements it.
            if (parameter instanceof TypeVariable<?> variable && missingBound(variable, Map.of()) != null) {
                return variable;
            }
            return parameter instanceof TypeVariable<?> || parameter instanceof MethodTypeVariableSignature ? eventType(parameter, bindings) : parameter;
        } catch (final TypeNotPresentException e) {
            return method.getParameterTypes()[0];
        }
    }

    private static Type signatureType(final Type type, final Map<TypeVariable<?>, Type> bindings, final Method method,
            Set<TypeVariable<?>> resolvingMethodVars) {
        if (type instanceof TypeVariable<?> variable) {
            // Class.getMethod / getDeclaredMethods return defensive Method clones, so compare with equals().
            if (method != null && method.equals(variable.getGenericDeclaration())) {
                final TypeVariable<?>[] methodVars = method.getTypeParameters();
                int index = 0;
                for (int i = 0; i < methodVars.length; i++) {
                    if (methodVars[i].equals(variable)) {
                        index = i;
                        break;
                    }
                }
                if (resolvingMethodVars == null) {
                    resolvingMethodVars = new HashSet<>();
                }
                if (!resolvingMethodVars.add(variable)) {
                    return new MethodTypeVariableRef(index);
                }
                try {
                    final Type[] rawBounds = variableBounds(variable);
                    final List<Type> resolvedBounds = new ArrayList<>(rawBounds.length);
                    for (final Type bound : rawBounds) {
                        resolvedBounds.add(signatureType(bound, bindings, method, resolvingMethodVars));
                    }
                    return new MethodTypeVariableSignature(index, resolvedBounds);
                } finally {
                    resolvingMethodVars.remove(variable);
                }
            }
            return bindings.getOrDefault(variable, variable);
        }
        if (type instanceof ParameterizedType parameterized) {
            final Type[] actual = parameterized.getActualTypeArguments();
            final List<Type> arguments = new ArrayList<>(actual.length);
            for (final Type argument : actual) {
                arguments.add(signatureType(argument, bindings, method, resolvingMethodVars));
            }
            return new ParameterizedSignature((Class<?>) parameterized.getRawType(),
                    signatureType(parameterized.getOwnerType(), bindings, method, resolvingMethodVars), arguments);
        }
        if (type instanceof GenericArrayType array) {
            final Type component = signatureType(array.getGenericComponentType(), bindings, method, resolvingMethodVars);
            return component instanceof Class<?> clazz ? clazz.arrayType() : new ArraySignature(component);
        }
        if (type instanceof WildcardType wildcard) {
            try {
                final Type[] lower = genericInfo(wildcard::getLowerBounds);
                return new WildcardSignature(lower.length > 0,
                        signatureType(lower.length > 0 ? lower[0] : upperBound(wildcard), bindings, method, resolvingMethodVars), null);
            } catch (final TypeNotPresentException e) {
                // Unlike other type arguments, wildcard bounds load only when they are read. The signature then still
                // identifies the raw type, so an unloadable bound must not fail the registration.
                return new WildcardSignature(false, Object.class, null);
            }
        }
        return type;
    }

    /**
     * Resolved event parameter type plus optional extra intersection bounds (null in the common single-bound case).
     * Also serves as the binding of a type variable that carries such extra bounds.
     */
    private static final class ResolvedType implements Type {
        final Class<?> primary;
        final Class<?>[] additionalBounds;

        ResolvedType(final Class<?> primary, final Class<?>[] additionalBounds) {
            // Events are always objects. A Kotlin on(int) and an inherited on(Integer) must compare as the same type.
            this.primary = wrapIfPrimitive(primary);
            this.additionalBounds = additionalBounds;
        }

        @Override
        public boolean equals(final Object obj) {
            return this == obj || (obj instanceof ResolvedType other && primary == other.primary && Arrays.equals(additionalBounds, other.additionalBounds));
        }

        @Override
        public int hashCode() {
            return 31 * primary.hashCode() + Arrays.hashCode(additionalBounds);
        }
    }

    /**
     * Sentinel for a missing generic argument or an argument whose bounds could not be loaded.
     * Only the latter can use declared bounds without losing a potentially more specific specialization.
     * Propagated across multi-hop interface chains (e.g. {@code Mid<T> extends Subscriber<T>}) so handlers
     * depending on lost arguments either recover from a unique concrete bridge target or fail fast.
     */
    private record DegradedBinding(TypeNotPresentException cause, boolean missingBound) implements Type {
    }

    /**
     * Order-independent per-variable accumulator of inherited concrete bindings, raw-path constraints,
     * and degraded (missing-dependency) provenance. Combining paths via set union guarantees identical
     * results for any permutation of N proxy interfaces and defers errors until an actual handler
     * parameter depends on the variable.
     */
    private static final class BindingAccumulator implements Type {
        final Class<?> declaringType;
        final Set<ResolvedType> concretes = new LinkedHashSet<>(2);
        final Set<ResolvedType> rawConstraints = new LinkedHashSet<>(2);
        TypeNotPresentException degradedCause;

        BindingAccumulator(final Class<?> declaringType) {
            this.declaringType = declaringType;
        }

        BindingAccumulator copy() {
            final BindingAccumulator copy = new BindingAccumulator(declaringType);
            copy.concretes.addAll(concretes);
            copy.rawConstraints.addAll(rawConstraints);
            copy.degradedCause = degradedCause;
            return copy;
        }

        boolean add(final Type value, final boolean isRaw) {
            if (value instanceof BindingAccumulator other) {
                boolean changed = concretes.addAll(other.concretes);
                changed |= rawConstraints.addAll(other.rawConstraints);
                if (degradedCause == null && other.degradedCause != null) {
                    degradedCause = other.degradedCause;
                    changed = true;
                }
                return changed;
            }
            if (value instanceof DegradedBinding degraded) {
                if (degradedCause == null) {
                    degradedCause = degraded.cause;
                    return true;
                }
                return false;
            }
            final ResolvedType resolved = resolveType(value, Map.of());
            return isRaw ? rawConstraints.add(resolved) : concretes.add(resolved);
        }

        ResolvedType evaluate() {
            if (degradedCause != null) {
                throw degradedCause;
            }
            if (!concretes.isEmpty()) {
                ResolvedType concrete = null;
                for (final ResolvedType candidate : concretes) {
                    if (concrete == null) {
                        concrete = candidate;
                    } else if (!equivalentType(concrete, candidate)) {
                        throw new IllegalArgumentException("Conflicting generic bindings for " + declaringType.getTypeName() + ": "
                                + concrete.primary.getTypeName() + " and " + candidate.primary.getTypeName());
                    } else if (candidate.primary.getName().compareTo(concrete.primary.getName()) < 0) {
                        concrete = candidate;
                    }
                }
                for (final ResolvedType rawBound : rawConstraints) {
                    if (!satisfies(concrete, rawBound)) {
                        throw new IllegalArgumentException("Conflicting generic bindings for " + declaringType.getTypeName() + ": "
                                + concrete.primary.getTypeName() + " and " + rawBound.primary.getTypeName());
                    }
                }
                return concrete;
            }
            ResolvedType narrowest = null;
            for (final ResolvedType candidate : rawConstraints) {
                boolean satisfiesAll = true;
                for (final ResolvedType other : rawConstraints) {
                    if (!satisfies(candidate, other)) {
                        satisfiesAll = false;
                        break;
                    }
                }
                if (satisfiesAll && (narrowest == null || candidate.primary.getName().compareTo(narrowest.primary.getName()) < 0)) {
                    narrowest = candidate;
                }
            }
            if (narrowest != null) {
                return narrowest;
            }
            final var it = rawConstraints.iterator();
            final ResolvedType first = it.next();
            final ResolvedType second = it.next();
            throw new IllegalArgumentException("Conflicting generic bindings for " + declaringType.getTypeName() + ": " + first.primary.getTypeName() + " and "
                    + second.primary.getTypeName());
        }

        @Override
        public boolean equals(final Object obj) {
            return this == obj || (obj instanceof BindingAccumulator other && declaringType == other.declaringType && concretes.equals(other.concretes)
                    && rawConstraints.equals(other.rawConstraints) && (degradedCause != null) == (other.degradedCause != null));
        }

        @Override
        public int hashCode() {
            return Objects.hash(declaringType, concretes, rawConstraints, degradedCause != null);
        }
    }

    private static ResolvedType resolvedHandlerParameter(final Class<?> subscriberClass, final Method member, final Class<?> erasedType,
            final Map<TypeVariable<?>, Type> bindings, final TypeBindings eventBindings, final boolean interfaceAdapter) {
        if (!bindings.isEmpty()) {
            final Type genericParam;
            try {
                genericParam = genericParameter(member);
            } catch (final TypeNotPresentException ignored) {
                return new ResolvedType(erasedType, null);
            }
            final TypeNotPresentException degraded = degradedCause(findDeferred(genericParam, bindings));
            if (degraded != null) {
                // getGenericInterfaces()/Superclass threw TypeNotPresentException on an unrelated sibling, erasing
                // this handler's type argument (directly or through multi-hop interfaces like Mid<T> -> Subscriber<T>).
                // Recover from a concrete class override/bridge target if unambiguous; otherwise fail fast rather than
                // silently accepting incompatible events.
                if (!interfaceAdapter) {
                    final Method inherited = inheritedMethod(subscriberClass, member);
                    if (!inherited.isBridge() && !inherited.equals(member) && !inherited.getDeclaringClass().isInterface()
                            && inherited.getParameterTypes()[0] == erasedType) {
                        final Map<TypeVariable<?>, Type> inheritedBindings = eventBindings.map.getOrDefault(inherited.getDeclaringClass(), Map.of());
                        if (!hasDegradedParameter(inherited, inheritedBindings)) {
                            return resolvedParameter(inherited, erasedType, inheritedBindings);
                        }
                    }
                    if (inherited.isBridge()) {
                        // The bridge identifies the implementation even next to unrelated overloads, and also when it is
                        // an inherited default method. Search by name only if the lost type arguments prevent that.
                        final Method target = bridgeTarget(inherited);
                        final Method recovered = target.isBridge() ? findUniqueNarrowerOverride(subscriberClass, member.getName(), erasedType) : target;
                        if (recovered != null) {
                            final Map<TypeVariable<?>, Type> recoveredBindings = eventBindings.map.getOrDefault(recovered.getDeclaringClass(), Map.of());
                            if (!hasDegradedParameter(recovered, recoveredBindings)) {
                                return resolvedParameter(recovered, recovered.getParameterTypes()[0], recoveredBindings);
                            }
                        }
                    }
                }
                throw degraded;
            }
        }
        return resolvedParameter(member, erasedType, bindings);
    }

    private static boolean hasDegradedParameter(final Method method, final Map<TypeVariable<?>, Type> bindings) {
        if (bindings.isEmpty()) {
            return false;
        }
        try {
            return degradedCause(findDeferred(genericParameter(method), bindings)) != null;
        } catch (final TypeNotPresentException ignored) {
            return false;
        }
    }

    /** Returns why the type arguments behind a {@link #findDeferred} result were lost, or {@code null} if they were not. */
    private static TypeNotPresentException degradedCause(final Type deferred) {
        if (deferred instanceof DegradedBinding degraded) {
            return degraded.cause;
        }
        return deferred instanceof BindingAccumulator accumulator ? accumulator.degradedCause : null;
    }

    private static Method findUniqueNarrowerOverride(final Class<?> subscriberClass, final String name, final Class<?> erasedType) {
        Method unique = null;
        for (Class<?> current = subscriberClass; current != null && current != Object.class; current = current.getSuperclass()) {
            for (final Method candidate : current.getDeclaredMethods()) {
                if (candidate.isBridge() || candidate.isSynthetic() || !candidate.getName().equals(name) || candidate.getParameterCount() != 1) {
                    continue;
                }
                final int modifiers = candidate.getModifiers();
                if (!Modifier.isPublic(modifiers) || Modifier.isStatic(modifiers)) {
                    continue;
                }
                final Class<?> param = candidate.getParameterTypes()[0];
                if (param != erasedType && erasedType.isAssignableFrom(param)) {
                    if (unique != null && unique.getParameterTypes()[0] != param) {
                        return null;
                    }
                    if (unique == null) {
                        unique = candidate;
                    }
                }
            }
        }
        return unique;
    }

    private static ResolvedType resolvedParameter(final Method member, final Class<?> erasedType, final Map<TypeVariable<?>, Type> bindings) {
        // Without a specialization or generic type parameters in lexical scope, the descriptor already gives
        // the parameter type. Avoid parsing signatures and loading optional generic arguments otherwise.
        if (bindings.isEmpty() && member.getTypeParameters().length == 0 && !hasEnclosingTypeParameters(member.getDeclaringClass())) {
            return new ResolvedType(erasedType, null);
        }

        try {
            final ResolvedType resolved = resolveType(genericParameter(member), bindings);
            // A type variable whose bound cannot be loaded resolves to Object, but the descriptor still has the erasure.
            // Without it, a method taking a List would be offered every event and fail with an argument type mismatch.
            final ResolvedType erased = new ResolvedType(erasedType, null);
            return satisfies(resolved, erased) ? resolved : erased;
        } catch (final TypeNotPresentException e) {
            // A parameter such as List<OptionalType> can have an unavailable type argument.
            // The raw List class is still sufficient for routing.
            return new ResolvedType(erasedType, null);
        }
    }

    private static ResolvedType resolveType(final Type genericType, final Map<TypeVariable<?>, Type> bindings) {
        final Class<?> primary = eventType(genericType, bindings);
        final List<Class<?>> extra = new ArrayList<>(0);
        collectAdditionalBounds(genericType, bindings, primary, extra);
        return new ResolvedType(primary, extra.isEmpty() ? null : extra.toArray(Class<?>[]::new));
    }

    private static void collectAdditionalBounds(final Type type, final Map<TypeVariable<?>, Type> bindings, final Class<?> primary,
            final List<Class<?>> extra) {
        if (type instanceof BindingAccumulator accumulator) {
            collectAdditionalBounds(accumulator.evaluate(), bindings, primary, extra);
        } else if (type instanceof ResolvedType resolved) {
            addAdditionalBound(resolved.primary, primary, extra);
            if (resolved.additionalBounds != null) {
                for (final Class<?> bound : resolved.additionalBounds) {
                    addAdditionalBound(bound, primary, extra);
                }
            }
        } else if (type instanceof GenericArrayType array) {
            final List<Class<?>> componentExtra = new ArrayList<>(0);
            collectAdditionalBounds(array.getGenericComponentType(), bindings, primary.getComponentType(), componentExtra);
            for (final Class<?> componentBound : componentExtra) {
                addAdditionalBound(componentBound.arrayType(), primary, extra);
            }
        } else if (type instanceof TypeVariable<?> variable) {
            final Type resolved = bindings.get(variable);
            if (resolved != null) {
                collectAdditionalBounds(resolved, Map.of(), primary, extra);
                return;
            }
            final Type[] bounds = variableBounds(variable);
            collectAdditionalBounds(bounds[0], bindings, primary, extra);
            for (int i = 1; i < bounds.length; i++) {
                addAdditionalBound(eventType(bounds[i], bindings), primary, extra);
            }
        } else if (type instanceof WildcardType wildcard) {
            collectAdditionalBounds(upperBound(wildcard), bindings, primary, extra);
        }
    }

    private static void addAdditionalBound(final Class<?> candidate, final Class<?> primary, final List<Class<?>> extra) {
        if (candidate != Object.class && !candidate.isAssignableFrom(primary) && !extra.contains(candidate)) {
            extra.add(candidate);
        }
    }

    /** An annotated handler declaration and its event type resolved against the subscriber class. */
    private record Candidate(Method method, Class<?> erasedType, ResolvedType resolvedType) {
    }

    private static Candidate mostSpecificSubscriber(final List<Candidate> candidates) {
        if (candidates.size() == 1) {
            return candidates.getFirst();
        }

        // Decide after collecting the whole hierarchy: a concrete override can resolve
        // otherwise conflicting annotations inherited from two unrelated interfaces.
        Candidate selected = null;
        for (final Candidate candidate : candidates) {
            final Class<?> declaringClass = candidate.method.getDeclaringClass();
            final boolean declaringIsInterface = declaringClass.isInterface();
            boolean overridden = false;
            for (final Candidate other : candidates) {
                final Class<?> otherClass = other.method.getDeclaringClass();
                if (declaringClass != otherClass && (declaringClass.isAssignableFrom(otherClass) || declaringIsInterface && !otherClass.isInterface())) {
                    overridden = true;
                    break;
                }
            }
            if (!overridden) {
                if (selected != null && (!equivalentType(selected.resolvedType, candidate.resolvedType)
                        || !equivalentSubscribe(selected.method.getAnnotation(Subscribe.class), candidate.method.getAnnotation(Subscribe.class)))) {
                    throw new IllegalArgumentException(
                            "Conflicting @Subscribe declarations: " + selected.method + " (" + selected.resolvedType.primary.getTypeName() + ") and "
                                    + candidate.method + " (" + candidate.resolvedType.primary.getTypeName() + ")");
                }
                // Prefer the narrower erased parameter type deterministically regardless of interface order
                // (avoids extra bridge hops and keeps proxies independent of interface array order).
                if (selected == null || selected.erasedType.isAssignableFrom(candidate.erasedType)) {
                    selected = candidate;
                }
            }
        }
        return selected;
    }

    private static boolean equivalentSubscribe(final Subscribe first, final Subscribe second) {
        return first.threadMode() == second.threadMode() && first.strictEventType() == second.strictEventType() && first.sticky() == second.sticky()
                && Objects.equals(normalizeEventId(first.eventId()), normalizeEventId(second.eventId()))
                && Math.max(0L, first.intervalMillis()) == Math.max(0L, second.intervalMillis()) && first.deduplicate() == second.deduplicate();
    }

    /** Collected type-variable bindings plus raw-inheritance and missing-dependency provenance. */
    private static final class TypeBindings {
        final Map<Class<?>, Map<TypeVariable<?>, Type>> map = new LinkedHashMap<>();
        final Set<Class<?>> rawDerived = new HashSet<>(0);
        boolean degraded;
    }

    private static TypeBindings typeBindings(final Class<?> root, final boolean forSignature) {
        final TypeBindings result = new TypeBindings();
        collectTypeBindings(root, Map.of(), result, forSignature, false, null);
        return result;
    }

    private static void collectTypeBindings(final Type type, final Map<TypeVariable<?>, Type> inherited, final TypeBindings result, final boolean forSignature,
            final boolean fromRaw, final TypeNotPresentException degraded) {
        if (type == null || type == Object.class) {
            return;
        }
        final Class<?> rawType = eventType(type, inherited);
        final TypeVariable<?>[] ownVariables = rawType.getTypeParameters();

        if (result.map.containsKey(rawType)) {
            if (type instanceof ParameterizedType parameterizedType) {
                if (ownVariables.length == 0) {
                    return;
                }
                final Map<TypeVariable<?>, Type> candidate = new HashMap<>();
                bindTypeParameters(parameterizedType, inherited, candidate, forSignature);
                final Map<TypeVariable<?>, Type> existing = result.map.get(rawType);
                final boolean existingUnbound = !existing.containsKey(ownVariables[0]);

                // Unbound raw bindings (e.g. direct raw Subscriber.class) are always upgraded by any parameterized path.
                if (existingUnbound) {
                    if (!fromRaw) {
                        result.rawDerived.remove(rawType);
                    }
                    result.map.put(rawType, candidate);
                    walkSupertypes(rawType, candidate, result, forSignature, false, fromRaw);
                    return;
                }

                if (forSignature) {
                    if (!fromRaw && result.rawDerived.remove(rawType)) {
                        result.map.put(rawType, candidate);
                        walkSupertypes(rawType, candidate, result, true, false, false);
                    }
                    return;
                }

                // Merge per-variable via BindingAccumulator set union so proxy interface order never changes the
                // outcome across any number of interfaces (2, 3, or more), including degraded paths.
                final boolean existingIsRaw = result.rawDerived.contains(rawType);
                final boolean nextRaw = existingIsRaw && fromRaw;
                if (!nextRaw) {
                    result.rawDerived.remove(rawType);
                }

                Map<TypeVariable<?>, Type> merged = null;
                for (final TypeVariable<?> variable : ownVariables) {
                    final Type existingVal = existing.get(variable);
                    final Type candidateVal = candidate.get(variable);
                    final Type chosen = mergeBinding(rawType, existingVal, existingIsRaw, candidateVal, fromRaw);
                    if (!Objects.equals(chosen, existingVal)) {
                        if (merged == null) {
                            merged = new HashMap<>(existing);
                        }
                        merged.put(variable, chosen);
                    }
                }
                if (merged != null) {
                    result.map.put(rawType, merged);
                    walkSupertypes(rawType, merged, result, false, false, nextRaw);
                } else if (existingIsRaw && !fromRaw) {
                    // Concrete path confirmed existing raw bounds; clear raw provenance on supertypes too.
                    walkSupertypes(rawType, existing, result, false, false, false);
                }
                return;
            }
            if (!forSignature && degraded != null && hasTypeParameters(rawType)) {
                // Revisit via a degraded Class<?> fallback (e.g. [Raw, Degraded]): preserve degraded provenance
                // inside BindingAccumulator without altering rawDerived status for existing bindings.
                final Map<TypeVariable<?>, Type> existing = result.map.get(rawType);
                final boolean existingIsRaw = result.rawDerived.contains(rawType);
                final Map<TypeVariable<?>, Type> degradedVars = new HashMap<>(2);
                bindDegradedVariables(rawType, degradedVars, new DegradedBinding(degraded, false));
                Map<TypeVariable<?>, Type> merged = null;
                for (final var entry : degradedVars.entrySet()) {
                    final TypeVariable<?> variable = entry.getKey();
                    final Type existingVal = existing.get(variable);
                    final Type chosen = existingVal == null ? entry.getValue() : mergeBinding(rawType, existingVal, existingIsRaw, entry.getValue(), false);
                    if (!Objects.equals(chosen, existingVal)) {
                        if (merged == null) {
                            merged = new HashMap<>(existing);
                        }
                        merged.put(variable, chosen);
                    }
                }
                if (merged != null) {
                    result.map.put(rawType, merged);
                    walkSupertypes(rawType, merged, result, false, false, existingIsRaw);
                }
            }
            return;
        }

        // A raw superclass (including a raw non-static inner class of a generic outer class, JLS 4.8)
        // can still supply the concrete target of a bridge, e.g. on(String). Walk its erased supertypes
        // so on(T) cannot be mistaken for a narrower overload.
        final boolean isRawSupertype = !result.map.isEmpty() && type instanceof Class<?> && hasTypeParameters(rawType) && degraded == null;
        final boolean erase = forSignature && isRawSupertype;
        final boolean nextFromRaw = fromRaw || isRawSupertype;
        final Map<TypeVariable<?>, Type> bindings;
        if (type instanceof ParameterizedType parameterizedType) {
            bindings = new HashMap<>();
            bindTypeParameters(parameterizedType, inherited, bindings, forSignature);
        } else if (!forSignature && degraded != null && hasTypeParameters(rawType)) {
            // Bind lost type variables to DegradedBinding so multi-hop chains (e.g. Mid<T> -> Subscriber<T>)
            // retain degraded provenance instead of silently resolving to Object.
            bindings = new HashMap<>();
            bindDegradedVariables(rawType, bindings, new DegradedBinding(degraded, false));
        } else {
            // A plain class either has no variables in scope or is raw. A raw inner class must not pick up the
            // subclass's binding of a shared owner variable: its members are erased (JLS 4.8).
            bindings = Map.of();
        }
        result.map.put(rawType, bindings);
        if (nextFromRaw) {
            result.rawDerived.add(rawType);
        }
        walkSupertypes(rawType, bindings, result, forSignature, erase, nextFromRaw);
    }

    private static void bindDegradedVariables(final Class<?> rawType, final Map<TypeVariable<?>, Type> bindings, final DegradedBinding sentinel) {
        try {
            for (Class<?> current = rawType; current != null;) {
                for (final TypeVariable<?> variable : current.getTypeParameters()) {
                    bindings.put(variable, sentinel);
                }
                current = Modifier.isStatic(current.getModifiers()) ? null : current.getDeclaringClass();
            }
        } catch (final IncompatibleClassChangeError | NoClassDefFoundError ignored) {
            // A nested class loaded without its outer class in a child loader cannot resolve enclosing metadata.
        }
    }

    /** Commutative, associative set-union merge so bindings, conflicts, and degraded paths are independent of interface order. */
    private static Type mergeBinding(final Class<?> rawType, final Type existingVal, final boolean existingIsRaw, final Type candidateVal,
            final boolean candidateIsRaw) {
        if (existingVal instanceof DegradedBinding existing && candidateVal instanceof DegradedBinding candidate) {
            // A path that preserves the argument but loses a bound can still supply declared bounds on later hops.
            return candidate.missingBound && !existing.missingBound ? candidate : existing;
        }
        if (!(existingVal instanceof BindingAccumulator) && !(candidateVal instanceof BindingAccumulator) && !(existingVal instanceof DegradedBinding)
                && !(candidateVal instanceof DegradedBinding) && existingIsRaw == candidateIsRaw
                && resolveType(existingVal, Map.of()).equals(resolveType(candidateVal, Map.of()))) {
            return existingVal;
        }
        final BindingAccumulator accumulator = existingVal instanceof BindingAccumulator acc ? acc.copy() : new BindingAccumulator(rawType);
        if (!(existingVal instanceof BindingAccumulator)) {
            accumulator.add(existingVal, existingIsRaw);
        }
        accumulator.add(candidateVal, candidateIsRaw);
        return accumulator;
    }

    private static void walkSupertypes(final Class<?> rawType, final Map<TypeVariable<?>, Type> bindings, final TypeBindings result, final boolean forSignature,
            final boolean erase, final boolean fromRaw) {
        Type superType;
        TypeNotPresentException superDegraded = null;
        if (erase) {
            superType = rawType.getSuperclass();
        } else {
            try {
                superType = genericInfo(rawType::getGenericSuperclass);
            } catch (final TypeNotPresentException e) {
                superType = rawType.getSuperclass();
                superDegraded = e;
                result.degraded = true;
            }
        }
        collectTypeBindings(superType, bindings, result, forSignature, fromRaw, superDegraded);

        Type[] interfaces;
        TypeNotPresentException ifaceDegraded = null;
        if (erase) {
            interfaces = rawType.getInterfaces();
        } else {
            try {
                interfaces = genericInfo(rawType::getGenericInterfaces);
            } catch (final TypeNotPresentException e) {
                interfaces = rawType.getInterfaces();
                ifaceDegraded = e;
                result.degraded = true;
            }
        }
        for (final Type interfaceType : interfaces) {
            // Generated adapters (such as Proxy or javac intersection lambdas) can list a raw
            // generic superinterface ahead of a subinterface that parameterizes it. Defer to the
            // subinterface so its type arguments are not masked by empty raw bindings — unless
            // getGenericInterfaces() failed, in which case every direct generic interface lost
            // its arguments and must retain degraded provenance.
            if (!erase && ifaceDegraded == null && isRedundantRawSuperinterface(interfaceType, interfaces, bindings)) {
                continue;
            }
            collectTypeBindings(interfaceType, bindings, result, forSignature, fromRaw, ifaceDegraded);
        }
    }

    /** Returns whether a bare reference to {@code type} is raw: the class itself, or an owner it could be qualified by, is generic. */
    private static boolean hasTypeParameters(final Class<?> type) {
        try {
            // getDeclaringClass() is null for local and anonymous classes. No type arguments can be supplied for
            // their enclosing class, so a generic one does not make their simple name raw. Treating it as raw
            // erased the supertypes of such classes and registered one override as two handlers.
            for (Class<?> current = type; current != null; current = Modifier.isStatic(current.getModifiers()) ? null : current.getDeclaringClass()) {
                if (current.getTypeParameters().length > 0) {
                    return true;
                }
            }
        } catch (final IncompatibleClassChangeError | NoClassDefFoundError e) {
            // A nested class loaded without its outer class in a child loader cannot resolve enclosing metadata.
        }
        return false;
    }

    /** Returns whether {@code type} has type parameters in lexical scope, including enclosing generic methods/constructors. */
    private static boolean hasEnclosingTypeParameters(final Class<?> type) {
        try {
            for (Class<?> current = type; current != null;) {
                if (current.getTypeParameters().length > 0) {
                    return true;
                }
                if (current.isLocalClass() || current.isAnonymousClass()) {
                    final Method enclosingMethod = current.getEnclosingMethod();
                    if (enclosingMethod != null) {
                        if (enclosingMethod.getTypeParameters().length > 0) {
                            return true;
                        }
                        if (Modifier.isStatic(enclosingMethod.getModifiers())) {
                            return false;
                        }
                    } else {
                        final var enclosingCtor = current.getEnclosingConstructor();
                        if (enclosingCtor != null && enclosingCtor.getTypeParameters().length > 0) {
                            return true;
                        }
                    }
                } else if (Modifier.isStatic(current.getModifiers())) {
                    return false;
                }
                current = current.getEnclosingClass();
            }
        } catch (final IncompatibleClassChangeError | NoClassDefFoundError e) {
            return false;
        }
        return false;
    }

    private static boolean isRedundantRawSuperinterface(final Type candidate, final Type[] interfaces, final Map<TypeVariable<?>, Type> bindings) {
        if (!(candidate instanceof Class<?> superInterface) || superInterface.getTypeParameters().length == 0) {
            return false;
        }
        for (final Type other : interfaces) {
            if (other != candidate) {
                final Class<?> rawOther = eventType(other, bindings);
                if (superInterface != rawOther && superInterface.isAssignableFrom(rawOther)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static void bindTypeParameters(final ParameterizedType type, final Map<TypeVariable<?>, Type> inherited, final Map<TypeVariable<?>, Type> bindings,
            final boolean forSignature) {
        // Arguments are always resolved in the incoming context, never in the map being filled: an owner or
        // superclass can swap the same variables (for example Outer<B, A>.Base<A>).
        if (type.getOwnerType() instanceof ParameterizedType owner) {
            bindTypeParameters(owner, inherited, bindings, forSignature);
        }
        final TypeVariable<?>[] variables = ((Class<?>) type.getRawType()).getTypeParameters();
        final Type[] arguments = type.getActualTypeArguments();
        boolean needsRefinement = false;
        for (int i = 0; i < variables.length; i++) {
            final Type resolved = forSignature ? signatureType(arguments[i], inherited, null, null) : eventBinding(arguments[i], inherited);
            needsRefinement |= arguments[i] instanceof WildcardType || (resolved instanceof DegradedBinding degraded && degraded.missingBound);
            // Leave trivial self-bindings (e.g. A -> A from Outer<A>.Base<A> for signatures) unbound.
            if (!variables[i].equals(resolved)) {
                bindings.put(variables[i], resolved);
            }
        }

        // A wildcard capture (JLS 5.1.10) or an argument with an unloadable bound still satisfies the
        // parameter's declared bounds. Revisit forward references such as <A extends B, B extends Number>
        // after refining B. Keep the original failure if we cannot recover anything more specific than Object.
        for (int pass = 0; needsRefinement && pass < variables.length; pass++) {
            boolean changed = false;
            for (int i = 0; i < variables.length; i++) {
                final Type current = bindings.get(variables[i]);
                if (current instanceof DegradedBinding degraded && degraded.missingBound) {
                    final Type declared = refineWildcardCapture(Object.class, variableBounds(variables[i]), bindings);
                    if (declared != Object.class && !(declared instanceof DegradedBinding)) {
                        bindings.put(variables[i], declared);
                        changed = true;
                    }
                } else if (arguments[i] instanceof WildcardType) {
                    if (forSignature) {
                        final Class<?> declaredBound = eventType(variableBounds(variables[i])[0], bindings);
                        final Class<?> currentBound = eventType(current, Map.of());
                        if (!declaredBound.isAssignableFrom(currentBound)) {
                            if (current instanceof WildcardSignature wildcard) {
                                bindings.put(variables[i], new WildcardSignature(wildcard.lowerBounded, wildcard.bound, declaredBound));
                            } else {
                                bindings.put(variables[i], declaredBound);
                            }
                            changed = true;
                        }
                    } else {
                        final Type refined = refineWildcardCapture(current, variableBounds(variables[i]), bindings);
                        if (!Objects.equals(current, refined)) {
                            bindings.put(variables[i], refined);
                            changed = true;
                        }
                    }
                }
            }
            if (!changed) {
                break;
            }
        }
    }

    /**
     * Combines a wildcard's upper bound with all declared bounds of its captured type variable without
     * losing incomparable bounds (e.g. {@code Owner<T extends Runnable>} with {@code ? extends CharSequence})
     * or secondary intersection bounds (e.g. {@code Owner<T extends Runnable & CharSequence>} with {@code ?}).
     */
    private static Type refineWildcardCapture(final Type current, final Type[] declaredBounds, final Map<TypeVariable<?>, Type> bindings) {
        if (current instanceof DegradedBinding || current instanceof BindingAccumulator) {
            return current;
        }
        final ResolvedType existing = resolveType(current, Map.of());
        Class<?> primary = existing.primary;
        final List<Class<?>> extra = new ArrayList<>(existing.additionalBounds == null ? List.of() : Arrays.asList(existing.additionalBounds));

        for (final Type declared : declaredBounds) {
            final Type deferred = findDeferred(declared, bindings);
            if (deferred != null) {
                return deferred;
            }
            final ResolvedType declaredResolved = resolveType(declared, bindings);
            final Class<?> declaredPrimary = declaredResolved.primary;
            if (primary.isAssignableFrom(declaredPrimary)) {
                primary = declaredPrimary;
                extra.removeIf(b -> b.isAssignableFrom(declaredPrimary));
            } else {
                addAdditionalBound(declaredPrimary, primary, extra);
            }
            if (declaredResolved.additionalBounds != null) {
                for (final Class<?> b : declaredResolved.additionalBounds) {
                    addAdditionalBound(b, primary, extra);
                }
            }
        }
        return extra.isEmpty() ? primary : new ResolvedType(primary, extra.toArray(Class<?>[]::new));
    }

    private static Type eventBinding(final Type argument, final Map<TypeVariable<?>, Type> bindings) {
        final Type deferred = findDeferred(argument, bindings);
        if (deferred != null) {
            return deferred;
        }
        final TypeNotPresentException missing = missingBound(argument, bindings);
        if (missing != null) {
            // Binding Subscriber<T> to Object here would offer the handler every event. As when the type arguments
            // themselves are lost, use the overriding method's parameter instead, or fail the registration.
            return new DegradedBinding(missing, true);
        }
        final ResolvedType resolved = resolveType(argument, bindings);
        return resolved.additionalBounds == null ? resolved.primary : resolved;
    }

    /**
     * Returns why the bounds of the unbound type variable behind {@code type} cannot be loaded, or {@code null}.
     * One unloadable bound hides all of them, including a loadable class such as the {@code Number} in
     * {@code T extends Number & Optional}.
     */
    private static TypeNotPresentException missingBound(final Type type, final Map<TypeVariable<?>, Type> bindings) {
        if (type instanceof GenericArrayType array) {
            return missingBound(array.getGenericComponentType(), bindings);
        }
        if (type instanceof WildcardType wildcard) {
            return missingBound(upperBound(wildcard), bindings);
        }
        if (type instanceof TypeVariable<?> variable && !bindings.containsKey(variable)) {
            final Type first;
            try {
                first = genericInfo(variable::getBounds)[0];
            } catch (final TypeNotPresentException e) {
                return e;
            }
            return missingBound(first, bindings);
        }
        return null;
    }

    /**
     * Returns the {@link BindingAccumulator} or {@link DegradedBinding} that {@code type} depends on, or {@code null}.
     * At most one exists: a wildcard has a single upper bound, a variable bounded by another variable has no further
     * bounds (JLS 4.4), and class or parameterized bounds end the search. The same rule excludes cyclic variables.
     */
    private static Type findDeferred(final Type type, final Map<TypeVariable<?>, Type> bindings) {
        if (type instanceof BindingAccumulator || type instanceof DegradedBinding) {
            return type;
        }
        if (type instanceof GenericArrayType array) {
            final Type deferred = findDeferred(array.getGenericComponentType(), bindings);
            if (!(deferred instanceof BindingAccumulator component)) {
                return deferred;
            }
            // Lift an accumulated component type into an accumulated array type so multi-hop T[] preserves all constraints.
            final BindingAccumulator lifted = new BindingAccumulator(component.declaringType);
            for (final ResolvedType c : component.concretes) {
                lifted.concretes.add(arrayOf(c));
            }
            for (final ResolvedType r : component.rawConstraints) {
                lifted.rawConstraints.add(arrayOf(r));
            }
            lifted.degradedCause = component.degradedCause;
            return lifted;
        }
        if (type instanceof TypeVariable<?> variable) {
            final Type resolved = bindings.get(variable);
            // Only the first bound can be a type variable; see above.
            return resolved != null ? findDeferred(resolved, Map.of()) : findDeferred(variableBounds(variable)[0], bindings);
        }
        return type instanceof WildcardType wildcard ? findDeferred(upperBound(wildcard), bindings) : null;
    }

    private static ResolvedType arrayOf(final ResolvedType component) {
        if (component.additionalBounds == null) {
            return new ResolvedType(component.primary.arrayType(), null);
        }
        final Class<?>[] arrayBounds = new Class<?>[component.additionalBounds.length];
        for (int i = 0; i < arrayBounds.length; i++) {
            arrayBounds[i] = component.additionalBounds[i].arrayType();
        }
        return new ResolvedType(component.primary.arrayType(), arrayBounds);
    }

    /** Returns the generic type of the only parameter, or throws {@link TypeNotPresentException} if it cannot be loaded. */
    private static Type genericParameter(final Method method) {
        return genericInfo(method::getGenericParameterTypes)[0];
    }

    /**
     * Reads generic metadata. A type argument that exists but whose own supertype is missing (an application class
     * extending an optional library's class) fails with {@link NoClassDefFoundError}. Report it like a missing
     * argument so that every caller applies the same fallback to both.
     */
    private static <R> R genericInfo(final Supplier<R> lookup) {
        try {
            return lookup.get();
        } catch (final NoClassDefFoundError e) {
            throw new TypeNotPresentException(e.getMessage(), e);
        }
    }

    /** Returns the single upper bound of a wildcard, or throws {@link TypeNotPresentException} if it cannot be loaded. */
    private static Type upperBound(final WildcardType wildcard) {
        return genericInfo(wildcard::getUpperBounds)[0];
    }

    /** Returns the declared bounds, or {@code Object} if they cannot be loaded; see {@link #missingBound}. */
    private static Type[] variableBounds(final TypeVariable<?> variable) {
        try {
            return genericInfo(variable::getBounds);
        } catch (final TypeNotPresentException e) {
            return new Type[] { Object.class };
        }
    }

    private static Class<?> eventType(final Type type, final Map<TypeVariable<?>, Type> bindings) {
        if (type instanceof Class<?> clazz) {
            return clazz;
        }
        if (type instanceof ResolvedType resolved) {
            return resolved.primary;
        }
        if (type instanceof BindingAccumulator accumulator) {
            return accumulator.evaluate().primary;
        }
        if (type instanceof DegradedBinding) {
            return Object.class;
        }
        if (type instanceof ParameterizedSignature parameterized) {
            return parameterized.rawType;
        }
        if (type instanceof ArraySignature array) {
            return eventType(array.component, bindings).arrayType();
        }
        if (type instanceof WildcardSignature wildcard) {
            if (wildcard.upperBound != null) {
                return wildcard.upperBound;
            }
            return wildcard.lowerBounded ? Object.class : eventType(wildcard.bound, bindings);
        }
        if (type instanceof MethodTypeVariableSignature methodVar) {
            return eventType(methodVar.bounds.getFirst(), bindings);
        }
        if (type instanceof MethodTypeVariableRef) {
            return Object.class;
        }
        if (type instanceof ParameterizedType parameterizedType) {
            return (Class<?>) parameterizedType.getRawType();
        }
        if (type instanceof GenericArrayType arrayType) {
            return eventType(arrayType.getGenericComponentType(), bindings).arrayType();
        }
        if (type instanceof TypeVariable<?> variable) {
            final Type resolved = bindings.get(variable);
            // Binding values were already substituted in the root scope; resolve them against Map.of() so a swapped
            // enclosing owner (e.g. Outer<B, A>.Base<A>) cannot loop or hijack the variable. Otherwise follow the
            // bound: a method bound such as <B extends A> can lead to a specialized class variable.
            return resolved != null ? eventType(resolved, Map.of()) : eventType(variableBounds(variable)[0], bindings);
        }
        if (type instanceof WildcardType wildcard) {
            return eventType(upperBound(wildcard), bindings);
        }
        return Object.class;
    }

    /**
     * Registers a functional subscriber with an optional event ID override.
     * A lambda or method reference targeting {@code Subscriber<E>} directly has no runtime
     * type argument. It requires a non-empty ID and receives every event on that ID, so use one
     * payload type per ID to avoid cast failures. See {@link Subscriber} for typed alternatives.
     *
     * <pre>{@code
     * bus.register((String message) -> System.out.println(message), "messages");
     * }</pre>
     *
     * @param <E> the event type accepted by the subscriber
     * @param subscriber the subscriber to register
     * @param eventId the override, or {@code null} or empty to keep each handler's ID
     * @return this bus
     * @throws IllegalArgumentException if {@code subscriber} is {@code null}, has an invalid
     *         {@link Subscribe} declaration or unresolved bridge target, inherits conflicting handler settings or event types,
     *         or has an unannotated {@link Subscriber#on(Object)} resolving to {@code Object}
     *         when {@code eventId} is {@code null} or empty
     * @throws TypeNotPresentException if a handler depends on generic type information from a
     *         supertype whose type arguments or their bounds cannot be loaded and cannot be unambiguously recovered
     * @throws RuntimeException if a handler cannot be made accessible
     * @see #register(Object, String, ThreadMode)
     */
    public <E> EventBus register(final Subscriber<E> subscriber, final String eventId) {
        return register((Object) subscriber, eventId, null);
    }

    /**
     * Registers a functional subscriber with optional event ID and thread mode overrides.
     * The same type erasure and ID rules apply as for {@link #register(Subscriber, String)}.
     *
     * @param <E> the event type accepted by the subscriber
     * @param subscriber the subscriber to register
     * @param eventId the override, or {@code null} or empty to keep each handler's ID
     * @param threadMode the override, or {@code null} to keep each handler's mode
     * @return this bus
     * @throws IllegalArgumentException if {@code subscriber} is {@code null}, has an invalid
     *         {@link Subscribe} declaration or unresolved bridge target, inherits conflicting handler settings or event types,
     *         has an unannotated {@link Subscriber#on(Object)} resolving to {@code Object} when
     *         {@code eventId} is {@code null} or empty, or {@code threadMode} is unsupported
     * @throws TypeNotPresentException if a handler depends on generic type information from a
     *         supertype whose type arguments or their bounds cannot be loaded and cannot be unambiguously recovered
     * @throws RuntimeException if a handler cannot be made accessible
     * @see #register(Object, String, ThreadMode)
     */
    public <E> EventBus register(final Subscriber<E> subscriber, final String eventId, final ThreadMode threadMode) {
        return register((Object) subscriber, eventId, threadMode);
    }

    /**
     * Removes every handler belonging to this exact subscriber instance. Passing {@code null} or an
     * unregistered subscriber has no effect. A post or sticky replay that already selected the
     * subscriber, including a queued executor task, may still invoke it.
     *
     * @param subscriber the instance originally passed to {@code register}
     * @return this bus
     */
    public EventBus unregister(final Object subscriber) {
        if (subscriber == null) {
            return this;
        }

        if (logger.isDebugEnabled()) {
            logger.debug("Unregistering subscriber: {}", diagnosticString(subscriber));
        }

        synchronized (registryLock) {
            final SubIdentifier[] previous = registrations.remove(subscriber);
            if (previous != null) {
                replaceHandlers(previous, NO_SUBS);
                final int remaining = registrations.size();
                // Update count after route and snapshot updates so lock-free readers see consistent state. Finish both
                // before replacing the map: if that runs out of memory, a stale snapshot would keep reporting and
                // retaining the removed subscriber, and unregistering it again would not repair it.
                allHandlersSnapshot = remaining == 0 ? NO_SUBS : null;
                subscriberCount = remaining;

                if (remaining == 0) {
                    // IdentityHashMap retains its peak backing table after a burst; reset when empty.
                    registrations = new IdentityHashMap<>(4);
                    registrationsPeak = 0;
                } else if (isSparse(remaining, registrationsPeak)) {
                    registrations = new IdentityHashMap<>(registrations);
                    registrationsPeak = remaining;
                }
                compactRoutes(previous);
            }
        }

        return this;
    }

    /**
     * Updates only the affected routes while holding the registry lock. Removing handlers allocates nothing, so it
     * cannot fail before the caller has published the new count; {@link #compactRoutes} releases memory afterwards.
     */
    private void replaceHandlers(final SubIdentifier[] previous, final SubIdentifier[] replacement) {
        // Fast path for the common single-handler unregister: avoids a second ConcurrentHashMap lookup.
        if (replacement.length == 0 && previous != null && previous.length == 1) {
            final SubIdentifier sub = previous[0];
            final Route route = routeFor(sub.eventId);
            route.handlers.remove(sub);
            if (route.handlers.isEmpty()) {
                if (sub.eventId == null) {
                    route.snapshot = NO_SUBS;
                } else {
                    route.snapshot = null;
                    routes.remove(sub.eventId);
                }
            } else {
                route.snapshot = null;
            }
            return;
        }

        // Remove first because equal handlers can carry different filter histories.
        if (previous != null) {
            for (final SubIdentifier sub : previous) {
                final Route route = routeFor(sub.eventId);
                route.handlers.remove(sub);
                route.snapshot = null;
            }
        }

        for (final SubIdentifier sub : replacement) {
            final Route route = sub.eventId == null ? unqualifiedRoute : routes.computeIfAbsent(sub.eventId, id -> new Route());
            route.handlers.add(sub);
            route.peak = Math.max(route.peak, route.handlers.size());
            route.snapshot = null;
        }
        routesPeak = Math.max(routesPeak, routes.size());

        // A missing route is visible to lock-free readers immediately. Defer removal until every
        // affected snapshot is stale and a same-ID replacement has had a chance to reuse the route.
        if (previous != null) {
            for (final SubIdentifier sub : previous) {
                if (sub.eventId == null) {
                    if (unqualifiedRoute.handlers.isEmpty()) {
                        unqualifiedRoute.snapshot = NO_SUBS;
                    }
                } else {
                    final Route route = routes.get(sub.eventId);
                    if (route != null && route.handlers.isEmpty()) {
                        routes.remove(sub.eventId);
                    }
                }
            }
        }
    }

    /**
     * Shrinks the routes that {@code previous} handlers left behind after a burst. Call it once the registry is
     * otherwise consistent: it only saves memory, but copying a set can itself run out of memory.
     */
    private void compactRoutes(final SubIdentifier[] previous) {
        for (final SubIdentifier sub : previous) {
            final Route route = routeFor(sub.eventId);
            if (route != null && isSparse(route.handlers.size(), route.peak)) {
                route.handlers = new LinkedHashSet<>(route.handlers);
                route.peak = route.handlers.size();
            }
        }
        if (isSparse(routes.size(), routesPeak)) {
            // Lock-free readers see either map. Both hold the same routes.
            routes = new ConcurrentHashMap<>(routes);
            routesPeak = routes.size();
        }
    }

    private Route routeFor(final String eventId) {
        return eventId == null ? unqualifiedRoute : routes.get(eventId);
    }

    private StickyChannel stickyChannelFor(final String eventId) {
        return eventId == null ? unqualifiedSticky : stickyChannels.get(eventId);
    }

    /**
     * Posts to handlers without an event ID. Equivalent to
     * {@link #post(String, Object) post(null, event)}.
     *
     * @param event the event to post
     * @return this bus
     * @throws IllegalArgumentException if {@code event} is {@code null}
     */
    public EventBus post(final Object event) {
        return post(null, event);
    }

    /**
     * Posts the same event object to matching handlers in unspecified order. A non-empty ID
     * selects only handlers with that exact ID. A {@code null} or empty ID selects only handlers
     * without an ID. Type matching follows {@link #subscribers(String, Class)}.
     *
     * <p>The bus selects handlers from a snapshot. Registration changes made by a callback affect
     * later posts, including nested posts. Synchronous callbacks run before this method returns.
     * For executor delivery the bus waits only for submission. A custom executor may run inline.</p>
     *
     * <p>The bus logs callback failures (including {@link Error}), exceptions from deduplication
     * and submission exceptions such as {@link RejectedExecutionException}, then continues
     * delivery. An {@link Error} from the executor or a deduplication comparison propagates
     * to the caller and stops delivery to the remaining handlers.</p>
     *
     * <p>If a callback throws {@link InterruptedException}, the bus also restores the interrupt status
     * of the thread that ran it. The remaining handlers, sticky replays and executor submissions that the same
     * thread carries out for this call run with the status set. After a synchronous delivery the poster can
     * still observe the interruption, unless one of them cleared the status.</p>
     *
     * <p>If an executor queues a task and then throws before delivery begins, a handler using
     * {@link Subscribe#intervalMillis() throttling} or {@link Subscribe#deduplicate() deduplication}
     * releases its pending attempt and skips the late task. A handler with neither filter can
     * still run if the executor later executes the task.</p>
     *
     * @param eventId the ID to match, or {@code null} or empty for handlers without an ID
     * @param event the event to post
     * @return this bus, regardless of the number of matches
     * @throws IllegalArgumentException if {@code event} is {@code null}
     */
    public EventBus post(final String eventId, final Object event) {
        N.checkArgNotNull(event, cs.event);

        dispatchToSubscribers(resolveSubscribers(normalizeEventId(eventId)), event);

        return this;
    }

    /**
     * Returns an immutable snapshot for a normalized ID. Missing IDs never allocate a route.
     * After invalidation only the first lookup needs to copy the handler set.
     */
    private SubIdentifier[] resolveSubscribers(final String eventId) {
        final Route route = routeFor(eventId);
        if (route == null) {
            return NO_SUBS;
        }

        final SubIdentifier[] snapshot = route.snapshot;
        if (snapshot != null) {
            return snapshot;
        }

        synchronized (registryLock) {
            return resolveSubscribersLocked(eventId);
        }
    }

    /** Called under the {@code registryLock} monitor. */
    private SubIdentifier[] resolveSubscribersLocked(final String eventId) {
        // The route may have been removed and recreated while acquiring the lock.
        final Route current = routeFor(eventId);
        if (current == null) {
            return NO_SUBS;
        }
        SubIdentifier[] snapshot = current.snapshot;
        if (snapshot == null) {
            snapshot = current.handlers.toArray(NO_SUBS);
            current.snapshot = snapshot;
        }
        return snapshot;
    }

    /** Invokes matching handlers outside the registry lock, allowing reentrant posts and registration. */
    private void dispatchToSubscribers(final SubIdentifier[] subscribers, final Object event) {
        if (subscribers.length == 0) {
            return;
        }

        final Class<?> eventClass = event.getClass();

        // resolveSubscribers only returns handlers filed under the posted event ID, so only the type is checked.
        for (final SubIdentifier subscriber : subscribers) {
            if (subscriber.acceptsType(eventClass)) {
                try {
                    dispatch(subscriber, event);
                } catch (final Exception e) {
                    logger.error("Failed to post event: " + diagnosticString(event) + " to subscriber: " + diagnosticString(subscriber), e);
                }
            }
        }
    }

    /**
     * Posts and retains an event without an ID. Equivalent to
     * {@link #postSticky(String, Object) postSticky(null, event)}.
     *
     * @param event the event to post and retain
     * @return this bus
     * @throws IllegalArgumentException if {@code event} is {@code null}
     */
    public EventBus postSticky(final Object event) {
        return postSticky(null, event);
    }

    /**
     * Retains the original event on the selected channel and posts it to all matching handlers,
     * including handlers that do not request replay. Live delivery follows {@link #post(String, Object)}.
     * Future registrations replay matching events only for handlers with {@link Subscribe#sticky()} enabled.
     *
     * <p>Each channel (event ID, or the unqualified channel for a {@code null} or empty ID) retains
     * events independently by object identity. Posting the same instance (for example an enum constant
     * or interned string) to a different ID does not evict it from other channels. Within one channel,
     * equal but distinct objects are retained separately, while reposting the same instance delivers
     * it again and preserves any replay already in progress. Removing the event from that channel ends
     * its retention. See {@link #register(Object, String, ThreadMode)} for concurrent replay behavior.</p>
     *
     * <pre>{@code
     * Configuration config = new Configuration();
     * bus.postSticky("config", config);
     * bus.register(listener);
     * bus.removeStickyEvent("config", config);
     * }</pre>
     *
     * @param eventId the ID to associate with this instance, or {@code null} or empty for no ID
     * @param event the event to post and retain
     * @return this bus
     * @throws IllegalArgumentException if {@code event} is {@code null}
     */
    public EventBus postSticky(final String eventId, final Object event) {
        N.checkArgNotNull(event, cs.event);

        final String normalizedEventId = normalizeEventId(eventId);
        final SubIdentifier[] subscribers;

        // Select live recipients in the same critical section as retention. A concurrent registration
        // will either be included here or see this retention in its replay snapshot.
        synchronized (registryLock) {
            final StickyChannel channel = normalizedEventId == null ? unqualifiedSticky
                    : stickyChannels.computeIfAbsent(normalizedEventId, id -> new StickyChannel());
            // A same-ID repost is a new live delivery and preserves the replay already owed on this channel.
            if (!channel.events.containsKey(event)) {
                channel.events.put(event, new StickyEvent(event));
                channel.peak = Math.max(channel.peak, channel.events.size());
                channel.snapshot = null;
                stickyChannelsPeak = Math.max(stickyChannelsPeak, stickyChannels.size());
            }

            subscribers = resolveSubscribersLocked(normalizedEventId);
        }

        dispatchToSubscribers(subscribers, event);

        return this;
    }

    /**
     * Removes this instance if retained without an ID. Equivalent to
     * {@link #removeStickyEvent(String, Object) removeStickyEvent(null, event)}.
     *
     * @param event the original event instance
     * @return {@code true} if the event was removed, or {@code false} if {@code event} is {@code null}
     *         or not retained without an ID
     */
    public boolean removeStickyEvent(final Object event) {
        return removeStickyEvent(null, event);
    }

    /**
     * Removes an event only if the same instance is retained under the given ID. An equal but
     * distinct object cannot remove it, and removing from one ID leaves retentions of the same
     * instance on other IDs intact. Removal skips any pending replay that has yet to select
     * the event. Already selected or queued callbacks may still run.
     *
     * @param eventId the ID to match, or {@code null} or empty for no ID
     * @param event the original event instance
     * @return {@code true} if the event was removed, or {@code false} if {@code event} is {@code null}
     *         or not retained under the given ID
     */
    public boolean removeStickyEvent(final String eventId, final Object event) {
        if (event == null) {
            return false;
        }

        final String normalizedEventId = normalizeEventId(eventId);
        final StickyChannel existing = stickyChannelFor(normalizedEventId);
        if (existing == null || existing.snapshot == NO_STICKY_EVENTS) {
            return false;
        }

        synchronized (registryLock) {
            final StickyChannel channel = stickyChannelFor(normalizedEventId);
            if (channel != null && channel.events.remove(event) != null) {
                onStickyChannelMutated(normalizedEventId, channel);
                return true;
            }
        }

        return false;
    }

    /**
     * Removes all retained events without an ID that match {@link #stickyEvents(Class)}.
     * Pass {@code Object.class} to remove every event without an ID. Removal skips any pending
     * replay that has yet to select those events; already selected or queued callbacks may still run.
     *
     * @param eventType the type or supertype to remove, with primitive value types treated as their wrappers
     * @return {@code true} if any event was removed
     * @throws IllegalArgumentException if {@code eventType} is {@code null}
     */
    public boolean removeStickyEvents(final Class<?> eventType) {
        return removeStickyEvents(null, eventType);
    }

    /**
     * Removes all retained events matching {@link #stickyEvents(String, Class)}.
     * Pass {@code Object.class} to remove every event on the specified ID. Removal skips any pending
     * replay that has yet to select those events; already selected or queued callbacks may still run.
     *
     * @param eventId the ID to match, or {@code null} or empty for no ID
     * @param eventType the type or supertype to remove, with primitive value types treated as their wrappers
     * @return {@code true} if any event was removed
     * @throws IllegalArgumentException if {@code eventType} is {@code null}
     */
    public boolean removeStickyEvents(final String eventId, final Class<?> eventType) {
        N.checkArgNotNull(eventType, cs.eventType);

        final String normalizedEventId = normalizeEventId(eventId);
        final StickyChannel existing = stickyChannelFor(normalizedEventId);
        if (existing == null || existing.snapshot == NO_STICKY_EVENTS) {
            return false;
        }

        final Class<?> matchType = wrapIfPrimitive(eventType);

        synchronized (registryLock) {
            final StickyChannel channel = stickyChannelFor(normalizedEventId);
            if (channel != null && channel.events.keySet().removeIf(matchType::isInstance)) {
                onStickyChannelMutated(normalizedEventId, channel);
                return true;
            }
        }

        return false;
    }

    /** Called under the {@code registryLock} monitor after removing one or more events from {@code channel}. */
    private void onStickyChannelMutated(final String normalizedEventId, final StickyChannel channel) {
        // Invalidate before replacing the map: running out of memory there must not leave removed events in the snapshot.
        channel.snapshot = null;

        if (channel.events.isEmpty()) {
            channel.reset();
            if (normalizedEventId != null) {
                stickyChannels.remove(normalizedEventId);
                if (stickyChannels.isEmpty()) {
                    // ConcurrentHashMap.clear()/remove() retains peak table capacity after a channel burst.
                    stickyChannels = new ConcurrentHashMap<>();
                    stickyChannelsPeak = 0;
                } else if (isSparse(stickyChannels.size(), stickyChannelsPeak)) {
                    // Lock-free readers see either map. Both hold the same channels.
                    stickyChannels = new ConcurrentHashMap<>(stickyChannels);
                    stickyChannelsPeak = stickyChannels.size();
                }
            }
        } else if (isSparse(channel.events.size(), channel.peak)) {
            channel.events = new IdentityHashMap<>(channel.events);
            channel.peak = channel.events.size();
        }
    }

    /**
     * Clears all retained events across every ID. Registrations and already selected
     * deliveries are unaffected; pending unselected replays are skipped.
     *
     * @return {@code true} if any event was removed
     */
    public boolean removeAllStickyEvents() {
        synchronized (registryLock) {
            final boolean hadUnqualified = !unqualifiedSticky.events.isEmpty();
            final boolean hadNamed = !stickyChannels.isEmpty();
            if (!hadUnqualified && !hadNamed) {
                return false;
            }

            if (hadUnqualified) {
                unqualifiedSticky.reset();
            }
            if (hadNamed) {
                // An in-flight replay holds its channel directly, so empty each one before dropping the map
                // (which releases the peak ConcurrentHashMap table).
                for (final StickyChannel channel : stickyChannels.values()) {
                    channel.reset();
                }
                stickyChannels = new ConcurrentHashMap<>();
                stickyChannelsPeak = 0;
            }

            return true;
        }
    }

    /**
     * Returns retained events of the given type or its subtypes without an ID.
     * Equivalent to {@link #stickyEvents(String, Class) stickyEvents(null, eventType)}.
     *
     * @param <T> the event type
     * @param eventType the type to match, with primitive value types treated as their wrappers
     * @return a snapshot of the original instances in unspecified order
     * @throws IllegalArgumentException if {@code eventType} is {@code null}
     */
    public <T> List<T> stickyEvents(final Class<T> eventType) {
        return stickyEvents(null, eventType);
    }

    /**
     * Returns retained events matching the ID and assignable to the given type.
     * Changing the returned list leaves the retained events intact. The elements are shared
     * with the bus, so mutating one can affect future replay.
     *
     * @param <T> the event type
     * @param eventId the ID to match, or {@code null} or empty for no ID
     * @param eventType the type to match, with primitive value types treated as their wrappers
     * @return a snapshot of the original instances in unspecified order
     * @throws IllegalArgumentException if {@code eventType} is {@code null}
     */
    public <T> List<T> stickyEvents(final String eventId, final Class<T> eventType) {
        N.checkArgNotNull(eventType, cs.eventType);

        final StickyEvent[] snapshot = resolveStickyEvents(normalizeEventId(eventId));
        if (snapshot.length == 0) {
            return new ArrayList<>(0);
        }

        final Class<T> matchType = wrapIfPrimitive(eventType);
        final List<T> result = new ArrayList<>();
        for (final StickyEvent retained : snapshot) {
            if (matchType.isInstance(retained.event)) {
                result.add(matchType.cast(retained.event));
            }
        }

        return result;
    }

    private StickyEvent[] resolveStickyEvents(final String eventId) {
        final StickyChannel channel = stickyChannelFor(eventId);
        if (channel == null) {
            return NO_STICKY_EVENTS;
        }

        final StickyEvent[] snapshot = channel.snapshot;
        if (snapshot != null) {
            return snapshot;
        }

        synchronized (registryLock) {
            final StickyChannel current = stickyChannelFor(eventId);
            return current == null ? NO_STICKY_EVENTS : current.retainedEvents();
        }
    }

    /** Returns whether {@code threadMode} is a supported non-{@code null} delivery mode. */
    static boolean isSupportedThreadMode(final ThreadMode threadMode) {
        return threadMode == ThreadMode.DEFAULT || threadMode == ThreadMode.THREAD_POOL_EXECUTOR;
    }

    /**
     * Filters on the posting thread before invoking the handler or submitting a task. Equality checks,
     * logging and invocation run outside the handler monitor, so accepted callbacks may overlap.
     * Suppression never reaches the executor. A synchronous attempt is permanent once accepted. A filtered
     * submission becomes permanent when the executor returns normally or the callback starts, whichever
     * comes first.
     *
     * <p>If submission throws before either point, the reservation is released and a late task skips
     * its callback. Posts suppressed while submission was pending are never retried. An unfiltered
     * task has no reservation and can still run if the executor queued it before throwing. Exceptions
     * from deduplication comparisons or executor submission propagate to the caller so live and sticky
     * dispatch paths log uniformly.</p>
     */
    void dispatch(final SubIdentifier identifier, final Object event) {
        // Registration admits only the two supported modes.
        final boolean synchronous = identifier.threadMode == ThreadMode.DEFAULT;

        if (identifier.filterState == null) {
            if (synchronous) {
                invoke(identifier, event);
            } else {
                executor.execute(() -> invoke(identifier, event));
            }
            return;
        }

        final Reservation reservation = reserve(identifier, event);
        if (!reservation.accepted) {
            return;
        }

        if (synchronous) {
            // The reservation is already permanent, even if logging or the handler posts another event.
            invoke(identifier, event);
            return;
        }

        try {
            executor.execute(() -> {
                // A task queued by an executor that subsequently threw may run after rollback.
                if (identifier.commit(reservation)) {
                    invoke(identifier, event);
                }
            });
            identifier.commit(reservation);
        } catch (final Throwable e) {
            // A callback that started before execute threw has already committed the attempt.
            identifier.release(reservation);
            throw e;
        }
    }

    /**
     * Atomically reserves a delivery attempt for {@code event} (interval throttling and deduplication) and
     * logs a suppressed event at debug level. No application code runs under the filter monitor.
     */
    private static Reservation reserve(final SubIdentifier sub, final Object event) {
        final Reservation reservation = sub.reservePost(event);

        // No application code (including diagnostic toString/logging callbacks) runs under the filter monitor.
        if (!reservation.accepted && logger.isDebugEnabled()) {
            if (reservation == Reservation.INTERVAL) {
                logger.debug("Ignoring event: {} to subscriber: {} because it is within the interval: {}", diagnosticString(event), diagnosticString(sub),
                        sub.intervalMillis);
            } else if (reservation == Reservation.DUPLICATE) {
                logger.debug("Ignoring event: {} to subscriber: {} (duplicate of previous event)", diagnosticString(event), diagnosticString(sub));
            }
        }

        return reservation;
    }

    /**
     * Invokes the subscriber method for an already-reserved delivery. Any failure from the subscriber
     * or reflective dispatch (unwrapping {@link InvocationTargetException}) is caught and logged, never propagated.
     * An {@link InterruptedException} also restores the interrupt status of the current thread.
     */
    @SuppressWarnings("unchecked")
    private static void invoke(final SubIdentifier sub, final Object event) {
        if (logger.isDebugEnabled()) {
            try {
                logger.debug("Posting event: {} to subscriber: {}", diagnosticString(event), diagnosticString(sub));
            } catch (final RuntimeException e) {
                // A broken debug appender must not prevent handler invocation.
            }
        }

        try {
            if (sub.directSubscriber) {
                // A plain interface call avoids reflection overhead and works in closed JPMS modules.
                ((Subscriber<Object>) sub.instance).on(event);
            } else {
                sub.method.invoke(sub.instance, event);
            }
        } catch (final InvocationTargetException e) {
            logInvocationFailure(sub, event, e.getCause() != null ? e.getCause() : e);
        } catch (final Throwable e) {
            logInvocationFailure(sub, event, e);
        }
    }

    private static void logInvocationFailure(final SubIdentifier sub, final Object event, final Throwable failure) {
        try {
            logger.error("Failed to post event: " + diagnosticString(event) + " to subscriber: " + diagnosticString(sub), failure);
        } finally {
            if (failure instanceof InterruptedException) {
                // By convention, whoever throws it has cleared the interrupt status, and the exception stops here. For
                // synchronous delivery this is the poster's own thread, which must still see that it was asked to stop.
                // Restore the status after logging: an interrupted thread can break appenders that write through NIO.
                Thread.currentThread().interrupt();
            }
        }
    }

    /** Describes application objects without letting a broken description interrupt dispatch. */
    private static String diagnosticString(final Object value) {
        try {
            return N.toString(value);
        } catch (final Exception | AssertionError | LinkageError | StackOverflowError e) {
            // Debug logging can reach a broken toString(), a missing optional dependency, or a cyclic
            // collection before the callback even starts. The fallback must never call application code.
            return value == null ? "null" : value.getClass().getName() + "@" + Integer.toHexString(System.identityHashCode(value));
        }
    }

    /**
     * Returns the wrapper class for a primitive value type (excluding {@code void.class}), or {@code type}
     * itself otherwise. Events are always objects, so primitive handler parameters and query types match
     * their wrappers while {@code void.class} never matches.
     */
    @SuppressWarnings("unchecked")
    private static <T> Class<T> wrapIfPrimitive(final Class<T> type) {
        // Both int.class and Integer.class have type Class<Integer>. Guard the call because
        // ClassUtil.wrap also converts primitive arrays, whose wrapper arrays have a different type.
        return type.isPrimitive() && type != void.class ? (Class<T>) ClassUtil.wrap(type) : type;
    }

    /**
     * Shared filtering decisions cover suppression and synchronous acceptance; unfiltered handlers
     * bypass reservations altogether via {@code filterState == null}. Only a filtered executor submission
     * needs its own record. Pending submissions keep their predecessors so rejection in any order can
     * restore the latest non-rejected state.
     */
    private static final class Reservation {

        /** Suppressed: the event arrived within the subscriber's minimum post interval. */
        static final Reservation INTERVAL = new Reservation(false);

        /** Suppressed: the event equals the subscriber's previously accepted event. */
        static final Reservation DUPLICATE = new Reservation(false);

        /** Accepted synchronously. Its state is permanent and lives directly on the handler's filter state. */
        static final Reservation SYNCHRONOUS = new Reservation(true);

        /** Whether the delivery attempt was accepted and must now be carried out. */
        final boolean accepted;

        /** The subscriber's {@code lastPostTimeNanos} after this reservation. */
        final long lastPostTimeNanos;

        /** The subscriber's {@code previousEvent} after this reservation. */
        final Object previousEvent;

        /** Earlier filter state, needed only while this submission can still be rejected. Guarded by the subscriber monitor. */
        Reservation previous;

        /**
         * Whether this reservation is permanent: a synchronous delivery's from creation, an asynchronous submission's once
         * {@code execute} returned normally or its callback began. Written under the subscriber monitor, after clearing
         * predecessor history; once {@code true} it never changes, allowing later operations to skip the monitor.
         * The shared constants are always committed, so commit and release ignore them.
         */
        volatile boolean committed;

        /** Whether the executor rejected this submission. Guarded by the subscriber monitor. */
        boolean rejected;

        private Reservation(final boolean accepted) {
            this.accepted = accepted;
            committed = true; // Shared by all handlers, so commit and release must never change it.
            lastPostTimeNanos = 0;
            previousEvent = null;
        }

        Reservation(final long lastPostTimeNanos, final Object previousEvent, final Reservation previous) {
            accepted = true;
            this.lastPostTimeNanos = lastPostTimeNanos;
            this.previousEvent = previousEvent;
            this.previous = previous;
        }
    }

    /**
     * Mutable filtering state allocated only for handlers with throttling or deduplication enabled.
     * Keeping this out-of-line shrinks unfiltered {@link SubIdentifier} instances to fit in a single cache line.
     * All mutable fields are guarded by the owning {@link SubIdentifier}'s monitor.
     */
    static final class FilterState {

        /** Precomputed minimum interval in nanoseconds, or {@code 0} when throttling is disabled. */
        final long intervalNanos;

        /** Monotonic time when the last delivery attempt was accepted. Guarded by the owning {@link SubIdentifier} monitor. */
        long lastPostTimeNanos;

        /** Whether a delivery attempt has been accepted and not rolled back. Guarded by the owning {@link SubIdentifier} monitor. */
        boolean hasPosted;

        /** Most recently accepted event, including failed callbacks, used for deduplication. Guarded by the owning {@link SubIdentifier} monitor. */
        Object previousEvent;

        /** Latest executor submission, including pending submissions. Guarded by the owning {@link SubIdentifier} monitor. */
        Reservation currentReservation;

        /** Detects accepted synchronous posts during {@code equals()}, even if they restore the same event object. Guarded by the owning {@link SubIdentifier} monitor. */
        long synchronousVersion;

        FilterState(final long intervalMillis) {
            intervalNanos = intervalMillis > 0 ? TimeUnit.MILLISECONDS.toNanos(intervalMillis) : 0L;
        }
    }

    /**
     * Internal class representing a subscriber method and its configuration.
     * Holds the metadata needed to deliver events to a subscriber and, when filtering is enabled,
     * a {@link FilterState} tracking interval timestamps and deduplication history.
     */
    static final class SubIdentifier {

        /** The subscriber object instance on which the method will be invoked. {@code null} for prototype entries. */
        final Object instance;

        /** The subscriber method to invoke when a matching event is posted (or the interface method for direct dispatch). */
        final Method method;

        /**
         * The primary event type this handler accepts: the method's parameter type with type variables resolved
         * against the subscriber class (parameterized types as their raw class; primitives boxed).
         */
        final Class<?> parameterType;

        /**
         * Additional required interface bounds for an unspecialized intersection type parameter (such as
         * {@code <T extends Runnable & CharSequence>}), or {@code null} for ordinary single-bound parameters.
         */
        final Class<?>[] additionalBounds;

        /** The event ID filter; {@code null} means the subscriber accepts events posted without an ID. */
        final String eventId;

        /** The thread mode that controls on which thread the event is delivered. */
        final ThreadMode threadMode;

        /** Minimum interval in milliseconds between accepted delivery attempts; {@code 0} disables throttling. */
        final long intervalMillis;

        /** If {@code true}, only events of the exact {@link #parameterType} are accepted; subtypes are excluded. */
        final boolean strictEventType;

        /** If {@code true}, the subscriber replays retained matching sticky events upon registration. */
        final boolean sticky;

        /** If {@code true}, consecutive equal events are suppressed. */
        final boolean deduplicate;

        /** Whether delivery invokes {@link Subscriber#on(Object)} directly without reflection. */
        final boolean directSubscriber;

        /** Per-registration mutable filtering state, or {@code null} for unfiltered handlers and cached prototypes. */
        final FilterState filterState;

        private Reservation reservePost(final Object event) {
            final FilterState state = filterState;
            final boolean hasInterval = state.intervalNanos > 0;
            for (;;) {
                final Object previous;
                final Reservation observed;
                final long version;
                synchronized (this) {
                    final long now = hasInterval ? System.nanoTime() : 0;
                    if (isWithinPostInterval(now)) {
                        return Reservation.INTERVAL;
                    }
                    if (!deduplicate || state.previousEvent == null) {
                        return recordReservation(now, event);
                    }
                    if (event == state.previousEvent) {
                        return Reservation.DUPLICATE;
                    }
                    previous = state.previousEvent;
                    observed = state.currentReservation;
                    version = state.synchronousVersion;
                }

                // equals() is application code: it may post to this or another handler. Revalidate
                // the reservation afterward so concurrent/reentrant changes cannot admit a duplicate.
                // Ask the posted event, not the previous one: a previous event whose equals() throws would otherwise
                // fail every later post and, never being replaced, block this handler until it is unregistered.
                final boolean duplicate = event.equals(previous);
                synchronized (this) {
                    // A rejected nested submission can restore this exact state. Retrying equals in
                    // that case can loop forever if each comparison triggers another rejection.
                    if (observed != state.currentReservation || version != state.synchronousVersion) {
                        continue;
                    }
                    final long now = hasInterval ? System.nanoTime() : 0;
                    if (isWithinPostInterval(now)) {
                        return Reservation.INTERVAL;
                    }
                    if (duplicate) {
                        return Reservation.DUPLICATE;
                    }
                    return recordReservation(now, event);
                }
            }
        }

        /** Records an accepted filtering decision while holding this subscriber's monitor. */
        private Reservation recordReservation(final long now, final Object event) {
            final FilterState state = filterState;
            final Object nextPreviousEvent = deduplicate ? event : null;
            final Reservation next;

            if (threadMode == ThreadMode.DEFAULT) {
                // The handler's mode cannot change. A synchronous handler needs no rollback chain
                // and can revalidate equality with a counter instead of allocating on every post.
                state.synchronousVersion++;
                next = Reservation.SYNCHRONOUS;
            } else {
                // Allocate before mutating state so OutOfMemoryError cannot leave FilterState inconsistent with currentReservation.
                next = new Reservation(now, nextPreviousEvent, state.currentReservation);
                state.currentReservation = next;
            }

            state.lastPostTimeNanos = now;
            state.hasPosted = true;
            state.previousEvent = nextPreviousEvent;
            return next;
        }

        private static void commitUnderLock(final Reservation reservation) {
            // Older execute calls can still be blocked and hold their reservations directly. Detach
            // every obsolete link so those calls cannot retain an entire chain of earlier events.
            Reservation cursor = reservation;
            while (cursor.previous != null) {
                final Reservation older = cursor.previous;
                cursor.previous = null;
                cursor = older;
            }
            reservation.committed = true;
        }

        /**
         * Makes a submitted or attempted delivery permanent, discarding history that can no longer affect filtering.
         */
        boolean commit(final Reservation reservation) {
            if (reservation.committed) {
                return true;
            }

            synchronized (this) {
                if (reservation.rejected) {
                    return false;
                }

                commitUnderLock(reservation);
                return true;
            }
        }

        /**
         * Removes a rejected submission from the filter history. If it is the latest reservation, restores
         * the nearest non-rejected predecessor; otherwise it is unlinked from the newer pending submission
         * that recorded it as its predecessor, so it no longer retains its event. Committed deliveries are
         * never undone.
         */
        void release(final Reservation reservation) {
            if (reservation.committed) {
                return;
            }

            final FilterState state = filterState;
            synchronized (this) {
                if (reservation.committed || reservation.rejected) {
                    return;
                }

                reservation.rejected = true;
                if (state.currentReservation != reservation) {
                    // Splice it out of the pending chain. Merely flagging it kept it (and its event) linked
                    // behind every newer pending submission, so overlapping failures grew the chain without
                    // bound until the newest submission completed. If a newer commit already cut the chain,
                    // the reservation is unreachable and the loop finds nothing.
                    for (Reservation newer = state.currentReservation; newer != null; newer = newer.previous) {
                        if (newer.previous == reservation) {
                            newer.previous = reservation.previous;
                            break;
                        }
                    }

                    reservation.previous = null;
                    return;
                }

                // Rejected predecessors were spliced out when they failed, so the predecessor is the nearest
                // non-rejected state.
                final Reservation restored = reservation.previous;
                state.currentReservation = restored;
                reservation.previous = null;

                state.lastPostTimeNanos = restored == null ? 0 : restored.lastPostTimeNanos;
                state.hasPosted = restored != null;
                state.previousEvent = restored == null ? null : restored.previousEvent;
            }
        }

        boolean isWithinPostInterval(final long currentTimeNanos) {
            final FilterState state = filterState;
            if (state.intervalNanos <= 0 || !state.hasPosted) {
                return false;
            }

            final long elapsedNanos = currentTimeNanos - state.lastPostTimeNanos;

            // Fail open for an elapsed value outside nanoTime's reliable half-range (for example,
            // an interval spanning at least 2^63 nanoseconds) instead of suppressing indefinitely.
            return elapsedNanos >= 0 && elapsedNanos < state.intervalNanos;
        }

        /**
         * Constructs an immutable prototype {@code SubIdentifier} shared across buses in {@link #classMetaSubMap}.
         *
         * @param declaration the method carrying {@link Subscribe}, or {@link Subscriber#on(Object)} for an unannotated {@link Subscriber}
         * @param invocable the method to invoke reflectively (may be a publicly accessible visibility bridge or interface method)
         * @param eventType the primary resolved event type
         * @param additionalBounds extra required interface bounds for intersection type parameters, or {@code null}
         * @param directSubscriber whether delivery can invoke {@link Subscriber#on(Object)} directly without reflection
         */
        SubIdentifier(final Method declaration, final Method invocable, final Class<?> eventType, final Class<?>[] additionalBounds,
                final boolean directSubscriber) {
            final Subscribe subscribe = declaration.getAnnotation(Subscribe.class);
            instance = null;
            method = invocable;
            parameterType = wrapIfPrimitive(eventType);
            this.additionalBounds = additionalBounds;
            eventId = subscribe == null ? null : normalizeEventId(subscribe.eventId());
            threadMode = subscribe == null ? ThreadMode.DEFAULT : subscribe.threadMode();
            if (!isSupportedThreadMode(threadMode)) {
                throw new IllegalArgumentException("Unsupported thread mode: " + threadMode);
            }
            strictEventType = subscribe != null && subscribe.strictEventType();
            sticky = subscribe != null && subscribe.sticky();
            intervalMillis = subscribe == null ? 0 : Math.max(0L, subscribe.intervalMillis());
            deduplicate = subscribe != null && subscribe.deduplicate();
            this.directSubscriber = directSubscriber;
            filterState = null;

            if (directSubscriber || isPubliclyAccessible(invocable)) {
                return; // Direct interface calls and publicly exported methods need no reflective access override.
            }

            // setAccessible is caller-sensitive: under JPMS it checks the calling module. Calling it here honors a
            // package opened to this event bus module, which ClassUtil.setAccessible (whose module is abacus-common)
            // did not; the fallback keeps packages opened only to abacus-common working.
            try {
                invocable.setAccessible(true);
            } catch (final RuntimeException e) {
                try {
                    ClassUtil.setAccessible(invocable, true);
                } catch (final RuntimeException fallbackFailure) {
                    // Report the first failure: it names this module as the one the package must be opened to,
                    // whereas the fallback's names abacus-common and would send the user to open the wrong module.
                    e.addSuppressed(fallbackFailure);
                    throw e;
                }
            }
        }

        /**
         * Constructs a bound {@code SubIdentifier} by combining prototype metadata with a concrete
         * subscriber instance and registration-time overrides.
         */
        SubIdentifier(final SubIdentifier sub, final Object obj, final String eventId, final ThreadMode threadMode) {
            instance = obj;
            method = sub.method;
            parameterType = sub.parameterType;
            additionalBounds = sub.additionalBounds;
            final String normalizedOverride = normalizeEventId(eventId);
            this.eventId = normalizedOverride == null ? sub.eventId : normalizedOverride;
            this.threadMode = threadMode == null ? sub.threadMode : threadMode;
            strictEventType = sub.strictEventType;
            sticky = sub.sticky;
            intervalMillis = sub.intervalMillis;
            deduplicate = sub.deduplicate;
            directSubscriber = sub.directSubscriber;
            filterState = intervalMillis > 0 || deduplicate ? new FilterState(intervalMillis) : null;
        }

        boolean isUnannotatedSubscriberContract() {
            return method.getDeclaringClass() == Subscriber.class;
        }

        /**
         * Determines whether this subscriber accepts an event of the specified runtime type, ignoring the event ID.
         */
        boolean acceptsType(final Class<?> eventType) {
            if (!(parameterType == eventType || (!strictEventType && parameterType.isAssignableFrom(eventType)))) {
                return false;
            }
            if (additionalBounds != null) {
                for (final Class<?> bound : additionalBounds) {
                    if (!bound.isAssignableFrom(eventType)) {
                        return false;
                    }
                }
            }
            return true;
        }

        @Override
        public int hashCode() {
            int h = 17;
            h = 31 * h + System.identityHashCode(instance);
            h = 31 * h + method.hashCode();
            h = 31 * h + parameterType.hashCode();
            h = 31 * h + Arrays.hashCode(additionalBounds);
            h = 31 * h + Objects.hashCode(eventId);
            h = 31 * h + threadMode.hashCode();
            h = 31 * h + Boolean.hashCode(strictEventType);
            h = 31 * h + Boolean.hashCode(sticky);
            h = 31 * h + Long.hashCode(intervalMillis);
            return 31 * h + Boolean.hashCode(deduplicate);
        }

        @SuppressFBWarnings
        @Override
        public boolean equals(final Object obj) {
            if (this == obj) {
                return true;
            }

            if (obj instanceof SubIdentifier other) {
                return instance == other.instance && method.equals(other.method) && parameterType == other.parameterType
                        && Arrays.equals(additionalBounds, other.additionalBounds) && Objects.equals(eventId, other.eventId) && threadMode == other.threadMode
                        && strictEventType == other.strictEventType && sticky == other.sticky && intervalMillis == other.intervalMillis
                        && deduplicate == other.deduplicate;
            }

            return false;
        }

        @Override
        public String toString() {
            return "{obj=" + diagnosticString(instance) + ", method=" + method + ", parameterType=" + parameterType + ", eventId=" + eventId + ", threadMode="
                    + threadMode + ", strictEventType=" + strictEventType + ", sticky=" + sticky + ", intervalMillis=" + intervalMillis + ", deduplicate="
                    + deduplicate + "}";
        }
    }
}
