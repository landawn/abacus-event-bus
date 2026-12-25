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
import java.lang.reflect.MalformedParameterizedTypeException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Proxy;
import java.lang.reflect.Type;
import java.lang.reflect.TypeVariable;
import java.lang.reflect.UndeclaredThrowableException;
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
 * linkage error or stack overflow, logging falls back to the class name and identity hash. Any other
 * {@link Error} from it, or any exception or {@link Error} while logging a delivery failure, can
 * propagate to the caller and stop the remaining deliveries. The bus ignores runtime exceptions from
 * debug logging, including the debug level check.</p>
 *
 * <p>Discovery resolves generic parameters through superclasses and interfaces. Parameterized
 * event types match by raw class. An event must satisfy every resolved intersection bound.
 * If an optional dependency hides a type variable's declared bounds, the bus combines any known
 * wildcard upper bound with the parameter type it can recover from the handler or its override.
 * Registration throws {@link TypeNotPresentException} if the event type cannot be recovered.</p>
 *
 * <p>An overridden handler is registered once using the most specific annotated declaration. Class
 * declarations take precedence over interfaces. If unrelated interfaces specify different settings
 * or resolved event types for one handler, an annotated override must resolve the conflict.
 * Compiler bridges and unannotated overloads of {@link Subscriber#on(Object)} add no handlers. For
 * lambdas, method references and JDK dynamic proxies, equivalent callback declarations inherited from
 * multiple interfaces use the same rules as a concrete implementation.</p>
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
     * On a standard JVM the first default submission creates the pool. Before starting a worker,
     * the bus attempts to install a shutdown hook to drain the queue at JVM exit.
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
            // Clear and publish the empty snapshot before allocating a fresh table so OOM cannot leave stale events behind.
            events.clear();
            snapshot = NO_STICKY_EVENTS;
            events = new IdentityHashMap<>(0);
            peak = 0;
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

    /** Whether the hook for this class loader's custom executors is registered. Guarded by {@code HOOKED_EXECUTORS}. */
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
     * Tracks a caller-supplied service weakly. All buses loaded by this class loader share one
     * shutdown hook for these services. A JVM that denies hooks or is already exiting skips tracking.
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
        // can be, below the synthetic virtual-thread group. A container can also put a ThreadGroup subclass or a
        // low-priority group directly below the system group, pinning its defining loader or clamping worker priority.
        // Prefer a regular normal-priority child of the system group, such as "main", in all of these cases.
        // Android does not provide the virtual-thread builder that isVirtualThreadGroup uses.
        if (top == ancestor || top.getClass() != ThreadGroup.class || top.getMaxPriority() < Thread.NORM_PRIORITY
                || (!IOUtil.IS_PLATFORM_ANDROID && isVirtualThreadGroup(top))) {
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
            // activeGroupCount() recurses into application-defined groups and can invoke their overrides.
            // Enumerate only direct children, growing the buffer when the result may have been truncated.
            int capacity = 8;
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
                    if ("main".equals(candidate.getName()) && candidate.getMaxPriority() >= Thread.NORM_PRIORITY) {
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
            } catch (final Throwable e) {
                // One misbehaving executor must not stop the others from being shut down. Catch errors too: shutdown()
                // can run an overridden ThreadPoolExecutor.terminated(), whose application classes may be gone by now.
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
            } catch (final Throwable e) {
                // An executor whose lifecycle is managed elsewhere may refuse awaitTermination; the hook thread
                // must survive it to keep waiting for the others.
            }
        }
    }

    /**
     * Returns the shared bus with identifier {@code "default"}. All callers using the same
     * {@code EventBus} class share its registrations and sticky events. Use {@link #create()} for
     * an independent bus.
     *
     * <p>Handlers using {@link ThreadMode#THREAD_POOL_EXECUTOR} share the default executor with all
     * buses created without an explicit executor. On a standard JVM it uses daemon workers and an
     * unbounded queue. Pending deliveries do not keep the JVM alive and can be lost at exit.</p>
     *
     * <p>The first submission attempts to install a JVM shutdown hook that allows up to 120 seconds
     * for queued and running deliveries to finish. The JVM can deny the hook if shutdown has already
     * started or a security manager denies access (such as {@code RuntimePermission("shutdownHooks")}). Calling
     * {@link System#exit(int)} from a worker can delay exit by the full timeout because the hook
     * waits for the task blocked in {@code System.exit}. Once the hook shuts down the executor,
     * further submissions fail. The bus logs the {@link RejectedExecutionException} and skips the
     * affected handler.</p>
     *
     * <p>On Android, {@code AndroidUtil.getThreadPoolExecutor()} supplies the default executor
     * (normally {@code AsyncTask.THREAD_POOL_EXECUTOR}). The bus leaves its threads and shutdown
     * policy to that executor.</p>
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
     * <p>When installed, a JVM shutdown hook keeps this library's class loader reachable until exit. The
     * {@code abacus-common} dependency can keep its own class loader reachable even if no hook is installed.
     * An application that must be unloadable should therefore load both libraries from a shared class loader.
     * If it bundles this library and shares only {@code abacus-common}, it should deliver only synchronously
     * or supply a plain {@link Executor} or {@link ForkJoinPool#commonPool()} via
     * {@link #create(String, Executor)}.</p>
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
     * Creates an independent bus with a randomly generated identifier. Executor deliveries use
     * the shared default executor described in {@link #getDefault()}.
     *
     * @return a new {@code EventBus} instance
     */
    public static EventBus create() {
        return create(Strings.uuidWithoutHyphens());
    }

    /**
     * Creates an independent bus with the given label. Two calls with the same label create
     * separate registries and sticky event stores. Both buses use the shared default executor
     * described in {@link #getDefault()}.
     *
     * @param identifier the label returned by {@link #identifier()}, possibly {@code null}
     * @return a new {@code EventBus} instance with the given identifier
     */
    public static EventBus create(final String identifier) {
        return new EventBus(identifier, DEFAULT_EXECUTOR);
    }

    /**
     * Creates an independent bus that submits {@link ThreadMode#THREAD_POOL_EXECUTOR} deliveries
     * to the given executor. The executor may run tasks inline. Handlers in {@link ThreadMode#DEFAULT}
     * still run on the calling thread.
     *
     * <p>Close an {@link ExecutorService} when its work is complete. An idle non-daemon worker
     * can keep the JVM alive indefinitely, preventing shutdown hooks from running.</p>
     *
     * <pre>{@code
     * try (ExecutorService executor = Executors.newFixedThreadPool(4)) {
     *     EventBus bus = EventBus.create("notifications", executor);
     *     bus.register((String message) -> System.out.println(message), "status", ThreadMode.THREAD_POOL_EXECUTOR);
     *     bus.post("status", "ready");
     * } // waits for submitted tasks to finish
     * }</pre>
     *
     * <p>As a fallback, buses loaded by the same class loader share a JVM shutdown hook for custom
     * executor services. The hook tracks each service once by identity, calls {@link ExecutorService#shutdown()}
     * on reachable services at exit, then waits up to 60 seconds in total for termination. A plain
     * {@link Executor}, the shared default executor and {@link ForkJoinPool#commonPool()} are exempt.
     * Pass the common pool directly because a wrapper can make the hook wait for unrelated tasks.</p>
     *
     * <p>Tracking uses weak references. Keep the supplied service reachable until its work finishes.
     * A wrapper such as {@code Executors.newSingleThreadExecutor()} can become unreachable while its
     * underlying pool still has queued tasks. Tracking may also be unavailable if shutdown has begun
     * or a security manager denies access. The hook itself keeps the library's class loader reachable
     * until exit. See {@link #getDefault()} for class loader guidance.</p>
     *
     * <p>Calling {@link System#exit(int)} from a tracked service can delay exit by the full timeout
     * because the hook waits for that task. Subsequent submissions to a shut-down service are normally
     * rejected. See {@link #post(String, Object)} for how the bus handles rejection.</p>
     *
     * @param identifier the label returned by {@link #identifier()}, possibly {@code null}
     * @param executor the executor for handlers using {@link ThreadMode#THREAD_POOL_EXECUTOR}
     * @return a new {@code EventBus} instance with the given identifier and executor
     * @throws IllegalArgumentException if {@code executor} is {@code null}
     */
    public static EventBus create(final String identifier, final Executor executor) {
        N.checkArgNotNull(executor, cs.executor);

        return new EventBus(identifier, executor);
    }

    /**
     * Returns the label assigned when this bus was created. It has no effect on event ID matching.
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
     * Returns subscribers with at least one handler that has no event ID and accepts the given type.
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
     * Returns subscribers with at least one handler matching both the ID and the supplied type.
     * The type must satisfy every bound of the handler's resolved parameter. Subtypes match unless
     * {@link Subscribe#strictEventType()} is set. Primitive value types match their wrappers and
     * {@code void.class} never matches. A lambda or method reference targeting {@link Subscriber} directly matches every
     * non-void type on its ID because the type argument is erased.
     *
     * <p>Distinct subscriber instances that compare equal appear separately. Changing the list
     * leaves the registrations intact. This query ignores throttling, deduplication and executor
     * availability. To check only whether a match exists, use {@link #hasSubscribers(String, Class)}.</p>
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
            // leaves only the new group, so matching an instance once suffices for its entire run.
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
     * requires a non-empty ID. This includes lambdas or method references targeting {@code Subscriber<E>} directly,
     * implementations of {@code Subscriber<Object>}, raw implementations and unbounded generic
     * implementations. Use {@link #register(Subscriber, String)} for these subscribers or annotate
     * the handler. A lambda or method reference targeting a subinterface such as
     * {@code interface TextListener extends Subscriber<String> {}} retains its event type and can
     * register here.</p>
     *
     * <p>In a named module, the bus can call {@link Subscriber#on(Object)} directly when the compiler
     * has supplied the required bridges. For other handlers it looks for an accessible declaration,
     * such as a public interface method in an exported package. If none exists, open the handler's
     * package to this library to avoid {@link java.lang.reflect.InaccessibleObjectException}.</p>
     *
     * <p>For a JDK dynamic proxy, the bus invokes the annotated interface method reflectively.
     * Its declaring interface must be accessible or its package open to the library. When several
     * interfaces declare matching annotations for the same handler, the bus prefers a narrower
     * parameter type and a publicly accessible declaration. An equivalent declaration cannot undo
     * an annotated override that resolves every inherited {@code Subscriber} contract.
     * If several proxy interfaces share the same erased method signature, the proxy's interface
     * order still determines which {@link Method} the invocation handler receives.</p>
     *
     * @param subscriber the subscriber to register
     * @return this bus
     * @throws IllegalArgumentException if {@code subscriber} is {@code null}, has no handlers, has an
     *         invalid {@link Subscribe} declaration or ambiguous primitive overload, inherits conflicting handler settings or event
     *         types, or has an unannotated {@link Subscriber#on(Object)} resolving to {@code Object}
     * @throws TypeNotPresentException if a handler depends on generic arguments or bounds from a supertype
     *         or enclosing declaration that cannot be loaded or unambiguously recovered
     * @throws RuntimeException if a handler cannot be made accessible, for example because its module does not
     *         open the package to this library
     * @see #register(Object, String, ThreadMode)
     */
    public EventBus register(final Object subscriber) {
        return register(subscriber, null, null);
    }

    /**
     * Registers all handlers with an optional event ID override, preserving their thread modes.
     * A non-empty ID applies to every handler on the subscriber, overriding any annotated ID.
     *
     * @param subscriber the subscriber to register
     * @param eventId the override, or {@code null} or empty to keep each handler's ID
     * @return this bus
     * @throws IllegalArgumentException if {@code subscriber} is {@code null}, has no handlers, has an
     *         invalid {@link Subscribe} declaration or ambiguous primitive overload, inherits conflicting handler settings or event
     *         types, or has an unannotated {@link Subscriber#on(Object)} resolving to {@code Object}
     *         when {@code eventId} is {@code null} or empty
     * @throws TypeNotPresentException if a handler depends on generic arguments or bounds from a supertype
     *         or enclosing declaration that cannot be loaded or unambiguously recovered
     * @throws RuntimeException if a handler cannot be made accessible, for example because its module does not
     *         open the package to this library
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
     *         invalid {@link Subscribe} declaration or ambiguous primitive overload, inherits conflicting handler settings or event
     *         types, has an unannotated {@link Subscriber#on(Object)} resolving to {@code Object},
     *         or {@code threadMode} is unsupported
     * @throws TypeNotPresentException if a handler depends on generic arguments or bounds from a supertype
     *         or enclosing declaration that cannot be loaded or unambiguously recovered
     * @throws RuntimeException if a handler cannot be made accessible, for example because its module does not
     *         open the package to this library
     * @see #register(Object, String, ThreadMode)
     */
    public EventBus register(final Object subscriber, final ThreadMode threadMode) {
        return register(subscriber, null, threadMode);
    }

    /**
     * Registers an object by identity, with optional event ID and thread mode overrides for all its handlers.
     * A non-empty ID and a non-{@code null} thread mode apply to every handler on the subscriber,
     * overriding any {@link Subscribe} settings. Sticky replay, strict type matching, throttling and
     * deduplication are configured through the annotation.
     *
     * <p>Registering the same instance again replaces its handlers, resets their filter history
     * and starts a new sticky replay. If installing the new routes fails, the previous registration
     * and its filter history remain in effect. Deliveries already selected or queued may still run.
     * The bus retains the subscriber until {@link #unregister(Object)} removes it.</p>
     *
     * <p>The subscriber becomes visible to live posts before sticky replay begins. Each sticky handler
     * considers matching retained events on its effective channel in unspecified order, using the same
     * thread mode and filters as live delivery. Synchronous replay runs on the registering thread.
     * A custom executor may also run submitted tasks inline. Removing an event from that channel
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
     *         invalid {@link Subscribe} declaration or ambiguous primitive overload, inherits conflicting handler settings or event
     *         types, has an unannotated {@link Subscriber#on(Object)} resolving to {@code Object}
     *         when {@code eventId} is {@code null} or empty, or {@code threadMode} is unsupported
     * @throws TypeNotPresentException if a handler depends on generic arguments or bounds from a supertype
     *         or enclosing declaration that cannot be loaded or unambiguously recovered
     * @throws RuntimeException if a handler cannot be made accessible, for example because its module does not
     *         open the package to this library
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
            // Resolving a nested class's canonical name can itself fail if its enclosing class is unavailable.
            throw new IllegalArgumentException("No subscriber method found in class: " + subscriberClass.getName());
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

        if (debugEnabled()) {
            try {
                logger.debug("Registering subscriber: {} with eventId: {} and thread mode: {}", diagnosticString(subscriber), eventId, threadMode);
            } catch (final RuntimeException e) {
                // A broken debug appender must not prevent registration.
            }
        }

        StickyEvent[][] replaySnapshots = null;
        synchronized (registryLock) {
            // Allocate replay snapshots before committing the registration. Retention cannot change under this lock.
            if (hasStickySub) {
                for (int i = 0; i < registration.length; i++) {
                    final SubIdentifier sub = registration[i];
                    if (!sub.sticky) {
                        continue;
                    }
                    final StickyChannel channel = stickyChannelFor(sub.eventId);
                    if (channel != null && !channel.events.isEmpty()) {
                        if (replaySnapshots == null) {
                            replaySnapshots = new StickyEvent[registration.length][];
                        }
                        replaySnapshots[i] = channel.retainedEvents();
                    }
                }
            }

            final SubIdentifier[] previous = registrations.put(subscriber, registration);
            try {
                addHandlers(registration, previous);
            } catch (final RuntimeException | Error failure) {
                // Discard even a partially installed route. A later registration must never count a failed one.
                if (previous == null) {
                    registrations.remove(subscriber);
                } else {
                    registrations.put(subscriber, previous);
                }
                removeHandlers(registration);
                throw failure;
            }
            if (previous == null) {
                publishRegistrationChange();
                registrationsPeak = Math.max(registrationsPeak, subscriberCount);
            } else {
                removeHandlers(previous);
                compactRoutes(previous); // Registering a burst again under another ID empties the old route.
            }
        }

        if (replaySnapshots != null) {
            replayStickyEvents(registration, replaySnapshots);
        }

        return this;
    }

    private void replayStickyEvents(final SubIdentifier[] registration, final StickyEvent[][] replaySnapshots) {
        for (int i = 0; i < registration.length; i++) {
            final StickyEvent[] snapshot = replaySnapshots[i];
            if (snapshot == null) {
                continue;
            }

            final SubIdentifier sub = registration[i];

            for (final StickyEvent retained : snapshot) {
                if (!sub.acceptsType(retained.event.getClass())) {
                    continue;
                }

                synchronized (registryLock) {
                    if (registrations.get(sub.instance) != registration) {
                        return; // A replacement registration performs its own replay.
                    }
                    // A bulk clear can detach the entire channel. Check the current retention token because
                    // a callback can also remove and repost the same event instance before its turn.
                    final StickyChannel channel = stickyChannelFor(sub.eventId);
                    if (channel == null || channel.events.get(retained.event) != retained) {
                        continue;
                    }
                }

                dispatch(sub, retained.event, true, true);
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
        final TypeBindings eventBindings = typeBindings(subscriberClass, false, isAdapter);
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
                ResolvedType resolved = null;
                RuntimeException failure = null;
                try {
                    resolved = resolvedHandlerParameter(subscriberClass, method, erasedType, bindings, isAdapter ? null : eventBindings);
                } catch (final IllegalArgumentException | TypeNotPresentException e) {
                    // An annotated override can settle conflicting or lost event types of the declarations it
                    // overrides, so defer the failure to activeSubscribers (which also verifies full contract
                    // coverage on interface adapters).
                    failure = e;
                }
                final HandlerTarget target = handlerTarget(subscriberClass, method, interfaceSignatures);
                annotatedMethods.computeIfAbsent(target.signature, key -> new ArrayList<>(1))
                        .add(new Candidate(method, target.entryPoint, erasedType, resolved, failure));
            }
        }

        final boolean isSubscriber = Subscriber.class.isAssignableFrom(subscriberClass);
        final HandlerTarget subscriberTarget = isSubscriber ? handlerTarget(subscriberClass, SUBSCRIBER_ON_METHOD, interfaceSignatures) : null;
        final boolean canCallSubscriber = isSubscriber && SUBSCRIBER_ON_METHOD.equals(subscriberTarget.entryPoint);

        // Making a method accessible can fail in a named module. Only attempt it for selected declarations.
        final List<SubIdentifier> handlers = new ArrayList<>(annotatedMethods.size() + 1);
        final Class<?>[] adapterContracts = interfaceSignatures != null ? subscriberClass.getInterfaces() : null;
        boolean subscriberHandled = false;

        for (final var entry : annotatedMethods.entrySet()) {
            final HandlerSignature signature = entry.getKey();
            final List<Candidate> active = activeSubscribers(entry.getValue(), adapterContracts);
            final Candidate selected = preferredSubscriber(active);
            final boolean matchesSubscriberSlot = isSubscriber && signature.equals(subscriberTarget.signature);

            if (matchesSubscriberSlot) {
                subscriberHandled = true;
                // On a proxy/interface adapter, an unrelated annotated interface or a raw/unspecialized subinterface
                // alongside a specialized sibling can collide on Subscriber.on's stub with an incompatible event type.
                // Check coverage across all equivalent declarations. The method chosen for reflective access
                // can belong to a sibling whose name happens to sort before the covering override.
                if (interfaceSignatures != null && !hasSubscriberOverride(active, adapterContracts)) {
                    final ResolvedType subscriberEventType = subscriberEventType(subscriberClass, eventBindings, true);
                    if (!equivalentType(selected.resolvedType, subscriberEventType)) {
                        throw new IllegalArgumentException(
                                "Conflicting @Subscribe and Subscriber declarations: " + selected.method + " (" + selected.resolvedType.primary.getTypeName()
                                        + ") and " + SUBSCRIBER_ON_METHOD + " (" + subscriberEventType.primary.getTypeName() + ")");
                    }
                }
            }

            final ResolvedType effectiveType = interfaceSignatures == null
                    ? implementationType(subscriberClass, selected.method, selected.resolvedType, signature, eventBindings)
                    : selected.resolvedType;
            // A proxy needs the narrower Method in its InvocationHandler. A missing bridge requires a
            // reflective call to the specialized overload even on an ordinary Subscriber.
            final boolean directSubscriber = matchesSubscriberSlot && !isProxy && canCallSubscriber;
            final Method invocable;
            if (directSubscriber || isProxy) {
                invocable = selected.method;
            } else {
                final Method entryPoint = matchesSubscriberSlot ? subscriberTarget.entryPoint : selected.entryPoint;
                invocable = resolveInvocableMethod(subscriberClass, entryPoint, signature, interfaceSignatures, eventBindings.map.keySet());
            }
            handlers.add(new SubIdentifier(selected.method, invocable, effectiveType.primary, effectiveType.additionalBounds, directSubscriber));
        }

        // Invoke the interface contract unless its implementation already has subscription metadata. Resolve its event
        // type only here: failing because it is unknown would reject subscribers whose annotated method supplies it.
        if (isSubscriber && !subscriberHandled) {
            final ResolvedType subscriberEventType = subscriberEventType(subscriberClass, eventBindings, interfaceSignatures != null);
            final ResolvedType effectiveType = interfaceSignatures == null
                    ? implementationType(subscriberClass, SUBSCRIBER_ON_METHOD, subscriberEventType, subscriberTarget.signature, eventBindings)
                    : subscriberEventType;
            // Without the bridge, the specialized overload needs the same accessible entry point as an annotated handler.
            final Method invocable = canCallSubscriber ? SUBSCRIBER_ON_METHOD
                    : resolveInvocableMethod(subscriberClass, subscriberTarget.entryPoint, subscriberTarget.signature, interfaceSignatures,
                            eventBindings.map.keySet());
            handlers.add(new SubIdentifier(SUBSCRIBER_ON_METHOD, invocable, effectiveType.primary, effectiveType.additionalBounds, canCallSubscriber));
        }

        return List.copyOf(handlers);
    }

    private static ResolvedType subscriberEventType(final Class<?> subscriberClass, final TypeBindings eventBindings, final boolean interfaceAdapter) {
        return resolvedHandlerParameter(subscriberClass, SUBSCRIBER_ON_METHOD, Object.class, eventBindings.map.getOrDefault(Subscriber.class, Map.of()),
                interfaceAdapter ? null : eventBindings);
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
        // Follow visibility bridges on public subclasses of non-public raw overrides so widening still applies.
        final Method target = implementationMethod(subscriberClass, declaration);
        final Class<?> targetClass = target.getDeclaringClass();
        if (target.isBridge() || target.equals(declaration) || targetClass.isAssignableFrom(declaring)) {
            return resolved;
        }
        // If target comes from a superclass or unrelated interface that does not itself implement declaring,
        // check raw provenance at the highest superclass where target and declaring first meet.
        Class<?> overrideSite = targetClass;
        if (!declaring.isAssignableFrom(overrideSite)) {
            for (Class<?> current = subscriberClass; current != null && declaring.isAssignableFrom(current)
                    && targetClass.isAssignableFrom(current); current = current.getSuperclass()) {
                overrideSite = current;
            }
        }
        if (overrideSite != subscriberClass && !typeBindings(overrideSite, false).rawDerived.contains(declaring)) {
            return resolved;
        }

        final Class<?> targetErased = target.getParameterTypes()[0];
        // Use resolvedHandlerParameter so degraded bindings on the override fail fast instead of widening to Object.
        final ResolvedType targetResolved = resolvedHandlerParameter(subscriberClass, target, targetErased,
                eventBindings.map.getOrDefault(targetClass, Map.of()), eventBindings);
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
     * Looks for a publicly accessible method that reaches the same handler as the supplied entry point.
     * A visibility bridge or a public supertype declaration can allow reflective dispatch from a module that
     * exports its package without opening it for {@code setAccessible(true)}. If none exists, returns the
     * original entry point so registration can attempt to make it accessible.
     */
    private static Method resolveInvocableMethod(final Class<?> subscriberClass, final Method declaration, final HandlerSignature signature,
            final InterfaceSignatures interfaceSignatures, final Set<Class<?>> supertypes) {
        if (isPubliclyAccessible(declaration)) {
            return declaration;
        }
        for (final Class<?> supertype : supertypes) {
            for (final Method candidate : supertype.getDeclaredMethods()) {
                if (candidate.getName().equals(signature.name) && candidate.getParameterCount() == 1 && !Modifier.isStatic(candidate.getModifiers())
                        && isPubliclyAccessible(candidate)) {
                    if (interfaceSignatures != null) {
                        // On non-proxy adapters (lambdas / MethodHandleProxies), an unannotated public superinterface
                        // method such as Consumer.accept(Object) is bridged onto the adapter when its resolved
                        // parameter matches the annotated callback, allowing dispatch without opening the package.
                        if (!candidate.isBridge() && (interfaceSignatures.representative(HandlerSignature.erased(candidate)).equals(signature)
                                || interfaceSignatures.matchesCallback(candidate, declaration))) {
                            return candidate;
                        }
                        continue;
                    }
                    final HandlerTarget target = handlerTarget(subscriberClass, candidate, null);
                    if (target.signature.equals(signature) && isPubliclyAccessible(target.entryPoint)) {
                        return target.entryPoint;
                    }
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

    private record HandlerSignature(String name, Type parameterType, Class<?> implementationOwner) {
        HandlerSignature(final String name, final Type parameterType) {
            this(name, parameterType, null);
        }

        static HandlerSignature erased(final Method method) {
            return new HandlerSignature(method.getName(), method.getParameterTypes()[0]);
        }

        static HandlerSignature implementation(final Method target) {
            // A bridge can call super.on(Number) while a subclass independently handles on(Number).
            // Group concrete calls by the body they reach, not just the parameter descriptor.
            return new HandlerSignature(target.getName(), target.getParameterTypes()[0], target.getDeclaringClass());
        }
    }

    /** Groups overrides by the final implementation while retaining a callable entry point for dispatch. */
    private record HandlerTarget(HandlerSignature signature, Method entryPoint) {
    }

    private static HandlerTarget handlerTarget(final Class<?> subscriberClass, final Method declaration, final InterfaceSignatures interfaceSignatures) {
        if (interfaceSignatures != null) {
            return new HandlerTarget(interfaceSignatures.representative(HandlerSignature.erased(declaration)), declaration);
        }
        // resolveInvocableMethod also asks about bridges. One declared by the subscriber class itself stands for its target:
        // it can be the only public entry to a final method that the class inherits from a non-public one.
        if (declaration.getDeclaringClass() == subscriberClass && !declaration.isBridge()) {
            return new HandlerTarget(HandlerSignature.implementation(declaration), declaration);
        }

        final Method target = implementationMethod(subscriberClass, declaration);
        if (Modifier.isAbstract(target.getModifiers())) {
            // Without the compiler bridge, invoking the original declaration still throws AbstractMethodError.
            // Keep its annotation but call the specialized overload directly, including for non-Subscriber handlers.
            return specializedOverload(subscriberClass, target);
        }
        return new HandlerTarget(HandlerSignature.implementation(target), declaration);
    }

    /**
     * Finds the exact concrete overload for an abstract method whose compiler bridge is missing.
     * For example, a class with {@code T extends CharSequence} can declare an abstract {@code on(T)}
     * and a concrete {@code on(String)}. When a subclass binds {@code T} to {@code String}, the Eclipse
     * compiler can omit the bridge from {@code on(CharSequence)} to the inherited {@code on(String)}.
     */
    private static HandlerTarget specializedOverload(final Class<?> type, final Method target) {
        final TypeBindings bindings = typeBindings(type, true);
        final Type parameter = memberParameter(target, bindings);
        // parameter is already substituted into the root scope; pass Map.of() to avoid double-substituting owner variables.
        final Class<?> specialized = eventType(parameter, Map.of());
        final Class<?> erased = target.getParameterTypes()[0];
        if (specialized != erased && erased.isAssignableFrom(specialized)) {
            try {
                final Method overload = type.getMethod(target.getName(), specialized);
                // Follow visibility bridges on public subclasses of non-public bases while still rejecting
                // stale/dangling bridges that have no concrete target.
                final Method concrete = overload.isBridge() ? implementationMethod(type, overload) : overload;
                if (!Modifier.isAbstract(concrete.getModifiers()) && !Modifier.isStatic(concrete.getModifiers()) && !concrete.isBridge()
                        && concrete.getParameterTypes()[0] == specialized && target.getReturnType().isAssignableFrom(concrete.getReturnType())) {
                    return new HandlerTarget(HandlerSignature.implementation(concrete), overload);
                }
            } catch (final NoSuchMethodException ignored) {
                // No concrete implementation of the specialized signature.
            }
        }
        throw new IllegalArgumentException("No concrete implementation of " + target + " on " + type.getName());
    }

    /**
     * Returns the method that a virtual call to {@code declaration} on {@code type} finally runs, or a bridge if its
     * target is unknown. One bridge can lead to another. Given {@code Mid<N extends Number> implements Subscriber<N>}
     * and {@code Leaf extends Mid<Integer>} overriding {@code on(Integer)}, the inherited {@code on(Object)} calls
     * {@code on(Number)}, which {@code Leaf} bridges to {@code on(Integer)}. javac usually repeats the first bridge in
     * {@code Leaf} with the final target, but the Eclipse compiler does not. Stopping after one bridge would register
     * {@code Leaf.on} a second time under the inherited declaration's settings.
     */
    private static Method implementationMethod(final Class<?> type, final Method declaration) {
        Method method = inheritedMethod(type, declaration);
        // Each step narrows or unboxes the parameter or, with the same parameter, moves to a superclass, so the loop ends.
        while (method.isBridge()) {
            final BridgeTarget.Call call = bridgeTarget(type, method);
            final Method target = call.target();
            final Class<?> bridged = method.getParameterTypes()[0];
            final Class<?> parameter = target.getParameterTypes()[0];
            final boolean unboxes = parameter.isPrimitive() && !bridged.isPrimitive();
            if (!Modifier.isPublic(target.getModifiers()) || (!unboxes && !bridged.isAssignableFrom(parameter))) {
                return target;
            }
            if (parameter != bridged) {
                // An inherited Kotlin bridge also makes a virtual call to on(int). Returning the target it was compiled
                // against would register that method beside the subclass's override and deliver each event twice.
                if (call.special()) {
                    return target; // invokespecial selects the parent body even on a subclass that overrides it.
                }
                method = inheritedMethod(type, target);
                continue;
            }

            // A visibility bridge calls its superclass, where the same signature can be a bridge again. The Eclipse compiler
            // adds one below a raw type, whose erased supertypes hide that the inherited bridge calls on(String).
            final Class<?> bridgeOwner = method.getDeclaringClass();
            final Class<?> targetOwner = target.getDeclaringClass();
            if (targetOwner == bridgeOwner || targetOwner.isInterface()) {
                return target;
            }
            method = inheritedMethod(bridgeOwner.getSuperclass(), target);
            if (!method.isBridge()) {
                return target;
            }
        }
        return method;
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
        private final TypeBindings typeBindings;
        private final Set<HandlerSignature> rawDeclarations = new HashSet<>();
        private final Map<HandlerSignature, HandlerSignature> aliases = new HashMap<>();

        InterfaceSignatures(final Class<?> adapter) {
            contracts = adapter.getInterfaces();
            typeBindings = typeBindings(adapter, true, true);
            final List<Method> callbacks = new ArrayList<>();
            // A sibling interface can supply the raw subsignature (JLS 8.4.2), even without a bridge.
            // Index actual declarations before resolving any annotated callbacks or implicit Subscriber.on.
            for (final var entry : typeBindings.map.entrySet()) {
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
                    if (isRawMember(method, typeBindings)) {
                        // Members inherited through a raw superinterface are erased (JLS 4.8).
                        rawDeclarations.add(new HandlerSignature(method.getName(), method.getParameterTypes()[0]));
                    } else {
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
            }

            // Declarations with the same erased parameters invoke one adapter stub, regardless of
            // generic arguments. Different stubs can still implement the same specialized callback.
            // Join them before picking annotations so the result is independent of interface order.
            final Map<HandlerSignature, HandlerSignature> stubBySignature = new HashMap<>();
            for (final Method callback : callbacks) {
                final HandlerSignature stub = HandlerSignature.erased(callback);
                final HandlerSignature signature = new HandlerSignature(callback.getName(), effectiveParameter(callback, stub));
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

        /**
         * Returns whether an unannotated public interface method {@code candidate} with the same name as
         * {@code declaration} resolves to the same callback signature and override shape, without mutating
         * {@link #aliases}. A default method already has a body. Its resolved bound alone cannot establish
         * that the adapter forwards it to the annotated method.
         */
        boolean matchesCallback(final Method candidate, final Method declaration) {
            final boolean candidateGeneric = isGenericMember(candidate, typeBindings);
            if (candidateGeneric != isGenericMember(declaration, typeBindings)
                    || (candidateGeneric && candidate.getParameterTypes()[0] != declaration.getParameterTypes()[0])
                    || !candidate.getReturnType().isAssignableFrom(declaration.getReturnType())) {
                return false;
            }
            if (candidate.isDefault() || declaration.isDefault()) {
                // Only an actual override connects a default overload to a different erased descriptor.
                for (final Class<?> contract : contracts) {
                    if (candidate.getDeclaringClass().isAssignableFrom(contract) && declaration.getDeclaringClass().isAssignableFrom(contract)
                            && implementationMethod(contract, candidate).equals(implementationMethod(contract, declaration))) {
                        return true;
                    }
                }
                return false;
            }
            try {
                return effectiveParameter(candidate, null).equals(effectiveParameter(declaration, null));
            } catch (final IllegalArgumentException ignored) {
                return false;
            }
        }

        private Type effectiveParameter(final Method declaration, final HandlerSignature stubToJoin) {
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
                // An unannotated override contributes no metadata, but its bridge chain still connects
                // the parent's erased method to the adapter method shared with sibling interfaces.
                final Method target = inherited.isBridge() ? implementationMethod(contract, declaration) : inherited;
                if (stubToJoin != null) {
                    join(stubToJoin, HandlerSignature.erased(target));
                }
                final Type parameter = normalizedParameter(target);
                if (override != null && !override.equals(parameter)) {
                    throw new IllegalArgumentException("Conflicting interface overrides of " + declaration);
                }
                override = parameter;
            }
            return override == null ? normalizedParameter(declaration) : override;
        }

        private Type normalizedParameter(final Method method) {
            final Type parameter = memberParameter(method, typeBindings);
            if (parameter instanceof ParameterizedSignature || parameter instanceof ArraySignature) {
                // Without an actual on(List), on(List<Integer>) and an inherited on(T) specialized
                // to List<String> remain independent overloads.
                // parameter is already substituted into the root scope; pass Map.of() to avoid double substitution.
                final Class<?> erasure = eventType(parameter, Map.of());
                if (rawDeclarations.contains(new HandlerSignature(method.getName(), erasure))) {
                    return erasure;
                }
            }
            return parameter;
        }
    }

    private static BridgeTarget.Call bridgeTarget(final Class<?> receiver, final Method method) {
        // Resolve in the class that generated the bridge. For example, Mid<U extends Number> may override
        // Base<U>.on(U) with on(Number). A later subclass fixing U to Integer still invokes on(Number).
        final Class<?> bridgeOwner = method.getDeclaringClass();
        final String name = method.getName();
        final Class<?> erasedType = method.getParameterTypes()[0];
        final TypeBindings typeBindings = typeBindings(bridgeOwner, true);
        final Map<Class<?>, Map<TypeVariable<?>, Type>> bindings = typeBindings.map;
        final List<Method> implementations = new ArrayList<>();
        boolean hasPrimitive = false;
        boolean bridgedIsGeneric = false;
        Type bridgedType = null;

        for (final var entry : bindings.entrySet()) {
            final Class<?> supertype = entry.getKey();
            for (final Method member : supertype.getDeclaredMethods()) {
                if (!member.getName().equals(name) || member.getParameterCount() != 1 || member.isBridge()) {
                    continue;
                }
                final int modifiers = member.getModifiers();
                if (Modifier.isStatic(modifiers) || !isOverridableFrom(member, modifiers, bridgeOwner)) {
                    continue;
                }

                if (bridgedType == null && member.getParameterTypes()[0] == erasedType) {
                    bridgedType = memberParameter(member, typeBindings);
                    bridgedIsGeneric = isGenericMember(member, typeBindings);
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
            return new BridgeTarget.Call(method, false);
        }
        // bridgedType is already substituted into the root scope; pass Map.of() to avoid double substitution.
        final Class<?> erasure = eventType(bridgedType, Map.of());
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
                    // its descriptor still takes Number. If the superclass bindings are degraded, N is lost
                    // and any wider parameter might be the target, so inspect the bridge rather than bind
                    // Subscriber.on to an unrelated primitive overload. With intact bindings, a wider
                    // on(Number) is only an overload and must not make registration depend on bytecode.
                    hasReference |= erasure.isAssignableFrom(param) || (typeBindings.degraded && param.isAssignableFrom(erasure))
                            || bridgedType.equals(memberParameter(implementation, typeBindings));
                } else if (!erasure.isAssignableFrom(wrapIfPrimitive(param))) {
                    continue;
                } else if (unboxing == null) {
                    unboxing = implementation;
                } else if (unboxing.getParameterTypes()[0] != param) {
                    return BridgeTarget.resolve(method, implementations, bindings.keySet());
                }
            }
            if (unboxing != null) {
                return hasReference ? BridgeTarget.resolve(method, implementations, bindings.keySet())
                        : inferredBridgeCall(receiver, method, unboxing, implementations, bindings.keySet());
            }
        }
        for (final Method implementation : implementations) {
            // A generic method cannot override a non-generic one (JLS 8.4.2), so a <M extends Number> on(M) next to a
            // visibility bridge for an inherited on(Number) is an overload, not the target.
            if (!bridgedIsGeneric && isGenericMember(implementation, typeBindings)) {
                continue;
            }
            final Type parameter = memberParameter(implementation, typeBindings);
            if (parameter.equals(bridgedType) || (!(bridgedType instanceof TypeVariable<?>) && parameter == erasure)) {
                // A missing argument can make a concrete parent look like an exact match for its own
                // erased bridge. The bridge body distinguishes a specialized override from a visibility
                // bridge that really does forward to the parent.
                if (typeBindings.degraded && erasure == erasedType && implementation.getParameterTypes()[0] == erasedType && implementations.size() > 1) {
                    return inspectBridge(method, implementations, bindings.keySet(), implementation);
                }
                return inferredBridgeCall(receiver, method, implementation, implementations, bindings.keySet());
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
                        // Reflection cannot tell the overloads apart without the lost argument, but the bridge names its target.
                        return inspectBridge(method, implementations, bindings.keySet(), method);
                    }
                    if (uniqueNarrower == null) {
                        uniqueNarrower = implementation;
                    }
                }
            }
            if (uniqueNarrower != null) {
                return inferredBridgeCall(receiver, method, uniqueNarrower, implementations, bindings.keySet());
            }
        }
        if (typeBindings.degraded && !implementations.isEmpty()) {
            // When superclass bindings are lost while interface bindings survive (erasure != erasedType) or the
            // inherited target has a broader erased parameter than erasure, inspect the bridge bytecode directly.
            return inspectBridge(method, implementations, bindings.keySet(), method);
        }
        return new BridgeTarget.Call(method, false);
    }

    private static BridgeTarget.Call inferredBridgeCall(final Class<?> receiver, final Method bridge, final Method target, final List<Method> implementations,
            final Set<Class<?>> hierarchy) {
        // Even intact signatures cannot distinguish a virtual call from a super-call. Read bytecode only
        // when a subclass overrides the inherited target and the distinction affects dispatch.
        if (receiver != bridge.getDeclaringClass() && target.getDeclaringClass() != bridge.getDeclaringClass()
                && bridge.getParameterTypes()[0] != target.getParameterTypes()[0] && Modifier.isPublic(target.getModifiers())
                && !inheritedMethod(receiver, target).equals(target)) {
            // on(int) is the only method an unboxing bridge can reach, so an unreadable one is assumed to make a virtual
            // call. Falling back to the bridge itself would register it beside the override.
            return inspectBridge(bridge, implementations, hierarchy, target.getParameterTypes()[0].isPrimitive() ? target : bridge);
        }
        return new BridgeTarget.Call(target, false);
    }

    private static BridgeTarget.Call inspectBridge(final Method bridge, final List<Method> implementations, final Set<Class<?>> hierarchy,
            final Method fallback) {
        try {
            return BridgeTarget.resolve(bridge, implementations, hierarchy);
        } catch (final IllegalArgumentException | NoClassDefFoundError ignored) {
            // If the class file or ASM is unavailable, let the caller check the remaining type information.
            return new BridgeTarget.Call(fallback, false);
        }
    }

    private static boolean isGenericMember(final Method method, final TypeBindings bindings) {
        // The raw view of a superclass erases method type parameters too (JLS 4.8). In that view
        // <U extends Number> on(U) is on(Number) and can implement Subscriber<Number>.
        return method.getTypeParameters().length > 0 && !isRawMember(method, bindings);
    }

    private static boolean isRawMember(final Method method, final TypeBindings bindings) {
        final Class<?> declaring = method.getDeclaringClass();
        return bindings.rawDerived.contains(declaring) && hasTypeParameters(declaring);
    }

    /** Returns the parameter type of {@code method} as a member of the class whose bindings are given. */
    private static Type memberParameter(final Method method, final TypeBindings typeBindings) {
        final Class<?> declaring = method.getDeclaringClass();
        // Members inherited from a raw type are erased (JLS 4.8), so an on(List<T>) among them implements
        // Subscriber<List<String>>. Comparing List<T> with List<String> would register it as two handlers.
        if (isRawMember(method, typeBindings)) {
            return method.getParameterTypes()[0];
        }
        return signatureParameter(method, typeBindings.map.getOrDefault(declaring, Map.of()));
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
            // signatureType already substituted bindings into the root scope; pass Map.of() to avoid double substitution.
            return parameter instanceof TypeVariable<?> || parameter instanceof MethodTypeVariableSignature ? eventType(parameter, Map.of()) : parameter;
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
     * Only the latter may fall back to the declared bounds of the type parameter it is bound to. These can be
     * wider than the lost bound, but the implementing method accepts them.
     * Propagated across multi-hop interface chains (e.g. {@code Mid<T> extends Subscriber<T>}) so handlers
     * depending on lost arguments either recover from a unique concrete bridge target or fail fast.
     */
    private record DegradedBinding(TypeNotPresentException cause, boolean missingBound, ResolvedType wildcardUpper) implements Type {
        DegradedBinding(final TypeNotPresentException cause, final boolean missingBound) {
            this(cause, missingBound, null);
        }
    }

    /** The direct handler's descriptor still supplies the erasure of the missing declaration bound. */
    private record PartialWildcard(ResolvedType upper, TypeNotPresentException failure) implements Type {
        ResolvedType withErasure(final Class<?> erasedType) {
            // Keep both Number and Comparable, for example, but let BigDecimal subsume Number.
            return resolveType(refineWildcardCapture(upper, new Type[] { erasedType }, Map.of()), Map.of());
        }
    }

    /**
     * Per-variable accumulator of inherited concrete bindings, raw-path constraints, and degraded
     * (missing-dependency) provenance. Combining paths via set union gives the same result for any
     * permutation of N proxy interfaces, unless a path has an unloadable bound, and defers errors until an
     * actual handler parameter depends on the variable.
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

    /** Only concrete subscribers can recover a lost type argument from an overriding method or bridge target. */
    private static ResolvedType resolvedHandlerParameter(final Class<?> subscriberClass, final Method member, final Class<?> erasedType,
            final Map<TypeVariable<?>, Type> bindings, final TypeBindings recoveryBindings) {
        // Without a specialization or generic type parameters in lexical scope, the descriptor already gives
        // the parameter type. Avoid parsing signatures and loading optional generic arguments otherwise.
        if (bindings.isEmpty() && member.getTypeParameters().length == 0 && !mayHaveEnclosingTypeParameters(member.getDeclaringClass())) {
            return new ResolvedType(erasedType, null);
        }

        final Type parameter;
        try {
            parameter = genericParameter(member);
        } catch (final TypeNotPresentException e) {
            return erasedFallback(member, erasedType, e);
        }
        if (!bindings.isEmpty()) {
            final Type deferred = findDeferred(parameter, bindings);
            if (deferred instanceof PartialWildcard wildcard) {
                return wildcard.withErasure(erasedType);
            }
            final TypeNotPresentException degraded = degradedCause(deferred);
            if (degraded != null) {
                // A missing type can hide the arguments of all sibling interfaces, including those on
                // multi-hop paths like Mid<T> -> Subscriber<T>. Use the implementation's own constraints
                // once. An unresolved override must not send us back through the same bridge.
                if (recoveryBindings != null) {
                    final Method recovered = recoveryMethod(subscriberClass, member, erasedType);
                    if (recovered != null) {
                        return resolvedHandlerParameter(subscriberClass, recovered, recovered.getParameterTypes()[0],
                                recoveryBindings.map.getOrDefault(recovered.getDeclaringClass(), Map.of()), null);
                    }
                }
                throw degraded;
            }
        }

        try {
            // For <U extends T> void on(U event), reflection resolves the enclosing T only when reading U's bounds.
            // Let erasedFallback check that declaration before resolveType can silently substitute Object for T.
            final TypeNotPresentException missing = missingBound(parameter, bindings);
            if (missing != null) {
                throw missing;
            }
            final ResolvedType resolved = resolveType(parameter, bindings);
            // A type variable whose bound cannot be loaded resolves to Object, but the descriptor still has the erasure.
            // Without it, a method taking a List would be offered every event and fail with an argument type mismatch.
            final ResolvedType erased = new ResolvedType(erasedType, null);
            return satisfies(resolved, erased) ? resolved : erased;
        } catch (final TypeNotPresentException e) {
            return erasedFallback(member, erasedType, e);
        }
    }

    private static Method recoveryMethod(final Class<?> subscriberClass, final Method member, final Class<?> erasedType) {
        final Method inherited = inheritedMethod(subscriberClass, member);
        if (inherited.isBridge()) {
            // A bridge can distinguish the target from unrelated overloads, including inherited defaults.
            // Search by name only if the lost type arguments prevent resolving the bridge.
            final Method target = implementationMethod(subscriberClass, member);
            return target.isBridge() ? findUniqueNarrowerOverride(subscriberClass, member.getName(), erasedType) : target;
        }
        return !inherited.equals(member) && !Modifier.isAbstract(inherited.getModifiers()) && inherited.getParameterTypes()[0] == erasedType ? inherited : null;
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

    /**
     * Uses the erased parameter when only a type argument is unavailable, as in {@code List<Missing>}.
     * If the missing dependency prevents reading an enclosing method or constructor, erasing a captured
     * type variable can lose an intersection bound. Check those members only after parameter lookup fails,
     * and reject the handler only if its parameter depends on such a variable. An unrelated
     * {@code List<Missing>} or a bound declared by the handler itself fails with the same missing type.
     */
    private static ResolvedType erasedFallback(final Method member, final Class<?> erasedType, final TypeNotPresentException failure) {
        try {
            for (Class<?> current = member.getDeclaringClass(); current != null
                    && !Modifier.isStatic(current.getModifiers()); current = current.getEnclosingClass()) {
                if (current.isLocalClass() || current.isAnonymousClass()) {
                    // A local factory can create another local or anonymous listener that captures a variable
                    // from outside the factory. getDeclaringClass() is null at either local class.
                    final Method enclosing = genericInfo(current::getEnclosingMethod);
                    if (enclosing == null) {
                        genericInfo(current::getEnclosingConstructor);
                    } else if (Modifier.isStatic(enclosing.getModifiers())) {
                        break;
                    }
                }
            }
        } catch (final TypeNotPresentException e) {
            if (Objects.equals(e.typeName(), failure.typeName()) && dependsOnLostVariable(member)) {
                throw failure;
            }
        } catch (final IncompatibleClassChangeError | NoClassDefFoundError ignored) {
            // A nested class can be loaded separately from its declaring class.
        }
        return new ResolvedType(erasedType, null);
    }

    private static boolean dependsOnLostVariable(final Method member) {
        try {
            return CapturedTypeVariable.isLostBy(member);
        } catch (final NoClassDefFoundError e) {
            return true; // ASM is not on the module path. Fail instead of guessing that no bound was lost.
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

    /**
     * An annotated handler declaration, its callable entry point and its resolved event type or resolution failure.
     * A more specific annotated override can supersede the failed declaration.
     */
    private record Candidate(Method method, Method entryPoint, Class<?> erasedType, ResolvedType resolvedType, RuntimeException failure) {
        Candidate requireResolved() {
            if (failure != null) {
                throw failure;
            }
            return this;
        }
    }

    private static List<Candidate> activeSubscribers(final List<Candidate> candidates, final Class<?>[] adapterContracts) {
        if (candidates.size() == 1) {
            candidates.getFirst().requireResolved();
            return candidates;
        }

        // Decide after collecting the whole hierarchy: a concrete override can resolve
        // otherwise conflicting annotations inherited from two unrelated interfaces.
        final List<Candidate> active = new ArrayList<>(candidates.size());
        for (final Candidate candidate : candidates) {
            final Class<?> declaringClass = candidate.method.getDeclaringClass();
            final boolean declaringIsInterface = declaringClass.isInterface();
            boolean overridden = false;
            for (final Candidate other : candidates) {
                final Class<?> otherClass = other.method.getDeclaringClass();
                if (declaringClass == otherClass) {
                    continue;
                }
                if (declaringIsInterface && !otherClass.isInterface()) {
                    overridden = true;
                    break;
                }
                if (declaringClass.isAssignableFrom(otherClass)) {
                    // On an adapter (proxy/lambda), a subinterface supersedes a failed superinterface or changes
                    // its event type only when it covers every direct contract inheriting that superinterface.
                    if (adapterContracts == null || coversContracts(otherClass, declaringClass, adapterContracts)
                            || (candidate.failure == null && other.failure == null && equivalentType(other.resolvedType, candidate.resolvedType))) {
                        overridden = true;
                        break;
                    }
                }
            }
            if (!overridden) {
                active.add(candidate.requireResolved());
            }
        }

        final Candidate first = active.getFirst();
        for (int i = 1; i < active.size(); i++) {
            final Candidate candidate = active.get(i);
            if (!equivalentType(first.resolvedType, candidate.resolvedType)
                    || !equivalentSubscribe(first.method.getAnnotation(Subscribe.class), candidate.method.getAnnotation(Subscribe.class))) {
                throw new IllegalArgumentException("Conflicting @Subscribe declarations: " + first.method + " (" + first.resolvedType.primary.getTypeName()
                        + ") and " + candidate.method + " (" + candidate.resolvedType.primary.getTypeName() + ")");
            }
        }

        return active;
    }

    private static boolean hasSubscriberOverride(final List<Candidate> active, final Class<?>[] contracts) {
        for (final Candidate candidate : active) {
            final Class<?> declaring = candidate.method.getDeclaringClass();
            if (Subscriber.class.isAssignableFrom(declaring) && coversContracts(declaring, Subscriber.class, contracts)) {
                return true;
            }
        }
        return false;
    }

    private static Candidate preferredSubscriber(final List<Candidate> active) {
        if (active.size() == 1) {
            return active.getFirst();
        }
        // Select deterministically independent of interface order: keep minimal (narrowest) erased parameter types
        // first (order-independent over a partial order), then apply a total order preferring publicly accessible
        // declarations and lexicographic class/type names.
        Candidate selected = null;
        for (final Candidate candidate : active) {
            boolean hasStrictlyNarrower = false;
            for (final Candidate other : active) {
                if (candidate.erasedType != other.erasedType && candidate.erasedType.isAssignableFrom(other.erasedType)) {
                    hasStrictlyNarrower = true;
                    break;
                }
            }
            if (!hasStrictlyNarrower && (selected == null || isPreferredActiveCandidate(candidate, selected))) {
                selected = candidate;
            }
        }
        return selected;
    }

    /**
     * Returns whether {@code overrider} sits on every direct adapter contract that inherits {@code declared},
     * meaning {@code overrider} supersedes {@code declared} across the whole adapter rather than leaving an
     * unrelated sibling contract unresolved.
     */
    private static boolean coversContracts(final Class<?> overrider, final Class<?> declared, final Class<?>[] contracts) {
        for (final Class<?> contract : contracts) {
            if (declared.isAssignableFrom(contract) && !overrider.isAssignableFrom(contract)) {
                return false;
            }
        }
        return true;
    }

    private static boolean isPreferredActiveCandidate(final Candidate candidate, final Candidate selected) {
        final boolean candidatePublic = isPubliclyAccessible(candidate.method);
        final boolean selectedPublic = isPubliclyAccessible(selected.method);
        if (candidatePublic != selectedPublic) {
            return candidatePublic;
        }
        final int classOrder = candidate.method.getDeclaringClass().getName().compareTo(selected.method.getDeclaringClass().getName());
        if (classOrder != 0) {
            return classOrder < 0;
        }
        return candidate.erasedType.getName().compareTo(selected.erasedType.getName()) < 0;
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
        final Class<?> adapter;
        boolean degraded;

        TypeBindings(final Class<?> adapter) {
            this.adapter = adapter;
        }
    }

    private static TypeBindings typeBindings(final Class<?> root, final boolean forSignature) {
        return typeBindings(root, forSignature, false);
    }

    private static TypeBindings typeBindings(final Class<?> root, final boolean forSignature, final boolean isAdapter) {
        final TypeBindings result = new TypeBindings(isAdapter ? root : null);
        collectTypeBindings(root, Map.of(), result, forSignature, false, null, false);
        return result;
    }

    private static void collectTypeBindings(final Type type, final Map<TypeVariable<?>, Type> inherited, final TypeBindings result, final boolean forSignature,
            final boolean fromRaw, final TypeNotPresentException degraded, final boolean adapterContract) {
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
                    final boolean existingWasRaw = result.rawDerived.contains(rawType);
                    final boolean nextRaw = existingWasRaw && fromRaw;
                    if (!nextRaw) {
                        result.rawDerived.remove(rawType);
                    }
                    boolean changed = false;
                    for (final TypeVariable<?> variable : ownVariables) {
                        // Omitted entries denote trivial self-bindings; never store explicit nulls in existing.
                        final Type current = existing.getOrDefault(variable, variable);
                        final Type next = candidate.getOrDefault(variable, variable);
                        if (shouldUpgradeSignatureBinding(current, existingWasRaw, next, fromRaw, result.adapter != null)) {
                            if (variable.equals(next)) {
                                changed |= existing.remove(variable) != null;
                            } else {
                                existing.put(variable, next);
                                changed = true;
                            }
                        }
                    }
                    if (changed || (existingWasRaw && !fromRaw)) {
                        walkSupertypes(rawType, existing, result, true, false, nextRaw);
                    }
                    return;
                }

                // Merge per-variable via BindingAccumulator set union so proxy interface order does not change the
                // outcome across any number of interfaces (2, 3, or more). Only an unloadable bound can still do so.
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
            } else if (!fromRaw && degraded == null && (adapterContract || !hasTypeParameters(rawType)) && result.rawDerived.remove(rawType)) {
                // A second bare generic superinterface is another raw path, even if its immediate parent
                // is non-generic. Only a direct adapter contract can supply its missing constraints.
                if (!hasTypeParameters(rawType)) {
                    // A proxy can reach a non-generic interface through a raw sibling before listing it directly. Its type
                    // arguments are then real, not erased bounds, whichever interface comes first.
                    walkSupertypes(rawType, result.map.get(rawType), result, forSignature, false, false);
                } else if (adapterContract) {
                    // A direct generic adapter contract (e.g. TaggedNumber<X>) reached earlier through a raw subinterface
                    // still keeps its own fixed superinterface arguments and declared variable constraints.
                    final Map<TypeVariable<?>, Type> existing = result.map.get(rawType);
                    final Map<TypeVariable<?>, Type> bindings;
                    if (forSignature) {
                        bindings = existing;
                    } else {
                        final Map<TypeVariable<?>, Type> contractBindings = adapterContractBindings(rawType, ownVariables);
                        if (existing.isEmpty()) {
                            bindings = contractBindings;
                        } else {
                            bindings = new HashMap<>(existing);
                            for (final var entry : contractBindings.entrySet()) {
                                final Type existingVal = bindings.get(entry.getKey());
                                bindings.put(entry.getKey(),
                                        existingVal == null ? entry.getValue() : mergeBinding(rawType, existingVal, true, entry.getValue(), false));
                            }
                        }
                        result.map.put(rawType, bindings);
                    }
                    walkSupertypes(rawType, bindings, result, forSignature, false, false);
                }
            }
            return;
        }

        // A raw superclass (including a raw non-static inner class of a generic outer class, JLS 4.8)
        // can still supply the concrete target of a bridge, e.g. on(String). Walk its erased supertypes
        // so on(T) cannot be mistaken for a narrower overload.
        final boolean bareGeneric = !result.map.isEmpty() && type instanceof Class<?> && hasTypeParameters(rawType) && degraded == null;
        // A lambda or proxy omits its contracts' arguments. Keep their declared superinterfaces intact, but
        // let a specialized sibling supersede an unresolved signature regardless of the interface order.
        final boolean isRawSupertype = bareGeneric && !adapterContract;
        final boolean erase = forSignature && isRawSupertype;
        final boolean nextFromRaw = fromRaw || isRawSupertype;
        final Map<TypeVariable<?>, Type> bindings;
        if (type instanceof ParameterizedType parameterizedType) {
            bindings = new HashMap<>();
            bindTypeParameters(parameterizedType, inherited, bindings, forSignature);
        } else if (!forSignature && adapterContract && bareGeneric) {
            // Only the missing variables supply raw constraints. In Tagged<X> extends Subscriber<Number>,
            // Number is fixed and must conflict with Subscriber<Integer>, even through a non-generic parent.
            bindings = adapterContractBindings(rawType, ownVariables);
        } else if (!forSignature && degraded != null && hasTypeParameters(rawType)) {
            // Bind lost type variables to DegradedBinding so multi-hop chains (e.g. Mid<T> -> Subscriber<T>)
            // retain degraded provenance instead of silently resolving to Object.
            bindings = new HashMap<>();
            bindDegradedVariables(rawType, bindings, new DegradedBinding(degraded, false));
        } else {
            // A plain class is raw, or has no variables that this subclass could bind. A raw inner class must not
            // pick up the subclass's binding of a shared owner variable: its members are erased (JLS 4.8).
            bindings = Map.of();
        }
        result.map.put(rawType, bindings);
        if (nextFromRaw) {
            result.rawDerived.add(rawType);
        }
        walkSupertypes(rawType, bindings, result, forSignature, erase, nextFromRaw);
    }

    /** Checks structural signature keys before erasure, including variables nested inside lists and arrays. */
    private static boolean hasUnboundVariable(final Type type) {
        if (type instanceof ParameterizedSignature parameterized) {
            return hasUnboundVariable(parameterized.owner) || parameterized.arguments.stream().anyMatch(EventBus::hasUnboundVariable);
        }
        if (type instanceof ArraySignature array) {
            return hasUnboundVariable(array.component);
        }
        if (type instanceof WildcardSignature wildcard) {
            return hasUnboundVariable(wildcard.bound);
        }
        return type instanceof TypeVariable<?>;
    }

    private static boolean shouldUpgradeSignatureBinding(final Type current, final boolean existingWasRaw, final Type next, final boolean nextIsRaw,
            final boolean isAdapter) {
        if (!isAdapter) {
            return existingWasRaw && !nextIsRaw;
        }
        final boolean currentUnbound = hasUnboundVariable(current);
        final boolean nextUnbound = hasUnboundVariable(next);
        if (currentUnbound || nextUnbound) {
            // A raw-derived fixed argument is a constraint, just like an unbound variable. In particular
            // a raw Object must not mask T extends Number and split one callback into two subscriptions.
            final Class<?> currentErasure = eventType(current, Map.of());
            final Class<?> nextErasure = eventType(next, Map.of());
            if (currentErasure != nextErasure && currentErasure.isAssignableFrom(nextErasure)) {
                return true;
            }
            if (currentErasure != nextErasure && nextErasure.isAssignableFrom(currentErasure)) {
                return false;
            }
            if (currentUnbound != nextUnbound) {
                return currentUnbound;
            }
        }
        return existingWasRaw && !nextIsRaw;
    }

    private static Map<TypeVariable<?>, Type> adapterContractBindings(final Class<?> rawType, final TypeVariable<?>[] ownVariables) {
        final Map<TypeVariable<?>, Type> bindings = new HashMap<>();
        for (final TypeVariable<?> variable : ownVariables) {
            final Type bound = eventBinding(variable, Map.of());
            if (bound instanceof DegradedBinding) {
                bindings.put(variable, bound);
            } else {
                final BindingAccumulator constraint = new BindingAccumulator(rawType);
                constraint.add(bound, true);
                bindings.put(variable, constraint);
            }
        }
        return bindings;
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

    /** Set-union merge that makes bindings and conflicts independent of interface order, unless a bound cannot be loaded. */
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
        collectTypeBindings(superType, bindings, result, forSignature, fromRaw, superDegraded, false);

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
            if (!erase && ifaceDegraded == null && isRedundantRawSuperinterface(interfaceType, interfaces)) {
                continue;
            }
            collectTypeBindings(interfaceType, bindings, result, forSignature, fromRaw, ifaceDegraded, rawType == result.adapter);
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

    /** A local or anonymous class may capture a method or constructor type variable. Let reflection resolve it lazily. */
    private static boolean mayHaveEnclosingTypeParameters(final Class<?> type) {
        try {
            for (Class<?> current = type; current != null; current = current.getDeclaringClass()) {
                if (current.getTypeParameters().length > 0 || current.isLocalClass() || current.isAnonymousClass()) {
                    return true;
                }
                if (Modifier.isStatic(current.getModifiers())) {
                    return false;
                }
            }
        } catch (final IncompatibleClassChangeError | NoClassDefFoundError e) {
            return false;
        }
        return false;
    }

    private static boolean isRedundantRawSuperinterface(final Type candidate, final Type[] interfaces) {
        if (interfaces.length < 2 || !(candidate instanceof Class<?> superInterface) || superInterface.getTypeParameters().length == 0) {
            return false;
        }
        // Shared ancestors in a diamond need to be inspected only once per target. The answer depends
        // on whether the path is raw, not on the actual type arguments of a parameterized edge.
        final Set<Class<?>> visited = new HashSet<>();
        for (final Type other : interfaces) {
            if (other != candidate && parameterizesSuperinterface(other, superInterface, true, visited)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Returns whether {@code type} reaches {@code target} through a parameterized (non-raw) superinterface path.
     * A sibling that only extends {@code target} raw must not suppress a direct {@code target} adapter contract.
     */
    private static boolean parameterizesSuperinterface(final Type type, final Class<?> target, final boolean root, final Set<Class<?>> visited) {
        final Class<?> raw;
        if (type instanceof ParameterizedType parameterized) {
            raw = (Class<?>) parameterized.getRawType();
            if (raw == target) {
                return true;
            }
        } else if (type instanceof Class<?> clazz) {
            if (clazz == target || (!root && clazz.getTypeParameters().length > 0)) {
                return false;
            }
            raw = clazz;
        } else {
            return false;
        }
        if (!target.isAssignableFrom(raw) || !visited.add(raw)) {
            return false;
        }
        try {
            for (final Type superInterface : genericInfo(raw::getGenericInterfaces)) {
                if (parameterizesSuperinterface(superInterface, target, false, visited)) {
                    return true;
                }
            }
        } catch (final TypeNotPresentException ignored) {
            return false;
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
            if (!forSignature && arguments[i] instanceof WildcardType && degradedCause(resolved) == null) {
                final TypeNotPresentException missing = missingBound(variables[i], Map.of());
                if (missing != null) {
                    // Only a direct handler can recover the declared erasure from its descriptor.
                    // Keep the known wildcard bound alongside the failure for that handler.
                    if (resolved != Object.class) {
                        bindings.put(variables[i], new PartialWildcard(resolveType(resolved, Map.of()), missing));
                    }
                    continue;
                }
            }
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
                        // The relay's bound recovers the erasure, but must not widen a known wildcard.
                        bindings.put(variables[i],
                                degraded.wildcardUpper == null ? declared : refineWildcardCapture(degraded.wildcardUpper, new Type[] { declared }, Map.of()));
                        changed = true;
                    }
                } else if (current != null && !(current instanceof PartialWildcard) && arguments[i] instanceof WildcardType) {
                    if (forSignature) {
                        final Class<?> declaredBound = eventType(variableBounds(variables[i])[0], bindings);
                        final Class<?> currentBound = eventType(current, Map.of());
                        // Per JLS 5.1.10 / 4.6, capturing ? extends Class against T extends Interface erases to the
                        // class, so never replace a non-Object class wildcard bound with an interface declared bound.
                        if (!declaredBound.isAssignableFrom(currentBound)
                                && (currentBound == Object.class || currentBound.isInterface() || !declaredBound.isInterface())) {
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
        final Type deferred;
        try {
            deferred = findDeferred(argument, bindings);
        } catch (final TypeNotPresentException e) {
            // Wildcard bounds load only when they are read. Fail only if a handler depends on this argument.
            return new DegradedBinding(e, false);
        }
        if (deferred instanceof PartialWildcard wildcard) {
            // A generic relay may erase T to Object and cannot recover the owner's declared bound.
            return new DegradedBinding(wildcard.failure, true, wildcard.upper);
        }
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
     * Returns the deferred binding (accumulator, degraded binding or partial wildcard) behind {@code type}, or {@code null}.
     * At most one exists: a wildcard has a single upper bound, a variable bounded by another variable has no further
     * bounds (JLS 4.4), and class or parameterized bounds end the search. Variables cannot be cyclic (JLS 8.1.2).
     */
    private static Type findDeferred(final Type type, final Map<TypeVariable<?>, Type> bindings) {
        if (type instanceof BindingAccumulator || type instanceof DegradedBinding || type instanceof PartialWildcard) {
            return type;
        }
        if (type instanceof GenericArrayType array) {
            final Type deferred = findDeferred(array.getGenericComponentType(), bindings);
            if (deferred instanceof PartialWildcard wildcard) {
                return new PartialWildcard(arrayOf(wildcard.upper), wildcard.failure);
            }
            if (deferred instanceof DegradedBinding degraded && degraded.wildcardUpper != null) {
                return new DegradedBinding(degraded.cause, true, arrayOf(degraded.wildcardUpper));
            }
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
     * extending an optional library's class) fails with {@link NoClassDefFoundError}. A library class recompiled with
     * a different number of type parameters fails with {@link MalformedParameterizedTypeException}, and a nested class
     * loaded apart from its outer class with {@link IncompatibleClassChangeError}. Report them like a missing argument
     * so that every caller applies the same fallback.
     */
    private static <R> R genericInfo(final Supplier<R> lookup) {
        try {
            return lookup.get();
        } catch (final NoClassDefFoundError | IncompatibleClassChangeError | MalformedParameterizedTypeException e) {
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
     * type argument. It requires a non-empty ID and matches every event on that ID, so use one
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
     *         {@link Subscribe} declaration or ambiguous primitive overload, inherits conflicting handler settings or event types,
     *         or has an unannotated {@link Subscriber#on(Object)} resolving to {@code Object}
     *         when {@code eventId} is {@code null} or empty
     * @throws TypeNotPresentException if a handler depends on generic arguments or bounds from a supertype
     *         or enclosing declaration that cannot be loaded or unambiguously recovered
     * @throws RuntimeException if a handler cannot be made accessible, for example because its module does not
     *         open the package to this library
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
     *         {@link Subscribe} declaration or ambiguous primitive overload, inherits conflicting handler settings or event types,
     *         has an unannotated {@link Subscriber#on(Object)} resolving to {@code Object} when
     *         {@code eventId} is {@code null} or empty, or {@code threadMode} is unsupported
     * @throws TypeNotPresentException if a handler depends on generic arguments or bounds from a supertype
     *         or enclosing declaration that cannot be loaded or unambiguously recovered
     * @throws RuntimeException if a handler cannot be made accessible, for example because its module does not
     *         open the package to this library
     * @see #register(Object, String, ThreadMode)
     */
    public <E> EventBus register(final Subscriber<E> subscriber, final String eventId, final ThreadMode threadMode) {
        return register((Object) subscriber, eventId, threadMode);
    }

    /**
     * Removes every handler belonging to this exact subscriber instance. Passing {@code null} or an
     * unregistered subscriber has no effect. A post or sticky replay that already selected the
     * subscriber, including a queued executor task, may still invoke it. Retained events stay on
     * the bus and can be replayed if the subscriber registers again.
     *
     * @param subscriber the instance originally passed to {@code register}
     * @return this bus
     */
    public EventBus unregister(final Object subscriber) {
        if (subscriber == null) {
            return this;
        }

        if (debugEnabled()) {
            try {
                logger.debug("Unregistering subscriber: {}", diagnosticString(subscriber));
            } catch (final RuntimeException e) {
                // A broken debug appender must not keep the subscriber registered.
            }
        }

        synchronized (registryLock) {
            final SubIdentifier[] previous = registrations.remove(subscriber);
            if (previous != null) {
                removeHandlers(previous);
                final int remaining = registrations.size();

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

    /** Installs the new handlers under the registry lock while keeping the old ones available for rollback. */
    private void addHandlers(final SubIdentifier[] registration, final SubIdentifier[] previous) {
        if (previous != null) {
            // Equal settings still need separate filter histories. Distinguish the two sets before the first
            // insertion so removing an incomplete registration cannot remove a previous handler on the same ID.
            for (final SubIdentifier sub : registration) {
                sub.generation = previous[0].generation + 1;
            }
        }
        for (final SubIdentifier sub : registration) {
            final Route route = sub.eventId == null ? unqualifiedRoute : routes.computeIfAbsent(sub.eventId, id -> new Route());
            route.handlers.add(sub);
            route.peak = Math.max(route.peak, route.handlers.size());
            route.snapshot = null;
        }
        routesPeak = Math.max(routesPeak, routes.size());
    }

    /** Called under the registry lock after invalidating every affected route and before exposing empty routes. */
    private void publishRegistrationChange() {
        // A null snapshot makes readers wait for the lock. Publish the count between invalidation and
        // publishing any empty result, so neither observation can be followed by a stale one.
        allHandlersSnapshot = null;
        final int count = registrations.size();
        subscriberCount = count;
        if (count == 0) {
            allHandlersSnapshot = NO_SUBS;
        }
    }

    /** Removes a complete or partially installed registration under the registry lock, without compacting any tables. */
    private void removeHandlers(final SubIdentifier[] previous) {
        Route route = null;
        for (final SubIdentifier sub : previous) {
            route = routeFor(sub.eventId);
            if (route != null) {
                route.handlers.remove(sub);
                route.snapshot = null;
            }
        }

        publishRegistrationChange();
        for (final SubIdentifier sub : previous) {
            // Reuse the first lookup for single-handler registrations. Rollback can encounter a missing route.
            if (previous.length != 1) {
                route = routeFor(sub.eventId);
            }
            if (route != null && route.handlers.isEmpty()) {
                if (sub.eventId == null) {
                    route.snapshot = NO_SUBS;
                } else {
                    routes.remove(sub.eventId);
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
     * later posts, including nested posts. Removing a handler does not cancel its delivery from
     * the current snapshot. Synchronous callbacks run before this method returns.
     * For executor delivery the bus waits only for submission. A custom executor may run inline.</p>
     *
     * <p>The bus logs callback failures (including {@link Error}), exceptions from deduplication
     * and submission exceptions such as {@link RejectedExecutionException}, then continues
     * delivery. An {@link Error} from the executor or a deduplication comparison propagates
     * to the caller and stops delivery to the remaining handlers.</p>
     *
     * <p>If a callback, a deduplication comparison or the executor throws {@link InterruptedException},
     * the bus also restores the interrupt status of the thread it was thrown on. This includes one that a
     * JDK dynamic proxy had to wrap in an {@link java.lang.reflect.UndeclaredThrowableException}. The
     * remaining handlers, sticky replays and executor submissions that the same thread carries out for this
     * call run with the status set. When the interruption occurs on the calling thread (during a synchronous
     * or inline-executor callback, a deduplication comparison, or executor submission), the caller can still
     * observe the interrupt status after the call returns, unless a subsequent step cleared it.</p>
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
                dispatch(subscriber, event, true, false);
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
            if (normalizedEventId == null) {
                // A same-ID repost is a new live delivery and preserves the replay already owed on this channel.
                if (!unqualifiedSticky.events.containsKey(event)) {
                    unqualifiedSticky.events.put(event, new StickyEvent(event));
                    unqualifiedSticky.peak = Math.max(unqualifiedSticky.peak, unqualifiedSticky.events.size());
                    unqualifiedSticky.snapshot = null;
                }
            } else {
                StickyChannel channel = stickyChannels.get(normalizedEventId);
                if (channel == null) {
                    // Populate the new channel before inserting it so OOM cannot leave an empty ghost channel
                    // in stickyChannels that would make removeAllStickyEvents() return true falsely.
                    channel = new StickyChannel();
                    channel.events.put(event, new StickyEvent(event));
                    channel.peak = 1;
                    channel.snapshot = null;
                    stickyChannels.put(normalizedEventId, channel);
                    stickyChannelsPeak = Math.max(stickyChannelsPeak, stickyChannels.size());
                } else if (!channel.events.containsKey(event)) {
                    channel.events.put(event, new StickyEvent(event));
                    channel.peak = Math.max(channel.peak, channel.events.size());
                    channel.snapshot = null;
                }
            }

            subscribers = resolveSubscribersLocked(normalizedEventId);
        }

        dispatchToSubscribers(subscribers, event);

        return this;
    }

    /**
     * Removes an event only if the same instance is retained without an ID. Equivalent to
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
     * distinct object, such as a primitive value boxed again, cannot remove it. Removing from one ID leaves
     * retentions of the same instance on other IDs intact. Removal skips any pending replay that has yet to
     * select the event. Already selected or queued callbacks may still run.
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
     * Pass {@code Object.class} to remove every event on that channel. Removal skips any pending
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
            if (normalizedEventId == null) {
                channel.reset();
            } else {
                // Remove the empty named channel directly without allocating a replacement table on it;
                // channel.snapshot is already null, so concurrent readers re-lookup under registryLock.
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
     * Clears all retained events across every ID in one operation. Once a query observes the clear
     * on one channel, later queries on other channels cannot return events from before the clear
     * unless they have been posted again. Registrations and already selected deliveries are unaffected.
     * Replay skips any events it has yet to select.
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

            if (hadNamed) {
                // Make readers of the unqualified channel wait for the lock while all named channels
                // disappear together. Resetting channels one by one exposes a partially cleared bus.
                if (hadUnqualified) {
                    unqualifiedSticky.snapshot = null;
                }
                stickyChannels = new ConcurrentHashMap<>();
                stickyChannelsPeak = 0;
            }
            if (hadUnqualified) {
                unqualifiedSticky.reset();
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
     * task has no reservation and can still run if the executor queued it before throwing. This
     * package-private entry point propagates filtering and submission exceptions directly; live and
     * sticky delivery paths log them via {@link #logDeliveryFailure}.</p>
     */
    void dispatch(final SubIdentifier identifier, final Object event) {
        dispatch(identifier, event, false, false);
    }

    private void dispatch(final SubIdentifier identifier, final Object event, final boolean logFailures, final boolean sticky) {
        // Registration admits only the two supported modes.
        final boolean synchronous = identifier.threadMode == ThreadMode.DEFAULT;
        final Reservation reservation;

        if (identifier.filterState == null) {
            reservation = null;
        } else {
            try {
                reservation = reserve(identifier, event);
            } catch (final Exception e) {
                if (!logFailures) {
                    throw e;
                }
                logDeliveryFailure(identifier, event, sticky, e);
                return;
            }
            if (!reservation.accepted) {
                return;
            }
        }

        if (synchronous) {
            // The reservation is already permanent, even if logging or the handler posts another event.
            // invoke() catches and logs all callback Throwables; any exception escaping it came from logging
            // itself and must propagate directly instead of being caught and logged a second time.
            invoke(identifier, event);
            return;
        }

        DeliveryTask task = null;
        try {
            task = new DeliveryTask(identifier, event, reservation);
            executor.execute(task);
            if (reservation != null) {
                identifier.commit(reservation);
            }
        } catch (final Throwable e) {
            // A callback that started before execute threw has already committed the attempt.
            if (reservation != null) {
                identifier.release(reservation);
            }
            if (logFailures && e instanceof Exception ex && (task == null || e != task.loggingFailure)) {
                logDeliveryFailure(identifier, event, sticky, ex);
                return;
            }
            throw e;
        } finally {
            if (task != null) {
                // Executors may retain a queued or rejected task. Neither the poster nor an inline
                // logging failure is needed once the submission has been classified.
                task.submittingThread = null;
                task.loggingFailure = null;
            }
        }
    }

    /**
     * Remembers a logging failure thrown inline so dispatch propagates it without logging it twice.
     * Compare threads by identity during submission. This works on Android versions without
     * {@code Thread.threadId()} and avoids calling a user override of {@code getId()}.
     */
    private static final class DeliveryTask implements Runnable {
        private final SubIdentifier identifier;
        private final Object event;
        private final Reservation reservation;
        private volatile Thread submittingThread;
        private Throwable loggingFailure;

        DeliveryTask(final SubIdentifier identifier, final Object event, final Reservation reservation) {
            this.identifier = identifier;
            this.event = event;
            this.reservation = reservation;
            submittingThread = Thread.currentThread();
        }

        @Override
        public void run() {
            // A task queued by an executor that subsequently threw may run after rollback.
            if (reservation == null || identifier.commit(reservation)) {
                try {
                    invoke(identifier, event);
                } catch (final Throwable t) {
                    if (Thread.currentThread() == submittingThread) {
                        loggingFailure = t;
                    }
                    throw t;
                }
            }
        }
    }

    private static void logDeliveryFailure(final SubIdentifier sub, final Object event, final boolean sticky, final Exception failure) {
        try {
            if (sticky) {
                logger.error("Failed to post sticky event: " + diagnosticString(event) + " with eventId: " + sub.eventId + " to subscriber: "
                        + diagnosticString(sub), failure);
            } else {
                logger.error("Failed to post event: " + diagnosticString(event) + " to subscriber: " + diagnosticString(sub), failure);
            }
        } finally {
            restoreInterruptStatus(failure);
        }
    }

    /**
     * Atomically reserves a delivery attempt for {@code event} (interval throttling and deduplication) and
     * logs a suppressed event at debug level. No application code runs under the filter monitor.
     */
    private static Reservation reserve(final SubIdentifier sub, final Object event) {
        final Reservation reservation = sub.reservePost(event);

        // No application code (including diagnostic toString/logging callbacks) runs under the filter monitor.
        if (!reservation.accepted && debugEnabled()) {
            try {
                if (reservation == Reservation.INTERVAL) {
                    logger.debug("Ignoring event: {} to subscriber: {} because it is within the interval: {}", diagnosticString(event), diagnosticString(sub),
                            sub.intervalMillis);
                } else if (reservation == Reservation.DUPLICATE) {
                    logger.debug("Ignoring event: {} to subscriber: {} (duplicate of previous event)", diagnosticString(event), diagnosticString(sub));
                }
            } catch (final RuntimeException e) {
                // A broken debug appender must not turn a suppressed event into a delivery failure.
            }
        }

        return reservation;
    }

    /**
     * Invokes a handler after filtering. Logs the original failure, removing only the wrapper added by
     * {@link Method#invoke(Object, Object...)}. An {@link InterruptedException} also restores the interrupt
     * status of the current thread after logging.
     */
    @SuppressWarnings("unchecked")
    private static void invoke(final SubIdentifier sub, final Object event) {
        if (debugEnabled()) {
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
            // A direct callback can itself throw InvocationTargetException. That wrapper belongs to the caller.
            final Throwable target = sub.directSubscriber ? null : e.getCause();
            logInvocationFailure(sub, event, target == null ? e : target);
        } catch (final Throwable e) {
            logInvocationFailure(sub, event, e);
        }
    }

    private static void logInvocationFailure(final SubIdentifier sub, final Object event, final Throwable failure) {
        try {
            logger.error("Failed to post event: " + diagnosticString(event) + " to subscriber: " + diagnosticString(sub), failure);
        } finally {
            restoreInterruptStatus(failure);
        }
    }

    /**
     * Restores the current thread's interrupt status when a handled failure is an {@link InterruptedException},
     * possibly wrapped by reflection or a proxy. A malformed wrapper ends the lookup. Call this after logging
     * because an interrupted thread can break appenders that write through NIO.
     */
    private static void restoreInterruptStatus(final Throwable failure) {
        // A JDK proxy must wrap a checked exception that the interface method does not declare, and an invocation handler
        // that calls its target reflectively adds another layer. Any other exception with an InterruptedException as its
        // cause was created by code that saw the interruption and chose how to report it, so leave the status alone.
        Throwable cause = failure;
        if (cause instanceof UndeclaredThrowableException || cause instanceof InvocationTargetException) {
            // Application subclasses can override getCause() and return this wrapper or a previous one.
            // Use identity so a custom equals/hashCode cannot interfere with exception handling.
            final Map<Throwable, Boolean> visited = new IdentityHashMap<>(2);
            do {
                if (visited.put(cause, Boolean.TRUE) != null) {
                    return;
                }
                try {
                    cause = cause.getCause();
                } catch (final Throwable e) {
                    // A wrapper can also throw from getCause(). Interrupt detection is best effort and must
                    // never replace the original failure or abort delivery to the remaining handlers.
                    return;
                }
            } while (cause instanceof UndeclaredThrowableException || cause instanceof InvocationTargetException);
        }
        if (cause instanceof InterruptedException) {
            Thread.currentThread().interrupt();
        }
    }

    private static boolean debugEnabled() {
        try {
            return logger.isDebugEnabled();
        } catch (final RuntimeException e) {
            // A logging filter can fail during the level check, before the guarded debug call.
            return false;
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

        /** The subscriber's {@code lastPostTimeNanos} after this reservation; {@code 0} when throttling is disabled. */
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
     * Unfiltered {@link SubIdentifier} instances need no timestamps or event history.
     * All mutable fields are guarded by the owning {@link SubIdentifier}'s monitor.
     */
    static final class FilterState {

        /** Precomputed minimum interval in nanoseconds, or {@code 0} when throttling is disabled. */
        final long intervalNanos;

        /**
         * Monotonic time when the last delivery attempt was accepted; {@code 0} when throttling is disabled.
         * Guarded by the owning {@link SubIdentifier} monitor.
         */
        long lastPostTimeNanos;

        /** Whether a delivery attempt has been accepted and not rolled back. Guarded by the owning {@link SubIdentifier} monitor. */
        boolean hasPosted;

        /** Most recently accepted event, including failed callbacks, used for deduplication. Guarded by the owning {@link SubIdentifier} monitor. */
        Object previousEvent;

        /**
         * Latest executor submission that was not rejected, whether pending or committed. Guarded by the owning
         * {@link SubIdentifier} monitor.
         */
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

        /** The method invoked reflectively, or the selected declaration ({@link Subscriber#on(Object)} when unannotated) for direct dispatch. */
        final Method method;

        /**
         * The primary event type this handler accepts: the method's parameter type with type variables resolved
         * against the subscriber class (parameterized types as their raw class; primitives boxed).
         */
        final Class<?> parameterType;

        /**
         * Further types an event must also be assignable to if the parameter type has several bounds (such as
         * {@code <T extends Runnable & CharSequence>}), or {@code null} for ordinary single-bound parameters.
         */
        final Class<?>[] additionalBounds;

        /** The event ID filter; {@code null} means the subscriber accepts events posted without an ID. */
        final String eventId;

        /** The thread mode that controls on which thread the event is delivered. */
        final ThreadMode threadMode;

        /** Minimum interval in milliseconds between accepted delivery attempts; {@code 0} disables throttling. */
        final long intervalMillis;

        /** If {@code true}, only events of the exact {@link #parameterType} (and satisfying any {@link #additionalBounds}) are accepted; subtypes are excluded. */
        final boolean strictEventType;

        /** If {@code true}, the subscriber replays retained matching sticky events upon registration. */
        final boolean sticky;

        /** If {@code true}, consecutive equal events are suppressed. */
        final boolean deduplicate;

        /** Whether delivery invokes {@link Subscriber#on(Object)} directly without reflection. */
        final boolean directSubscriber;

        /** Per-registration mutable filtering state, or {@code null} for unfiltered handlers and cached prototypes. */
        final FilterState filterState;

        /** Assigned under the registry lock before insertion. Only consecutive registrations can coexist in a route. */
        private int generation;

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
         * @param invocable the method to invoke reflectively (may be a publicly accessible visibility bridge or interface method),
         *        or the selected declaration when {@code directSubscriber} is {@code true}
         * @param eventType the primary resolved event type
         * @param additionalBounds further required bounds, or {@code null} if there are none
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
            int h = 17 + generation;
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
                return instance == other.instance && generation == other.generation && method.equals(other.method) && parameterType == other.parameterType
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
