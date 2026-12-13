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
import java.security.AccessController;
import java.security.PrivilegedAction;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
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
 * Routes events to {@link Subscriber} instances and public methods annotated with {@link Subscribe}.
 * A handler must accept the runtime event type and match the event ID exactly. A null or empty ID
 * selects handlers without an ID. Registrations and sticky events belong to one bus, even when
 * several buses share the same {@link #identifier() label}.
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
 * events match by raw class. An overridden handler is registered once using the most specific
 * annotated declaration. Class declarations take precedence over interfaces. If unrelated interfaces
 * specify different settings or resolved event types for one handler, an annotated override must
 * resolve the conflict. Compiler bridges and unannotated overloads of {@link Subscriber#on(Object)}
 * add no handlers. For JDK dynamic proxies, equivalent callback declarations inherited from
 * multiple interfaces use the same rules as a concrete implementation.</p>
 *
 * @see Subscriber
 * @see Subscribe
 */
public final class EventBus {

    private static final Logger logger = LoggerFactory.getLogger(EventBus.class);

    private static final SubIdentifier[] NO_SUBS = {};

    // Tie reflective metadata to the subscriber class's lifetime instead of pinning its loader in a global map.
    private static final ClassValue<List<SubIdentifier>> classMetaSubMap = new ClassValue<>() {
        @Override
        protected List<SubIdentifier> computeValue(final Class<?> subscriberClass) {
            return discoverSubscriberMethods(subscriberClass);
        }
    };

    private static final Executor DEFAULT_EXECUTOR = IOUtil.IS_PLATFORM_ANDROID ? AndroidUtil.getThreadPoolExecutor()
            : task -> DefaultExecutor.POOL.execute(task);

    /**
     * The first default submission creates the pool and installs its drain hook before starting a worker.
     * Synchronous and custom-executor users avoid allocating this pool. They also avoid its shutdown hook,
     * which would keep the library's class loader reachable until JVM exit.
     */
    private static final class DefaultExecutor {
        static final ThreadGroup WORKER_GROUP = topLevelThreadGroup();
        static final AtomicInteger WORKER_NUMBER = new AtomicInteger();
        static final ThreadPoolExecutor POOL;

        static {
            // An unbounded queue never grows the pool past its core size.
            final int workers = Math.max(8, IOUtil.CPU_CORES);
            POOL = new ThreadPoolExecutor(workers, workers, 180L, TimeUnit.SECONDS, new LinkedBlockingQueue<>(), EventBus::newDefaultWorker);
            POOL.allowCoreThreadTimeOut(true);

            try {
                Runtime.getRuntime().addShutdownHook(newShutdownHookThread(() -> {
                    POOL.shutdown();

                    try {
                        //noinspection ResultOfMethodCallIgnored
                        POOL.awaitTermination(120, TimeUnit.SECONDS);
                    } catch (final InterruptedException e) {
                        Thread.currentThread().interrupt();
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
     * The routes monitor guards registration, route changes and sticky retention. Selecting a live
     * sticky delivery and selecting replay both use this lock, so a concurrently registered handler
     * is considered exactly once. All callbacks, including executor submission, run outside the lock.
     * Ordinary posts can read a published snapshot or observe an absent ID without taking the lock.
     */
    private final Map<String, Route> routes = new ConcurrentHashMap<>();
    private final Route unqualifiedRoute = new Route();
    private final Map<Object, SubIdentifier[]> registrations = new IdentityHashMap<>(4);

    /** Keeping the snapshot with its handlers avoids a second map and a second lookup on an absent ID. */
    private static final class Route {
        final Set<SubIdentifier> handlers = new LinkedHashSet<>(2);
        volatile SubIdentifier[] snapshot;
    }

    /** Each uninterrupted retention under one ID has its own identity, even if the event is later reused. */
    private record StickyEvent(Object event, String eventId) {
        boolean matches(final String id, final Class<?> type) {
            return N.equals(eventId, id) && type.isInstance(event);
        }
    }

    private Map<Object, StickyEvent> stickyEventMap = new IdentityHashMap<>(0);

    /** Registrations and queries can share this immutable array until the retained set changes. */
    private StickyEvent[] stickySnapshot;

    /**
     * Caller-supplied {@link ExecutorService}s to shut down at JVM exit, compared by identity. Held weakly so a
     * discarded bus does not pin its executor. A pool such as {@link ThreadPoolExecutor} stays strongly
     * reachable through its live workers, but a decorator such as {@code Executors.newSingleThreadExecutor()}
     * does not, so it can be collected (and dropped from here) while the pool behind it still runs deliveries;
     * holding it strongly instead would defeat the JDK's collection-triggered shutdown of such decorators.
     * Guarded by its own monitor.
     */
    private static final List<WeakReference<ExecutorService>> HOOKED_EXECUTORS = new ArrayList<>();

    /** Whether the single process-wide shutdown hook is registered. Guarded by {@code HOOKED_EXECUTORS}. */
    private static boolean shutdownHookInstalled;

    /**
     * A never-started, never-registered thread whose only use is {@code Runtime.removeShutdownHook(..)}: that call
     * throws {@link IllegalStateException} once the JVM has begun shutting down, which makes it the only
     * side-effect-free public way to detect shutdown ({@code addShutdownHook} throws then too, but otherwise
     * registers the hook). Created once so that a registration does not build a thread just to probe; like every
     * thread from {@link #newShutdownHookThread}, it inherits no thread-locals, so building it runs no application
     * {@link InheritableThreadLocal#childValue(Object)} callback.
     */
    private static final Thread SHUTDOWN_PROBE = newShutdownHookThread(() -> {
    }, "EventBus-shutdown-probe");

    private static final EventBus INSTANCE = new EventBus("default", DEFAULT_EXECUTOR);

    private EventBus(final String identifier, final Executor executor) {
        this.identifier = identifier;
        this.executor = executor;

        // The common pool cannot be shut down, and on JDK 19+ its awaitTermination is awaitQuiescence: the hook thread
        // would run unrelated common-pool tasks itself and hold up JVM exit until the whole pool went idle.
        if (executor != DEFAULT_EXECUTOR && executor instanceof ExecutorService executorService && executor != ForkJoinPool.commonPool()) {
            trackForShutdown(executorService);
        }
    }

    /**
     * Registers a caller-supplied executor service for shutdown at JVM exit, installing the single
     * process-wide hook on first use. Replaces the former one-hook-per-bus scheme, which leaked a hook
     * thread (and pinned the executor) for every discarded bus.
     *
     * @param executorService the executor service to shut down at JVM exit
     */
    private static void trackForShutdown(final ExecutorService executorService) {
        synchronized (HOOKED_EXECUTORS) {
            // By identity, not equals() (as a WeakHashMap would): a distinct executor service that merely equals
            // a tracked one must be tracked too. No application code runs under this process-wide lock.
            // Compact in one pass, including stale entries after a frequently reused executor.
            HOOKED_EXECUTORS.removeIf(ref -> ref.refersTo(null));
            for (final WeakReference<ExecutorService> ref : HOOKED_EXECUTORS) {
                if (ref.refersTo(executorService)) {
                    return;
                }
            }

            try {
                if (shutdownHookInstalled) {
                    // Without this probe, an executor supplied during shutdown (say, by another shutdown hook) would
                    // be shut down underneath its bus by our running hook. The probe thread is pre-built so that each
                    // registration does not allocate a thread merely to ask this question.
                    Runtime.getRuntime().removeShutdownHook(SHUTDOWN_PROBE);
                } else {
                    Runtime.getRuntime().addShutdownHook(newShutdownHookThread(EventBus::shutdownTrackedExecutors, "EventBus-shutdown"));
                    shutdownHookInstalled = true;
                }
            } catch (final IllegalStateException | SecurityException e) {
                // IllegalStateException: the JVM is already shutting down, so there is nothing left to wait for.
                // SecurityException: a security manager denies RuntimePermission("shutdownHooks"). Shutdown at exit
                // is best effort, so leave the executor untracked (as for a plain Executor) instead of failing create.
                return;
            }

            HOOKED_EXECUTORS.add(new WeakReference<>(executorService));
        }
    }

    /**
     * Builds a daemon worker for {@link #DEFAULT_EXECUTOR}. A non-daemon worker would prevent the JVM
     * from reaching the shutdown hook that drains the pool.
     *
     * @param task the worker's runnable
     * @return an unstarted daemon thread at {@link Thread#NORM_PRIORITY}
     */
    @SuppressWarnings("removal")
    private static Thread newDefaultWorker(final Runnable task) {
        final ThreadGroup group = DefaultExecutor.WORKER_GROUP;
        final String name = "EventBus-worker-" + DefaultExecutor.WORKER_NUMBER.incrementAndGet();
        // Preserve the poster's permission restrictions when a security manager is active. Otherwise a
        // long-lived worker must not keep the poster's application loader via its access-control context.
        final Thread t = System.getSecurityManager() == null ? newIsolatedThread(group, task, name) : new Thread(group, task, name, 0, false);
        t.setDaemon(true);

        if (t.getPriority() != Thread.NORM_PRIORITY) {
            t.setPriority(Thread.NORM_PRIORITY);
        }

        return t;
    }

    /**
     * Creates a JVM shutdown-hook thread without inheriting the creating thread's context class loader,
     * inheritable thread-local values or access-control context. A registered hook lives until JVM
     * exit, so inheriting them would pin, for example, the class loader of whichever web application first touched
     * this class. Not inheriting also means constructing the thread runs no application
     * {@link InheritableThreadLocal#childValue(Object)} callbacks. The JDK gives a non-inheriting thread the system
     * class loader as its context class loader, which the hook bodies never use; setting one explicitly would need
     * {@code RuntimePermission("setContextClassLoader")} under a security manager.
     *
     * @param task the hook body
     * @param name the hook thread's name
     * @return the unstarted hook thread
     */
    private static Thread newShutdownHookThread(final Runnable task, final String name) {
        return newIsolatedThread(topLevelThreadGroup(), task, name);
    }

    @SuppressWarnings("removal")
    private static Thread newIsolatedThread(final ThreadGroup group, final Runnable task, final String name) {
        // On JDK 21-23 every thread also captures the access-control context of the creating stack, even without a
        // security manager. Limit capture to the library's protection domain. Only construct the thread inside
        // doPrivileged, never run the task there. From JDK 24 doPrivileged simply runs the action.
        return AccessController.doPrivileged((PrivilegedAction<Thread>) () -> new Thread(group, task, name, 0, false));
    }

    /**
     * Returns the top-level thread group below the system group (normally {@code "main"}), for threads this class
     * keeps for the life of the JVM or of the default executor. Using the current thread's group instead would
     * retain it permanently, and with it the class loader of an application-defined {@code ThreadGroup} subclass.
     * The system group itself is avoided because a security manager guards thread creation in it.
     *
     * @return the top-level thread group, or under a security manager the first group up the hierarchy whose parent
     *         may not be read
     */
    private static ThreadGroup topLevelThreadGroup() {
        final Thread current = Thread.currentThread();
        ThreadGroup ancestor = current.getThreadGroup();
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

        // A platform thread can be below the synthetic virtual-thread group. A container can also
        // put a ThreadGroup subclass directly below the system group, pinning its defining loader
        // through the shared pool and hooks. Prefer a regular sibling in both cases.
        // SHUTDOWN_PROBE calls this during class initialization. Android before API 36 lacks
        // Thread.isVirtual(), and the virtual-thread builder is unavailable on Android.
        if (!IOUtil.IS_PLATFORM_ANDROID && (current.isVirtual() || top.getClass() != ThreadGroup.class || isVirtualThreadGroup(top))) {
            final ThreadGroup sibling = regularTopLevelGroup(top);
            return sibling == null ? top : sibling;
        }

        return top;
    }

    /**
     * Returns whether {@code group} is the JDK's synthetic thread group of virtual threads.
     *
     * @param group a thread group
     * @return {@code true} if {@code group} is the group every virtual thread reports
     */
    private static boolean isVirtualThreadGroup(final ThreadGroup group) {
        // The name test keeps ordinary groups free of allocation; the identity test rejects an application group that
        // merely shares the name. The unstarted virtual thread inherits nothing, so building it runs no application code.
        return "VirtualThreads".equals(group.getName()) && group == Thread.ofVirtual().inheritInheritableThreadLocals(false).unstarted(() -> {
        }).getThreadGroup();
    }

    /**
     * Finds a plain platform thread group below the system group, preferring {@code "main"}.
     * Returns {@code null} if none can be found or a security manager denies the lookup.
     */
    private static ThreadGroup regularTopLevelGroup(final ThreadGroup excluded) {
        try {
            final ThreadGroup systemGroup = excluded.getParent();

            if (systemGroup == null) {
                return null;
            }

            final ThreadGroup[] children = new ThreadGroup[systemGroup.activeGroupCount() + 1];
            final int count = systemGroup.enumerate(children, false);
            ThreadGroup fallback = null;

            for (int i = 0; i < count; i++) {
                if (children[i] != excluded && children[i].getClass() == ThreadGroup.class && !isVirtualThreadGroup(children[i])) {
                    if ("main".equals(children[i].getName())) {
                        return children[i];
                    }

                    if (fallback == null) {
                        fallback = children[i];
                    }
                }
            }

            return fallback;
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
        final List<ExecutorService> snapshot = new ArrayList<>();

        synchronized (HOOKED_EXECUTORS) {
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
     * This is a singleton instance with identifier "default" that can be used throughout the application.
     *
     * <p>Asynchronous ({@link ThreadMode#THREAD_POOL_EXECUTOR}) deliveries run on the shared default executor.
     * On a standard JVM its worker threads are daemon threads: they never keep the JVM alive, and deliveries
     * still queued when the JVM exits may be abandoned. A shutdown hook installed on the first submission
     * to the default executor gives them up to 120 seconds to drain. No hook is installed if that happens while the JVM is
     * already shutting down or while a security manager denies {@code RuntimePermission("shutdownHooks")}. Calling
     * {@link System#exit(int)} from an asynchronous subscriber therefore delays exit by that full timeout, because
     * the hook waits for the very task that is blocked in {@code System.exit}. Once that hook has shut the executor
     * down, an asynchronous post (from another shutdown hook, say) is rejected; the
     * {@link RejectedExecutionException} is logged and the event is not delivered to that handler. On Android the shared default
     * executor is {@code AsyncTask.THREAD_POOL_EXECUTOR}; {@code EventBus} neither configures its threads nor
     * installs a shutdown hook for it.</p>
     *
     * <p>On a standard JVM the shared workers start with the system context class loader and do not inherit
     * the posting thread's {@link InheritableThreadLocal} values. The pool and its shutdown hook avoid
     * application-defined thread groups when a regular top-level group is accessible. Workers are reused
     * across buses and time out after 180 idle seconds. Callbacks should restore any thread state they
     * change. With an active security manager on JDK 21-23, a worker retains its creator's access-control context. Applications
     * requiring a particular thread context or lifecycle should supply their own executor through
     * {@link #create(String, Executor)} and shut it down when the application stops.</p>
     *
     * <p>When installed, a JVM shutdown hook keeps this library's class loader reachable until exit.
     * The bus attempts to install a hook on the first submission to the default executor and a separate
     * hook when tracking a caller-supplied executor service. An application that bundles this library
     * and must be unloadable should deliver only synchronously or use a shared class loader for the library.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * EventBus eventBus = EventBus.getDefault();
     * eventBus.post("Hello World");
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
     * This {@code EventBus} will use the default executor for asynchronous event delivery; on a standard JVM its
     * worker threads are daemon threads, so queued asynchronous deliveries never keep the JVM alive (see
     * {@link #getDefault()} for shutdown, worker-thread and Android behavior).
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * EventBus eventBus = EventBus.create();
     * }</pre>
     *
     * @return a new {@code EventBus} instance
     */
    public static EventBus create() {
        return create(Strings.uuidWithoutHyphens());
    }

    /**
     * Creates a new {@code EventBus} instance with the specified identifier.
     * This {@code EventBus} will use the default executor for asynchronous event delivery; on a standard JVM its
     * worker threads are daemon threads, so queued asynchronous deliveries never keep the JVM alive (see
     * {@link #getDefault()} for shutdown, worker-thread and Android behavior).
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * EventBus eventBus = EventBus.create("myEventBus");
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
     * must complete at exit. Calling {@link System#exit(int)} from a subscriber running on a registered executor
     * delays exit by the full 60 seconds, because the hook waits for the very task that is blocked in
     * {@code System.exit}. Once the hook has shut a registered executor service down, an asynchronous post to it
     * (from another shutdown hook, say) is normally rejected, logged and not delivered.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ExecutorService executor = Executors.newFixedThreadPool(4);
     * EventBus eventBus = EventBus.create("myEventBus", executor);
     * }</pre>
     *
     * @param identifier a label for this {@code EventBus}, returned by {@link #identifier()}; it need not be unique and may be {@code null}
     * @param executor the executor to use for asynchronous event delivery; must not be {@code null}
     * @return a new {@code EventBus} instance with the given identifier and executor
     * @throws IllegalArgumentException if {@code executor} is {@code null}.
     */
    public static EventBus create(final String identifier, final Executor executor) throws IllegalArgumentException {
        N.checkArgNotNull(executor, cs.executor);

        return new EventBus(identifier, executor);
    }

    /**
     * Returns the identifier this {@code EventBus} was created with. Identifiers are labels and need not be
     * unique: buses created with the same identifier are independent. Returns {@code null} if the bus was
     * created with a {@code null} identifier.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * EventBus eventBus = EventBus.create("myBus");
     * String id = eventBus.identifier();   // returns "myBus"
     * }</pre>
     *
     * @return the identifier of this {@code EventBus}, possibly {@code null}
     */
    public String identifier() {
        return identifier;
    }

    /**
     * Returns subscribers with at least one handler for the given type and no effective event ID.
     * Equivalent to {@link #subscribers(String, Class) subscribers(null, eventType)}.
     *
     * @param eventType the proposed runtime type of an event
     * @return a snapshot in unspecified order, with each subscriber instance included at most once
     * @throws IllegalArgumentException if {@code eventType} is null
     */
    public List<Object> subscribers(final Class<?> eventType) throws IllegalArgumentException {
        return subscribers(null, eventType);
    }

    /**
     * Returns subscribers whose handlers match the ID and accept the given type. A handler accepts
     * its declared parameter type and, unless {@link Subscribe#strictEventType()} is set, its subtypes.
     * Primitive types match their wrappers. A lambda targeting {@link Subscriber} directly accepts
     * every type on its ID because the type argument is erased.
     *
     * <p>This query ignores throttling, deduplication and executor availability. To check only whether
     * a match exists, use {@link #hasSubscribers(String, Class)}.</p>
     *
     * @param eventId the ID to match, or null or empty for handlers without an ID
     * @param eventType the proposed runtime type of an event
     * @return a snapshot in unspecified order, with each subscriber instance included at most once
     * @throws IllegalArgumentException if {@code eventType} is null
     */
    public List<Object> subscribers(final String eventId, final Class<?> eventType) throws IllegalArgumentException {
        N.checkArgNotNull(eventType, cs.eventType);

        final Class<?> matchType = wrapIfPrimitive(eventType);
        final List<Object> eventSubs = new ArrayList<>();
        Object lastMatch = null;

        for (final SubIdentifier sub : resolveSubscribers(normalizeEventId(eventId))) {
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
        synchronized (routes) {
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
        synchronized (routes) {
            return registrations.size();
        }
    }

    /**
     * Checks whether a handler on any event ID accepts the given type. A matching handler may
     * require a specific ID. Use {@link #hasSubscribers(String, Class) hasSubscribers(null, eventType)}
     * to check a post without an ID. As with {@link #subscribers(Class)}, the result is a snapshot
     * of routing eligibility and ignores delivery filters.
     *
     * @param eventType the proposed runtime type of an event, with primitives treated as their wrappers
     * @return true if at least one handler accepts the type, regardless of ID
     * @throws IllegalArgumentException if {@code eventType} is null
     * @see #subscribers(String, Class)
     */
    public boolean hasSubscribers(final Class<?> eventType) throws IllegalArgumentException {
        N.checkArgNotNull(eventType, cs.eventType);

        final Class<?> matchType = wrapIfPrimitive(eventType);

        // A single registry scan cannot miss a handoff between handlers on different IDs.
        synchronized (routes) {
            for (final SubIdentifier[] subs : registrations.values()) {
                for (final SubIdentifier sub : subs) {
                    if (sub.acceptsType(matchType)) {
                        return true;
                    }
                }
            }
        }

        return false;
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
     * @param eventId the ID to match, or null or empty for handlers without an ID
     * @param eventType the proposed runtime type of an event, with primitives treated as their wrappers
     * @return true if a handler on this ID accepts the type
     * @throws IllegalArgumentException if {@code eventType} is null
     * @see #hasSubscribers(Class)
     * @see #subscribers(String, Class)
     */
    public boolean hasSubscribers(final String eventId, final Class<?> eventType) throws IllegalArgumentException {
        N.checkArgNotNull(eventType, cs.eventType);

        final Class<?> matchType = wrapIfPrimitive(eventType);
        for (final SubIdentifier sub : resolveSubscribers(normalizeEventId(eventId))) {
            if (sub.acceptsType(matchType)) {
                return true;
            }
        }

        return false;
    }

    private static String normalizeEventId(final String eventId) {
        return Strings.isEmpty(eventId) ? null : eventId;
    }

    /**
     * Registers a {@link Subscriber} or an object with public, single-argument {@link Subscribe}
     * instance methods. Each handler keeps its declared event ID and thread mode. Registration can
     * invoke sticky handlers before this method returns.
     *
     * <p>An unannotated {@link Subscriber#on(Object)} whose event type resolves to {@code Object}
     * requires a non-empty ID. This includes lambdas targeting {@code Subscriber<E>} directly,
     * named implementations of {@code Subscriber<Object>} and unbounded generic implementations.
     * Use {@link #register(Subscriber, String)} for these subscribers or annotate the handler.
     * A lambda targeting a subinterface such as {@code interface TextListener extends Subscriber<String> {}}
     * retains its event type and can register here.</p>
     *
     * @param subscriber the subscriber to register
     * @return this bus
     * @throws IllegalArgumentException if the subscriber is null, has no handlers, has an invalid
     *         {@link Subscribe} declaration or inherits conflicting handler settings or event types
     * @throws IllegalStateException if an unannotated {@link Subscriber#on(Object)} resolves to {@code Object},
     *         requiring a non-empty event ID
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
     * @throws IllegalArgumentException if the subscriber is null, has no handlers, has an invalid
     *         {@link Subscribe} declaration or inherits conflicting handler settings or event types
     * @throws IllegalStateException if an unannotated {@link Subscriber#on(Object)} resolves to {@code Object}
     *         and the ID is null or empty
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
     * @throws IllegalArgumentException if the subscriber is null, has no handlers, has an invalid
     *         {@link Subscribe} declaration or inherits conflicting handler settings or event types,
     *         or the thread mode is unsupported
     * @throws IllegalStateException if an unannotated {@link Subscriber#on(Object)} resolves to {@code Object},
     *         requiring a non-empty event ID
     * @throws RuntimeException if a handler cannot be made accessible
     * @see #register(Object, String, ThreadMode)
     */
    public EventBus register(final Object subscriber, final ThreadMode threadMode) {
        return register(subscriber, null, threadMode);
    }

    /**
     * Registers an object by identity. A non-empty ID and a non-null thread mode override the
     * corresponding {@link Subscribe} settings on every handler. Sticky replay, strict type matching,
     * throttling and deduplication are configured through the annotation.
     *
     * <p>Registering the same instance again replaces its handlers, resets their filter history
     * and starts a new sticky replay. Deliveries already selected or queued may still run.
     * The bus retains the subscriber until {@link #unregister(Object)} removes it.</p>
     *
     * <p>Each sticky handler considers matching retained events in unspecified order, using its
     * effective thread mode and filters. Synchronous replay runs on the registering thread.
     * A custom executor may also run submitted tasks inline. Removing an event or moving it to
     * another ID before its turn skips that replay even if the same object is posted again.
     * Unregistering or replacing the subscriber stops the rest of that registration's replay.
     * Callbacks already selected for dispatch, including queued tasks, can still run.</p>
     *
     * <p>Failures follow {@link #post(String, Object)}. An {@link Error} from the executor or
     * a deduplication comparison can interrupt replay after the subscriber has been registered.</p>
     *
     * <pre>{@code
     * eventBus.register(mySubscriber, "userEvents", ThreadMode.THREAD_POOL_EXECUTOR);
     * }</pre>
     *
     * @param subscriber the subscriber to register
     * @param eventId the override, or {@code null} or empty to keep each handler's ID
     * @param threadMode the override, or {@code null} to keep each handler's mode
     * @return this bus
     * @throws IllegalArgumentException if the subscriber is null, has no handlers, has an invalid
     *         {@link Subscribe} declaration or inherits conflicting handler settings or event types,
     *         or the thread mode is unsupported
     * @throws IllegalStateException if an unannotated {@link Subscriber#on(Object)} resolves to {@code Object}
     *         and the ID is null or empty
     * @throws RuntimeException if a handler cannot be made accessible
     * @see #register(Object)
     */
    public EventBus register(final Object subscriber, final String eventId, final ThreadMode threadMode) {
        N.checkArgNotNull(subscriber, cs.subscriber);

        if (!isSupportedThreadMode(threadMode)) {
            throw new IllegalArgumentException("Unsupported thread mode: " + threadMode);
        }

        if (logger.isDebugEnabled()) {
            logger.debug("Registering subscriber: {} with eventId: {} and thread mode: {}", diagnosticString(subscriber), eventId, threadMode);
        }

        final Class<?> subscriberClass = subscriber.getClass();
        final List<SubIdentifier> subIdentifiers = classMetaSubMap.get(subscriberClass);

        if (subIdentifiers.isEmpty()) {
            throw new IllegalArgumentException("No subscriber method found in class: " + ClassUtil.getCanonicalClassName(subscriberClass));
        }

        final SubIdentifier[] registration = new SubIdentifier[subIdentifiers.size()];
        boolean hasStickySub = false;

        for (int i = 0; i < registration.length; i++) {
            final SubIdentifier sub = subIdentifiers.get(i);
            if (sub.isSubscriberContract && sub.parameterType == Object.class && Strings.isEmpty(eventId)) {
                throw new IllegalStateException("An unannotated Subscriber.on resolving to Object requires a non-empty event ID");
            }

            registration[i] = new SubIdentifier(sub, subscriber, eventId, threadMode);
            hasStickySub |= sub.sticky;
        }

        final StickyEvent[] replay;
        synchronized (routes) {
            final SubIdentifier[] previous = registrations.put(subscriber, registration);
            replaceHandlers(previous, registration);
            replay = hasStickySub && !stickyEventMap.isEmpty() ? retainedEvents() : null;
        }

        if (replay != null) {
            replayStickyEvents(registration, replay);
        }

        return this;
    }

    /** Called under the routes monitor. */
    private StickyEvent[] retainedEvents() {
        if (stickySnapshot == null) {
            stickySnapshot = stickyEventMap.values().toArray(StickyEvent[]::new);
        }

        return stickySnapshot;
    }

    private void replayStickyEvents(final SubIdentifier[] registration, final StickyEvent[] snapshot) {
        for (final SubIdentifier sub : registration) {
            if (!sub.sticky) {
                continue;
            }

            for (final StickyEvent retained : snapshot) {
                if (!sub.isMyEvent(retained.eventId, retained.event.getClass())) {
                    continue;
                }

                synchronized (routes) {
                    if (registrations.get(sub.instance) != registration) {
                        return; // A replacement registration performs its own replay.
                    }
                    // Removing and reposting can restore the same event and ID during a callback.
                    // Only the original retention is eligible for this pending replay.
                    if (stickySnapshot != snapshot && stickyEventMap.get(retained.event) != retained) {
                        continue;
                    }
                }

                try {
                    dispatch(sub, retained.event);
                } catch (final Exception e) {
                    logger.error("Failed to post sticky event: " + diagnosticString(retained.event) + " with eventId: " + retained.eventId + " to subscriber: "
                            + diagnosticString(sub), e);
                }
            }
        }
    }

    /**
     * Discovers the handler prototypes shared by all buses for this subscriber class. Grouping uses
     * the method that receives a virtual call, while event matching uses the selected declaration's
     * generic parameter resolved in the concrete subscriber's context.
     *
     * @param subscriberClass the subscriber class to inspect
     * @return an immutable list of handler prototypes, possibly empty
     * @throws IllegalArgumentException if a handler is invalid or equally specific inherited declarations conflict
     * @throws RuntimeException if a handler cannot be made accessible
     */
    private static List<SubIdentifier> discoverSubscriberMethods(final Class<?> subscriberClass) {
        final Map<HandlerSignature, List<Candidate>> annotatedMethods = new LinkedHashMap<>();
        final Map<Class<?>, Map<TypeVariable<?>, Type>> eventBindings = typeBindings(subscriberClass, false);
        // Dynamic proxies, lambdas/method references, and MethodHandleProxies adapters implement
        // interfaces via generated stubs that lack generic signatures and may omit ACC_BRIDGE
        // (for example, LambdaMetafactory.altMetafactory bridges on JDK 21 or MethodHandleProxies
        // hidden wrappers on JDK 22+). Resolve signatures from the interface contracts instead.
        final InterfaceSignatures interfaceSignatures = usesInterfaceSignatures(subscriberClass) ? new InterfaceSignatures(subscriberClass) : null;
        boolean hasAnnotatedOn = false;

        for (final var entry : eventBindings.entrySet()) {
            final Class<?> supertype = entry.getKey();
            for (final Method method : supertype.getDeclaredMethods()) {
                if (method.isSynthetic() || !method.isAnnotationPresent(Subscribe.class)) {
                    continue;
                }

                if (Modifier.isStatic(method.getModifiers())) {
                    if (supertype.isInterface()) {
                        continue; // Static interface methods are never inherited.
                    }

                    throw new IllegalArgumentException("Subscriber method must not be static: " + method);
                }

                if (!Modifier.isPublic(method.getModifiers())) {
                    continue;
                }

                if (method.getParameterCount() != 1) {
                    throw new IllegalArgumentException(method + " has " + method.getParameterCount() + " parameters. Subscriber methods require exactly one.");
                }

                final Class<?> erasedType = method.getParameterTypes()[0];
                final Class<?> eventType = resolvedParameter(method, erasedType, entry.getValue());
                final HandlerSignature signature = handlerSignature(subscriberClass, method, interfaceSignatures);
                annotatedMethods.computeIfAbsent(signature, key -> new ArrayList<>(1)).add(new Candidate(method, eventType));
                hasAnnotatedOn |= method.getName().equals("on");
            }
        }

        // Making a method accessible can fail in a named module. Only attempt it for selected declarations.
        final List<SubIdentifier> handlers = new ArrayList<>(annotatedMethods.size() + 1);
        for (final List<Candidate> candidates : annotatedMethods.values()) {
            final Candidate selected = mostSpecificSubscriber(candidates, interfaceSignatures != null);
            handlers.add(new SubIdentifier(selected.method, selected.eventType));
        }

        // Invoke the interface contract unless its implementation already has subscription metadata.
        if (Subscriber.class.isAssignableFrom(subscriberClass)) {
            try {
                final Method method = Subscriber.class.getMethod("on", Object.class);
                if (!hasAnnotatedOn || !annotatedMethods.containsKey(handlerSignature(subscriberClass, method, interfaceSignatures))) {
                    final Class<?> eventType = resolvedParameter(method, Object.class, eventBindings.get(Subscriber.class));
                    handlers.add(new SubIdentifier(method, eventType));
                }
            } catch (final NoSuchMethodException e) {
                throw new AssertionError(e);
            }
        }

        return List.copyOf(handlers);
    }

    private static boolean usesInterfaceSignatures(final Class<?> subscriberClass) {
        if (Proxy.isProxyClass(subscriberClass)) {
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

    private record HandlerSignature(String name, Type parameterType) {
        static HandlerSignature erased(final Method method) {
            return new HandlerSignature(method.getName(), method.getParameterTypes()[0]);
        }
    }

    private static HandlerSignature handlerSignature(final Class<?> subscriberClass, final Method declaration, final InterfaceSignatures interfaceSignatures) {
        if (interfaceSignatures != null) {
            return interfaceSignatures.representative(HandlerSignature.erased(declaration));
        }
        if (declaration.getDeclaringClass() == subscriberClass) {
            return HandlerSignature.erased(declaration);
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
            bindings = typeBindings(adapter, true);
            final List<Method> callbacks = new ArrayList<>();
            // A sibling interface can supply the raw subsignature (JLS 8.4.2), even without a bridge.
            // Index actual declarations before resolving any annotated callbacks or implicit Subscriber.on.
            for (final Class<?> contract : bindings.keySet()) {
                if (!contract.isInterface()) {
                    continue;
                }
                for (final Method method : contract.getDeclaredMethods()) {
                    if (method.isSynthetic() || method.getParameterCount() != 1 || !Modifier.isPublic(method.getModifiers())
                            || Modifier.isStatic(method.getModifiers())) {
                        continue;
                    }
                    if (contract == Subscriber.class || method.isAnnotationPresent(Subscribe.class)) {
                        callbacks.add(method);
                    }
                    try {
                        // The raw type may also be supplied by a contract such as Subscriber<List>.
                        if (signatureType(method.getGenericParameterTypes()[0], bindings.get(contract)) instanceof Class<?> parameter) {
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
            final Type parameter = signatureParameter(method, bindings.get(method.getDeclaringClass()));
            if (parameter instanceof ParameterizedSignature || parameter instanceof ArraySignature) {
                // Without an actual on(List), on(List<Integer>) and an inherited on(T) specialized
                // to List<String> remain independent overloads.
                final Class<?> erasure = eventType(parameter, Map.of());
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
        final Map<Class<?>, Map<TypeVariable<?>, Type>> bindings = typeBindings(bridgeOwner, true);
        final List<Method> implementations = new ArrayList<>();
        Type bridgedType = null;

        for (final var entry : bindings.entrySet()) {
            for (final Method member : entry.getKey().getDeclaredMethods()) {
                if (!member.getName().equals(name) || member.getParameterCount() != 1 || member.isBridge() || Modifier.isStatic(member.getModifiers())
                        || !isOverridableFrom(member, bridgeOwner)) {
                    continue;
                }

                if (member.getParameterTypes()[0] == erasedType && bridgedType == null) {
                    bridgedType = signatureParameter(member, entry.getValue());
                }
                if (!Modifier.isAbstract(member.getModifiers()) || entry.getKey() == bridgeOwner) {
                    // Classes are visited most-specific first. A visibility bridge can forward to the
                    // same erased signature in a hidden superclass. Excluding that implementation would
                    // redirect it back to the generic ancestor and split one override into two handlers.
                    implementations.add(member);
                }
            }
        }

        // A raw List parameter can override List<String> by erasure, but List<Integer> cannot.
        if (bridgedType == null) {
            return method;
        }
        final Class<?> erasure = eventType(bridgedType, Map.of());
        for (final Method implementation : implementations) {
            final Type parameter = signatureParameter(implementation, bindings.get(implementation.getDeclaringClass()));
            if (parameter.equals(bridgedType) || parameter == erasure) {
                return implementation;
            }
        }
        return method;
    }

    // A public override can widen access. Its non-public ancestor explains the bridge even
    // though only public methods can contribute subscription metadata.
    private static boolean isOverridableFrom(final Method member, final Class<?> owner) {
        final int modifiers = member.getModifiers();
        return Modifier.isPublic(modifiers) || Modifier.isProtected(modifiers)
                || (!Modifier.isPrivate(modifiers) && member.getDeclaringClass().getPackage() == owner.getPackage());
    }

    // These structural keys are used only during discovery. Type arguments distinguish overloads
    // even though both handlers will ultimately route events by the same raw class.
    private record ParameterizedSignature(Class<?> rawType, Type owner, List<Type> arguments) implements Type {
    }

    private record ArraySignature(Type component) implements Type {
    }

    private record WildcardSignature(boolean lowerBounded, Type bound) implements Type {
    }

    private static Type signatureParameter(final Method method, final Map<TypeVariable<?>, Type> bindings) {
        try {
            final Type parameter = signatureType(method.getGenericParameterTypes()[0], bindings);
            return parameter instanceof TypeVariable<?> ? eventType(parameter, bindings) : parameter;
        } catch (final TypeNotPresentException e) {
            return method.getParameterTypes()[0];
        }
    }

    private static Type signatureType(final Type type, final Map<TypeVariable<?>, Type> bindings) {
        if (type instanceof TypeVariable<?> variable) {
            return bindings.getOrDefault(variable, variable);
        }
        if (type instanceof ParameterizedType parameterized) {
            final List<Type> arguments = new ArrayList<>();
            for (final Type argument : parameterized.getActualTypeArguments()) {
                arguments.add(signatureType(argument, bindings));
            }
            return new ParameterizedSignature((Class<?>) parameterized.getRawType(), signatureType(parameterized.getOwnerType(), bindings), arguments);
        }
        if (type instanceof GenericArrayType array) {
            final Type component = signatureType(array.getGenericComponentType(), bindings);
            return component instanceof Class<?> clazz ? clazz.arrayType() : new ArraySignature(component);
        }
        if (type instanceof WildcardType wildcard) {
            final Type[] lower = wildcard.getLowerBounds();
            return new WildcardSignature(lower.length > 0, signatureType(lower.length > 0 ? lower[0] : wildcard.getUpperBounds()[0], bindings));
        }
        return type;
    }

    private static Class<?> resolvedParameter(final Method member, final Class<?> erasedType, final Map<TypeVariable<?>, Type> bindings) {
        // Without a specialization the descriptor already gives the parameter type. Avoid parsing
        // signatures and loading generic arguments when only the raw class is needed for routing.
        if (bindings.isEmpty()) {
            return erasedType;
        }

        try {
            return eventType(member.getGenericParameterTypes()[0], bindings);
        } catch (final TypeNotPresentException e) {
            // A parameter such as List<OptionalType> can have an unavailable type argument.
            // The raw List class is still sufficient for routing.
            return erasedType;
        }
    }

    /** An annotated handler declaration and its event type resolved against the subscriber class. */
    private record Candidate(Method method, Class<?> eventType) {
    }

    /**
     * @throws IllegalArgumentException if equally specific declarations disagree on settings or resolved event type
     */
    private static Candidate mostSpecificSubscriber(final List<Candidate> candidates, final boolean interfaceAdapter) throws IllegalArgumentException {
        if (candidates.size() == 1) {
            return candidates.getFirst();
        }

        // Decide after collecting the whole hierarchy: a concrete override can resolve
        // otherwise conflicting annotations inherited from two unrelated interfaces.
        Candidate selected = null;
        for (final Candidate candidate : candidates) {
            final Class<?> declaringClass = candidate.method.getDeclaringClass();
            boolean overridden = false;
            for (final Candidate other : candidates) {
                final Class<?> otherClass = other.method.getDeclaringClass();
                if (declaringClass != otherClass
                        && (declaringClass.isAssignableFrom(otherClass) || declaringClass.isInterface() && !otherClass.isInterface())) {
                    overridden = true;
                    break;
                }
            }
            if (!overridden) {
                if (selected != null && (selected.eventType != candidate.eventType
                        || !selected.method.getAnnotation(Subscribe.class).equals(candidate.method.getAnnotation(Subscribe.class)))) {
                    throw new IllegalArgumentException("Conflicting @Subscribe declarations: " + selected.method + " (" + selected.eventType.getTypeName()
                            + ") and " + candidate.method + " (" + candidate.eventType.getTypeName() + ")");
                }
                // A proxy or synthetic interface adapter exposes separate stubs such as on(Object) and on(List).
                // When the metadata agrees, prefer the narrower method in either interface order.
                if (selected == null || !interfaceAdapter || selected.method.getParameterTypes()[0].isAssignableFrom(candidate.method.getParameterTypes()[0])) {
                    selected = candidate;
                }
            }
        }
        return selected;
    }

    private static Map<Class<?>, Map<TypeVariable<?>, Type>> typeBindings(final Class<?> root, final boolean forSignature) {
        final Map<Class<?>, Map<TypeVariable<?>, Type>> result = new LinkedHashMap<>();
        collectTypeBindings(root, Collections.emptyMap(), result, forSignature);
        return result;
    }

    private static void collectTypeBindings(final Type type, final Map<TypeVariable<?>, Type> inherited, final Map<Class<?>, Map<TypeVariable<?>, Type>> result,
            final boolean forSignature) {
        if (type == null || type == Object.class) {
            return;
        }
        final Class<?> rawType = eventType(type, inherited);
        if (result.containsKey(rawType)) {
            return;
        }

        // A raw superclass can still supply the concrete target of a bridge, e.g. on(String).
        // Walk its erased supertypes (JLS 4.8) so on(T) cannot be mistaken for a narrower overload.
        final boolean erase = forSignature && !result.isEmpty() && type instanceof Class<?> && rawType.getTypeParameters().length > 0;
        final Map<TypeVariable<?>, Type> bindings;
        if (type instanceof ParameterizedType parameterizedType) {
            bindings = new HashMap<>(inherited);
            bindTypeParameters(parameterizedType, bindings, forSignature);
        } else {
            bindings = erase ? Collections.emptyMap() : inherited;
        }
        result.put(rawType, bindings);
        collectTypeBindings(erase ? rawType.getSuperclass() : rawType.getGenericSuperclass(), bindings, result, forSignature);
        final Type[] interfaces = erase ? rawType.getInterfaces() : rawType.getGenericInterfaces();
        for (final Type interfaceType : interfaces) {
            // Generated adapters (such as Proxy or javac intersection lambdas) can list a raw
            // generic superinterface ahead of a subinterface that parameterizes it. Defer to the
            // subinterface so its type arguments are not masked by empty raw bindings.
            if (!erase && isRedundantRawSuperinterface(interfaceType, interfaces, bindings)) {
                continue;
            }
            collectTypeBindings(interfaceType, bindings, result, forSignature);
        }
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

    private static void bindTypeParameters(final ParameterizedType type, final Map<TypeVariable<?>, Type> bindings, final boolean forSignature) {
        final TypeVariable<?>[] variables = ((Class<?>) type.getRawType()).getTypeParameters();
        final Type[] arguments = type.getActualTypeArguments();
        // Resolve in the incoming lexical context before rebinding an owner or superclass
        // that swaps the same variables (for example Outer<B, A>.Base<A>).
        final Type[] resolved = new Type[variables.length];
        boolean hasWildcard = false;
        for (int i = 0; i < variables.length; i++) {
            resolved[i] = forSignature ? signatureType(arguments[i], bindings) : eventType(arguments[i], bindings);
            hasWildcard |= !forSignature && arguments[i] instanceof WildcardType;
        }
        if (type.getOwnerType() instanceof ParameterizedType owner) {
            bindTypeParameters(owner, bindings, forSignature);
        }
        for (int i = 0; i < variables.length; i++) {
            bindings.put(variables[i], resolved[i]);
        }

        // Capture conversion (JLS 5.1.10) also applies the variable's declared bound. It can refer to a
        // later wildcard, as in Owner<T extends U, U extends Number>. Propagate refinements through the
        // chain until stable. A dependency chain cannot be longer than the number of variables.
        for (int pass = 0; hasWildcard && pass < variables.length; pass++) {
            boolean changed = false;
            for (int i = 0; i < variables.length; i++) {
                if (arguments[i] instanceof WildcardType) {
                    final Class<?> declaredBound = eventType(variables[i].getBounds()[0], bindings);
                    if (!declaredBound.isAssignableFrom(eventType(variables[i], bindings))) {
                        bindings.put(variables[i], declaredBound);
                        changed = true;
                    }
                }
            }
            if (!changed) {
                break;
            }
        }
    }

    private static Class<?> eventType(final Type type, final Map<TypeVariable<?>, Type> bindings) {
        return eventType(type, bindings, null);
    }

    private static Class<?> eventType(final Type type, final Map<TypeVariable<?>, Type> bindings, Set<TypeVariable<?>> resolving) {
        if (type instanceof Class<?> clazz) {
            return clazz;
        }
        if (type instanceof ParameterizedSignature parameterized) {
            return parameterized.rawType;
        }
        if (type instanceof ArraySignature array) {
            return eventType(array.component, bindings, resolving).arrayType();
        }
        if (type instanceof WildcardSignature wildcard) {
            return wildcard.lowerBounded ? Object.class : eventType(wildcard.bound, bindings, resolving);
        }
        if (type instanceof ParameterizedType parameterizedType) {
            return (Class<?>) parameterizedType.getRawType();
        }
        if (type instanceof GenericArrayType arrayType) {
            return eventType(arrayType.getGenericComponentType(), bindings, resolving).arrayType();
        }
        if (type instanceof TypeVariable<?> variable) {
            final Type resolved = bindings.get(variable);
            if (resolved instanceof Class<?> clazz) {
                return clazz;
            }
            if (resolving == null) {
                resolving = new HashSet<>();
            }
            if (resolving.add(variable)) {
                // A method bound such as <B extends A> can lead to a specialized class variable.
                return eventType(resolved != null ? resolved : variable.getBounds()[0], bindings, resolving);
            }
        }
        if (type instanceof WildcardType wildcard) {
            return eventType(wildcard.getUpperBounds()[0], bindings, resolving);
        }
        return Object.class;
    }

    /**
     * Registers a functional subscriber with an optional event ID override.
     * A lambda or method reference targeting {@code Subscriber<E>} directly has no runtime
     * type argument. It requires an ID and receives every event on that ID, so use one payload
     * type per ID to avoid cast failures. See {@link Subscriber} for typed alternatives.
     *
     * <pre>{@code
     * Subscriber<String> listener = System.out::println;
     * eventBus.register(listener, "messages");
     * }</pre>
     *
     * @param subscriber the subscriber to register
     * @param eventId the override, or {@code null} or empty to keep each handler's ID
     * @return this bus
     * @throws IllegalArgumentException if the subscriber is null, has no handlers, has an invalid
     *         {@link Subscribe} declaration or inherits conflicting handler settings or event types
     * @throws IllegalStateException if an unannotated {@link Subscriber#on(Object)} resolves to {@code Object}
     *         and the ID is null or empty
     * @throws RuntimeException if a handler cannot be made accessible
     * @see #register(Object, String, ThreadMode)
     */
    public EventBus register(final Subscriber<?> subscriber, final String eventId) {
        return register((Object) subscriber, eventId, null);
    }

    /**
     * Registers a functional subscriber with optional event ID and thread mode overrides.
     * The same type erasure and ID rules apply as for {@link #register(Subscriber, String)}.
     *
     * @param subscriber the subscriber to register
     * @param eventId the override, or {@code null} or empty to keep each handler's ID
     * @param threadMode the override, or {@code null} to keep each handler's mode
     * @return this bus
     * @throws IllegalArgumentException if the subscriber is null, has no handlers, has an invalid
     *         {@link Subscribe} declaration or inherits conflicting handler settings or event types,
     *         or the thread mode is unsupported
     * @throws IllegalStateException if an unannotated {@link Subscriber#on(Object)} resolves to {@code Object}
     *         and the ID is null or empty
     * @throws RuntimeException if a handler cannot be made accessible
     * @see #register(Object, String, ThreadMode)
     */
    public EventBus register(final Subscriber<?> subscriber, final String eventId, final ThreadMode threadMode) {
        return register((Object) subscriber, eventId, threadMode);
    }

    /**
     * Removes every handler belonging to this exact subscriber instance. Passing null or an
     * unregistered subscriber has no effect. A post that already selected the subscriber, including
     * a queued executor task, may still invoke it.
     *
     * @param subscriber the instance originally passed to {@code register}
     * @return this bus
     */
    public EventBus unregister(final Object subscriber) {
        if (logger.isDebugEnabled()) {
            logger.debug("Unregistering subscriber: {}", diagnosticString(subscriber));
        }

        synchronized (routes) {
            final SubIdentifier[] previous = registrations.remove(subscriber);
            if (previous != null) {
                replaceHandlers(previous, NO_SUBS);
            }
        }

        return this;
    }

    /** Updates only the affected routes while holding the registry lock. */
    private void replaceHandlers(final SubIdentifier[] previous, final SubIdentifier[] replacement) {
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
            route.snapshot = null;
        }

        // A missing route is visible to lock-free readers immediately. Defer removal until every
        // affected snapshot is stale and a same-ID replacement has had a chance to reuse the route.
        if (previous != null) {
            for (final SubIdentifier sub : previous) {
                if (sub.eventId != null) {
                    final Route route = routes.get(sub.eventId);
                    if (route != null && route.handlers.isEmpty()) {
                        routes.remove(sub.eventId);
                    }
                }
            }
        }
    }

    private Route routeFor(final String eventId) {
        return eventId == null ? unqualifiedRoute : routes.get(eventId);
    }

    /**
     * Posts to handlers without an event ID. Equivalent to
     * {@link #post(String, Object) post(null, event)}.
     *
     * @param event the event to post
     * @return this bus
     * @throws IllegalArgumentException if the event is null
     */
    public EventBus post(final Object event) throws IllegalArgumentException {
        return post(null, event);
    }

    /**
     * Posts the same event object to matching handlers in unspecified order. A non-empty ID
     * selects only handlers with that exact ID. A null or empty ID selects only handlers without
     * an ID. Type matching follows {@link #subscribers(String, Class)}.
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
     * <p>If an executor queues a task and then throws before delivery begins, a handler using
     * {@link Subscribe#intervalMillis() throttling} or {@link Subscribe#deduplicate() deduplication}
     * releases its pending attempt and skips the late task. A handler with neither filter can
     * still run if the executor later executes the task.</p>
     *
     * @param eventId the ID to match, or null or empty for handlers without an ID
     * @param event the event to post
     * @return this bus, regardless of the number of matches
     * @throws IllegalArgumentException if the event is null
     */
    public EventBus post(final String eventId, final Object event) throws IllegalArgumentException {
        N.checkArgNotNull(event, cs.event);

        final String normalizedEventId = normalizeEventId(eventId);

        dispatchToSubscribers(resolveSubscribers(normalizedEventId), event);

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

        synchronized (routes) {
            // The route may have been removed and recreated while acquiring the lock.
            final Route current = routeFor(eventId);
            if (current == null) {
                return NO_SUBS;
            }
            if (current.snapshot == null) {
                current.snapshot = current.handlers.toArray(NO_SUBS);
            }

            return current.snapshot;
        }
    }

    /** Invokes matching handlers outside the registry lock, allowing reentrant posts and registration. */
    private void dispatchToSubscribers(final SubIdentifier[] subscribers, final Object event) {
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
     * {@link #postSticky(String, Object) postSticky(null, event)}. If this instance was previously
     * retained under an ID, future replays use the unqualified channel.
     *
     * @param event the event to post and retain
     * @return this bus
     * @throws IllegalArgumentException if the event is null
     */
    public EventBus postSticky(final Object event) throws IllegalArgumentException {
        return postSticky(null, event);
    }

    /**
     * Retains the original event and posts it to all matching handlers, including handlers that
     * do not request replay. Live delivery follows {@link #post(String, Object)}. Future registrations
     * replay matching events only for handlers with {@link Subscribe#sticky()} enabled.
     *
     * <p>The bus retains each instance once, even across different IDs. Equal but distinct objects
     * are retained separately. A same-ID repost delivers the event again and preserves any replay
     * already in progress. Moving the event to a different ID or removing it ends the earlier
     * retention. See {@link #register(Object, String, ThreadMode)} for concurrent replay behavior.</p>
     *
     * <pre>{@code
     * Configuration config = new Configuration();
     * bus.postSticky("config", config);
     * bus.register(listener);
     * bus.removeStickyEvent("config", config);
     * }</pre>
     *
     * @param eventId the ID to associate with this instance, or null or empty for no ID
     * @param event the event to post and retain
     * @return this bus
     * @throws IllegalArgumentException if the event is null
     */
    public EventBus postSticky(final String eventId, final Object event) throws IllegalArgumentException {
        N.checkArgNotNull(event, cs.event);

        final String normalizedEventId = normalizeEventId(eventId);

        final SubIdentifier[] subscribers;

        // Select live recipients in the same critical section as retention. A concurrent registration
        // will either be included here or see this retention in its replay snapshot.
        synchronized (routes) {
            final StickyEvent retained = stickyEventMap.get(event);
            // A same-ID repost is a new live delivery and preserves the replay already owed.
            if (retained == null || !N.equals(retained.eventId, normalizedEventId)) {
                stickyEventMap.put(event, new StickyEvent(event, normalizedEventId));
                stickySnapshot = null;
            }

            subscribers = resolveSubscribers(normalizedEventId);
        }

        dispatchToSubscribers(subscribers, event);

        return this;
    }

    /**
     * Removes this instance if retained without an ID. Equivalent to
     * {@link #removeStickyEvent(String, Object) removeStickyEvent(null, event)}.
     *
     * @param event the original event instance
     * @return true if the event was removed
     */
    public boolean removeStickyEvent(final Object event) {
        return removeStickyEvent(null, event);
    }

    /**
     * Removes an event only if the same instance is retained under the given ID. An equal but
     * distinct object cannot remove it. Removal skips any pending replay that has yet to select
     * the event. Already selected or queued callbacks may still run.
     *
     * @param eventId the ID to match, or null or empty for no ID
     * @param event the original event instance
     * @return true if the event was removed, or false for null or an absent event
     */
    public boolean removeStickyEvent(final String eventId, final Object event) {
        final String normalizedEventId = normalizeEventId(eventId);

        synchronized (routes) {
            final StickyEvent retained = stickyEventMap.get(event);
            if (retained != null && N.equals(retained.eventId, normalizedEventId)) {
                stickyEventMap.remove(event);
                stickySnapshot = null;
                return true;
            }
        }

        return false;
    }

    /**
     * Removes all retained events without an ID that match {@link #stickyEvents(Class)}.
     * Pass {@code Object.class} to remove every event without an ID.
     *
     * @param eventType the type or supertype to remove, with primitives treated as their wrappers
     * @return true if any event was removed
     * @throws IllegalArgumentException if the type is null
     */
    public boolean removeStickyEvents(final Class<?> eventType) throws IllegalArgumentException {
        return removeStickyEvents(null, eventType);
    }

    /**
     * Removes all retained events matching {@link #stickyEvents(String, Class)}.
     * Pass {@code Object.class} to remove every event on the specified ID.
     *
     * @param eventId the ID to match, or null or empty for no ID
     * @param eventType the type or supertype to remove, with primitives treated as their wrappers
     * @return true if any event was removed
     * @throws IllegalArgumentException if the type is null
     */
    public boolean removeStickyEvents(final String eventId, final Class<?> eventType) throws IllegalArgumentException {
        N.checkArgNotNull(eventType, cs.eventType);

        final String normalizedEventId = normalizeEventId(eventId);
        final Class<?> matchType = wrapIfPrimitive(eventType);

        synchronized (routes) {
            if (stickyEventMap.values().removeIf(retained -> retained.matches(normalizedEventId, matchType))) {
                stickySnapshot = null;
                return true;
            }
        }

        return false;
    }

    /**
     * Clears all retained events across every ID. Registrations and already selected
     * deliveries are unaffected.
     *
     * @return true if any event was removed
     */
    public boolean removeAllStickyEvents() {
        synchronized (routes) {
            if (stickyEventMap.isEmpty()) {
                return false;
            }

            // IdentityHashMap.clear() retains the entire backing table after a large burst.
            stickyEventMap = new IdentityHashMap<>(0);
            stickySnapshot = null;

            return true;
        }
    }

    /**
     * Returns retained events of the given type or its subtypes without an ID.
     * Equivalent to {@link #stickyEvents(String, Class) stickyEvents(null, eventType)}.
     *
     * @param <T> the event type
     * @param eventType the type to match, with primitives treated as their wrappers
     * @return a snapshot of the original instances in unspecified order
     * @throws IllegalArgumentException if the type is null
     */
    public <T> List<T> stickyEvents(final Class<T> eventType) throws IllegalArgumentException {
        return stickyEvents(null, eventType);
    }

    /**
     * Returns retained events matching the ID and assignable to the given type.
     * Changing the returned list leaves the retained events intact. The elements are shared
     * with the bus, so mutating one can affect future replay.
     *
     * @param <T> the event type
     * @param eventId the ID to match, or null or empty for no ID
     * @param eventType the type to match, with primitives treated as their wrappers
     * @return a snapshot of the original instances in unspecified order
     * @throws IllegalArgumentException if the type is null
     */
    public <T> List<T> stickyEvents(final String eventId, final Class<T> eventType) throws IllegalArgumentException {
        N.checkArgNotNull(eventType, cs.eventType);

        final String normalizedEventId = normalizeEventId(eventId);
        final Class<T> matchType = wrapIfPrimitive(eventType);
        final StickyEvent[] snapshot;
        synchronized (routes) {
            snapshot = retainedEvents();
        }

        final List<T> result = new ArrayList<>();
        for (final StickyEvent retained : snapshot) {
            if (retained.matches(normalizedEventId, matchType)) {
                result.add(matchType.cast(retained.event));
            }
        }

        return result;
    }

    /** A null override preserves the thread mode declared on each handler. */
    boolean isSupportedThreadMode(final ThreadMode threadMode) {
        return threadMode == null || threadMode == ThreadMode.DEFAULT || threadMode == ThreadMode.THREAD_POOL_EXECUTOR;
    }

    /**
     * Filters on the posting thread before invoking the handler or submitting a task. Suppression never
     * reaches the executor. A filtered submission becomes permanent when the executor returns normally
     * or the callback starts, whichever comes first.
     *
     * <p>If submission throws before either point, the reservation is released and a late task skips
     * its callback. Posts suppressed while submission was pending are never retried. An unfiltered
     * task has no reservation and can still run if the executor queued it before throwing.</p>
     *
     * @param identifier the bound handler
     * @param event the matching event
     * @throws IllegalArgumentException if the handler's thread mode is unsupported
     * @throws RejectedExecutionException if the executor rejects the delivery
     */
    void dispatch(final SubIdentifier identifier, final Object event) throws IllegalArgumentException, RejectedExecutionException {
        switch (identifier.threadMode) {
            case DEFAULT -> deliver(identifier, event);
            case THREAD_POOL_EXECUTOR -> {
                final Reservation reservation = reserve(identifier, event, false);

                if (reservation == Reservation.UNFILTERED) {
                    executor.execute(() -> invoke(identifier, event));
                    return;
                }
                if (!reservation.accepted) {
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
            default -> throw new IllegalArgumentException("Unsupported thread mode: " + identifier.threadMode);
        }
    }

    /**
     * Delivers synchronously. Filter state becomes permanent before logging or invoking the handler,
     * including when either operation posts another event. Equality checks, logging and invocation
     * run outside the handler monitor. Accepted callbacks may overlap.
     *
     * @param sub the bound handler
     * @param event the matching event
     */
    void deliver(final SubIdentifier sub, final Object event) {
        try {
            // A synchronous attempt can never be released, so it is committed in the critical section that reserves it.
            final Reservation reservation = reserve(sub, event, true);
            if (reservation.accepted) {
                invoke(sub, event);
            }
        } catch (final Exception e) {
            logger.error("Failed to post event: " + diagnosticString(event) + " to subscriber: " + diagnosticString(sub), e);
        }
    }

    /**
     * Atomically reserves a delivery attempt for {@code event} (interval throttling and deduplication) and
     * logs a suppressed event at debug level. No application code runs under the filter monitor.
     *
     * @param sub the subscriber identifier holding the filter configuration and state
     * @param event the event being posted
     * @param commitNow whether an accepted reservation is made permanent at once (a synchronous delivery, which can
     *        never be released)
     * @return the reservation: {@link Reservation#accepted} tells whether the event must now be delivered, and an
     *         accepted reservation that is not yet committed can be handed back to
     *         {@link SubIdentifier#release(Reservation)} if the delivery it reserved is never attempted
     */
    private static Reservation reserve(final SubIdentifier sub, final Object event, final boolean commitNow) {
        final Reservation reservation = sub.intervalMillis > 0 || sub.deduplicate ? sub.reservePost(event, commitNow) : Reservation.UNFILTERED;

        // No application code (including diagnostic toString/logging callbacks) runs under the filter monitor.
        if (reservation == Reservation.INTERVAL) {
            if (logger.isDebugEnabled()) {
                logger.debug("Ignoring event: {} to subscriber: {} because it is within the interval: {}", diagnosticString(event), diagnosticString(sub),
                        sub.intervalMillis);
            }
        } else if (reservation == Reservation.DUPLICATE) {
            if (logger.isDebugEnabled()) {
                logger.debug("Ignoring event: {} to subscriber: {} (duplicate of previous event)", diagnosticString(event), diagnosticString(sub));
            }
        }

        return reservation;
    }

    /**
     * Invokes the subscriber method for an already-reserved delivery. Any exception from the reflective
     * invocation, or any throwable from the subscriber itself, is caught and logged, never propagated.
     *
     * @param sub the subscriber identifier whose method is invoked
     * @param event the accepted event
     */
    @SuppressWarnings("unchecked")
    private static void invoke(final SubIdentifier sub, final Object event) {
        try {
            if (logger.isDebugEnabled()) {
                logger.debug("Posting event: {} to subscriber: {}", diagnosticString(event), diagnosticString(sub));
            }

            if (sub.isSubscriberContract) {
                // A plain interface call is markedly cheaper than reflection for the common lambda subscriber.
                // Match Method.invoke's exception wrapping so both paths log callback failures alike.
                try {
                    ((Subscriber<Object>) sub.instance).on(event);
                } catch (final Throwable e) {
                    throw new InvocationTargetException(e);
                }
            } else {
                sub.method.invoke(sub.instance, event);
            }
        } catch (final Exception e) {
            logger.error("Failed to post event: " + diagnosticString(event) + " to subscriber: " + diagnosticString(sub), e);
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
     * Returns the wrapper class for a primitive type, or {@code type} itself otherwise. Events are always
     * objects, so primitive handler parameters and primitive query types are matched by their wrapper.
     */
    @SuppressWarnings("unchecked")
    private static <T> Class<T> wrapIfPrimitive(final Class<T> type) {
        // Both int.class and Integer.class have type Class<Integer>. Guard the call because
        // ClassUtil.wrap also converts primitive arrays, whose wrapper arrays have a different type.
        return type.isPrimitive() && type != void.class ? (Class<T>) ClassUtil.wrap(type) : type;
    }

    /**
     * Shared filtering decisions cover suppression, unfiltered delivery and synchronous acceptance.
     * Only a filtered executor submission needs its own record. Pending submissions keep their
     * predecessors so rejection in any order can restore the latest non-rejected state.
     */
    private static final class Reservation {

        /** Suppressed: the event arrived within the subscriber's minimum post interval. */
        static final Reservation INTERVAL = new Reservation(false);

        /** Suppressed: the event equals the subscriber's previously accepted event. */
        static final Reservation DUPLICATE = new Reservation(false);

        /** Accepted by a subscriber that filters nothing, so no filter state was written. */
        static final Reservation UNFILTERED = new Reservation(true);

        /** Accepted synchronously. Its state is permanent and lives directly on the handler. */
        static final Reservation SYNCHRONOUS = new Reservation(true);

        /** Whether the delivery attempt was accepted and must now be carried out. */
        final boolean accepted;

        /** The subscriber's {@code lastPostTimeNanos} after this reservation. */
        final long lastPostTimeNanos;

        /** The subscriber's {@code hasPosted} after this reservation. */
        final boolean hasPosted;

        /** The subscriber's {@code previousEvent} after this reservation. */
        final Object previousEvent;

        /** Earlier filter state, needed only while this submission can still be rejected. Guarded by the subscriber monitor. */
        Reservation previous;

        /**
         * Whether this reservation is permanent: a synchronous delivery's from creation, an asynchronous submission's once
         * {@code execute} returned normally or its callback began. Written under the subscriber monitor, after clearing
         * predecessor history; once true it never changes, allowing later operations to skip the monitor.
         */
        volatile boolean committed;

        /** Whether the executor rejected this submission. Guarded by the subscriber monitor. */
        boolean rejected;

        private Reservation(final boolean accepted) {
            this.accepted = accepted;
            committed = accepted;
            lastPostTimeNanos = 0;
            hasPosted = false;
            previousEvent = null;
        }

        Reservation(final long lastPostTimeNanos, final boolean hasPosted, final Object previousEvent, final Reservation previous) {
            accepted = true;
            this.lastPostTimeNanos = lastPostTimeNanos;
            this.hasPosted = hasPosted;
            this.previousEvent = previousEvent;
            this.previous = previous;
        }
    }

    /**
     * Internal class representing a subscriber method and its configuration.
     * This class holds all the metadata needed to deliver events to a subscriber,
     * including the method reference, parameter type, thread mode, filtering options,
     * and runtime state such as the last post time and previous event for deduplication.
     */
    static final class SubIdentifier {

        /** The subscriber object instance on which the method will be invoked. {@code null} for prototype entries. */
        final Object instance;

        /** The subscriber method to invoke when a matching event is posted. */
        final Method method;

        /**
         * The event type this handler accepts: the method's parameter type with type variables resolved against the
         * subscriber class (parameterized types as their raw class; primitives boxed).
         */
        final Class<?> parameterType;

        /** The event ID filter; {@code null} means the subscriber accepts events posted without an ID. */
        final String eventId;

        /** The thread mode that controls on which thread the event is delivered. */
        final ThreadMode threadMode;

        /** If {@code true}, only events of the exact {@link #parameterType} are accepted; subtypes are excluded. */
        final boolean strictEventType;

        /**
         * If {@code true}, the subscriber should receive every retained matching sticky event
         * immediately upon registration.
         */
        final boolean sticky;

        /** Minimum interval in milliseconds between accepted delivery attempts; values {@code <= 0} disable throttling. */
        final long intervalMillis;

        /**
         * If {@code true}, an event equal to the previously accepted one ({@code event.equals(previous)}, after an
         * identity check) is ignored and not delivered to the subscriber.
         */
        final boolean deduplicate;

        /** Whether this is the unannotated {@link Subscriber#on(Object)} method, invoked directly through the interface. */
        final boolean isSubscriberContract;

        /**
         * The monotonic time when the last delivery attempt was accepted for this subscriber.
         */
        long lastPostTimeNanos;

        /** Whether an event-delivery attempt has already been recorded for interval throttling. */
        boolean hasPosted;

        /** The most recently accepted event, including failed callbacks, used when {@link #deduplicate} is {@code true}. */
        Object previousEvent;

        /** Latest executor submission, including pending submissions. Guarded by this handler's monitor. */
        private Reservation currentReservation;

        /** Detects accepted synchronous posts during equals(), even if they restore the same event object. */
        private long synchronousVersion;

        private Reservation reservePost(final Object event, final boolean commitNow) {
            for (;;) {
                final Object previous;
                final Reservation observed;
                final long version;
                synchronized (this) {
                    final long now = intervalMillis > 0 ? System.nanoTime() : 0;
                    if (isWithinPostInterval(now)) {
                        return Reservation.INTERVAL;
                    }
                    if (!deduplicate || previousEvent == null) {
                        return recordReservation(now, event, commitNow);
                    }
                    if (event == previousEvent) {
                        return Reservation.DUPLICATE;
                    }
                    previous = previousEvent;
                    observed = currentReservation;
                    version = synchronousVersion;
                }

                // equals() is application code: it may post to this or another handler. Revalidate
                // the reservation afterward so concurrent/reentrant changes cannot admit a duplicate.
                // Ask the posted event, not the previous one: a previous event whose equals() throws would otherwise
                // fail every later post and, never being replaced, block this handler until it is unregistered.
                final boolean duplicate = event.equals(previous);
                synchronized (this) {
                    // A rejected nested submission can restore this exact state. Retrying equals in
                    // that case can loop forever if each comparison triggers another rejection.
                    if (observed != currentReservation || version != synchronousVersion) {
                        continue;
                    }
                    final long now = intervalMillis > 0 ? System.nanoTime() : 0;
                    if (isWithinPostInterval(now)) {
                        return Reservation.INTERVAL;
                    }
                    if (duplicate) {
                        return Reservation.DUPLICATE;
                    }
                    return recordReservation(now, event, commitNow);
                }
            }
        }

        /** Records an accepted filtering decision while holding this subscriber's monitor. */
        private Reservation recordReservation(final long now, final Object event, final boolean commitNow) {
            if (intervalMillis > 0) {
                recordPostTime(now);
            }
            if (deduplicate) {
                previousEvent = event;
            }
            // The handler's mode cannot change. A synchronous handler needs no rollback chain
            // and can revalidate equality with a counter instead of allocating on every post.
            if (commitNow && threadMode == ThreadMode.DEFAULT) {
                synchronousVersion++;
                return Reservation.SYNCHRONOUS;
            }
            currentReservation = new Reservation(lastPostTimeNanos, hasPosted, previousEvent, currentReservation);
            if (commitNow) {
                commitUnderLock(currentReservation);
            }
            return currentReservation;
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
         *
         * @param reservation a reservation for this subscriber
         * @return {@code false} if the reservation was already released, in which case its delivery must not be
         *         attempted; {@code true} otherwise, including for shared decisions that wrote no filter state
         */
        boolean commit(final Reservation reservation) {
            if (!reservation.accepted || reservation.committed) {
                return true;
            }

            synchronized (this) {
                if (reservation.rejected) {
                    return false;
                }

                if (!reservation.committed) {
                    commitUnderLock(reservation);
                }

                return true;
            }
        }

        /**
         * Removes a rejected submission from the filter history. If it is the latest reservation, restores
         * the nearest non-rejected predecessor; otherwise it is unlinked from the newer pending submission
         * that recorded it as its predecessor, so it no longer retains its event. Committed deliveries are
         * never undone.
         *
         * @param reservation a reservation for this subscriber; shared decisions that wrote no filter state
         *                    (suppressed events or an unfiltered subscriber) are ignored
         */
        void release(final Reservation reservation) {
            if (!reservation.accepted || reservation.committed) {
                return;
            }

            synchronized (this) {
                if (reservation.committed || reservation.rejected) {
                    return;
                }

                reservation.rejected = true;
                if (currentReservation != reservation) {
                    // Splice it out of the pending chain. Merely flagging it kept it (and its event) linked
                    // behind every newer pending submission, so overlapping failures grew the chain without
                    // bound until the newest submission completed. If a newer commit already cut the chain,
                    // the reservation is unreachable and the loop finds nothing.
                    for (Reservation newer = currentReservation; newer != null; newer = newer.previous) {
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
                currentReservation = reservation.previous;
                reservation.previous = null;

                lastPostTimeNanos = currentReservation == null ? 0 : currentReservation.lastPostTimeNanos;
                hasPosted = currentReservation != null && currentReservation.hasPosted;
                previousEvent = currentReservation == null ? null : currentReservation.previousEvent;
            }
        }

        boolean isWithinPostInterval(final long currentTimeNanos) {
            if (intervalMillis <= 0 || !hasPosted) {
                return false;
            }

            final long elapsedNanos = currentTimeNanos - lastPostTimeNanos;

            // Fail open for an elapsed value outside nanoTime's reliable half-range (for example,
            // an interval spanning at least 2^63 nanoseconds) instead of suppressing indefinitely.
            return elapsedNanos >= 0 && elapsedNanos < TimeUnit.MILLISECONDS.toNanos(intervalMillis);
        }

        void recordPostTime(final long currentTimeNanos) {
            lastPostTimeNanos = currentTimeNanos;
            hasPosted = true;
        }

        /**
         * Constructs a prototype {@code SubIdentifier} from a subscriber method. The resulting instance has no
         * subscriber object ({@link #instance} is {@code null}) and is used as a template to create bound instances
         * via {@link #SubIdentifier(SubIdentifier, Object, String, ThreadMode)}. Makes reflective handlers accessible.
         *
         * @param method the subscriber method annotated with {@link Subscribe}, or the {@code on} method
         *               of a {@link Subscriber} implementation
         * @param eventType the event type the handler accepts, resolved against the subscriber class; it may differ
         *                  from the method's erased parameter type, which reflection still uses to invoke it
         */
        SubIdentifier(final Method method, final Class<?> eventType) {
            final Subscribe subscribe = method.getAnnotation(Subscribe.class);
            instance = null;
            this.method = method;
            parameterType = wrapIfPrimitive(eventType);
            eventId = subscribe == null || Strings.isEmpty(subscribe.eventId()) ? null : subscribe.eventId();
            threadMode = subscribe == null ? ThreadMode.DEFAULT : subscribe.threadMode();
            strictEventType = subscribe != null && subscribe.strictEventType();
            sticky = subscribe != null && subscribe.sticky();
            intervalMillis = subscribe == null ? 0 : subscribe.intervalMillis();
            deduplicate = subscribe != null && subscribe.deduplicate();

            isSubscriberContract = method.getDeclaringClass() == Subscriber.class;
            if (isSubscriberContract) {
                return; // Direct interface dispatch needs no reflective access override.
            }

            // setAccessible is caller-sensitive: under JPMS it checks the calling module. Calling it here honors a
            // package opened to this event bus module, which ClassUtil.setAccessible (whose module is abacus-common)
            // did not; the fallback keeps packages opened only to abacus-common working.
            try {
                method.setAccessible(true);
            } catch (final RuntimeException e) {
                try {
                    ClassUtil.setAccessible(method, true);
                } catch (final RuntimeException fallbackFailure) {
                    // Report the first failure: it names this module as the one the package must be opened to,
                    // whereas the fallback's names abacus-common and would send the user to open the wrong module.
                    e.addSuppressed(fallbackFailure);
                    throw e;
                }
            }
        }

        /**
         * Constructs a bound {@code SubIdentifier} by combining the metadata from a prototype entry
         * with a concrete subscriber instance and registration-time overrides for the event ID and thread mode.
         *
         * @param sub       the prototype {@code SubIdentifier} carrying method-level defaults
         * @param obj       the subscriber instance that will receive events
         * @param eventId   the registration-level event ID override; if empty or {@code null}, the method-level ID is used
         * @param threadMode the registration-level thread mode override; if {@code null}, the method-level mode is used
         */
        SubIdentifier(final SubIdentifier sub, final Object obj, final String eventId, final ThreadMode threadMode) {
            instance = obj;
            method = sub.method;
            parameterType = sub.parameterType;
            this.eventId = Strings.isEmpty(eventId) ? sub.eventId : eventId;
            this.threadMode = threadMode == null ? sub.threadMode : threadMode;
            strictEventType = sub.strictEventType;
            sticky = sub.sticky;
            intervalMillis = sub.intervalMillis;
            deduplicate = sub.deduplicate;
            isSubscriberContract = sub.isSubscriberContract;
        }

        /**
         * Determines whether this subscriber should receive an event of the specified type and event ID.
         * The event ID must match exactly (both {@code null} or both equal), and the event type must be
         * compatible with this subscriber's {@link #parameterType}, respecting the {@link #strictEventType} flag.
         *
         * @param eventId   the event ID of the posted event, or {@code null} if posted without an ID
         * @param eventType the runtime type of the posted event
         * @return {@code true} if this subscriber is eligible to receive the event
         */
        boolean isMyEvent(final String eventId, final Class<?> eventType) {
            return N.equals(this.eventId, eventId) && acceptsType(eventType);
        }

        /**
         * Determines whether this subscriber accepts an event of the specified runtime type, ignoring the event ID.
         *
         * @param eventType the runtime type of the posted event
         * @return {@code true} if {@code eventType} is compatible with {@link #parameterType}, respecting {@link #strictEventType}
         */
        boolean acceptsType(final Class<?> eventType) {
            return strictEventType ? parameterType.equals(eventType) : parameterType.isAssignableFrom(eventType);
        }

        @Override
        public int hashCode() {
            int h = 17;
            h = 31 * h + System.identityHashCode(instance);
            h = 31 * h + N.hashCode(method);
            h = 31 * h + N.hashCode(parameterType);
            h = 31 * h + N.hashCode(eventId);
            h = 31 * h + N.hashCode(threadMode);
            h = 31 * h + N.hashCode(strictEventType);
            h = 31 * h + N.hashCode(sticky);
            h = 31 * h + N.hashCode(intervalMillis);
            return 31 * h + N.hashCode(deduplicate);
        }

        @SuppressFBWarnings
        @Override
        public boolean equals(final Object obj) {
            if (this == obj) {
                return true;
            }

            if (obj instanceof SubIdentifier other) {
                return instance == other.instance && method.equals(other.method) && parameterType == other.parameterType && N.equals(eventId, other.eventId)
                        && threadMode == other.threadMode && strictEventType == other.strictEventType && sticky == other.sticky
                        && intervalMillis == other.intervalMillis && deduplicate == other.deduplicate;
            }

            return false;
        }

        @Override
        public String toString() {
            return "{obj=" + diagnosticString(instance) + ", method=" + N.toString(method) + ", parameterType=" + N.toString(parameterType) + ", eventId="
                    + N.toString(eventId) + ", threadMode=" + N.toString(threadMode) + ", strictEventType=" + N.toString(strictEventType) + ", sticky="
                    + N.toString(sticky) + ", interval=" + intervalMillis + ", deduplicate=" + deduplicate + "}";
        }

    }
}
