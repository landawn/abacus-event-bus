package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.TestBase;

@Tag("unit")
@Timeout(30)
@ResourceLock("eventbus-logger")
public class EventBusConcurrencyTest extends TestBase {

    @Test
    void unregister_whenRegistrationHoldsRegistryLock_removesAllHandlersAfterRegistration() throws Exception {
        EventBus bus = EventBus.create();
        RegistrationSubscriber subscriber = new RegistrationSubscriber();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread unregistering = Thread.ofPlatform().daemon().unstarted(() -> {
            try {
                bus.unregister(subscriber);
            } catch (Throwable e) {
                failure.set(e);
            }
        });

        try {
            synchronized (registryLock(bus)) {
                unregistering.start();
                awaitBlocked(unregistering);
                bus.register(subscriber, "concurrent");
                assertEquals(List.of(subscriber), bus.allSubscribers());
                assertEquals(List.of(subscriber), bus.subscribers("concurrent", String.class));
            }
        } finally {
            unregistering.join(5000);
        }

        assertFalse(unregistering.isAlive());
        assertNull(failure.get());
        assertTrue(bus.allSubscribers().isEmpty());
        assertTrue(bus.subscribers("concurrent", String.class).isEmpty());
        bus.post("concurrent", "after removal");
        assertNull(subscriber.lastEvent);
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void unregister_whenRouteDisappears_countAndAllHandlerQueryReflectRemoval(boolean multipleHandlers) throws InterruptedException {
        Object subscriber = multipleHandlers ? new RegistrationSubscriber() {
            @Subscribe
            public void second(String event) {
            }
        } : new RegistrationSubscriber();
        EventBus[] buses = new EventBus[1_000];
        for (int i = 0; i < buses.length; i++) {
            EventBus bus = EventBus.create().register(subscriber, "id");
            buses[i] = bus;
            assertTrue(bus.hasSubscribers("id", String.class));
            assertTrue(bus.hasAnySubscribers(String.class));
        }

        // Once a reader sees the only route disappear, a later query cannot still see the old registration.
        runConcurrently(() -> {
            for (EventBus bus : buses) {
                bus.unregister(subscriber);
            }
        }, () -> {
            for (EventBus bus : buses) {
                while (bus.hasSubscribers("id", String.class)) {
                    assertFalse(Thread.currentThread().isInterrupted());
                    Thread.onSpinWait();
                }
                assertEquals(0, bus.countOfSubscribers());
                assertFalse(bus.hasAnySubscribers(String.class));
            }
        });
    }

    @Test
    void removeAllStickyEvents_whenUnqualifiedEventsDisappear_namedSnapshotsAreAlsoCleared() throws InterruptedException {
        EventBus bus = EventBus.create().postSticky("retained").postSticky("status", "retained");
        for (int i = 0; i < 1_000; i++) {
            bus.postSticky("channel-" + i, i);
        }

        // Warm snapshots can be read without taking the registry lock held by the clearing thread.
        assertEquals(List.of("retained"), bus.stickyEvents(String.class));
        assertEquals(List.of("retained"), bus.stickyEvents("status", String.class));
        AtomicBoolean reading = new AtomicBoolean();
        runConcurrently(() -> {
            while (!reading.get()) {
                assertFalse(Thread.currentThread().isInterrupted());
                Thread.onSpinWait();
            }
            assertTrue(bus.removeAllStickyEvents());
        }, () -> {
            reading.set(true);
            while (!bus.stickyEvents(String.class).isEmpty()) {
                assertFalse(Thread.currentThread().isInterrupted());
                Thread.onSpinWait();
            }
            assertTrue(bus.stickyEvents("status", String.class).isEmpty());
        });
    }

    @Test
    void register_whenWaitingToUpdateRoutes_keepsQueriesAndPostsConsistent() throws Exception {
        EventBus bus = EventBus.create();
        RegistrationSubscriber subscriber = new RegistrationSubscriber();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread registering = Thread.ofPlatform().daemon().unstarted(() -> {
            try {
                bus.register(subscriber, "concurrent");
            } catch (Throwable e) {
                failure.set(e);
            }
        });

        try {
            synchronized (registryLock(bus)) {
                registering.start();
                awaitBlocked(registering);
                // A split update previously exposed the subscriber to registry queries before
                // the ID index could route a post to it.
                assertTrue(bus.allSubscribers().isEmpty());
                assertEquals(0, bus.countOfSubscribers());
                assertFalse(bus.hasSubscribers(String.class));
                assertTrue(bus.subscribers("concurrent", String.class).isEmpty());
                bus.post("concurrent", "during registration");
            }
        } finally {
            registering.join(5000);
        }

        assertFalse(registering.isAlive());
        assertNull(failure.get());
        assertNull(subscriber.lastEvent);
        assertEquals(List.of(subscriber), bus.allSubscribers());
        assertEquals(List.of(subscriber), bus.subscribers("concurrent", String.class));
        bus.post("concurrent", "after registration");
        assertEquals("after registration", subscriber.lastEvent);
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void post_whenColdRouteChangesWhileWaiting_resolvesCurrentHandlers(boolean replace) throws Exception {
        EventBus bus = EventBus.create();
        RegistrationSubscriber original = new RegistrationSubscriber();
        RegistrationSubscriber replacement = new RegistrationSubscriber();
        bus.register(original, "cold");
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread posting = Thread.ofPlatform().daemon().unstarted(() -> {
            try {
                bus.post("cold", "payload");
            } catch (Throwable e) {
                failure.set(e);
            }
        });

        try {
            synchronized (registryLock(bus)) {
                posting.start();
                awaitBlocked(posting);
                bus.unregister(original);
                if (replace) {
                    bus.register(replacement, "cold");
                }
            }
        } finally {
            posting.join(5000);
        }

        assertFalse(posting.isAlive());
        assertNull(failure.get());
        assertNull(original.lastEvent);
        assertEquals(replace ? "payload" : null, replacement.lastEvent);
    }

    private static Object registryLock(EventBus bus) throws ReflectiveOperationException {
        var field = EventBus.class.getDeclaredField("registryLock");
        field.setAccessible(true);
        return field.get(bus);
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void post_whenCallbacksCrossPostSuppressedEvents_completesWithoutDeadlock(boolean throttle) throws Exception {
        EventBus bus = EventBus.create();
        CrossPosting handler = throttle ? new ThrottledCrossPosting(bus) : new DeduplicatedCrossPosting(bus);
        bus.register(handler);
        runConcurrently(() -> bus.post(handler.a), () -> bus.post(handler.b));
        assertEquals(2, handler.calls.get());
        assertFalse(handler.coordinationFailed.get(), "Both handlers must enter concurrently");
    }

    @Test
    void post_whenEqualityCallbacksCrossPost_releasesHandlerMonitors() throws Exception {
        EventBus bus = EventBus.create();
        EqualityHandlers handler = new EqualityHandlers();
        bus.register(handler);
        EA a = new EA("");
        EB b = new EB("\u4e8b\u4ef6\ud83d\ude80");
        bus.post(a).post(b);
        CountDownLatch comparing = new CountDownLatch(2);
        CountDownLatch posted = new CountDownLatch(2);
        // Deduplication calls equals on the incoming event. Each comparison posts the other
        // handler's previous event, which must be suppressed without taking both locks.
        EA nextA = new EA("next");
        EB nextB = new EB("next");
        nextA.onCompare = () -> compareAndPost(comparing, posted, bus, b);
        nextB.onCompare = () -> compareAndPost(comparing, posted, bus, a);
        runConcurrently(() -> bus.post(nextA), () -> bus.post(nextB));
        assertEquals(0, posted.getCount(), "Both comparisons must have cross-posted");
        assertEquals(4, handler.calls.get());
    }

    @Test
    void post_whenEqualityReenters_revalidatesLatestReservation() {
        EventBus bus = EventBus.create();
        EqualityCollector handler = new EqualityCollector();
        bus.register(handler);
        EqualityEvent first = new EqualityEvent("");
        EqualityEvent next = new EqualityEvent("\u4e8b\u4ef6\ud83d\ude80");
        bus.post(first);
        next.onCompare = () -> bus.post(next);
        bus.post(next);
        assertNull(next.onCompare, "The comparison must have posted the same event reentrantly");
        assertEquals(List.of(first, next), handler.events);
    }

    @Test
    void post_whenEqualEventsRace_reservesDeliveryOnce() throws InterruptedException {
        EventBus bus = EventBus.create();
        StringCollector handler = new StringCollector();
        bus.register(handler);
        // Distinct instances ensure deduplication uses equality, not identity.
        runConcurrently(12, () -> bus.post(new String("\u4e8b\u4ef6\ud83d\ude80")));

        assertEquals(List.of("\u4e8b\u4ef6\ud83d\ude80"), handler.events);
        assertThrows(IllegalArgumentException.class, () -> bus.post((Object) null));
        bus.post("").post("");
        assertEquals(List.of("\u4e8b\u4ef6\ud83d\ude80", ""), handler.events);
    }

    @Test
    void post_whenCallbackReentersAndFails_preservesReservedState() {
        EventBus bus = EventBus.create();
        ReentrantHandler handler = new ReentrantHandler(bus);
        bus.register(handler);
        assertDoesNotThrow(() -> bus.post(""));
        assertEquals(2, handler.calls.get());
        bus.post("\ud83d\ude80");
        assertEquals(2, handler.calls.get());
    }

    @Test
    void post_whenCallbacksInspectLockState_runsOutsideHandlerMonitor() throws Exception {
        EventBus bus = EventBus.create();
        DebugHandler handler = new DebugHandler();
        bus.register(handler);
        var field = EventBus.class.getDeclaredField("registrations");
        field.setAccessible(true);
        handler.monitor = ((EventBus.SubIdentifier[]) ((Map<?, ?>) field.get(bus)).get(handler))[0];
        String name = EventBus.class.getName();
        var context = (org.apache.logging.log4j.core.LoggerContext) org.apache.logging.log4j.LogManager.getContext(false);
        var config = context.getConfiguration();
        var old = config.getLoggers().get(name);
        config.removeLogger(name);
        config.addLogger(name, new org.apache.logging.log4j.core.config.LoggerConfig(name, org.apache.logging.log4j.Level.DEBUG, false));
        context.updateLoggers();
        try {
            AtomicInteger strings = new AtomicInteger();
            AtomicInteger comparisons = new AtomicInteger();
            bus.post(new DebugEvent(bus, handler.monitor, handler.violation, strings, comparisons));
            bus.post(new DebugEvent(bus, handler.monitor, handler.violation, strings, comparisons));
            assertTrue(strings.get() > 0, "Debug formatting must be exercised");
            assertTrue(comparisons.get() > 0);
            assertFalse(handler.violation.get(), "Application callbacks must not hold the filtering monitor");
            assertEquals(2, handler.calls, "Formatting reentry must see the event already reserved");
        } finally {
            config.removeLogger(name);
            if (old != null) {
                config.addLogger(name, old);
            }
            context.updateLoggers();
        }
    }

    @Test
    void postSticky_whenRegistrationRaces_deliversRetainedEventExactlyOnce() throws InterruptedException {
        for (int attempt = 0; attempt < 30; attempt++) {
            EventBus bus = EventBus.create();
            List<String> received = Collections.synchronizedList(new ArrayList<>());
            Object subscriber = new Object() {
                @Subscribe(sticky = true)
                public void onEvent(String event) {
                    received.add(event);
                }
            };

            runConcurrently(() -> bus.register(subscriber, "race"), () -> bus.postSticky("race", "retained"));

            assertEquals(List.of("retained"), received, "Sticky registration race " + attempt);
        }
    }

    public static class A {
    }

    public static class B {
    }

    public static class CrossPosting {
        final EventBus bus;
        final A a = new A();
        final B b = new B();
        final CountDownLatch entered = new CountDownLatch(2);
        final AtomicInteger calls = new AtomicInteger();
        final AtomicBoolean coordinationFailed = new AtomicBoolean();

        CrossPosting(EventBus bus) {
            this.bus = bus;
        }

        void accept(Object opposite) throws InterruptedException {
            calls.incrementAndGet();
            entered.countDown();
            if (!entered.await(5, TimeUnit.SECONDS)) {
                coordinationFailed.set(true);
                return;
            }
            bus.post(opposite);
        }
    }

    public static class DeduplicatedCrossPosting extends CrossPosting {
        DeduplicatedCrossPosting(EventBus bus) {
            super(bus);
        }

        @Subscribe(deduplicate = true)
        public void a(A event) throws InterruptedException {
            accept(b);
        }

        @Subscribe(deduplicate = true)
        public void b(B event) throws InterruptedException {
            accept(a);
        }
    }

    public static class ThrottledCrossPosting extends CrossPosting {
        ThrottledCrossPosting(EventBus bus) {
            super(bus);
        }

        @Subscribe(intervalMillis = Long.MAX_VALUE)
        public void a(A event) throws InterruptedException {
            accept(b);
        }

        @Subscribe(intervalMillis = Long.MAX_VALUE)
        public void b(B event) throws InterruptedException {
            accept(a);
        }
    }

    public static class EqualityEvent {
        final String value;
        Runnable onCompare;

        EqualityEvent(String value) {
            this.value = value;
        }

        @Override
        public boolean equals(Object other) {
            if (onCompare != null) {
                Runnable callback = onCompare;
                onCompare = null;
                callback.run();
            }
            return other instanceof EqualityEvent event && getClass() == other.getClass() && value.equals(event.value);
        }

        @Override
        public int hashCode() {
            return value.hashCode();
        }

        @Override
        public String toString() {
            return value;
        }
    }

    public static class EA extends EqualityEvent {
        EA(String value) {
            super(value);
        }
    }

    public static class EB extends EqualityEvent {
        EB(String value) {
            super(value);
        }
    }

    public static class EqualityHandlers {
        final AtomicInteger calls = new AtomicInteger();

        @Subscribe(deduplicate = true)
        public void a(EA event) {
            calls.incrementAndGet();
        }

        @Subscribe(deduplicate = true)
        public void b(EB event) {
            calls.incrementAndGet();
        }
    }

    public static class EqualityCollector {
        final List<EqualityEvent> events = new ArrayList<>();

        @Subscribe(deduplicate = true)
        public void on(EqualityEvent event) {
            events.add(event);
        }
    }

    public static class StringCollector {
        final List<String> events = Collections.synchronizedList(new ArrayList<>());

        @Subscribe(deduplicate = true)
        public void on(String event) {
            events.add(event);
        }
    }

    public static class ReentrantHandler {
        final EventBus bus;
        final AtomicInteger calls = new AtomicInteger();
        final AtomicBoolean first = new AtomicBoolean(true);

        ReentrantHandler(EventBus bus) {
            this.bus = bus;
        }

        @Subscribe(deduplicate = true)
        public void on(String event) {
            calls.incrementAndGet();
            bus.post(event);
            if (first.getAndSet(false)) {
                bus.post("\ud83d\ude80");
            }
            throw new IllegalStateException("expected subscriber failure");
        }
    }

    public static class DebugEvent {
        final EventBus bus;
        final Object monitor;
        final AtomicBoolean violation;
        final AtomicInteger strings;
        final AtomicInteger comparisons;
        final AtomicBoolean reposted = new AtomicBoolean();

        DebugEvent(EventBus bus, Object monitor, AtomicBoolean violation, AtomicInteger strings, AtomicInteger comparisons) {
            this.bus = bus;
            this.monitor = monitor;
            this.violation = violation;
            this.strings = strings;
            this.comparisons = comparisons;
        }

        @Override
        public boolean equals(Object other) {
            comparisons.incrementAndGet();
            if (Thread.holdsLock(monitor)) {
                violation.set(true);
            }
            return this == other;
        }

        @Override
        public int hashCode() {
            return System.identityHashCode(this);
        }

        @Override
        public String toString() {
            strings.incrementAndGet();
            if (Thread.holdsLock(monitor)) {
                violation.set(true);
            }
            if (reposted.compareAndSet(false, true)) {
                bus.post(this);
            }
            return "\u4e8b\u4ef6\ud83d\ude80";
        }
    }

    public static class DebugHandler {
        Object monitor;
        final AtomicBoolean violation = new AtomicBoolean();
        int calls;

        @Subscribe(deduplicate = true)
        public void on(DebugEvent event) {
            if (Thread.holdsLock(monitor)) {
                violation.set(true);
            }
            calls++;
        }
    }

    public static class RegistrationSubscriber {
        String lastEvent;

        @Subscribe
        public void onEvent(String event) {
            lastEvent = event;
        }
    }

    private static void compareAndPost(CountDownLatch comparing, CountDownLatch posted, EventBus bus, Object event) {
        comparing.countDown();
        try {
            assertTrue(comparing.await(5, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
        bus.post(event);
        posted.countDown();
        try {
            assertTrue(posted.await(5, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    @Test
    void register_whenSameInstanceIsReRegisteredUnderSameEventId_neverHidesItFromConcurrentPosts() throws Exception {
        EventBus bus = EventBus.create();
        AtomicInteger received = new AtomicInteger();
        Object subscriber = new Object() {
            @Subscribe
            public void on(final String event) {
                received.incrementAndGet();
            }
        };
        bus.register(subscriber, "id");

        AtomicBoolean stop = new AtomicBoolean();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread registrar = new Thread(() -> {
            try {
                while (!stop.get()) {
                    bus.register(subscriber, "id");
                }
            } catch (final Throwable e) {
                failure.set(e);
            }
        });
        registrar.start();

        int posts = 0;

        try {
            final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(300);

            while (System.nanoTime() < deadline) {
                bus.post("id", "event");
                posts++;
            }
        } finally {
            stop.set(true);
            registrar.join();
        }

        assertNull(failure.get());
        assertEquals(posts, received.get());
    }

    @Test
    void topLevelThreadGroup_whenCalledFromVirtualThread_skipsVirtualThreadGroup() throws Exception {
        Method topLevelThreadGroup = EventBus.class.getDeclaredMethod("topLevelThreadGroup");
        topLevelThreadGroup.setAccessible(true);
        Object fromPlatformThread = topLevelThreadGroup.invoke(null);
        AtomicReference<Object> fromVirtualThread = new AtomicReference<>();

        Thread.ofVirtual().start(() -> {
            try {
                fromVirtualThread.set(topLevelThreadGroup.invoke(null));
            } catch (final ReflectiveOperationException e) {
                fromVirtualThread.set(e);
            }
        }).join();

        assertEquals(fromPlatformThread, fromVirtualThread.get());
    }

    @Test
    void topLevelThreadGroup_whenPlatformThreadIsInVirtualThreadGroup_skipsVirtualThreadGroup() throws Exception {
        Method topLevelThreadGroup = EventBus.class.getDeclaredMethod("topLevelThreadGroup");
        topLevelThreadGroup.setAccessible(true);
        Object fromPlatformThread = topLevelThreadGroup.invoke(null);
        AtomicReference<ThreadGroup> virtualThreadGroup = new AtomicReference<>();
        Thread.ofVirtual().start(() -> virtualThreadGroup.set(Thread.currentThread().getThreadGroup())).join();
        AtomicReference<Object> fromVirtualGroupMember = new AtomicReference<>();

        // A platform thread created by a virtual thread, e.g. by Executors.defaultThreadFactory(), joins this group.
        Thread member = new Thread(virtualThreadGroup.get(), () -> {
            try {
                fromVirtualGroupMember.set(topLevelThreadGroup.invoke(null));
            } catch (final ReflectiveOperationException e) {
                fromVirtualGroupMember.set(e);
            }
        });
        member.setDaemon(true);
        member.start();
        member.join(5000);

        assertFalse(member.isAlive());
        assertEquals(fromPlatformThread, fromVirtualGroupMember.get());
    }

    @Test
    void register_whenObservingSubscriberCountConcurrently_hasConsistentSnapshots() throws InterruptedException {
        final int rounds = 2_000;
        final EventBus[] buses = new EventBus[rounds];
        for (int round = 0; round < rounds; round++) {
            buses[round] = EventBus.create();
            // Warm empty snapshots before racing registration against lock-free reads.
            assertFalse(buses[round].hasAnySubscribers(String.class));
            assertFalse(buses[round].hasSubscribers(String.class));
        }
        final Object subscriber = new Object() {
            @Subscribe
            public void on(final String event) {
            }
        };

        // Two long-lived workers meet once per round. Starting two threads per round instead made this test
        // time out on a loaded machine, and rarely had the observer running while the count was published.
        final AtomicInteger observedRounds = new AtomicInteger();
        final AtomicBoolean registrationEnded = new AtomicBoolean();
        runConcurrently(() -> {
            try {
                for (int round = 0; round < rounds; round++) {
                    while (observedRounds.get() < round) {
                        assertFalse(Thread.currentThread().isInterrupted(), "The observer never saw the previous registration");
                        Thread.yield();
                    }
                    buses[round].register(subscriber);
                }
            } finally {
                registrationEnded.set(true); // Release the observer if a registration failed.
            }
        }, () -> {
            try {
                for (int round = 0; round < rounds; round++) {
                    final EventBus bus = buses[round];
                    while (bus.countOfSubscribers() == 0) {
                        // Read the flag first: once it is set, every successful registration is already visible.
                        if (registrationEnded.get() && bus.countOfSubscribers() == 0) {
                            return; // The registering worker reports its own failure.
                        }
                        // runConcurrently interrupts its workers on timeout. Do not keep spinning in the test JVM.
                        assertFalse(Thread.currentThread().isInterrupted(), "The registration was never published");
                        Thread.onSpinWait();
                    }
                    assertTrue(bus.hasAnySubscribers(String.class), "countOfSubscribers() == 1 must never precede hasAnySubscribers()");
                    assertTrue(bus.hasSubscribers(String.class), "countOfSubscribers() == 1 must never precede hasSubscribers()");
                    observedRounds.set(round + 1);
                }
            } finally {
                observedRounds.set(rounds); // Release the registering worker if an assertion failed.
            }
        });
    }
}
