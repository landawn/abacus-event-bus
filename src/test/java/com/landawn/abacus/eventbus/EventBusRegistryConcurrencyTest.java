package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.eventbus.StringSubscriberFixtures.StringSubscriber;

/** Verifies {@code registryLock}-guarded registry and sticky-channel concurrency. */
@Tag("unit")
@Timeout(30)
public class EventBusRegistryConcurrencyTest extends TestBase {

    @Test
    void hasAnySubscribers_whenAnotherReaderRebuildsSnapshotWhileWaiting_usesLatestRegistration() throws Exception {
        RegistrationSubscriber subscriber = new RegistrationSubscriber();
        EventBus bus = EventBus.create().register(subscriber, "text");

        boolean found = whileWaitingForRegistry(bus, () -> bus.hasAnySubscribers(String.class), () -> {
            bus.unregister(subscriber).register(new Object() {
                @Subscribe
                public void on(Integer event) {
                }
            });
            assertTrue(bus.hasAnySubscribers(Integer.class));
        });

        assertFalse(found);
        assertEquals(1, bus.countOfSubscribers());
    }

    @Test
    void hasAnySubscribers_whenMatchingHandlersHandOffAcrossEventIds_neverReportsNone() throws Exception {
        EventBus bus = EventBus.create();
        Subscriber<String> named = new Subscriber<>() {
            @Override
            public void on(String event) {
            }
        };
        StringSubscriber unnamed = new StringSubscriber();
        bus.register(named, "named");

        // At least one handler is always registered. Reading two separate channel snapshots
        // can miss both during the handoff. Only synchronize between batches to keep that race.
        CyclicBarrier startBatch = new CyclicBarrier(2);
        Runnable handoff = () -> {
            bus.register(unnamed).unregister(named);
            bus.register(named, "named").unregister(unnamed);
        };
        Runnable query = () -> assertTrue(bus.hasAnySubscribers(String.class), "A matching handler was registered throughout");
        runConcurrently(() -> runBatches(startBatch, handoff), () -> runBatches(startBatch, query));
    }

    @Test
    void register_whenWaitingToUpdateRoutes_keepsQueriesAndPostsConsistent() throws Exception {
        EventBus bus = EventBus.create();
        RegistrationSubscriber subscriber = new RegistrationSubscriber();

        whileWaitingForRegistry(bus, () -> bus.register(subscriber, "concurrent"), () -> {
            // A split update previously exposed the subscriber to registry queries before
            // the ID index could route a post to it.
            assertTrue(bus.allSubscribers().isEmpty());
            assertEquals(0, bus.countOfSubscribers());
            assertFalse(bus.hasSubscribers(String.class));
            assertTrue(bus.subscribers("concurrent", String.class).isEmpty());
            bus.post("concurrent", "during registration");
        });

        assertNull(subscriber.lastEvent);
        assertEquals(List.of(subscriber), bus.allSubscribers());
        assertEquals(List.of(subscriber), bus.subscribers("concurrent", String.class));
        bus.post("concurrent", "after registration");
        assertEquals("after registration", subscriber.lastEvent);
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

        CountDownLatch started = new CountDownLatch(1);
        AtomicBoolean stop = new AtomicBoolean();
        AtomicInteger reregistrations = new AtomicInteger();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread registrar = new Thread(() -> {
            started.countDown();
            try {
                while (!stop.get()) {
                    bus.register(subscriber, "id");
                    reregistrations.incrementAndGet();
                }
            } catch (final Throwable e) {
                failure.set(e);
            }
        });
        registrar.setDaemon(true);
        registrar.start();

        int posts = 0;

        try {
            assertTrue(started.await(5, TimeUnit.SECONDS), "Registrar did not start");
            final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(300);

            while ((System.nanoTime() < deadline || reregistrations.get() == 0) && failure.get() == null) {
                bus.post("id", "event");
                posts++;
            }
        } finally {
            stop.set(true);
            registrar.join(5000);
            assertFalse(registrar.isAlive(), "Registrar did not stop");
        }

        assertNull(failure.get());
        assertTrue(reregistrations.get() > 0, "Expected concurrent re-registrations");
        assertTrue(posts > 0, "Expected concurrent posts");
        assertEquals(posts, received.get());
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

    @Test
    void unregister_whenRegistrationHoldsRegistryLock_removesAllHandlersAfterRegistration() throws Exception {
        EventBus bus = EventBus.create();
        RegistrationSubscriber subscriber = new RegistrationSubscriber();

        whileWaitingForRegistry(bus, () -> bus.unregister(subscriber), () -> {
            bus.register(subscriber, "concurrent");
            assertEquals(List.of(subscriber), bus.allSubscribers());
            assertEquals(List.of(subscriber), bus.subscribers("concurrent", String.class));
        });

        assertTrue(bus.allSubscribers().isEmpty());
        assertTrue(bus.subscribers("concurrent", String.class).isEmpty());
        bus.post("concurrent", "after removal");
        assertNull(subscriber.lastEvent);
    }

    @ParameterizedTest(name = "multipleHandlers={0}")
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

    @ParameterizedTest(name = "replace={0}")
    @ValueSource(booleans = { false, true })
    void post_whenColdRouteChangesWhileWaiting_resolvesCurrentHandlers(boolean replace) throws Exception {
        EventBus bus = EventBus.create();
        RegistrationSubscriber original = new RegistrationSubscriber();
        RegistrationSubscriber replacement = new RegistrationSubscriber();
        bus.register(original, "cold");

        whileWaitingForRegistry(bus, () -> bus.post("cold", "payload"), () -> {
            bus.unregister(original);
            if (replace) {
                bus.register(replacement, "cold");
            }
        });

        assertNull(original.lastEvent);
        assertEquals(replace ? "payload" : null, replacement.lastEvent);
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

    @ParameterizedTest(name = "byType={0}")
    @ValueSource(booleans = { false, true })
    void removeStickyEvent_whenChannelDisappearsWhileWaiting_reportsNoRemoval(boolean byType) throws Exception {
        String event = "retained";
        EventBus bus = EventBus.create().postSticky("id", event).postSticky("other", event);
        Callable<Boolean> remove = byType ? () -> bus.removeStickyEvents("id", String.class) : () -> bus.removeStickyEvent("id", event);

        assertFalse(whileWaitingForRegistry(bus, remove, () -> assertTrue(bus.removeStickyEvent("id", event))));
        assertEquals(List.of(event), bus.stickyEvents("other", String.class));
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
    void stickyEvents_whenChannelDisappearsWhileWaiting_doesNotReadDetachedChannel() throws Exception {
        EventBus bus = EventBus.create().postSticky("id", "old");

        List<String> events = whileWaitingForRegistry(bus, () -> bus.stickyEvents("id", String.class), () -> assertTrue(bus.removeAllStickyEvents()));

        assertEquals(List.of(), events);
    }

    public static class RegistrationSubscriber {
        String lastEvent;

        @Subscribe
        public void onEvent(String event) {
            lastEvent = event;
        }
    }

    private static void runBatches(CyclicBarrier startBatch, Runnable operation) {
        for (int batch = 0; batch < 50; batch++) {
            try {
                startBatch.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            } catch (BrokenBarrierException | TimeoutException e) {
                throw new AssertionError("The other worker did not reach the next batch", e);
            }
            for (int i = 0; i < 1_000; i++) {
                operation.run();
            }
        }
    }

    private static Object registryLock(EventBus bus) throws ReflectiveOperationException {
        return accessibleField(EventBus.class, "registryLock").get(bus);
    }

    // Keep the registry locked until the worker has reached its critical section. Always
    // join it after releasing the lock, even if an assertion in the test thread fails.
    private static <T> T whileWaitingForRegistry(EventBus bus, Callable<T> operation, Runnable whileBlocked) throws Exception {
        FutureTask<T> result = new FutureTask<>(operation);
        Thread worker = Thread.ofPlatform().daemon().unstarted(result);
        try {
            synchronized (registryLock(bus)) {
                worker.start();
                awaitBlocked(worker);
                whileBlocked.run();
            }
        } finally {
            worker.join(5000);
        }
        assertFalse(worker.isAlive(), "The registry operation did not finish");
        return result.get(5, TimeUnit.SECONDS); // Propagate worker failures to JUnit.
    }
}
