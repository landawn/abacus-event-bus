package com.landawn.abacus.eventbus;

import static com.landawn.abacus.eventbus.EventBusLogCapture.withLogLevel;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.TestBase;

/** Concurrent and reentrant posting while filtering and application callbacks inspect or change state. */
@Tag("unit")
@Timeout(30)
@ResourceLock("eventbus-logger")
public class EventBusDispatchConcurrencyTest extends TestBase {

    @ParameterizedTest(name = "throttle={0}")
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
        assertEquals(List.of("", "\ud83d\ude80"), handler.received);
        bus.post("\ud83d\ude80");
        assertEquals(2, handler.calls.get());
        assertEquals(List.of("", "\ud83d\ude80"), handler.received);
    }

    @Test
    void post_whenCallbacksInspectLockState_runsOutsideHandlerMonitor() throws Exception {
        EventBus bus = EventBus.create();
        DebugHandler handler = new DebugHandler();
        bus.register(handler);
        var field = accessibleField(EventBus.class, "registrations");
        handler.monitor = ((EventBus.SubIdentifier[]) ((Map<?, ?>) field.get(bus)).get(handler))[0];

        withLogLevel(Level.DEBUG, () -> {
            AtomicInteger strings = new AtomicInteger();
            AtomicInteger comparisons = new AtomicInteger();
            bus.post(new DebugEvent(bus, handler.monitor, handler.violation, strings, comparisons));
            bus.post(new DebugEvent(bus, handler.monitor, handler.violation, strings, comparisons));
            assertTrue(strings.get() > 0, "Debug formatting must be exercised");
            assertTrue(comparisons.get() > 0);
            assertFalse(handler.violation.get(), "Application callbacks must not hold the filtering monitor");
            assertEquals(2, handler.calls, "Formatting reentry must see the event already reserved");
        });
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
        final List<String> received = new ArrayList<>();
        final AtomicBoolean first = new AtomicBoolean(true);

        ReentrantHandler(EventBus bus) {
            this.bus = bus;
        }

        @Subscribe(deduplicate = true)
        public void on(String event) {
            calls.incrementAndGet();
            received.add(event);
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
}
