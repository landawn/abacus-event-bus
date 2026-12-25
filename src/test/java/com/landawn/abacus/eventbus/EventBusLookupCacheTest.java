package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.eventbus.StringSubscriberFixtures.MixedIds;
import com.landawn.abacus.eventbus.StringSubscriberFixtures.StickyStringSubscriber;
import com.landawn.abacus.eventbus.StringSubscriberFixtures.StringSubscriber;

@Tag("unit")
@Timeout(30)
public class EventBusLookupCacheTest extends TestBase {

    @Test
    void hasSubscribers_whenCheckingOneId_tracksTypeMatchesAndRegistrationChanges() throws Exception {
        EventBus bus = EventBus.create();
        class Listener {
            @Subscribe(strictEventType = true, eventId = "orders")
            public void number(Number event) {
            }

            @Subscribe
            public void code(int event) {
            }
        }
        Listener listener = new Listener();
        assertThrows(IllegalArgumentException.class, () -> bus.hasSubscribers("orders", null));
        assertFalse(bus.hasSubscribers("absent", Integer.class));
        assertTrue(eventIdIndex(bus).isEmpty());

        bus.register(listener);
        assertTrue(bus.hasSubscribers(null, int.class));
        assertTrue(bus.hasSubscribers("", Integer.class));
        assertFalse(bus.hasSubscribers(null, Number.class));
        assertTrue(bus.hasSubscribers("orders", Number.class));
        assertFalse(bus.hasSubscribers("orders", Integer.class));
        assertFalse(bus.hasSubscribers("ORDERS", Number.class));

        bus.register(listener, "new");
        assertTrue(bus.hasAnySubscribers(Integer.class));
        assertFalse(bus.hasSubscribers(Integer.class));
        assertFalse(bus.hasSubscribers(null, Integer.class));
        assertFalse(bus.hasSubscribers("orders", Number.class));
        assertTrue(bus.hasSubscribers("new", Integer.class));
        assertTrue(bus.hasSubscribers("new", Number.class));
        bus.unregister(listener);
        assertFalse(bus.hasSubscribers("new", Integer.class));
        assertTrue(eventIdIndex(bus).isEmpty());
    }

    @Test
    void register_whenPreviouslyAbsentIdChanges_invalidatesLookupCache() throws Exception {
        EventBus bus = EventBus.create();
        String id = "\u4e8b\u4ef6\ud83d\ude80";
        bus.post(id, "before registration");
        List<String> first = new ArrayList<>();
        List<String> second = new ArrayList<>();
        Subscriber<String> one = first::add;
        Subscriber<String> two = second::add;
        bus.register(one, id).post(id, "");
        assertEquals(List.of(""), first);
        assertEquals(1, cachedRoutes(bus).size());
        bus.register(two, id).post(id, "both");
        assertEquals(List.of("", "both"), first);
        assertEquals(List.of("both"), second);
        bus.unregister(one).post(id, "remaining");
        assertEquals(List.of("both", "remaining"), second);
        bus.unregister(two).post(id, "absent again");
        assertTrue(cachedRoutes(bus).isEmpty());
    }

    @Test
    void register_whenAnnotationIdsAreOverridden_replacesCachedChannels() throws Exception {
        EventBus bus = EventBus.create();
        MixedIds handler = new MixedIds();
        MixedIds other = new MixedIds();
        bus.register(handler);
        bus.register(other);
        assertEquals(Set.of("annotatedA", "annotatedB"), eventIdIndex(bus).keySet());
        bus.post("annotatedA", "1").post("annotatedB", "2").post("3");
        assertEquals(List.of("A:1", "B:2", "any:3"), handler.events);
        assertEquals(List.of("A:1", "B:2", "any:3"), other.events);

        // Re-registering under an explicit ID files every method under that ID and drops the annotated ones.
        bus.register(handler, "explicit");
        assertEquals(Set.of("annotatedA", "annotatedB", "explicit"), eventIdIndex(bus).keySet());
        handler.events.clear();
        other.events.clear();
        bus.post("annotatedA", "4").post("annotatedB", "5").post("explicit", "6").post("7");
        assertEquals(3, handler.events.size());
        assertTrue(handler.events.containsAll(List.of("A:6", "B:6", "any:6")));
        assertEquals(List.of("A:4", "B:5", "any:7"), other.events);

        bus.unregister(other);
        assertEquals(Set.of("explicit"), eventIdIndex(bus).keySet());
        assertFalse(cachedRoutes(bus).containsKey("annotatedA"));
        assertFalse(cachedRoutes(bus).containsKey("annotatedB"));
        other.events.clear();
        handler.events.clear();
        bus.post("annotatedA", "8").post("annotatedB", "9").post("10");
        assertTrue(handler.events.isEmpty());
        assertTrue(other.events.isEmpty());

        bus.register(handler);
        assertEquals(Set.of("annotatedA", "annotatedB"), eventIdIndex(bus).keySet());
        bus.post("explicit", "11").post("annotatedA", "12");
        assertEquals(List.of("A:12"), handler.events);

        bus.unregister(handler);
        assertTrue(eventIdIndex(bus).isEmpty());
        assertTrue(cachedRoutes(bus).isEmpty());
        assertTrue(bus.allSubscribers().isEmpty());
    }

    @ParameterizedTest(name = "eventId={0}")
    @NullAndEmptySource
    @ValueSource(strings = "cached-id")
    void register_whenLookupCacheIsWarm_invalidatesBeforeConcurrentPosts(String eventId) throws InterruptedException {
        EventBus bus = EventBus.create();
        AtomicInteger earlyDeliveries = new AtomicInteger();
        AtomicInteger lateDeliveries = new AtomicInteger();
        Object early = new Object() {
            @Subscribe
            public void on(String event) {
                earlyDeliveries.incrementAndGet();
            }
        };
        Object late = new Object() {
            @Subscribe
            public void on(String event) {
                lateDeliveries.incrementAndGet();
            }
        };
        bus.register(early, eventId).post(eventId, "warmup");
        bus.register(late, eventId);

        runConcurrently(20, () -> bus.post(eventId, "after registration"));

        assertEquals(21, earlyDeliveries.get());
        assertEquals(20, lateDeliveries.get(), "A new subscriber must be visible after cache invalidation");
    }

    @Test
    void unregister_whenSharedAndSoleHandlersAreRemoved_invalidatesOnlyAffectedEntries() throws Exception {
        EventBus bus = EventBus.create();
        List<String> received = new ArrayList<>();
        List<Subscriber<String>> subscribers = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            final int k = i;
            Subscriber<String> s = e -> received.add(k + ":" + e);
            subscribers.add(s);
            bus.register(s, "id" + i);
        }
        Subscriber<String> shared = e -> received.add("shared:" + e);
        bus.register(shared, "id2");
        for (int i = 0; i < 5; i++) {
            bus.post("id" + i, "p");
        }
        assertEquals(6, received.size());
        assertHaveSameElements(List.of("0:p", "1:p", "2:p", "shared:p", "3:p", "4:p"), received);
        assertEquals(5, cachedRoutes(bus).size());

        received.clear();
        bus.unregister(subscribers.get(2));
        assertEquals(Set.of("id0", "id1", "id2", "id3", "id4"), eventIdIndex(bus).keySet());
        assertFalse(cachedRoutes(bus).containsKey("id2"));
        bus.unregister(subscribers.get(4));
        assertEquals(Set.of("id0", "id1", "id2", "id3"), eventIdIndex(bus).keySet());
        assertFalse(cachedRoutes(bus).containsKey("id4"));
        for (int i = 0; i < 5; i++) {
            bus.post("id" + i, "q");
        }
        assertEquals(List.of("0:q", "1:q", "shared:q", "3:q"), received);
        assertEquals(Set.of("id0", "id1", "id2", "id3"), cachedRoutes(bus).keySet());

        // unregistering an unknown or already-removed subscriber is a no-op
        bus.unregister(subscribers.get(4));
        bus.unregister("not registered");
        received.clear();
        for (int i = 0; i < 5; i++) {
            bus.post("id" + i, "r");
        }
        assertEquals(List.of("0:r", "1:r", "shared:r", "3:r"), received);

        bus.unregister(shared);
        bus.unregister(subscribers.get(0));
        bus.unregister(subscribers.get(1));
        bus.unregister(subscribers.get(3));
        assertTrue(eventIdIndex(bus).isEmpty());
        assertTrue(cachedRoutes(bus).isEmpty());
        received.clear();
        for (int i = 0; i < 5; i++) {
            bus.post("id" + i, "s");
        }
        assertTrue(received.isEmpty());
        assertTrue(cachedRoutes(bus).isEmpty());
    }

    @Test
    void post_whenUnqualified_reusesSnapshotUntilUnqualifiedHandlersChange() throws Exception {
        EventBus bus = EventBus.create();
        MixedIds handler = new MixedIds();
        bus.register(handler).post("first");
        EventBus.SubIdentifier[] snapshot = noEventIdSnapshot(bus);
        assertEquals(1, snapshot.length);
        assertNull(snapshot[0].eventId);

        // Changes that add or remove no handler without an event ID leave the snapshot valid.
        List<String> received = new ArrayList<>();
        Subscriber<String> idOnly = received::add;
        MixedIds explicit = new MixedIds();
        bus.register(idOnly, "channel").register(explicit, "explicit").unregister(idOnly);
        assertSame(snapshot, noEventIdSnapshot(bus));
        bus.post("second");
        assertEquals(List.of("any:first", "any:second"), handler.events);
        assertTrue(explicit.events.isEmpty());
        assertTrue(received.isEmpty());

        // Re-registering the explicit subscriber without an ID adds a handler without one.
        bus.register(explicit);
        assertNull(noEventIdSnapshot(bus));
        bus.post("third");
        assertEquals(List.of("any:third"), explicit.events);
        bus.unregister(explicit);
        assertNull(noEventIdSnapshot(bus));
    }

    @Test
    void post_whenEventIdIsAbsent_doesNotRetainLookupEntry() throws Exception {
        EventBus bus = EventBus.create();
        for (int i = 0; i < 10_000; i++) {
            bus.post("\u8def\u7531\ud83d\ude80-" + i, "");
        }
        assertTrue(cachedRoutes(bus).isEmpty());
    }

    @Test
    void post_whenIdsAreNullEmptyOrSticky_preservesRoutingAcrossCacheChanges() throws Exception {
        EventBus bus = EventBus.create();
        StringSubscriber handler = new StringSubscriber();
        bus.register(handler);
        // Deliberately uncast: this compiles only while no other two-argument post overload (such as the former
        // package-private post(SubIdentifier, Object)) makes a null event ID ambiguous.
        bus.post(null, "null").post("", "").post("missing", "ignored");
        assertEquals(List.of("null", ""), handler.receivedEvents);
        assertTrue(cachedRoutes(bus).isEmpty());
        String id = "\u9ecf\u6027\ud83d\ude80";
        bus.postSticky(id, "retained");
        assertTrue(cachedRoutes(bus).isEmpty());
        StickyStringSubscriber sticky = new StickyStringSubscriber();
        bus.register(sticky, id);
        assertEquals(List.of("retained"), sticky.receivedEvents);
        bus.post(id, "next");
        assertEquals(List.of("retained", "next"), sticky.receivedEvents);
        assertTrue(bus.removeAllStickyEvents());
        bus.unregister(sticky);
        assertTrue(cachedRoutes(bus).isEmpty());
    }

    @ParameterizedTest(name = "eventId={0}")
    @NullAndEmptySource
    @ValueSource(strings = "concurrent-id")
    void post_whenConcurrentLookupsStartCold_deliversOncePerSubscriber(String eventId) throws InterruptedException {
        EventBus bus = EventBus.create();
        AtomicInteger deliveries = new AtomicInteger();
        Object subscriber = new Object() {
            @Subscribe
            public void on(String event) {
                deliveries.incrementAndGet();
            }
        };
        bus.register(subscriber, eventId);

        runConcurrently(20, () -> bus.post(eventId, "event"));

        assertEquals(20, deliveries.get(), "Every concurrent post must deliver exactly once");
    }

    private static Map<?, ?> cachedRoutes(EventBus bus) throws Exception {
        Map<Object, EventBus.SubIdentifier[]> snapshots = new HashMap<>();
        for (var entry : eventIdIndex(bus).entrySet()) {
            EventBus.SubIdentifier[] cached = snapshot(entry.getValue());
            if (cached != null) {
                snapshots.put(entry.getKey(), cached);
            }
        }
        return snapshots;
    }

    private static EventBus.SubIdentifier[] noEventIdSnapshot(EventBus bus) throws Exception {
        return snapshot(accessibleField(EventBus.class, "unqualifiedRoute").get(bus));
    }

    private static EventBus.SubIdentifier[] snapshot(Object route) throws Exception {
        return (EventBus.SubIdentifier[]) accessibleField(route.getClass(), "snapshot").get(route);
    }

    private static Map<?, ?> eventIdIndex(EventBus bus) throws Exception {
        return (Map<?, ?>) accessibleField(EventBus.class, "routes").get(bus);
    }
}
