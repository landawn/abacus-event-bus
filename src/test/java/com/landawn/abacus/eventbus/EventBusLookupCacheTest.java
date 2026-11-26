package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.TestBase;

@Tag("unit")
public class EventBusLookupCacheTest extends TestBase {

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
        assertEquals(1, cache(bus).size());
        bus.register(two, id).post(id, "both");
        assertEquals(List.of("", "both"), first);
        assertEquals(List.of("both"), second);
        bus.unregister(one).post(id, "remaining");
        assertEquals(List.of("both", "remaining"), second);
        bus.unregister(two).post(id, "absent again");
        assertTrue(cache(bus).isEmpty());
    }

    @Test
    void post_whenHandlersHaveEventIds_cachesOnlyHandlersWithoutEventId() throws Exception {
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

    // annotation-declared event IDs, re-registration under an explicit ID, and final removal.
    @Test
    void register_whenAnnotationIdsAreOverridden_replacesCachedChannels() throws Exception {
        EventBus bus = EventBus.create();
        MixedIds handler = new MixedIds();
        MixedIds other = new MixedIds();
        bus.register(handler);
        bus.register(other);
        assertEquals(java.util.Set.of("annotatedA", "annotatedB"), eventIdIndex(bus).keySet());
        bus.post("annotatedA", "1").post("annotatedB", "2").post("3");
        assertEquals(List.of("A:1", "B:2", "any:3"), handler.events);
        assertEquals(List.of("A:1", "B:2", "any:3"), other.events);

        // Re-registering under an explicit ID files every method under that ID and drops the annotated ones.
        bus.register(handler, "explicit");
        assertEquals(java.util.Set.of("annotatedA", "annotatedB", "explicit"), eventIdIndex(bus).keySet());
        handler.events.clear();
        other.events.clear();
        bus.post("annotatedA", "4").post("annotatedB", "5").post("explicit", "6").post("7");
        assertEquals(3, handler.events.size());
        assertTrue(handler.events.containsAll(List.of("A:6", "B:6", "any:6")));
        assertEquals(List.of("A:4", "B:5", "any:7"), other.events);

        bus.unregister(other);
        assertEquals(java.util.Set.of("explicit"), eventIdIndex(bus).keySet());
        assertFalse(cache(bus).containsKey("annotatedA"));
        assertFalse(cache(bus).containsKey("annotatedB"));
        other.events.clear();
        handler.events.clear();
        bus.post("annotatedA", "8").post("annotatedB", "9").post("10");
        assertTrue(handler.events.isEmpty());
        assertTrue(other.events.isEmpty());

        bus.register(handler);
        assertEquals(java.util.Set.of("annotatedA", "annotatedB"), eventIdIndex(bus).keySet());
        bus.post("explicit", "11").post("annotatedA", "12");
        assertEquals(List.of("A:12"), handler.events);

        bus.unregister(handler);
        assertTrue(eventIdIndex(bus).isEmpty());
        assertTrue(cache(bus).isEmpty());
        assertTrue(bus.allSubscribers().isEmpty());
    }

    @ParameterizedTest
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

    // unregister touches only the event IDs of the removed identifiers; other IDs keep delivering.
    @Test
    void unregister_whenSubscriberHasMultipleIds_invalidatesOnlyAffectedEntries() throws Exception {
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
        assertEquals(List.of("0:p", "1:p", "2:p", "shared:p", "3:p", "4:p"), received);
        assertEquals(5, cache(bus).size());

        received.clear();
        bus.unregister(subscribers.get(2));
        assertEquals(java.util.Set.of("id0", "id1", "id2", "id3", "id4"), eventIdIndex(bus).keySet());
        assertFalse(cache(bus).containsKey("id2"));
        bus.unregister(subscribers.get(4));
        assertEquals(java.util.Set.of("id0", "id1", "id2", "id3"), eventIdIndex(bus).keySet());
        assertFalse(cache(bus).containsKey("id4"));
        for (int i = 0; i < 5; i++) {
            bus.post("id" + i, "q");
        }
        assertEquals(List.of("0:q", "1:q", "shared:q", "3:q"), received);
        assertEquals(java.util.Set.of("id0", "id1", "id2", "id3"), cache(bus).keySet());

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
        assertTrue(cache(bus).isEmpty());
        received.clear();
        for (int i = 0; i < 5; i++) {
            bus.post("id" + i, "s");
        }
        assertTrue(received.isEmpty());
        assertTrue(cache(bus).isEmpty());
    }

    @Test
    void post_whenEventIdIsAbsent_doesNotRetainLookupEntry() throws Exception {
        EventBus bus = EventBus.create();
        for (int i = 0; i < 10_000; i++) {
            bus.post("\u8def\u7531\ud83d\ude80-" + i, "");
        }
        assertTrue(cache(bus).isEmpty());
    }

    @Test
    void post_whenIdsAreNullEmptyOrSticky_preservesRoutingAcrossCacheChanges() throws Exception {
        EventBus bus = EventBus.create();
        Unfiltered handler = new Unfiltered();
        bus.register(handler);
        // Deliberately uncast: this compiles only while no other two-argument post overload (such as the former
        // package-private post(SubIdentifier, Object)) makes a null event ID ambiguous.
        bus.post(null, "null").post("", "").post("missing", "ignored");
        assertEquals(List.of("null", ""), handler.events);
        assertTrue(cache(bus).isEmpty());
        String id = "\u9ecf\u6027\ud83d\ude80";
        bus.postSticky(id, "retained");
        assertTrue(cache(bus).isEmpty());
        class Sticky {
            final List<String> events = new ArrayList<>();

            @Subscribe(sticky = true)
            public void on(String event) {
                events.add(event);
            }
        }
        Sticky sticky = new Sticky();
        bus.register(sticky, id);
        assertEquals(List.of("retained"), sticky.events);
        bus.post(id, "next");
        assertEquals(List.of("retained", "next"), sticky.events);
        assertTrue(bus.removeAllStickyEvents());
        bus.unregister(sticky);
        assertTrue(cache(bus).isEmpty());
        assertThrows(IllegalArgumentException.class, () -> bus.post(id, null));
    }

    @ParameterizedTest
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

    public static class Unfiltered {
        final List<String> events = new ArrayList<>();

        @Subscribe
        public void on(String event) {
            events.add(event);
        }
    }

    public static class MixedIds {
        final List<String> events = new ArrayList<>();

        @Subscribe(eventId = "annotatedA")
        public void onA(String event) {
            events.add("A:" + event);
        }

        @Subscribe(eventId = "annotatedB")
        public void onB(String event) {
            events.add("B:" + event);
        }

        @Subscribe
        public void onAny(String event) {
            events.add("any:" + event);
        }
    }

    /**
     * Regression test: answering from the no-event-ID and event-ID delivery snapshots one after the other returned
     * {@code false} when a handler without an ID registered after the first read and an event-ID handler unregistered
     * before the second, although a matching handler was registered throughout. The writer below keeps at least one
     * {@code String} handler registered at every instant, so {@code hasSubscribers} must never answer {@code false}.
     * The race is probabilistic; many handoffs make the old interleaving likely.
     */
    @Test
    @Timeout(60)
    void hasSubscribers_whenMatchingHandlersHandOffAcrossEventIds_neverReportsNone() throws Exception {
        EventBus bus = EventBus.create();
        Subscriber<String> named = new Subscriber<>() {
            @Override
            public void on(String event) {
            }
        };
        Unfiltered unnamed = new Unfiltered();
        bus.register(named, "named");

        AtomicBoolean done = new AtomicBoolean();
        AtomicInteger falseAnswers = new AtomicInteger();
        AtomicInteger queries = new AtomicInteger();
        // An exception escaping a plain Thread is only printed, and join() still returns normally, so the reader
        // hands any failure back to be rethrown below (as TestBase.runConcurrently does).
        AtomicReference<Throwable> readerFailure = new AtomicReference<>();
        Thread reader = new Thread(() -> {
            try {
                while (!done.get()) {
                    if (!bus.hasSubscribers(String.class)) {
                        falseAnswers.incrementAndGet();
                    }
                    queries.incrementAndGet();
                }
            } catch (Throwable e) {
                readerFailure.set(e);
            }
        });
        reader.start();
        try {
            for (int i = 0; i < 50_000; i++) {
                // Register the replacement before removing the current handler, in both directions.
                bus.register(unnamed).unregister(named);
                bus.register(named, "named").unregister(unnamed);
            }
        } finally {
            done.set(true);
            reader.join();
        }

        if (readerFailure.get() != null) {
            fail("hasSubscribers failed on the reader thread", readerFailure.get());
        }
        assertTrue(queries.get() > 0);
        assertEquals(0, falseAnswers.get(), "a matching handler was registered throughout every query");
    }

    @Test
    void hasSubscribers_whenOnlyEventIdHandlersMatch_tracksRegistryMembership() {
        EventBus bus = EventBus.create();
        Subscriber<Integer> numbers = new Subscriber<>() {
            @Override
            public void on(Integer event) {
            }
        };
        assertFalse(bus.hasSubscribers(Integer.class));

        bus.register(numbers, "first");
        assertTrue(bus.hasSubscribers(Integer.class));
        assertFalse(bus.hasSubscribers(Number.class), "a handler for a subtype does not accept its supertype");

        // Re-registering under another ID replaces the registration. hasSubscribers ignores event IDs, so it stays
        // true; the ID-aware query checks that the handler actually moved.
        bus.register(numbers, "second");
        assertTrue(bus.hasSubscribers(Integer.class));
        assertTrue(bus.subscribers("first", Integer.class).isEmpty(), "the old event ID no longer has the handler");
        assertEquals(List.of(numbers), bus.subscribers("second", Integer.class));
        bus.unregister(numbers);
        assertFalse(bus.hasSubscribers(Integer.class));
    }

    @Test
    void register_whenClassMetadataIsCached_sharesAnUnmodifiableHandlerList() throws Exception {
        EventBus.create().register(new MixedIds());
        var field = EventBus.class.getDeclaredField("classMetaSubMap");
        field.setAccessible(true);
        List<?> handlers = (List<?>) ((ClassValue<?>) field.get(null)).get(MixedIds.class);

        assertEquals(3, handlers.size());
        assertThrows(UnsupportedOperationException.class, handlers::clear, "the per-class cache is shared by every bus");
    }

    private static Map<?, ?> cache(EventBus bus) throws Exception {
        var field = EventBus.class.getDeclaredField("listOfEventIdSubMap");
        field.setAccessible(true);
        return (Map<?, ?>) field.get(bus);
    }

    private static EventBus.SubIdentifier[] noEventIdSnapshot(EventBus bus) throws Exception {
        var field = EventBus.class.getDeclaredField("noEventIdSubs");
        field.setAccessible(true);
        return (EventBus.SubIdentifier[]) field.get(bus);
    }

    private static Map<?, ?> eventIdIndex(EventBus bus) throws Exception {
        var field = EventBus.class.getDeclaredField("registeredEventIdSubMap");
        field.setAccessible(true);
        return (Map<?, ?>) field.get(bus);
    }
}
