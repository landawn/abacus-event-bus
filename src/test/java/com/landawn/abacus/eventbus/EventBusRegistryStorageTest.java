package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.eventbus.EventTypeFixtures.IntegerHandler;
import com.landawn.abacus.eventbus.StringSubscriberFixtures.StringSubscriber;

@Tag("unit")
public class EventBusRegistryStorageTest extends TestBase {

    private final EventBus eventBus = EventBus.create();

    /** Unregistering a burst from a replayed callback replaces the map that the running replay looks itself up in. */
    @Test
    void register_whenReplayCompactsRegistrations_finishesItsOwnReplay() throws Exception {
        final Field registrations = accessibleField(EventBus.class, "registrations");
        final List<Subscriber<Object>> burst = registerCallbacks("burst", 128);
        final Object peakTable = registrations.get(eventBus);
        eventBus.postSticky("first").postSticky("second").postSticky("third");
        final List<String> received = new ArrayList<>();
        eventBus.register(new Object() {
            @Subscribe(sticky = true)
            public void on(final String event) {
                received.add(event);
                burst.forEach(eventBus::unregister);
            }
        });

        assertNotSame(peakTable, registrations.get(eventBus));
        assertHaveSameElements(List.of("first", "second", "third"), received);
        assertEquals(1, eventBus.countOfSubscribers());
    }

    @Test
    void register_whenBurstMovesToAnotherId_releasesPeakTableOfOldRoute() throws Exception {
        final List<StringSubscriber> burst = registerBurst("old");
        final StringSubscriber survivor = burst.removeFirst();
        final Object peakTable = routeHandlers("old");

        burst.forEach(subscriber -> eventBus.register(subscriber, "new"));

        assertNotSame(peakTable, routeHandlers("old"));
        assertEquals(List.of(survivor), eventBus.subscribers("old", String.class));
        assertEquals(burst.size(), eventBus.subscribers("new", String.class).size());
    }

    // Registration table

    @Test
    void unregister_whenOneSubscriberSurvivesBurst_releasesPeakTableAndKeepsRegistration() throws Exception {
        final Field registrations = accessibleField(EventBus.class, "registrations");
        final List<Object> received = new ArrayList<>();
        final Subscriber<Object> survivor = received::add;
        eventBus.register(survivor, "id");
        final List<Subscriber<Object>> burst = registerCallbacks("id", 1_000);
        final Object peakTable = registrations.get(eventBus);

        burst.forEach(eventBus::unregister);

        assertNotSame(peakTable, registrations.get(eventBus), "IdentityHashMap never shrinks, so the peak-sized map must be replaced");
        assertEquals(1, eventBus.countOfSubscribers());
        assertEquals(List.of(survivor), eventBus.allSubscribers());
        assertTrue(eventBus.hasAnySubscribers(String.class));
        eventBus.post("id", "event");
        assertEquals(List.of("event"), received);
        eventBus.unregister(survivor);
        assertEquals(0, eventBus.countOfSubscribers());
        assertFalse(eventBus.hasAnySubscribers(String.class));
    }

    @Test
    void unregister_whenRegistrationCompactionRunsOutOfMemory_invalidatesAllHandlersSnapshot() throws Exception {
        final List<Object> subscribers = new ArrayList<>();
        for (int i = 0; i < 64; i++) {
            final Object subscriber = i == 8 ? new IntegerHandler() : new StringSubscriber();
            subscribers.add(subscriber);
            eventBus.register(subscriber);
        }
        for (int i = 63; i > 8; i--) {
            eventBus.unregister(subscribers.get(i));
        }
        // Cache the snapshot that the next removal must invalidate.
        assertTrue(eventBus.hasAnySubscribers(Integer.class));
        replaceWithUncopyableMap(eventBus, "registrations");

        // Going from nine subscribers to eight reaches the compaction threshold.
        assertEquals("simulated", assertThrows(OutOfMemoryError.class, () -> eventBus.unregister(subscribers.get(8))).getMessage());

        assertEquals(8, eventBus.allSubscribers().size());
        assertEquals(8, eventBus.countOfSubscribers());
        assertFalse(eventBus.hasAnySubscribers(Integer.class), "The removed handler must not stay in the cached snapshot");
    }

    // Per-channel handlers and route index

    @ParameterizedTest(name = "eventId={0}")
    @ValueSource(strings = { "", "id" })
    void unregister_whenOneHandlerSurvivesBurst_releasesPeakRouteTable(final String eventId) throws Exception {
        final List<StringSubscriber> burst = registerBurst(eventId);
        final StringSubscriber survivor = burst.removeFirst();
        final Object peakTable = routeHandlers(eventId);

        burst.forEach(eventBus::unregister);

        assertNotSame(peakTable, routeHandlers(eventId), "Hash tables never shrink, so the peak-sized set must be replaced");
        assertEquals(List.of(survivor), eventBus.subscribers(eventId, String.class));
        eventBus.unregister(survivor);
        assertFalse(eventBus.hasSubscribers(eventId, String.class));
    }

    @ParameterizedTest(name = "eventId={0}")
    @ValueSource(strings = { "", "id" })
    void unregister_whenRouteCompactionRunsOutOfMemory_invalidatesRouteSnapshot(final String eventId) throws Exception {
        final List<StringSubscriber> subscribers = new ArrayList<>();
        for (int i = 0; i < 64; i++) {
            subscribers.add(new StringSubscriber());
            eventBus.register(subscribers.get(i), eventId);
        }
        for (int i = 63; i > 8; i--) {
            eventBus.unregister(subscribers.get(i));
        }
        // Cache the snapshots that the next removal must invalidate.
        assertEquals(9, eventBus.subscribers(eventId, String.class).size());
        final Object route = route(eventId);
        final Field handlers = accessibleField(route.getClass(), "handlers");
        handlers.set(route, new LinkedHashSet<Object>((Set<?>) handlers.get(route)) {
            private static final long serialVersionUID = 1L;

            @Override
            public Iterator<Object> iterator() {
                throw new OutOfMemoryError("simulated");
            }
        });

        // Going from nine handlers to eight reaches the compaction threshold.
        assertEquals("simulated", assertThrows(OutOfMemoryError.class, () -> eventBus.unregister(subscribers.get(8))).getMessage());

        assertEquals(8, eventBus.countOfSubscribers());
        assertEquals(subscribers.subList(0, 8), eventBus.subscribers(eventId, String.class));
    }

    @ParameterizedTest(name = "survivors={0}")
    @ValueSource(ints = { 0, 1 })
    void unregister_whenBurstOfEventIdsEnds_releasesPeakRouteMap(final int survivors) throws Exception {
        final Field routes = accessibleField(EventBus.class, "routes");
        final List<StringSubscriber> burst = new ArrayList<>();
        for (int i = 0; i < 1_000; i++) {
            burst.add(new StringSubscriber());
            eventBus.register(burst.get(i), "id" + i);
        }
        final Object peakTable = routes.get(eventBus);

        burst.subList(survivors, burst.size()).forEach(eventBus::unregister);

        assertNotSame(peakTable, routes.get(eventBus), "ConcurrentHashMap never shrinks, so the peak-sized map must be replaced");
        assertEquals(burst.subList(0, survivors), eventBus.subscribers("id0", String.class));
        assertFalse(eventBus.hasSubscribers("id999", String.class));
        eventBus.register(burst.get(999), "id999");
        assertEquals(List.of(burst.get(999)), eventBus.subscribers("id999", String.class));
    }

    private List<Subscriber<Object>> registerCallbacks(String eventId, int count) {
        List<Subscriber<Object>> callbacks = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            // Capture the index to create distinct lambda instances.
            final int index = i;
            Subscriber<Object> callback = event -> assertTrue(index >= 0);
            callbacks.add(callback);
            eventBus.register(callback, eventId);
        }
        return callbacks;
    }

    private List<StringSubscriber> registerBurst(final String eventId) {
        final List<StringSubscriber> burst = new ArrayList<>();
        for (int i = 0; i < 1_000; i++) {
            burst.add(new StringSubscriber());
            eventBus.register(burst.get(i), eventId);
        }
        return burst;
    }

    private Object route(final String eventId) throws Exception {
        final Method routeFor = EventBus.class.getDeclaredMethod("routeFor", String.class);
        routeFor.setAccessible(true);
        return routeFor.invoke(eventBus, eventId.isEmpty() ? null : eventId);
    }

    private Object routeHandlers(final String eventId) throws Exception {
        final Object route = route(eventId);
        final Field handlers = accessibleField(route.getClass(), "handlers");
        return handlers.get(route);
    }
}
