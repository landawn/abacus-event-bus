package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.eventbus.StringSubscriberFixtures.StringSubscriber;

/** Type matching shared by subscriber queries, sticky queries and removal by type. */
@Tag("unit")
public class EventBusQueryTypeContractTest extends TestBase {

    private final EventBus eventBus = EventBus.create();

    @Test
    void subscriberQueries_whenTypeIsPrimitive_matchHandlersByBoxedType() {
        Object intHandler = new Object() {
            @Subscribe
            public void onInt(int value) {
            }
        };
        Object numberHandler = new Object() {
            @Subscribe(eventId = "numbers")
            public void onNumber(Number value) {
            }
        };
        Object strictInt = new Object() {
            @Subscribe(eventId = "strict", strictEventType = true)
            public void onInt(int value) {
            }
        };
        eventBus.register(intHandler).register(numberHandler).register(strictInt);

        assertTrue(eventBus.hasSubscribers(int.class));
        assertTrue(eventBus.hasSubscribers("numbers", int.class));
        assertTrue(eventBus.hasSubscribers("strict", int.class));
        assertTrue(eventBus.hasAnySubscribers(int.class));
        assertEquals(List.of(intHandler), eventBus.subscribers(int.class));
        assertEquals(List.of(numberHandler), eventBus.subscribers("numbers", int.class));
        assertEquals(List.of(strictInt), eventBus.subscribers("strict", int.class));
        assertFalse(eventBus.hasSubscribers(boolean.class));
        assertFalse(eventBus.hasAnySubscribers(boolean.class));
    }

    @Test
    void queries_whenGivenArraysOrVoid_preserveArrayTypesAndExcludeVoid() {
        List<int[]> received = new ArrayList<>();
        eventBus.register(new Object() {
            @Subscribe
            public void on(int[] event) {
                received.add(event);
            }
        });
        int[] primitive = { 1 };
        Integer[] boxed = { 2 };
        eventBus.postSticky(primitive).postSticky(boxed);

        assertEquals(1, received.size());
        assertSame(primitive, received.getFirst());
        assertSame(primitive, eventBus.stickyEvents(int[].class).getFirst());
        assertSame(boxed, eventBus.stickyEvents(Integer[].class).getFirst());
        assertTrue(eventBus.hasSubscribers(null, int[].class));
        assertFalse(eventBus.hasSubscribers("", Integer[].class));
        assertFalse(eventBus.hasSubscribers(Integer[].class));

        eventBus.register((Subscriber<Object>) event -> {
        }, "all");
        assertTrue(eventBus.hasAnySubscribers(Void.class));
        assertTrue(eventBus.hasSubscribers("all", Void.class));
        assertFalse(eventBus.hasSubscribers(Void.class));
        assertFalse(eventBus.hasAnySubscribers(void.class));
        assertFalse(eventBus.hasSubscribers(void.class));
        assertFalse(eventBus.hasSubscribers("all", void.class));
        assertTrue(eventBus.subscribers(void.class).isEmpty());
        assertTrue(eventBus.subscribers("all", void.class).isEmpty());
        assertTrue(eventBus.stickyEvents(void.class).isEmpty());
        assertTrue(eventBus.stickyEvents("all", void.class).isEmpty());
        assertFalse(eventBus.removeStickyEvents(void.class));
        assertFalse(eventBus.removeStickyEvents("all", void.class));
        assertTrue(eventBus.removeStickyEvents(int[].class));
        assertTrue(eventBus.stickyEvents(int[].class).isEmpty());
        assertSame(boxed, eventBus.stickyEvents(Integer[].class).getFirst());
    }

    @ParameterizedTest(name = "populated={0}")
    @ValueSource(booleans = { false, true })
    void subscriberQueries_whenTypeIsNull_rejectRegardlessOfRegistryContents(boolean populated) {
        if (populated) {
            eventBus.register(new StringSubscriber()).register(new StringSubscriber(), "id");
        }

        assertRejectsNullEventType(() -> eventBus.subscribers((Class<?>) null));
        assertRejectsNullEventType(() -> eventBus.subscribers("id", null));
        assertRejectsNullEventType(() -> eventBus.hasSubscribers(null));
        assertRejectsNullEventType(() -> eventBus.hasSubscribers("id", null));
        assertRejectsNullEventType(() -> eventBus.hasAnySubscribers(null));
    }

    @Test
    void removeStickyEvents_whenTypeIsPrimitive_removesBoxedEvents() {
        eventBus.postSticky(1).postSticky("named", 2).postSticky("text");

        assertFalse(eventBus.removeStickyEvents(long.class));
        assertTrue(eventBus.removeStickyEvents(int.class));

        assertTrue(eventBus.stickyEvents(Integer.class).isEmpty());
        assertEquals(List.of(2), eventBus.stickyEvents("named", Integer.class));
        assertEquals(List.of("text"), eventBus.stickyEvents(String.class));
        assertTrue(eventBus.removeStickyEvents("named", int.class));
        assertTrue(eventBus.stickyEvents("named", Integer.class).isEmpty());
    }

    @Test
    void stickyEvents_whenTypeIsPrimitive_matchesBoxedEvents() {
        Integer boxed = 1234567;
        eventBus.postSticky(boxed);
        eventBus.postSticky("named", 7);

        List<Integer> unqualified = eventBus.stickyEvents(int.class);
        assertEquals(1, unqualified.size());
        assertSame(boxed, unqualified.getFirst());
        assertEquals(List.of(7), eventBus.stickyEvents("named", int.class));
        assertTrue(eventBus.stickyEvents(long.class).isEmpty());
    }

    @ParameterizedTest(name = "populated={0}")
    @ValueSource(booleans = { false, true })
    void stickyQueries_whenTypeIsNull_rejectRegardlessOfRetainedEvents(boolean populated) {
        if (populated) {
            eventBus.postSticky("retained").postSticky("id", "retained");
        }

        assertRejectsNullEventType(() -> eventBus.stickyEvents((Class<Object>) null));
        assertRejectsNullEventType(() -> eventBus.stickyEvents("id", (Class<Object>) null));
        assertRejectsNullEventType(() -> eventBus.removeStickyEvents((Class<?>) null));
        assertRejectsNullEventType(() -> eventBus.removeStickyEvents("id", null));
    }

    private static void assertRejectsNullEventType(Executable action) {
        IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, action);
        assertNotNull(failure.getMessage());
        assertTrue(failure.getMessage().contains("eventType"), failure.getMessage());
    }
}
