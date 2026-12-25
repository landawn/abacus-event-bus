package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.eventbus.EventTypeFixtures.BaseEvent;
import com.landawn.abacus.eventbus.EventTypeFixtures.HierarchySubscriber;
import com.landawn.abacus.eventbus.EventTypeFixtures.MultiMethodSubscriber;
import com.landawn.abacus.eventbus.EventTypeFixtures.SubEvent;
import com.landawn.abacus.eventbus.StringSubscriberFixtures.StringSubscriber;

@Tag("unit")
public class EventBusSubscriberQueryTest extends TestBase {

    private final EventBus eventBus = EventBus.create();

    @Test
    void subscribers_whenTypeMatches_returnsOnlyMatchingSubscribers() {
        StringSubscriber subscriber = new StringSubscriber();
        eventBus.register(subscriber);

        List<Object> subscribers = eventBus.subscribers(String.class);
        assertEquals(List.of(subscriber), subscribers);

        List<Object> noSubscribers = eventBus.subscribers(Integer.class);
        assertTrue(noSubscribers.isEmpty());
    }

    @Test
    void subscribers_whenTypeIsSubtype_includesCompatibleHandlers() {
        HierarchySubscriber subscriber = new HierarchySubscriber();
        eventBus.register(subscriber);

        List<Object> baseSubs = eventBus.subscribers(BaseEvent.class);
        assertEquals(List.of(subscriber), baseSubs);

        List<Object> subSubs = eventBus.subscribers(SubEvent.class);
        assertEquals(List.of(subscriber), subSubs);
    }

    @Test
    void subscribers_whenLambdaHasMatchingId_returnsSubscriber() {
        Subscriber<String> subscriber = event -> {
        };
        eventBus.register(subscriber, "testId");

        assertEquals(List.of(subscriber), eventBus.subscribers("testId", String.class));
        assertEquals(List.of(subscriber), eventBus.subscribers("testId", Integer.class));
    }

    @Test
    void subscribers_whenIdsDiffer_keepsChannelsSeparate() {
        StringSubscriber subscriber1 = new StringSubscriber();
        StringSubscriber subscriber2 = new StringSubscriber();

        eventBus.register(subscriber1, "event1");
        eventBus.register(subscriber2, "event2");

        List<Object> subscribers = eventBus.subscribers("event1", String.class);
        assertEquals(List.of(subscriber1), subscribers);

        subscribers = eventBus.subscribers("event2", String.class);
        assertEquals(List.of(subscriber2), subscribers);
    }

    @Test
    void subscribers_whenIdIsUnknown_returnsEmptySnapshot() {
        StringSubscriber subscriber = new StringSubscriber();
        eventBus.register(subscriber, "myId");

        List<Object> result = eventBus.subscribers("nonExistent", String.class);
        assertTrue(result.isEmpty());
    }

    @Test
    void subscribers_whenEqualInstancesAreReplaced_returnsEachMatchingIdentityOnce() {
        // Both methods match a String and the two listeners deliberately compare equal.
        record Listener(int key) {
            @Subscribe
            public void text(String event) {
            }

            @Subscribe
            public void any(Object event) {
            }
        }
        Listener first = new Listener(1);
        Listener second = new Listener(1);
        eventBus.register(first).register(second);
        List<Object> original = eventBus.subscribers(String.class);
        eventBus.register(first, "other").register(first).register(second);

        for (List<Object> matches : List.of(original, eventBus.subscribers(String.class))) {
            assertEquals(2, matches.size());
            assertTrue(matches.stream().anyMatch(listener -> listener == first));
            assertTrue(matches.stream().anyMatch(listener -> listener == second));
        }
        assertTrue(eventBus.subscribers("other", String.class).isEmpty());

        eventBus.register(first, "named").register(second, "named").register(first, "named");
        List<Object> named = eventBus.subscribers("named", String.class);
        assertEquals(2, named.size());
        assertTrue(named.stream().anyMatch(listener -> listener == first));
        assertTrue(named.stream().anyMatch(listener -> listener == second));
        assertTrue(eventBus.subscribers(String.class).isEmpty());
    }

    @Test
    void allSubscribers_whenChannelsDiffer_includesEveryInstance() {
        record Listener(int key) {
            @Subscribe
            public void onEvent(String event) {
            }
        }
        Subscriber<String> subscriber1 = event -> {
        };
        Subscriber<Integer> subscriber2 = event -> {
        };
        Listener equal1 = new Listener(1);
        Listener equal2 = new Listener(1);

        eventBus.register(subscriber1, "id1");
        eventBus.register(subscriber2, "id2");
        eventBus.register(equal1, "id1");
        eventBus.register(equal2, "id2");

        List<Object> allSubscribers = eventBus.allSubscribers();
        assertEquals(4, allSubscribers.size());
        assertTrue(allSubscribers.stream().anyMatch(subscriber -> subscriber == subscriber1));
        assertTrue(allSubscribers.stream().anyMatch(subscriber -> subscriber == subscriber2));
        assertTrue(allSubscribers.stream().anyMatch(subscriber -> subscriber == equal1));
        assertTrue(allSubscribers.stream().anyMatch(subscriber -> subscriber == equal2));
    }

    @Test
    void countOfSubscribers_whenRegistrationsChange_countsInstancesRatherThanMethods() {
        MultiMethodSubscriber first = new MultiMethodSubscriber();
        MultiMethodSubscriber second = new MultiMethodSubscriber();
        assertEquals(0, eventBus.countOfSubscribers());

        eventBus.register(first);
        assertEquals(1, eventBus.countOfSubscribers());
        eventBus.register(first, "replacement");
        assertEquals(1, eventBus.countOfSubscribers());
        eventBus.register(second);
        assertEquals(2, eventBus.countOfSubscribers());
        eventBus.unregister(first);
        assertEquals(1, eventBus.countOfSubscribers());
        eventBus.unregister(second);
        assertEquals(0, eventBus.countOfSubscribers());
    }

    @Test
    void hasSubscribers_whenHandlerIsStrict_requiresExactType() {
        Object subscriber = new Object() {
            @Subscribe(strictEventType = true)
            public void onEvent(CharSequence event) {
            }
        };
        eventBus.register(subscriber);

        assertTrue(eventBus.hasSubscribers(CharSequence.class));
        assertFalse(eventBus.hasSubscribers(String.class));
        assertFalse(eventBus.hasSubscribers(StringBuilder.class));
    }

    @Test
    void hasSubscribers_whenOnlyNamedHandlersMatch_differsFromHasAnySubscribers() {
        Object subscriber = new Object() {
            @Subscribe(eventId = "named")
            public void onEvent(CharSequence event) {
            }
        };
        assertFalse(eventBus.hasSubscribers(String.class));
        assertFalse(eventBus.hasAnySubscribers(String.class));
        eventBus.register(subscriber);

        assertFalse(eventBus.hasSubscribers(String.class), "Unqualified hasSubscribers must match unqualified subscribers()");
        assertTrue(eventBus.subscribers(String.class).isEmpty(), "The unqualified query still filters by event ID");
        assertTrue(eventBus.hasAnySubscribers(String.class));
        assertTrue(eventBus.hasAnySubscribers(CharSequence.class));
        assertFalse(eventBus.hasAnySubscribers(Integer.class));
        eventBus.unregister(subscriber);
        assertFalse(eventBus.hasAnySubscribers(String.class));
    }

    @Test
    void hasSubscribers_whenIdIsSpecified_matchesChannelAndTypePolicy() {
        Object flexible = new Object() {
            @Subscribe(eventId = "flexible")
            public void onText(CharSequence event) {
            }
        };
        Object strict = new Object() {
            @Subscribe(eventId = "strict", strictEventType = true)
            public void onText(CharSequence event) {
            }
        };
        eventBus.register(flexible).register(strict);

        assertTrue(eventBus.hasSubscribers("flexible", CharSequence.class));
        assertTrue(eventBus.hasSubscribers("flexible", String.class));
        assertFalse(eventBus.hasSubscribers("flexible", Integer.class));
        assertFalse(eventBus.hasSubscribers("other", String.class));

        assertTrue(eventBus.hasSubscribers("strict", CharSequence.class));
        assertFalse(eventBus.hasSubscribers("strict", String.class));
    }

    @Test
    void hasAnySubscribers_whenOnlyEventIdHandlersMatch_tracksRegistryMembership() {
        Subscriber<Integer> numbers = new Subscriber<>() {
            @Override
            public void on(Integer event) {
            }
        };
        assertFalse(eventBus.hasAnySubscribers(Integer.class));
        assertFalse(eventBus.hasSubscribers(Integer.class));

        eventBus.register(numbers, "first");
        assertTrue(eventBus.hasAnySubscribers(Integer.class));
        assertFalse(eventBus.hasSubscribers(Integer.class));
        assertFalse(eventBus.hasAnySubscribers(Number.class), "a handler for a subtype does not accept its supertype");

        // The handler moves, but the query across all channels must still find it.
        eventBus.register(numbers, "second");
        assertTrue(eventBus.hasAnySubscribers(Integer.class));
        assertTrue(eventBus.subscribers("first", Integer.class).isEmpty(), "the old event ID no longer has the handler");
        assertEquals(List.of(numbers), eventBus.subscribers("second", Integer.class));
        eventBus.unregister(numbers);
        assertFalse(eventBus.hasAnySubscribers(Integer.class));
    }
}
