package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.eventbus.StringSubscriberFixtures.StringSubscriber;

/** Null and empty event IDs select the same unqualified channel across the public API. */
@Tag("unit")
public class EventBusUnqualifiedChannelTest extends TestBase {

    private final EventBus eventBus = EventBus.create();

    @ParameterizedTest(name = "eventId={0}")
    @NullAndEmptySource
    void subscribers_whenIdIsNullOrEmpty_usesUnqualifiedChannel(String eventId) {
        StringSubscriber subscriber = new StringSubscriber();
        Object namedOnly = new Object() {
            @Subscribe(eventId = "named")
            public void onInt(Integer event) {
            }
        };
        eventBus.register(subscriber).register(namedOnly);

        assertEquals(List.of(subscriber), eventBus.subscribers(eventId, String.class));
        assertTrue(eventBus.hasSubscribers(eventId, String.class));
        assertFalse(eventBus.hasSubscribers(eventId, Integer.class));
    }

    @ParameterizedTest(name = "eventId={0}")
    @NullAndEmptySource
    void post_whenIdIsNullOrEmpty_usesUnqualifiedChannel(String eventId) {
        StringSubscriber subscriber = new StringSubscriber();
        eventBus.register(subscriber);

        assertSame(eventBus, eventBus.post(eventId, "message"));
        assertEquals(List.of("message"), subscriber.receivedEvents);
    }

    @ParameterizedTest(name = "eventId={0}")
    @NullAndEmptySource
    void postSticky_whenIdIsNullOrEmpty_normalizesReplayQueriesAndRemoval(String eventId) {
        eventBus.postSticky(eventId, "sticky message");

        AtomicReference<String> result = new AtomicReference<>();
        Object handler = new Object() {
            @Subscribe(sticky = true)
            public void handle(String event) {
                result.set(event);
            }
        };

        eventBus.register(handler);
        assertEquals("sticky message", result.get());
        assertEquals(1, eventBus.stickyEvents(eventId, String.class).size());
        assertEquals(1, eventBus.stickyEvents(String.class).size());
        assertTrue(eventBus.removeStickyEvent(eventId, "sticky message"));
        assertTrue(eventBus.stickyEvents(String.class).isEmpty());
        assertFalse(eventBus.removeStickyEvent(eventId, "sticky message"));
    }

    @ParameterizedTest(name = "eventId={0}")
    @NullAndEmptySource
    void removeStickyEvents_whenIdIsNullOrEmpty_removesUnqualifiedEvents(String eventId) {
        eventBus.postSticky("first").postSticky("second");
        eventBus.postSticky("named", "preserved");

        assertTrue(eventBus.removeStickyEvents(eventId, String.class));
        assertTrue(eventBus.stickyEvents(String.class).isEmpty());
        assertEquals(List.of("preserved"), eventBus.stickyEvents("named", String.class));
        assertFalse(eventBus.removeStickyEvents(eventId, String.class));
    }
}
