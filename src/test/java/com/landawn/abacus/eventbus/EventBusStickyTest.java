package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.eventbus.EventTypeFixtures.BaseEvent;
import com.landawn.abacus.eventbus.EventTypeFixtures.SubEvent;
import com.landawn.abacus.eventbus.EventTypeFixtures.SubSubEvent;
import com.landawn.abacus.eventbus.StringSubscriberFixtures.StickyStringSubscriber;
import com.landawn.abacus.util.ThreadMode;

@Tag("unit")
public class EventBusStickyTest extends TestBase {

    private final EventBus eventBus = EventBus.create();

    // Sticky posting and retention by identity

    @Test
    void postSticky_whenSubscriberIsAlreadyRegistered_deliversExactlyOnce() {
        StickyStringSubscriber sub = new StickyStringSubscriber();
        eventBus.register(sub);
        eventBus.postSticky("only-once");

        assertEquals(List.of("only-once"), sub.receivedEvents);
    }

    @Test
    void postSticky_whenRepostingSameInstanceToSameChannel_deliversLiveAgainWithoutDuplicatingRetention() {
        StickyStringSubscriber live = new StickyStringSubscriber();
        eventBus.register(live, "channel");
        String event = new String("retained");

        eventBus.postSticky("channel", event).postSticky("channel", event);

        assertEquals(2, live.receivedEvents.size());
        assertSame(event, live.receivedEvents.get(0));
        assertSame(event, live.receivedEvents.get(1));

        List<String> retained = eventBus.stickyEvents("channel", String.class);
        assertEquals(1, retained.size());
        assertSame(event, retained.get(0));

        StickyStringSubscriber late = new StickyStringSubscriber();
        eventBus.register(late, "channel");
        assertEquals(1, late.receivedEvents.size());
        assertSame(event, late.receivedEvents.get(0));

        StickyStringSubscriber unqualifiedLive = new StickyStringSubscriber();
        eventBus.register(unqualifiedLive);
        String unqualified = new String("unqualified");

        eventBus.postSticky(unqualified).postSticky(unqualified);

        assertEquals(2, unqualifiedLive.receivedEvents.size());
        assertSame(unqualified, unqualifiedLive.receivedEvents.get(0));
        assertSame(unqualified, unqualifiedLive.receivedEvents.get(1));

        List<String> unqualifiedRetained = eventBus.stickyEvents(String.class);
        assertEquals(1, unqualifiedRetained.size());
        assertSame(unqualified, unqualifiedRetained.get(0));

        StickyStringSubscriber unqualifiedLate = new StickyStringSubscriber();
        eventBus.register(unqualifiedLate);
        assertEquals(1, unqualifiedLate.receivedEvents.size());
        assertSame(unqualified, unqualifiedLate.receivedEvents.get(0));
    }

    @Test
    void postSticky_whenSameObjectIsPostedToDifferentChannels_retainsIndependentlyPerChannel() {
        String event = new String("retained");
        eventBus.postSticky("old", event);
        eventBus.postSticky("new", event);

        List<String> oldRetained = eventBus.stickyEvents("old", String.class);
        List<String> newRetained = eventBus.stickyEvents("new", String.class);
        assertEquals(1, oldRetained.size());
        assertSame(event, oldRetained.get(0));
        assertEquals(1, newRetained.size());
        assertSame(event, newRetained.get(0));

        StickyStringSubscriber oldChannel = new StickyStringSubscriber();
        StickyStringSubscriber newChannel = new StickyStringSubscriber();
        eventBus.register(oldChannel, "old").register(newChannel, "new");
        assertEquals(List.of(event), oldChannel.receivedEvents);
        assertEquals(List.of(event), newChannel.receivedEvents);

        assertTrue(eventBus.removeStickyEvent("old", event));
        assertTrue(eventBus.stickyEvents("old", String.class).isEmpty());
        assertEquals(List.of(event), eventBus.stickyEvents("new", String.class));
        assertTrue(eventBus.removeStickyEvent("new", event));
        assertTrue(eventBus.stickyEvents("new", String.class).isEmpty());
    }

    @Test
    void postSticky_whenEqualObjectsAreDistinct_retainsAndRemovesEachByIdentity() {
        String first = new String("equal");
        String second = new String("equal");
        eventBus.postSticky(first).postSticky(second);

        List<String> retained = eventBus.stickyEvents(String.class);
        assertEquals(2, retained.size());
        assertTrue(retained.stream().anyMatch(event -> event == first));
        assertTrue(retained.stream().anyMatch(event -> event == second));
        assertFalse(eventBus.removeStickyEvent(new String("equal")));
        assertTrue(eventBus.removeStickyEvent(first));
        List<String> remaining = eventBus.stickyEvents(String.class);
        assertEquals(1, remaining.size());
        assertSame(second, remaining.get(0));
        assertTrue(eventBus.removeStickyEvent(second));
        assertTrue(eventBus.stickyEvents(String.class).isEmpty());
    }

    @Test
    void postSticky_whenEnumBoxedIntegerOrLiteralIsShared_retainsEachChannelIndependently() {
        eventBus.postSticky("serviceA", ThreadMode.DEFAULT);
        eventBus.postSticky("serviceB", ThreadMode.DEFAULT);
        eventBus.postSticky("countA", 1);
        eventBus.postSticky("countB", 1);
        eventBus.postSticky("literalA", "READY");
        eventBus.postSticky("literalB", "READY");
        eventBus.postSticky("READY");

        assertEquals(List.of(ThreadMode.DEFAULT), eventBus.stickyEvents("serviceA", ThreadMode.class));
        assertEquals(List.of(ThreadMode.DEFAULT), eventBus.stickyEvents("serviceB", ThreadMode.class));
        assertEquals(List.of(1), eventBus.stickyEvents("countA", Integer.class));
        assertEquals(List.of(1), eventBus.stickyEvents("countB", Integer.class));
        assertEquals(List.of("READY"), eventBus.stickyEvents("literalA", String.class));
        assertEquals(List.of("READY"), eventBus.stickyEvents("literalB", String.class));
        assertEquals(List.of("READY"), eventBus.stickyEvents(String.class));

        assertTrue(eventBus.removeStickyEvent("serviceA", ThreadMode.DEFAULT));
        assertTrue(eventBus.stickyEvents("serviceA", ThreadMode.class).isEmpty());
        assertEquals(List.of(ThreadMode.DEFAULT), eventBus.stickyEvents("serviceB", ThreadMode.class));
    }

    @Test
    void postSticky_whenEventIsNull_rejectsEveryOverload() {
        assertThrows(IllegalArgumentException.class, () -> eventBus.postSticky((Object) null));
        assertThrows(IllegalArgumentException.class, () -> eventBus.postSticky("eventId", null));
    }

    // Removal by identity, type, or channel

    @ParameterizedTest(name = "explicitId={0}")
    @ValueSource(booleans = { false, true })
    void removeStickyEvent_whenEventIsRetained_matchesIdentityAndChannelAndRemovesOnce(boolean explicitId) {
        String event = new String("retained");
        String eventId = explicitId ? "named" : null;
        if (explicitId) {
            eventBus.postSticky(eventId, event);
        } else {
            eventBus.postSticky(event);
        }

        assertFalse(eventBus.removeStickyEvent("wrong", event));
        assertEquals(List.of(event), eventBus.stickyEvents(eventId, String.class));
        assertTrue(explicitId ? eventBus.removeStickyEvent(eventId, event) : eventBus.removeStickyEvent(event));
        assertFalse(explicitId ? eventBus.removeStickyEvent(eventId, event) : eventBus.removeStickyEvent(event));
        assertFalse(eventBus.removeStickyEvent("wrong", event));
        assertTrue(eventBus.stickyEvents(eventId, String.class).isEmpty());
    }

    @Test
    void removeStickyEvent_whenEventIsAbsent_returnsFalse() {
        assertFalse(eventBus.removeStickyEvent("never posted"));
        assertFalse(eventBus.removeStickyEvent(null));
        assertFalse(eventBus.removeStickyEvent("id", null));
    }

    @Test
    void removeStickyEvents_whenTypeMatches_removesEventsOnce() {
        eventBus.postSticky("sticky1");
        eventBus.postSticky("sticky2");

        assertTrue(eventBus.removeStickyEvents(String.class));
        assertTrue(eventBus.stickyEvents(String.class).isEmpty());

        assertFalse(eventBus.removeStickyEvents(String.class));
    }

    @Test
    void removeStickyEvents_whenTypeIsSupertype_removesSubtypeInstances() {
        eventBus.postSticky(new SubEvent());
        eventBus.postSticky(new BaseEvent());

        assertTrue(eventBus.removeStickyEvents(BaseEvent.class));
        assertTrue(eventBus.stickyEvents(BaseEvent.class).isEmpty());
        assertTrue(eventBus.stickyEvents(SubEvent.class).isEmpty());
    }

    @Test
    void removeStickyEvents_whenTypeDoesNotMatch_returnsFalse() {
        eventBus.postSticky("hello");
        assertFalse(eventBus.removeStickyEvents(Integer.class));
    }

    @Test
    void removeStickyEvents_whenIdAndTypeMatch_removesAllMatchesAndPreservesOthers() {
        eventBus.postSticky("id1", "first");
        eventBus.postSticky("id1", "second");
        eventBus.postSticky("id2", "other channel");
        eventBus.postSticky("id1", 123);
        assertHaveSameElements(List.of("first", "second"), eventBus.stickyEvents("id1", String.class));

        assertTrue(eventBus.removeStickyEvents("id1", String.class));

        assertTrue(eventBus.stickyEvents("id1", String.class).isEmpty());
        assertFalse(eventBus.removeStickyEvents("id1", String.class));
        assertEquals(List.of(123), eventBus.stickyEvents("id1", Integer.class));
        assertEquals(List.of("other channel"), eventBus.stickyEvents("id2", String.class));
    }

    @Test
    void removeStickyEvents_whenIdDoesNotMatch_returnsFalse() {
        eventBus.postSticky("id1", "event");
        assertFalse(eventBus.removeStickyEvents("id2", String.class));
    }

    @Test
    void removeAllStickyEvents_whenEventsAreRetained_clearsEveryChannelAndTypeAndRemainsIdempotent() {
        assertFalse(eventBus.removeAllStickyEvents());
        assertTrue(eventBus.stickyEvents(Object.class).isEmpty());
        eventBus.postSticky("first").postSticky("second").postSticky(123);
        eventBus.postSticky("named", "other channel");

        assertTrue(eventBus.removeAllStickyEvents());

        assertTrue(eventBus.stickyEvents(String.class).isEmpty());
        assertTrue(eventBus.stickyEvents(Integer.class).isEmpty());
        assertTrue(eventBus.stickyEvents("named", String.class).isEmpty());
        assertFalse(eventBus.removeAllStickyEvents());
    }

    // Retained events by type and channel

    @Test
    void stickyEvents_whenTypesDiffer_returnsOnlyMatchingEvents() {
        eventBus.postSticky("hello");
        eventBus.postSticky("world");
        eventBus.postSticky(123);

        List<String> stringEvents = eventBus.stickyEvents(String.class);
        assertHaveSameElements(List.of("hello", "world"), stringEvents);

        List<Integer> intEvents = eventBus.stickyEvents(Integer.class);
        assertEquals(List.of(123), intEvents);

        List<Double> doubleEvents = eventBus.stickyEvents(Double.class);
        assertTrue(doubleEvents.isEmpty());
    }

    @Test
    void stickyEvents_whenTypeIsSupertype_includesSubtypeInstances() {
        SubEvent subEvent = new SubEvent();
        eventBus.postSticky(subEvent);

        List<BaseEvent> baseEvents = eventBus.stickyEvents(BaseEvent.class);
        assertEquals(1, baseEvents.size());
        assertSame(subEvent, baseEvents.get(0));

        List<SubEvent> subEvents = eventBus.stickyEvents(SubEvent.class);
        assertEquals(List.of(subEvent), subEvents);

        List<SubSubEvent> subSubEvents = eventBus.stickyEvents(SubSubEvent.class);
        assertTrue(subSubEvents.isEmpty());
    }

    @Test
    void stickyEvents_whenIdsDiffer_returnsOnlyMatchingEvents() {
        eventBus.postSticky("id1", "Event 1");
        eventBus.postSticky("id2", "Event 2");
        eventBus.postSticky("id1", "Event 3");

        List<?> events = eventBus.stickyEvents("id1", String.class);
        assertHaveSameElements(List.of("Event 1", "Event 3"), events);

        events = eventBus.stickyEvents("id2", String.class);
        assertEquals(List.of("Event 2"), events);
    }

    @Test
    void stickyEvents_whenIdIsUnknown_returnsEmptySnapshot() {
        eventBus.postSticky("existing", "retained");

        assertTrue(eventBus.stickyEvents("missing", String.class).isEmpty());
        assertEquals(List.of("retained"), eventBus.stickyEvents("existing", String.class));
    }
}
