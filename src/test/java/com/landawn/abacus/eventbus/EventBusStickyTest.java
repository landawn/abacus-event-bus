package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.util.ThreadMode;

@Tag("unit")
public class EventBusStickyTest extends TestBase {

    private EventBus eventBus;

    @BeforeEach
    void setUp() {
        eventBus = EventBus.create();
    }

    @Test
    void register_whenRepeatedAndStickyReplayIsDeduplicated_preservesDeliveryCounts() {
        List<String> liveEvents = new ArrayList<>();
        List<String> stickyEvents = new ArrayList<>();
        Subscriber<String> live = new Subscriber<>() {
            @Override
            public void on(String event) {
                liveEvents.add(event);
            }
        };
        Object sticky = new Object() {
            @Subscribe(sticky = true, deduplicate = true)
            public void on(String event) {
                stickyEvents.add(event);
            }
        };

        eventBus.register(live).register(live);
        eventBus.post("live").postSticky("retained");
        eventBus.register(sticky);
        eventBus.post("retained").post("next").post("next");

        assertEquals(2, eventBus.countOfSubscribers());
        assertEquals(List.of("live", "retained", "retained", "next", "next"), liveEvents);
        assertEquals(List.of("retained", "next"), stickyEvents);
    }

    @Test
    void register_whenStickyReplayIsThrottled_replaysOnlyFirstRetainedEvent() {
        List<String> stickyEvents = new ArrayList<>();
        Object sticky = new Object() {
            @Subscribe(sticky = true, intervalMillis = 60_000)
            public void on(String event) {
                stickyEvents.add(event);
            }
        };
        eventBus.postSticky("first").postSticky("second");

        eventBus.register(sticky);
        eventBus.post("live");

        // Replay order is unspecified; the interval admits exactly one replay and then suppresses the live post.
        assertEquals(1, stickyEvents.size(), "Replay must pass through interval throttling: " + stickyEvents);
        assertTrue(List.of("first", "second").contains(stickyEvents.get(0)), stickyEvents.toString());
    }

    @Test
    void register_whenOnlySomeHandlersAreSticky_replaysOnlyToThoseHandlers() {
        List<String> stickyEvents = new ArrayList<>();
        List<String> liveEvents = new ArrayList<>();
        Object subscriber = new Object() {
            @Subscribe(sticky = true)
            public void onSticky(String event) {
                stickyEvents.add(event);
            }

            @Subscribe
            public void onLive(String event) {
                liveEvents.add(event);
            }
        };
        eventBus.postSticky("retained");

        eventBus.register(subscriber);

        assertEquals(List.of("retained"), stickyEvents);
        assertTrue(liveEvents.isEmpty());
        eventBus.post("live");
        assertEquals(List.of("retained", "live"), stickyEvents);
        assertEquals(List.of("live"), liveEvents);
    }

    @Test
    void postSticky_whenPostedBeforeRegistration_replaysOnceAndReturnsBus() {
        StickyStringSubscriber subscriber = new StickyStringSubscriber();

        EventBus result = eventBus.postSticky("Sticky Message");
        assertSame(eventBus, result);

        eventBus.register(subscriber);

        assertEquals(List.of("Sticky Message"), subscriber.receivedEvents);
    }

    @Test
    void postSticky_whenSubscriberIsAlreadyRegistered_deliversExactlyOnce() {
        // Subscriber already visible before the sticky event is posted: delivered once via postSticky,
        // and register's earlier (empty) sticky snapshot must not also deliver it.
        StickyStringSubscriber sub = new StickyStringSubscriber();
        eventBus.register(sub);
        eventBus.postSticky("only-once");

        assertEquals(List.of("only-once"), sub.receivedEvents);
    }

    @Test
    void postSticky_whenSubscriberIdMatches_replaysRetainedEvent() {
        StickyStringSubscriber subscriber = new StickyStringSubscriber();

        eventBus.postSticky("stickyEvent", "Sticky Message");
        eventBus.register(subscriber, "stickyEvent");

        assertEquals(List.of("Sticky Message"), subscriber.receivedEvents);
    }

    @Test
    void postSticky_whenSubscriberIsNotSticky_doesNotReplayRetainedEvent() {
        eventBus.postSticky("old sticky");

        StringSubscriber nonSticky = new StringSubscriber();
        eventBus.register(nonSticky);

        // Non-sticky subscriber should not get the sticky event posted before registration
        assertTrue(nonSticky.receivedEvents.isEmpty());

        eventBus.unregister(nonSticky);
    }

    @Test
    void postSticky_whenMultipleEventsAreRetained_replaysEachEvent() {
        eventBus.postSticky("sticky1");
        eventBus.postSticky("sticky2");

        StickyStringSubscriber subscriber = new StickyStringSubscriber();
        eventBus.register(subscriber);

        assertHaveSameElements(List.of("sticky1", "sticky2"), subscriber.receivedEvents);
    }

    @Test
    void postSticky_whenSubscriberIdDiffers_doesNotReplayEvent() {
        eventBus.postSticky("id1", "sticky msg");

        StickyStringSubscriber subscriber = new StickyStringSubscriber();
        eventBus.register(subscriber, "id2");

        // subscriber registered with id2 should not get sticky posted with id1
        assertTrue(subscriber.receivedEvents.isEmpty());

        eventBus.unregister(subscriber);
    }

    @Test
    void postSticky_whenEventIsNull_rejectsEveryOverload() {
        assertThrows(IllegalArgumentException.class, () -> eventBus.postSticky((Object) null));
        assertThrows(IllegalArgumentException.class, () -> eventBus.postSticky("eventId", null));
    }

    @ParameterizedTest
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

        eventBus.unregister(handler);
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

        eventBus.removeAllStickyEvents();
    }

    @Test
    void stickyEvents_whenTypeIsSupertype_includesSubtypeInstances() {
        SubEvent subEvent = new SubEvent();
        eventBus.postSticky(subEvent);

        // BaseEvent.class.isAssignableFrom(SubEvent.class) is true
        List<BaseEvent> baseEvents = eventBus.stickyEvents(BaseEvent.class);
        assertEquals(1, baseEvents.size());
        assertSame(subEvent, baseEvents.get(0));

        List<SubEvent> subEvents = eventBus.stickyEvents(SubEvent.class);
        assertEquals(List.of(subEvent), subEvents);

        // SubSubEvent should not match
        List<SubSubEvent> subSubEvents = eventBus.stickyEvents(SubSubEvent.class);
        assertTrue(subSubEvents.isEmpty());
    }

    @Test
    void stickyEvents_whenTypeIsPrimitive_matchesBoxedEvents() {
        Integer boxed = 1234567;
        eventBus.postSticky(boxed);
        eventBus.postSticky("named", 7);

        List<Integer> unqualified = eventBus.stickyEvents(int.class);
        assertEquals(1, unqualified.size());
        assertSame(boxed, unqualified.get(0));
        assertEquals(List.of(7), eventBus.stickyEvents("named", int.class));
        assertTrue(eventBus.stickyEvents(long.class).isEmpty());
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
    void stickyEvents_whenBusIsEmpty_returnsEmptySnapshot() {
        List<String> events = eventBus.stickyEvents(String.class);
        assertNotNull(events);
        assertTrue(events.isEmpty());
    }

    @Test
    void stickyEvents_whenIdIsUnknown_returnsEmptySnapshot() {
        eventBus.postSticky("existing", "retained");

        assertTrue(eventBus.stickyEvents("missing", String.class).isEmpty());
        assertEquals(List.of("retained"), eventBus.stickyEvents("existing", String.class));
    }

    @ParameterizedTest(name = "explicitId={0}")
    @ValueSource(booleans = { false, true })
    void stickyEvents_whenSnapshotOrStoreChanges_keepsThemIndependent(boolean explicitId) {
        String eventId = explicitId ? "named" : null;
        String first = new String("first");
        String second = new String("second");
        eventBus.postSticky(eventId, first);
        List<String> snapshot = explicitId ? eventBus.stickyEvents(eventId, String.class) : eventBus.stickyEvents(String.class);

        eventBus.postSticky(eventId, second);

        assertEquals(1, snapshot.size());
        assertSame(first, snapshot.get(0), "Adding retained events must not update an earlier snapshot");
        snapshot.clear();
        List<String> current = explicitId ? eventBus.stickyEvents(eventId, String.class) : eventBus.stickyEvents(String.class);
        assertHaveSameElements(List.of(first, second), current);
        assertTrue(eventBus.removeStickyEvent(eventId, first));
        assertHaveSameElements(List.of(first, second), current);
        List<String> remaining = eventBus.stickyEvents(eventId, String.class);
        assertEquals(1, remaining.size());
        assertSame(second, remaining.get(0));
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void stickyQueries_whenTypeIsNull_rejectRegardlessOfRetainedEvents(boolean populated) {
        if (populated) {
            eventBus.postSticky("retained");
        }

        assertThrows(IllegalArgumentException.class, () -> eventBus.stickyEvents((Class<Object>) null));
        assertThrows(IllegalArgumentException.class, () -> eventBus.stickyEvents("id", (Class<Object>) null));
        assertThrows(IllegalArgumentException.class, () -> eventBus.removeStickyEvents((Class<?>) null));
        assertThrows(IllegalArgumentException.class, () -> eventBus.removeStickyEvents("id", null));
    }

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
    void postSticky_whenSharedEnumOrCachedBoxedValuePostedAcrossChannels_doesNotClobberOtherChannels() {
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
    void removeAllStickyEvents_whenChannelsCleared_replacesBackingChannelMap() throws Exception {
        java.lang.reflect.Field field = EventBus.class.getDeclaredField("stickyChannels");
        field.setAccessible(true);
        for (int i = 0; i < 64; i++) {
            eventBus.postSticky("burst-" + i, "v" + i);
        }
        Object beforeClear = field.get(eventBus);
        assertTrue(eventBus.removeAllStickyEvents());
        Object afterClear = field.get(eventBus);
        assertTrue(beforeClear != afterClear, "removeAllStickyEvents must replace stickyChannels to release peak table capacity");

        eventBus.postSticky("single", "only");
        Object beforeRemoveLast = field.get(eventBus);
        assertTrue(eventBus.removeStickyEvent("single", "only"));
        Object afterRemoveLast = field.get(eventBus);
        assertTrue(beforeRemoveLast != afterRemoveLast, "Removing the last named sticky event must replace stickyChannels");
    }

    @ParameterizedTest(name = "eventId={0}")
    @ValueSource(strings = { "", "channel" })
    void removeAllStickyEvents_whenSameEventsAreRepostedDuringReplay_skipsOriginalRetentions(String eventId) {
        String first = "first";
        String second = "second";
        eventBus.postSticky(eventId, first).postSticky(eventId, second);
        List<String> received = new ArrayList<>();
        eventBus.register(new Object() {
            @Subscribe(sticky = true)
            public void on(String event) {
                received.add(event);
                if (received.size() == 1) {
                    eventBus.removeAllStickyEvents();
                    // The live deliveries below replace the replay still owed for the other original retention.
                    eventBus.postSticky(eventId, first).postSticky(eventId, second);
                }
            }
        }, eventId);

        assertEquals(3, received.size(), "One replay before removal, then one live delivery per repost");
        assertHaveSameElements(List.of(first, second), received.subList(1, 3));
        assertHaveSameElements(List.of(first, second), eventBus.stickyEvents(eventId, String.class));
    }

    @ParameterizedTest(name = "eventId={0}")
    @ValueSource(strings = { "", "channel" })
    void removeStickyEvent_whenOneEventSurvivesBurst_releasesPeakTableAndKeepsRetention(String eventId) throws Exception {
        String survivor = "survivor";
        eventBus.postSticky(eventId, survivor);
        for (int i = 0; i < 1_000; i++) {
            eventBus.postSticky(eventId, i);
        }
        Object peakTable = retainedMap(eventId);

        assertTrue(eventBus.removeStickyEvents(eventId, Integer.class));

        assertNotSame(peakTable, retainedMap(eventId), "IdentityHashMap never shrinks, so the peak-sized map must be replaced");
        Object compacted = retainedMap(eventId);
        eventBus.postSticky(eventId, 1);
        assertTrue(eventBus.removeStickyEvent(eventId, 1));
        assertSame(compacted, retainedMap(eventId), "Small channels must not be copied on every removal");

        List<String> replayed = new ArrayList<>();
        eventBus.register(new Object() {
            @Subscribe(sticky = true)
            public void on(String event) {
                replayed.add(event);
            }
        }, eventId);
        assertEquals(List.of(survivor), replayed);
        assertEquals(List.of(survivor), eventBus.stickyEvents(eventId, Object.class));
        assertTrue(eventBus.removeStickyEvent(eventId, survivor));
        assertTrue(eventBus.stickyEvents(eventId, Object.class).isEmpty());
    }

    private Object retainedMap(String eventId) throws Exception {
        Object channel = stickyChannel(eventId);
        java.lang.reflect.Field events = channel.getClass().getDeclaredField("events");
        events.setAccessible(true);
        return events.get(channel);
    }

    private Object stickyChannel(String eventId) throws Exception {
        java.lang.reflect.Method channelFor = EventBus.class.getDeclaredMethod("stickyChannelFor", String.class);
        channelFor.setAccessible(true);
        return channelFor.invoke(eventBus, eventId.isEmpty() ? null : eventId);
    }

    @ParameterizedTest(name = "eventId={0}")
    @ValueSource(strings = { "", "channel" })
    void removeStickyEvent_whenCompactionRunsOutOfMemory_neverExposesRemovedEvent(String eventId) throws Exception {
        List<Object> events = new ArrayList<>();
        for (int i = 0; i < 64; i++) {
            events.add(new Object());
            eventBus.postSticky(eventId, events.get(i));
        }
        for (int i = 63; i > 8; i--) {
            assertTrue(eventBus.removeStickyEvent(eventId, events.get(i)));
        }
        // Cache a snapshot that the next removal must invalidate.
        assertEquals(9, eventBus.stickyEvents(eventId, Object.class).size());
        replaceWithUncopyableMap(stickyChannel(eventId), "events");

        // Going from nine events to eight reaches the compaction threshold.
        assertThrows(OutOfMemoryError.class, () -> eventBus.removeStickyEvent(eventId, events.get(8)));

        List<Object> retained = eventBus.stickyEvents(eventId, Object.class);
        assertEquals(8, retained.size());
        assertFalse(retained.contains(events.get(8)), "A failed copy must not leave the removed event in the cached snapshot");
    }

    /** Compaction replaces the channel's map while the replay still holds tokens taken from the old one. */
    @Test
    void register_whenReplayTriggersCompaction_replaysEachSurvivorOnce() {
        List<Object> events = new ArrayList<>();
        for (int i = 0; i < 256; i++) {
            events.add(new Object());
            eventBus.postSticky(events.get(i));
        }
        List<Object> received = new ArrayList<>();
        List<Object> survivors = new ArrayList<>();
        eventBus.register(new Object() {
            @Subscribe(sticky = true)
            public void on(Object event) {
                received.add(event);
                if (received.size() == 1) {
                    for (Object candidate : events) {
                        if (candidate != event && survivors.size() < 4) {
                            survivors.add(candidate);
                        } else {
                            eventBus.removeStickyEvent(candidate);
                        }
                    }
                }
            }
        });

        assertEquals(5, received.size());
        assertHaveSameElements(survivors, received.subList(1, 5));
        assertHaveSameElements(survivors, eventBus.stickyEvents(Object.class));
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
    void removeStickyEvents_whenTypeMatches_removesEventsOnce() {
        eventBus.postSticky("sticky1");
        eventBus.postSticky("sticky2");

        boolean removed = eventBus.removeStickyEvents(String.class);
        assertTrue(removed);

        List<String> remaining = eventBus.stickyEvents(String.class);
        assertTrue(remaining.isEmpty());

        // Removing again should return false
        assertFalse(eventBus.removeStickyEvents(String.class));
    }

    @Test
    void removeStickyEvents_whenTypeIsSupertype_removesSubtypeInstances() {
        eventBus.postSticky(new SubEvent());
        eventBus.postSticky(new BaseEvent());

        // Removing BaseEvent.class should also remove SubEvent since SubEvent is assignable to BaseEvent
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
    void removeStickyEvents_whenIdDoesNotMatch_returnsFalse() {
        eventBus.postSticky("id1", "event");
        assertFalse(eventBus.removeStickyEvents("id2", String.class));
    }

    @ParameterizedTest
    @NullAndEmptySource
    void removeStickyEvents_whenIdIsNullOrEmpty_removesUnqualifiedEvents(String eventId) {
        eventBus.postSticky("first").postSticky("second");
        eventBus.postSticky("named", "preserved");

        assertTrue(eventBus.removeStickyEvents(eventId, String.class));
        assertTrue(eventBus.stickyEvents(String.class).isEmpty());
        assertEquals(List.of("preserved"), eventBus.stickyEvents("named", String.class));
        assertFalse(eventBus.removeStickyEvents(eventId, String.class));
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

    public static class StickyStringSubscriber {
        final List<String> receivedEvents = new ArrayList<>();

        @Subscribe(sticky = true)
        public void onEvent(String event) {
            receivedEvents.add(event);
        }
    }

    public static class StringSubscriber {
        final List<String> receivedEvents = new ArrayList<>();

        @Subscribe
        public void onEvent(String event) {
            receivedEvents.add(event);
        }
    }

    public static class BaseEvent {
    }

    public static class SubEvent extends BaseEvent {
    }

    public static class SubSubEvent extends SubEvent {
    }

    @Test
    void register_whenStickyEventIsReplacedDuringReplay_doesNotReplayRemovedEvent() {
        eventBus.postSticky("first").postSticky("second");
        List<String> received = new ArrayList<>();
        AtomicReference<String> removed = new AtomicReference<>();
        Object subscriber = new Object() {
            @Subscribe(sticky = true)
            public void on(final String event) {
                received.add(event);

                if (removed.get() == null) {
                    // Replay order is unspecified, so replace whichever event has not been replayed yet; the
                    // replacement is delivered live, reentrantly.
                    removed.set("first".equals(event) ? "second" : "first");
                    assertTrue(eventBus.removeStickyEvent(removed.get()));
                    eventBus.postSticky("third");
                }
            }
        };

        eventBus.register(subscriber);

        assertEquals(2, received.size());
        assertEquals("third", received.get(1));
        assertFalse(received.contains(removed.get()));
    }

    @Test
    void register_whenPendingEventIsRemovedAndReposted_skipsItsOldReplay() {
        String first = new String("same");
        String second = new String("same");
        eventBus.postSticky(first).postSticky(second);
        List<String> received = new ArrayList<>();
        eventBus.register(new Object() {
            @Subscribe(sticky = true)
            public void on(String event) {
                received.add(event);
                if (received.size() == 1) {
                    // Either identity can be replayed first. Reuse the other one for a new live delivery.
                    String pending = event == first ? second : first;
                    eventBus.removeStickyEvent(pending);
                    eventBus.postSticky(pending);
                }
            }
        });

        assertEquals(2, received.size());
        assertSame(received.get(0) == first ? second : first, received.get(1));
        assertEquals(2, eventBus.stickyEvents(String.class).size());
    }

    @Test
    void removeStickyEvent_whenReplayIsAlreadyQueued_preservesOnlyThatDelivery() {
        List<Runnable> queued = new ArrayList<>();
        EventBus bus = EventBus.create("queued-replay", queued::add);
        StickyStringSubscriber current = new StickyStringSubscriber();
        StickyStringSubscriber later = new StickyStringSubscriber();
        bus.postSticky("id", "value").register(current, "id", ThreadMode.THREAD_POOL_EXECUTOR);
        assertEquals(1, queued.size());
        assertTrue(bus.removeStickyEvent("id", "value"));
        bus.register(later, "id", ThreadMode.THREAD_POOL_EXECUTOR);

        assertTrue(current.receivedEvents.isEmpty());
        assertEquals(1, queued.size());
        queued.getFirst().run();
        assertEquals(List.of("value"), current.receivedEvents);
        assertTrue(later.receivedEvents.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void register_whenBulkRemovalInterruptsReplay_skipsOldEntriesAndRebuildsSnapshot(boolean removeAll) {
        eventBus.postSticky("id", "a").postSticky("id", "b").postSticky("other", "kept").postSticky("id", 42);
        List<String> received = new ArrayList<>();
        eventBus.register(new Object() {
            @Subscribe(sticky = true, eventId = "id")
            public void on(String event) {
                received.add(event);
                if (received.size() == 1) {
                    if (removeAll) {
                        eventBus.removeAllStickyEvents();
                    } else {
                        eventBus.removeStickyEvents("id", CharSequence.class);
                    }
                    // Reuse the very instance still awaiting replay in the original snapshot.
                    eventBus.postSticky("id", "a".equals(event) ? "b" : "a");
                }
            }
        });

        assertEquals(2, received.size());
        assertTrue(received.containsAll(List.of("a", "b")));
        StickyStringSubscriber later = new StickyStringSubscriber();
        eventBus.register(later, "id");
        assertEquals(List.of(received.get(1)), later.receivedEvents);
        assertEquals(removeAll ? List.of() : List.of(42), eventBus.stickyEvents("id", Integer.class));
        assertEquals(removeAll ? List.of() : List.of("kept"), eventBus.stickyEvents("other", String.class));
    }

    @Test
    void register_whenPendingEventIsRepostedWithoutRemoval_preservesBothDeliveries() {
        eventBus.postSticky("id", "a").postSticky("id", "b");
        List<String> received = new ArrayList<>();
        eventBus.register(new Object() {
            @Subscribe(sticky = true, eventId = "id")
            public void on(String event) {
                received.add(event);
                if (received.size() == 1) {
                    // An uninterrupted retention is still due for replay in addition to this live post.
                    eventBus.postSticky(new String("id"), "a".equals(event) ? "b" : "a");
                }
            }
        });

        assertEquals(3, received.size());
        assertTrue(received.containsAll(List.of("a", "b")));
        assertSame(received.get(1), received.get(2));
    }

    @Test
    void register_whenPendingEventIsPostedToAnotherChannel_leavesThisChannelReplayIntact() {
        eventBus.postSticky("id", "a").postSticky("id", "b").postSticky("id", "c");
        List<String> received = new ArrayList<>();
        eventBus.register(new Object() {
            @Subscribe(sticky = true, eventId = "id")
            public void on(String event) {
                received.add(event);
                if (received.size() == 1) {
                    String pending = "a".equals(event) ? "b" : "a";
                    // Posting the same instance to another channel does not evict it from "id";
                    // removing and reposting it on "id" ends its old retention and delivers live once.
                    eventBus.postSticky("other", pending);
                    eventBus.removeStickyEvent("id", pending);
                    eventBus.postSticky("id", pending);
                }
            }
        });

        assertEquals(3, received.size());
        assertTrue(received.containsAll(List.of("a", "b", "c")));
        assertEquals(1, eventBus.stickyEvents("other", String.class).size());
    }

    @Test
    void register_whenStickyHandlerUnregistersDuringReplay_stopsReplay() {
        eventBus.postSticky("a").postSticky("b").postSticky("c");
        List<String> received = new ArrayList<>();
        Object oneShot = new Object() {
            @Subscribe(sticky = true)
            public void on(final String event) {
                received.add(event);
                eventBus.unregister(this);
            }
        };

        eventBus.register(oneShot);

        // Replay order is unspecified, so only the count is fixed.
        assertEquals(1, received.size(), received.toString());
        assertEquals(0, eventBus.countOfSubscribers());
    }

    @Test
    void register_whenStickyHandlerReRegistersDuringReplay_onlyReplacementFinishesReplay() {
        EventBus bus = EventBus.create("inline", Runnable::run);
        bus.postSticky("a").postSticky("b").postSticky("c");
        List<String> received = new ArrayList<>();
        Object subscriber = new Object() {
            boolean replaced;

            @Subscribe(sticky = true)
            public void on(final String event) {
                received.add(event);

                if (!replaced) {
                    replaced = true;
                    // The replacement replays every retained event itself, inline, before this call returns.
                    bus.register(this, ThreadMode.THREAD_POOL_EXECUTOR);
                }
            }
        };

        bus.register(subscriber);

        // The first replayed event reaches both registrations; every other event only the replacement.
        assertEquals(4, received.size(), received.toString());
        assertEquals(2, Collections.frequency(received, received.get(0)), received.toString());
        assertTrue(received.containsAll(List.of("a", "b", "c")), received.toString());
    }

    @Test
    void removeStickyEvent_whenOneChannelSurvivesBurst_releasesPeakChannelTable() throws Exception {
        java.lang.reflect.Field channels = EventBus.class.getDeclaredField("stickyChannels");
        channels.setAccessible(true);
        eventBus.postSticky("survivor", "kept");
        for (int i = 0; i < 1_000; i++) {
            eventBus.postSticky("burst" + i, "event");
        }
        Object peakTable = channels.get(eventBus);

        for (int i = 0; i < 1_000; i++) {
            assertTrue(eventBus.removeStickyEvent("burst" + i, "event"));
        }

        assertNotSame(peakTable, channels.get(eventBus), "ConcurrentHashMap never shrinks, so the peak-sized map must be replaced");
        assertEquals(List.of("kept"), eventBus.stickyEvents("survivor", String.class));
        List<String> replayed = new ArrayList<>();
        eventBus.register(new Object() {
            @Subscribe(sticky = true)
            public void on(String event) {
                replayed.add(event);
            }
        }, "survivor");
        assertEquals(List.of("kept"), replayed);
        assertTrue(eventBus.removeStickyEvent("survivor", "kept"));
        assertFalse(eventBus.removeAllStickyEvents());
    }
}
