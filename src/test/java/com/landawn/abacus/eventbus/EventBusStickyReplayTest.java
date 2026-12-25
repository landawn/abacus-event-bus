package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.eventbus.EventTypeFixtures.BaseEvent;
import com.landawn.abacus.eventbus.EventTypeFixtures.SubEvent;
import com.landawn.abacus.eventbus.StringSubscriberFixtures.StickyStringSubscriber;
import com.landawn.abacus.eventbus.StringSubscriberFixtures.StringSubscriber;
import com.landawn.abacus.util.ThreadMode;

@Tag("unit")
public class EventBusStickyReplayTest extends TestBase {

    private final EventBus eventBus = EventBus.create();

    // Selection and filtering during registration

    @Test
    void register_whenStickyEventWasPostedFirst_replaysItOnce() {
        StickyStringSubscriber subscriber = new StickyStringSubscriber();

        assertSame(eventBus, eventBus.postSticky("Sticky Message"));

        eventBus.register(subscriber);

        assertEquals(List.of("Sticky Message"), subscriber.receivedEvents);
    }

    @Test
    void register_whenHandlerIsNotSticky_skipsRetainedEvents() {
        eventBus.postSticky("old sticky");

        StringSubscriber nonSticky = new StringSubscriber();
        eventBus.register(nonSticky);

        assertTrue(nonSticky.receivedEvents.isEmpty());
    }

    @Test
    void register_whenMultipleEventsAreRetained_replaysEachEvent() {
        eventBus.postSticky("sticky1");
        eventBus.postSticky("sticky2");

        StickyStringSubscriber subscriber = new StickyStringSubscriber();
        eventBus.register(subscriber);

        assertHaveSameElements(List.of("sticky1", "sticky2"), subscriber.receivedEvents);
    }

    @ParameterizedTest(name = "posted to {0}, registered on {1}")
    @CsvSource({ "stickyEvent, stickyEvent, Sticky Message, true", "id1,         id2,         sticky msg,     false" })
    void register_whenStickyEventHasAnId_replaysOnlyOnMatchingChannel(String postedId, String subscriberId, String message, boolean matches) {
        StickyStringSubscriber subscriber = new StickyStringSubscriber();
        eventBus.postSticky(postedId, message);

        eventBus.register(subscriber, subscriberId);

        assertEquals(matches ? List.of(message) : List.of(), subscriber.receivedEvents);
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
    void register_whenStickyHandlersUseDifferentChannels_replaysEachHandlersOwnSnapshot() {
        eventBus.postSticky("first", "a").postSticky("second", "b").postSticky("unqualified");
        List<String> received = new ArrayList<>();
        Object subscriber = new Object() {
            @Subscribe(sticky = true, eventId = "first")
            public void first(String event) {
                received.add("first:" + event);
            }

            @Subscribe(sticky = true, eventId = "second")
            public void second(String event) {
                received.add("second:" + event);
            }
        };

        eventBus.register(subscriber);
        assertHaveSameElements(List.of("first:a", "second:b"), received);

        received.clear();
        eventBus.register(subscriber, "second");
        assertHaveSameElements(List.of("first:b", "second:b"), received);
    }

    @Test
    void register_whenMethodReferenceTargetsAnnotatedSubinterface_replaysAndFiltersByDeclaredType() {
        List<String> received = new ArrayList<>();
        StatusListener listener = received::add;

        eventBus.postSticky("ready");
        eventBus.register(listener);
        assertEquals(List.of(listener), eventBus.subscribers(String.class));
        assertTrue(eventBus.subscribers(Integer.class).isEmpty());
        eventBus.post("busy");
        eventBus.unregister(listener);
        eventBus.post("done");

        assertEquals(List.of("ready", "busy"), received);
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
    void register_whenStickyHandlerUsesStrictEventType_replaysOnlyExactRuntimeType() {
        BaseEvent base = new BaseEvent();
        SubEvent sub = new SubEvent();
        eventBus.postSticky(base).postSticky(sub);
        List<BaseEvent> received = new ArrayList<>();
        Object strictSticky = new Object() {
            @Subscribe(sticky = true, strictEventType = true)
            public void on(BaseEvent event) {
                received.add(event);
            }
        };

        eventBus.register(strictSticky);

        assertEquals(List.of(base), received);
    }

    // Reentrant changes while a replay is in progress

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
    void register_whenFirstReplayRemovesNamedChannel_skipsPendingReplayButKeepsLiveSubscription() {
        eventBus.postSticky("id", "a").postSticky("id", "b");
        List<String> received = new ArrayList<>();
        eventBus.register(new Object() {
            @Subscribe(sticky = true, eventId = "id")
            public void on(String event) {
                received.add(event);
                eventBus.removeStickyEvents("id", String.class);
            }
        });

        assertEquals(1, received.size());
        assertTrue(List.of("a", "b").contains(received.getFirst()));
        assertTrue(eventBus.stickyEvents("id", String.class).isEmpty());
        eventBus.post("id", "live");
        assertEquals(List.of(received.getFirst(), "live"), received);
    }

    @Test
    void register_whenStickyEventIsReplacedDuringReplay_doesNotReplayRemovedEvent() {
        eventBus.postSticky("first").postSticky("second");
        List<String> received = new ArrayList<>();
        AtomicReference<String> removed = new AtomicReference<>();
        AtomicReference<Boolean> removalSucceeded = new AtomicReference<>();
        Object subscriber = new Object() {
            @Subscribe(sticky = true)
            public void on(final String event) {
                received.add(event);

                if (removed.get() == null) {
                    // Replay order is unspecified, so replace whichever event has not been replayed yet; the
                    // replacement is delivered live, reentrantly.
                    removed.set("first".equals(event) ? "second" : "first");
                    removalSucceeded.set(eventBus.removeStickyEvent(removed.get()));
                    eventBus.postSticky("third");
                }
            }
        };

        eventBus.register(subscriber);

        assertEquals(2, received.size());
        assertEquals(Boolean.TRUE, removalSucceeded.get());
        assertEquals("third", received.get(1));
        assertFalse(received.contains(removed.get()));
    }

    @Test
    void register_whenPendingEventIsRemovedAndReposted_skipsItsOldReplay() {
        String first = new String("same");
        String second = new String("same");
        eventBus.postSticky(first).postSticky(second);
        List<String> received = new ArrayList<>();
        AtomicBoolean removed = new AtomicBoolean();
        eventBus.register(new Object() {
            @Subscribe(sticky = true)
            public void on(String event) {
                received.add(event);
                if (received.size() == 1) {
                    // Either identity can be replayed first. Reuse the other one for a new live delivery.
                    String pending = event == first ? second : first;
                    removed.set(eventBus.removeStickyEvent(pending));
                    eventBus.postSticky(pending);
                }
            }
        });

        assertTrue(removed.get());
        assertEquals(2, received.size());
        assertSame(received.get(0) == first ? second : first, received.get(1));
        assertEquals(2, eventBus.stickyEvents(String.class).size());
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
        AtomicBoolean removed = new AtomicBoolean();
        eventBus.register(new Object() {
            @Subscribe(sticky = true, eventId = "id")
            public void on(String event) {
                received.add(event);
                if (received.size() == 1) {
                    String pending = "a".equals(event) ? "b" : "a";
                    // Posting the same instance to another channel does not evict it from "id";
                    // removing and reposting it on "id" ends its old retention and delivers live once.
                    eventBus.postSticky("other", pending);
                    removed.set(eventBus.removeStickyEvent("id", pending));
                    eventBus.postSticky("id", pending);
                }
            }
        });

        assertTrue(removed.get());
        assertEquals(3, received.size());
        assertTrue(received.containsAll(List.of("a", "b", "c")));
        assertEquals(1, eventBus.stickyEvents("other", String.class).size());
    }

    @ParameterizedTest(name = "removeAll={0}")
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

    @ParameterizedTest(name = "eventId={0}")
    @ValueSource(strings = { "", "channel" })
    void register_whenRemoveAllAndRepostHappenDuringReplay_skipsOriginalRetentions(String eventId) {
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

    // Retention removal after replay has begun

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

    private interface StatusListener extends Subscriber<String> {
        @Override
        @Subscribe(sticky = true)
        void on(String status);
    }
}
