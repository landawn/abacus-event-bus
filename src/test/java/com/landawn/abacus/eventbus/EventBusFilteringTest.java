package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.util.ThreadMode;

/** Posting intervals and equality checks, including reentry during deduplication. */
@Tag("unit")
public class EventBusFilteringTest extends TestBase {

    @ParameterizedTest(name = "negativeInterval={0}")
    @ValueSource(booleans = { false, true })
    void post_whenIntervalIsNonPositive_deliversEveryEvent(boolean negativeInterval) {
        EventBus eventBus = EventBus.create();
        List<String> received = new ArrayList<>();
        Object subscriber = negativeInterval ? new NegativeIntervalSubscriber(received) : new ZeroIntervalSubscriber(received);
        eventBus.register(subscriber);

        eventBus.post("same").post("same").post("same");

        assertEquals(List.of("same", "same", "same"), received);
    }

    @Test
    void post_whenMinimumIntervalExpires_deliversNextEvent() throws InterruptedException {
        EventBus eventBus = EventBus.create();
        List<String> received = new ArrayList<>();
        Object subscriber = new Object() {
            @Subscribe(intervalMillis = 20)
            public void onEvent(String event) {
                received.add(event);
            }
        };
        eventBus.register(subscriber);

        eventBus.post("first");
        TimeUnit.MILLISECONDS.sleep(30);
        eventBus.post("after interval");

        assertEquals(List.of("first", "after interval"), received);
    }

    @Test
    void post_whenIntervalIsMaximal_deliversFirstEventAndSuppressesNext() {
        EventBus eventBus = EventBus.create();
        List<String> received = new ArrayList<>();
        eventBus.register(new Object() {
            @Subscribe(intervalMillis = Long.MAX_VALUE)
            public void onEvent(String event) {
                received.add(event);
            }
        });

        eventBus.post("first");
        eventBus.post("second");

        assertEquals(List.of("first"), received);
    }

    @Test
    void post_whenConsecutiveEventsAreEqual_suppressesOnlyConsecutiveDuplicates() {
        EventBus eventBus = EventBus.create();
        List<String> receivedEvents = new ArrayList<>();
        Object subscriber = new Object() {
            @Subscribe(deduplicate = true)
            public void onEvent(String event) {
                receivedEvents.add(event);
            }
        };
        eventBus.register(subscriber);

        eventBus.post("Event A");
        eventBus.post("Event A");
        eventBus.post("Event B");
        eventBus.post("Event B");
        eventBus.post("Event A");

        assertEquals(List.of("Event A", "Event B", "Event A"), receivedEvents);
    }

    @Test
    void post_whenIntervalAndDeduplicationAreCombined_dropsWithinIntervalAndSuppressesEqualAfterExpiry() throws InterruptedException {
        EventBus eventBus = EventBus.create();
        List<String> received = new ArrayList<>();
        eventBus.register(new Object() {
            @Subscribe(intervalMillis = 25, deduplicate = true)
            public void onEvent(String event) {
                received.add(event);
            }
        });

        eventBus.post("first").post("second");
        assertEquals(List.of("first"), received);

        TimeUnit.MILLISECONDS.sleep(40);
        eventBus.post("first");
        assertEquals(List.of("first"), received);

        eventBus.post("second");
        assertEquals(List.of("first", "second"), received);
    }

    @ParameterizedTest
    @EnumSource(value = ThreadMode.class, names = { "DEFAULT", "THREAD_POOL_EXECUTOR" })
    @ResourceLock("eventbus-logger")
    void post_whenIncomingEventEqualityThrows_keepsDeliveringLaterEvents(ThreadMode mode) {
        EventBus bus = EventBus.create("inline", Runnable::run);
        List<String> received = new ArrayList<>();
        bus.register(new Object() {
            @Subscribe(deduplicate = true)
            public void onEvent(NullableName event) {
                received.add(event.name);
            }
        }, mode);

        // The posted event is asked whether it equals the previous one, so the broken equals() of the unnamed event
        // fails only its own post; asked of the previous event instead, it would be accepted and then reject every
        // later post.
        bus.post(new NullableName("alice")).post(new NullableName(null)).post(new NullableName("bob")).post(new NullableName("bob"));

        assertEquals(List.of("alice", "bob"), received);
    }

    @ParameterizedTest
    @EnumSource(value = ThreadMode.class, names = { "DEFAULT", "THREAD_POOL_EXECUTOR" })
    void post_whenEqualityRepostsChangedPreviousInstance_rechecksForDuplicates(ThreadMode mode) {
        EventBus bus = EventBus.create("reentrant", Runnable::run);
        List<Integer> received = new ArrayList<>();
        bus.register(new Object() {
            @Subscribe(deduplicate = true)
            public void on(MutableEvent event) {
                received.add(event.value);
            }
        }, mode);
        MutableEvent first = new MutableEvent(1);
        MutableEvent incoming = new MutableEvent(2);
        incoming.onCompare = () -> {
            // Restore the original reference with a different value while equals() runs outside the lock.
            bus.post(new MutableEvent(3));
            first.value = 2;
            bus.post(first);
        };

        bus.post(first).post(incoming);

        assertEquals(List.of(1, 3, 2), received);
    }

    private static final class NullableName {
        final String name;

        NullableName(String name) {
            this.name = name;
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof NullableName event && name.equals(event.name); // throws if this name is null
        }

        @Override
        public int hashCode() {
            return 0;
        }
    }

    private static final class MutableEvent {
        int value;
        Runnable onCompare;

        MutableEvent(int value) {
            this.value = value;
        }

        @Override
        public boolean equals(Object other) {
            boolean equal = other instanceof MutableEvent event && value == event.value;
            Runnable action = onCompare;
            if (action != null) {
                onCompare = null;
                action.run();
            }
            return equal;
        }

        @Override
        public int hashCode() {
            return value;
        }
    }

    private static class ZeroIntervalSubscriber {
        final List<String> received;

        ZeroIntervalSubscriber(List<String> received) {
            this.received = received;
        }

        @Subscribe(intervalMillis = 0)
        public void onEvent(String event) {
            received.add(event);
        }
    }

    private static class NegativeIntervalSubscriber extends ZeroIntervalSubscriber {
        NegativeIntervalSubscriber(List<String> received) {
            super(received);
        }

        @Override
        @Subscribe(intervalMillis = -1)
        public void onEvent(String event) {
            received.add(event);
        }
    }
}
