package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.util.ThreadMode;

@Tag("unit")
public class EventBusDeliveryTest extends TestBase {

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void post_whenDescribingFailureThrowsError_deliversToNextHandler(boolean linkageFailure) {
        EventBus bus = EventBus.create();
        Object payload = new Object() {
            @Override
            public String toString() {
                if (linkageFailure) {
                    throw new NoClassDefFoundError("missing formatter");
                }
                throw new AssertionError("invalid diagnostic state");
            }
        };
        List<Object> received = new ArrayList<>();
        bus.register((Subscriber<Object>) event -> {
            throw new IllegalStateException("handler failed");
        }, "id");
        bus.register((Subscriber<Object>) received::add, "id");

        assertDoesNotThrow(() -> bus.post("id", payload));

        assertEquals(1, received.size());
        assertSame(payload, received.getFirst());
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

    @Test
    void primitiveQueries_whenGivenArraysOrVoid_preserveArrayTypesAndExcludeVoid() {
        EventBus bus = EventBus.create();
        List<int[]> received = new ArrayList<>();
        bus.register(new Object() {
            @Subscribe
            public void on(int[] event) {
                received.add(event);
            }
        });
        int[] primitive = { 1 };
        Integer[] boxed = { 2 };
        bus.postSticky(primitive).postSticky(boxed);

        assertEquals(1, received.size());
        assertSame(primitive, received.getFirst());
        assertSame(primitive, bus.stickyEvents(int[].class).getFirst());
        assertSame(boxed, bus.stickyEvents(Integer[].class).getFirst());
        assertTrue(bus.hasSubscribers(null, int[].class));
        assertFalse(bus.hasSubscribers("", Integer[].class));
        assertFalse(bus.hasSubscribers(Integer[].class));

        bus.register((Subscriber<Object>) event -> {
        }, "all");
        assertTrue(bus.hasAnySubscribers(Void.class));
        assertTrue(bus.hasSubscribers("all", Void.class));
        assertFalse(bus.hasSubscribers(Void.class));
        assertFalse(bus.hasAnySubscribers(void.class));
        assertFalse(bus.hasSubscribers(void.class));
        assertFalse(bus.hasSubscribers("all", void.class));
        assertTrue(bus.subscribers("all", void.class).isEmpty());
        assertTrue(bus.stickyEvents(void.class).isEmpty());
        assertFalse(bus.removeStickyEvents(void.class));
        assertTrue(bus.removeStickyEvents(int[].class));
        assertTrue(bus.stickyEvents(int[].class).isEmpty());
        assertSame(boxed, bus.stickyEvents(Integer[].class).getFirst());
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
}
