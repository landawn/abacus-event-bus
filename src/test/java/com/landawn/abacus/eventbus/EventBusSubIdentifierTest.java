package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Method;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.util.ThreadMode;

/** Interval boundaries, per-handler filter allocation, type eligibility and registration identity. */
@Tag("unit")
public class EventBusSubIdentifierTest extends TestBase {

    @ParameterizedTest
    @ValueSource(longs = { 0, -1_000_000_000L, 1_000_000_000L, Long.MAX_VALUE - 1, Long.MIN_VALUE + 1 })
    void isWithinPostInterval_whenMonotonicTimestampReachesBoundary_acceptsNextEvent(long firstPostTime) throws NoSuchMethodException {
        class SubscriberWithInterval {
            @Subscribe(intervalMillis = 100)
            public void onEvent(String event) {
                // No-op: this test exercises the interval state carried by the subscriber metadata.
            }
        }

        final Method method = SubscriberWithInterval.class.getDeclaredMethod("onEvent", String.class);
        final EventBus.SubIdentifier sub = new EventBus.SubIdentifier(prototype(method, String.class), new SubscriberWithInterval(), null, null);
        final long intervalNanos = TimeUnit.MILLISECONDS.toNanos(100);

        assertFalse(sub.isWithinPostInterval(firstPostTime));

        sub.filterState.lastPostTimeNanos = firstPostTime;
        sub.filterState.hasPosted = true;

        assertTrue(sub.isWithinPostInterval(firstPostTime));
        assertTrue(sub.isWithinPostInterval(firstPostTime + intervalNanos - 1));
        assertFalse(sub.isWithinPostInterval(firstPostTime + intervalNanos));
        assertFalse(sub.isWithinPostInterval(firstPostTime - 1));
    }

    @ParameterizedTest
    @ValueSource(strings = { "zeroInterval", "negativeInterval" })
    void bind_whenIntervalIsNonPositive_disablesThrottlingWithoutAllocatingFilterState(String methodName) throws Exception {
        Method method = Handler.class.getMethod(methodName, String.class);
        var identifier = new EventBus.SubIdentifier(prototype(method, String.class), new Handler(), null, null);

        assertEquals(0L, identifier.intervalMillis);
        assertNull(identifier.filterState, "Non-positive intervals disable throttling without allocating FilterState");
    }

    @Test
    void acceptsType_whenIntersectionBoundsDiffer_distinguishesAcceptedTypesAndMetadata() throws Exception {
        Method on = Subscriber.class.getMethod("on", Object.class);
        var unrestricted = new EventBus.SubIdentifier(on, on, Number.class, null, true);
        var comparable = new EventBus.SubIdentifier(on, on, Number.class, new Class<?>[] { Comparable.class }, true);
        var equivalent = new EventBus.SubIdentifier(on, on, Number.class, new Class<?>[] { Comparable.class }, true);

        assertTrue(unrestricted.acceptsType(AtomicInteger.class));
        assertFalse(comparable.acceptsType(AtomicInteger.class));
        assertNotEquals(unrestricted, comparable);
        assertEquals(comparable, equivalent);
        assertEquals(comparable.hashCode(), equivalent.hashCode());
    }

    @Test
    void equals_whenComparingPrototypes_includesMethodAndResolvedType() throws Exception {
        Method on = Handler.class.getMethod("on", String.class);
        Method other = Handler.class.getMethod("other", String.class);

        EventBus.SubIdentifier protoA = prototype(on, String.class);
        EventBus.SubIdentifier protoB = prototype(on, String.class);
        EventBus.SubIdentifier protoOther = prototype(other, String.class);

        assertEquals(protoA, protoA);
        assertEquals(protoA, protoB);
        assertEquals(protoA.hashCode(), protoB.hashCode());
        assertNotEquals(protoA, protoOther);
        assertNotEquals(protoA, "not-an-identifier");
        assertNotEquals(protoA, null);

        Method genericOn = Subscriber.class.getMethod("on", Object.class);
        EventBus.SubIdentifier strings = prototype(genericOn, String.class);
        EventBus.SubIdentifier numbers = prototype(genericOn, Number.class);
        assertNotEquals(strings, numbers, "Resolved generic event types are part of subscriber identity");
    }

    @Test
    void equals_whenComparingBoundHandlers_includesSubscriberIdentityEventIdAndThreadMode() throws Exception {
        Handler handler = new Handler();
        EventBus.SubIdentifier protoA = prototype(Handler.class.getMethod("on", String.class), String.class);
        EventBus.SubIdentifier bound = new EventBus.SubIdentifier(protoA, handler, "id", ThreadMode.DEFAULT);
        EventBus.SubIdentifier boundSame = new EventBus.SubIdentifier(protoA, handler, "id", ThreadMode.DEFAULT);
        EventBus.SubIdentifier boundOtherId = new EventBus.SubIdentifier(protoA, handler, "other", ThreadMode.DEFAULT);
        EventBus.SubIdentifier boundOtherInstance = new EventBus.SubIdentifier(protoA, new Handler(), "id", ThreadMode.DEFAULT);
        EventBus.SubIdentifier boundOtherMode = new EventBus.SubIdentifier(protoA, handler, "id", ThreadMode.THREAD_POOL_EXECUTOR);

        assertEquals(bound, boundSame);
        assertEquals(bound.hashCode(), boundSame.hashCode());
        assertNotEquals(bound, boundOtherId);
        assertNotEquals(bound, boundOtherInstance);
        assertNotEquals(bound, boundOtherMode);
        assertTrue(bound.toString().contains("on"));
        assertTrue(bound.toString().contains("intervalMillis="));
        assertNull(bound.filterState, "Unfiltered handlers must not allocate FilterState");
    }

    @ParameterizedTest
    @ValueSource(classes = { Strict.class, Sticky.class, Throttled.class, Deduplicating.class })
    void equals_whenSameImplementationInheritsDifferentSettings_distinguishesHandlers(Class<?> contract) throws Exception {
        // Discovery can obtain the annotation from an interface and invoke its implementation on a superclass.
        Method implementation = Handler.class.getMethod("on", String.class);
        Method declaration = contract.getMethod("on", String.class);
        var inherited = new EventBus.SubIdentifier(declaration, implementation, String.class, null, false);
        assertNotEquals(prototype(implementation, String.class), inherited);
    }

    @Test
    void equals_whenRegistrationIsReplaced_distinguishesOldAndNewSnapshots() throws Exception {
        Method resolve = EventBus.class.getDeclaredMethod("resolveSubscribers", String.class);
        resolve.setAccessible(true);
        Subscriber<String> listener = event -> {
        };
        EventBus bus = EventBus.create().register(listener, "messages");
        EventBus.SubIdentifier[] original = (EventBus.SubIdentifier[]) resolve.invoke(bus, "messages");

        bus.register(listener, "messages");
        EventBus.SubIdentifier[] replacement = (EventBus.SubIdentifier[]) resolve.invoke(bus, "messages");

        assertEquals(1, original.length);
        assertEquals(1, replacement.length);
        assertNotEquals(original[0], replacement[0], "Both generations can coexist during registration");
    }

    interface Strict {
        @Subscribe(strictEventType = true)
        void on(String event);
    }

    interface Sticky {
        @Subscribe(sticky = true)
        void on(String event);
    }

    interface Throttled {
        @Subscribe(intervalMillis = 1)
        void on(String event);
    }

    interface Deduplicating {
        @Subscribe(deduplicate = true)
        void on(String event);
    }

    public static class Handler {
        public void on(String event) {
        }

        public void other(String event) {
        }

        @Subscribe(intervalMillis = 0)
        public void zeroInterval(String event) {
        }

        @Subscribe(intervalMillis = -5)
        public void negativeInterval(String event) {
        }
    }

    private static EventBus.SubIdentifier prototype(final Method method, final Class<?> eventType) {
        return new EventBus.SubIdentifier(method, method, eventType, null, false);
    }
}
