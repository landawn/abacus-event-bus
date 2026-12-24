package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Method;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.util.ThreadMode;

@Tag("unit")
public class EventBusSubIdentifierTest extends TestBase {

    @Test
    void identifier_whenMetadataDiffers_preservesEqualityAndHashCodeContracts() throws Exception {
        Handler handler = new Handler();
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
        assertTrue(bound.filterState == null, "Unfiltered handlers must not allocate FilterState");

        Method zeroInterval = Handler.class.getMethod("zeroInterval", String.class);
        Method negativeInterval = Handler.class.getMethod("negativeInterval", String.class);
        EventBus.SubIdentifier zeroSub = new EventBus.SubIdentifier(prototype(zeroInterval, String.class), handler, null, null);
        EventBus.SubIdentifier negSub = new EventBus.SubIdentifier(prototype(negativeInterval, String.class), handler, null, null);
        assertEquals(0L, zeroSub.intervalMillis);
        assertEquals(0L, negSub.intervalMillis);
        assertTrue(negSub.filterState == null, "Non-positive intervalMillis disables throttling without FilterState");

        Method genericOn = Subscriber.class.getMethod("on", Object.class);
        EventBus.SubIdentifier strings = prototype(genericOn, String.class);
        EventBus.SubIdentifier numbers = prototype(genericOn, Number.class);
        assertNotEquals(strings, numbers, "Resolved generic event types are part of subscriber identity");
    }

    @ParameterizedTest
    @ValueSource(longs = { 0, -1_000_000_000L, 1_000_000_000L, Long.MAX_VALUE - 1, Long.MIN_VALUE + 1 })
    void interval_whenMonotonicTimestampReachesBoundary_acceptsNextEvent(long firstPostTime) throws NoSuchMethodException {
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

    private static EventBus.SubIdentifier prototype(final Method method, final Class<?> eventType) {
        return new EventBus.SubIdentifier(method, method, eventType, null, false);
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
}
