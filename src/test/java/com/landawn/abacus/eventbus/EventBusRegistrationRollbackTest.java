package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.eventbus.EventTypeFixtures.IntegerHandler;
import com.landawn.abacus.eventbus.StringSubscriberFixtures.StringSubscriber;

/** A failed handler or route insertion must leave the previous registration and its filter history intact. */
@Tag("unit")
public class EventBusRegistrationRollbackTest extends TestBase {

    private final EventBus eventBus = EventBus.create();

    /** A failed attempt must leave neither a subscriber nor a route, whether the caller retries or removes it. */
    @ParameterizedTest(name = "handlers={0}, retry={1}")
    @CsvSource({ "1, false", "1, true", "2, false", "2, true" })
    void register_whenRouteCreationRunsOutOfMemory_allowsRetryAndRemoval(final int handlers, final boolean retry) throws Exception {
        final Field routes = accessibleField(EventBus.class, "routes");
        final Object original = routes.get(eventBus);
        routes.set(eventBus, new ConcurrentHashMap<>() {
            private static final long serialVersionUID = 1L;

            @Override
            public Object computeIfAbsent(final Object key, final Function<? super Object, ?> mapping) {
                throw new OutOfMemoryError("simulated");
            }
        });
        final StringSubscriber single = new StringSubscriber();
        final TwoChannelHandler pair = new TwoChannelHandler();
        final Object subscriber = handlers == 1 ? single : pair;
        final String eventId = handlers == 1 ? "first" : null;
        assertEquals("simulated", assertThrows(OutOfMemoryError.class, () -> eventBus.register(subscriber, eventId)).getMessage());
        routes.set(eventBus, original);
        assertEquals(0, eventBus.countOfSubscribers());
        assertFalse(eventBus.hasAnySubscribers(String.class));

        if (retry) {
            eventBus.register(subscriber, eventId);
            assertEquals(1, eventBus.countOfSubscribers());
            assertEquals(List.of(subscriber), eventBus.allSubscribers());
            eventBus.post("first", "event").post("second", "event");
            if (handlers == 1) {
                assertEquals(List.of("event"), single.receivedEvents);
            } else {
                assertEquals(List.of("first:event", "second:event"), pair.received);
            }
        }

        eventBus.unregister(subscriber);
        assertEquals(0, eventBus.countOfSubscribers());
        assertEquals(List.of(), eventBus.allSubscribers());
        assertFalse(eventBus.hasAnySubscribers(String.class));
        assertFalse(eventBus.hasSubscribers("first", String.class));
    }

    @Test
    void register_whenSecondRouteFails_rollsBackBeforeUnrelatedReplacement() throws Exception {
        final Field routes = accessibleField(EventBus.class, "routes");
        final var failing = new ConcurrentHashMap<>() {
            private static final long serialVersionUID = 1L;

            @Override
            public Object computeIfAbsent(final Object key, final Function<? super Object, ?> mapping) {
                if (size() == 1 && !containsKey(key)) {
                    throw new OutOfMemoryError("second route");
                }
                return super.computeIfAbsent(key, mapping);
            }
        };
        routes.set(eventBus, failing);
        final IntegerHandler existing = new IntegerHandler();
        final TwoChannelHandler pair = new TwoChannelHandler();
        eventBus.register(existing);
        assertEquals("second route", assertThrows(OutOfMemoryError.class, () -> eventBus.register(pair)).getMessage());
        assertTrue(failing.isEmpty());
        eventBus.register(existing);
        assertEquals(1, eventBus.countOfSubscribers());
        assertEquals(List.of(existing), eventBus.allSubscribers());
        assertFalse(eventBus.hasAnySubscribers(String.class));
        eventBus.post("first", "ignored").post("second", "ignored");
        assertTrue(pair.received.isEmpty());
    }

    @Test
    void register_whenMovingToNewRouteFails_preservesOldRouteUntilRemoval() throws Exception {
        final Field routes = accessibleField(EventBus.class, "routes");
        final var failing = new ConcurrentHashMap<>() {
            private static final long serialVersionUID = 1L;

            @Override
            public Object computeIfAbsent(final Object key, final Function<? super Object, ?> mapping) {
                if ("new".equals(key)) {
                    throw new OutOfMemoryError("new route");
                }
                return super.computeIfAbsent(key, mapping);
            }
        };
        routes.set(eventBus, failing);
        final StringSubscriber subscriber = new StringSubscriber();
        for (int i = 0; i < 5; i++) {
            final String oldId = "old-" + i;
            eventBus.register(subscriber, oldId);
            assertEquals("new route", assertThrows(OutOfMemoryError.class, () -> eventBus.register(subscriber, "new")).getMessage());
            assertEquals(List.of(subscriber), eventBus.subscribers(oldId, String.class));
            eventBus.post(oldId, oldId).post("new", "ignored").unregister(subscriber);
            assertTrue(failing.isEmpty(), "The original route must be released too");
        }
        assertEquals(List.of("old-0", "old-1", "old-2", "old-3", "old-4"), subscriber.receivedEvents);
    }

    @Test
    void register_whenSameRouteInsertionFailsAfterAdd_keepsPreviousFilterHistory() throws Exception {
        final List<String> received = new ArrayList<>();
        final Object subscriber = new Object() {
            @Subscribe(deduplicate = true)
            public void on(final String event) {
                received.add(event);
            }
        };
        eventBus.register(subscriber).post("first");
        final Object route = accessibleField(EventBus.class, "unqualifiedRoute").get(eventBus);
        final Field handlers = accessibleField(route.getClass(), "handlers");
        final var failing = new LinkedHashSet<>() {
            private static final long serialVersionUID = 1L;
            boolean fail;

            @Override
            public boolean add(final Object value) {
                final boolean added = super.add(value);
                if (fail) {
                    throw new OutOfMemoryError("after insertion");
                }
                return added;
            }
        };
        failing.addAll((Set<?>) handlers.get(route));
        handlers.set(route, failing);
        failing.fail = true;
        assertEquals("after insertion", assertThrows(OutOfMemoryError.class, () -> eventBus.register(subscriber)).getMessage());
        eventBus.post("first").post("second");
        assertEquals(List.of("first", "second"), received);
        failing.fail = false;
        eventBus.register(subscriber).post("second").unregister(subscriber);
        assertEquals(List.of("first", "second", "second"), received);
        assertTrue(failing.isEmpty());
    }

    @Test
    void register_whenHandlerInsertionFailsBeforeAdd_countsSubscriberOnRetry() throws Exception {
        final Object route = accessibleField(EventBus.class, "unqualifiedRoute").get(eventBus);
        final Field handlers = accessibleField(route.getClass(), "handlers");
        final Object original = handlers.get(route);
        handlers.set(route, new LinkedHashSet<>() {
            private static final long serialVersionUID = 1L;

            @Override
            public boolean add(final Object handler) {
                throw new OutOfMemoryError("simulated");
            }
        });
        final StringSubscriber subscriber = new StringSubscriber();
        assertEquals("simulated", assertThrows(OutOfMemoryError.class, () -> eventBus.register(subscriber)).getMessage());
        handlers.set(route, original);

        eventBus.register(subscriber);

        assertEquals(1, eventBus.countOfSubscribers());
        assertEquals(List.of(subscriber), eventBus.allSubscribers());
        eventBus.post("event");
        assertEquals(List.of("event"), subscriber.receivedEvents);
    }

    public static class TwoChannelHandler {
        final List<String> received = new ArrayList<>();

        @Subscribe(eventId = "first")
        public void onFirst(final String event) {
            received.add("first:" + event);
        }

        @Subscribe(eventId = "second")
        public void onSecond(final String event) {
            received.add("second:" + event);
        }
    }
}
