package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.util.ThreadMode;

@Tag("unit")
public class EventBusRegistrationTest extends TestBase {

    private EventBus eventBus;

    @BeforeEach
    void setUp() {
        eventBus = EventBus.create();
    }

    @ParameterizedTest(name = "overload={0}")
    @EnumSource(RegistrationOverload.class)
    void register_whenAnnotatedOverloadIsUsed_tracksSubscriberAndDeliversOnSelectedChannel(RegistrationOverload overload) {
        StringSubscriber subscriber = new StringSubscriber();

        assertSame(eventBus, overload.register(eventBus, subscriber));

        assertEquals(List.of(subscriber), eventBus.allSubscribers());
        assertEquals(List.of(subscriber), eventBus.subscribers(overload.eventId, String.class));
        eventBus.post(overload.eventId, "matching");
        eventBus.post("other", "ignored");
        assertEquals(List.of("matching"), subscriber.receivedEvents);
    }

    @ParameterizedTest(name = "callback={0}, explicitMode={1}")
    @MethodSource("callbackRegistrations")
    void register_whenCallbackFormIsSupported_deliversMatchingEvents(CallbackStyle style, boolean explicitMode) {
        List<String> received = new ArrayList<>();
        Subscriber<String> subscriber = style.create(received);

        EventBus result = explicitMode ? eventBus.register(subscriber, "callback", ThreadMode.DEFAULT) : eventBus.register(subscriber, "callback");

        assertSame(eventBus, result);
        assertEquals(List.of(subscriber), eventBus.subscribers("callback", String.class));
        eventBus.post("other", "ignored").post("callback", "first").post("callback", "second");
        assertEquals(List.of("first", "second"), received);
    }

    @ParameterizedTest(name = "eventId={0}")
    @NullAndEmptySource
    @ValueSource(strings = "override")
    void register_whenIdOverrideIsProvided_usesOverrideOrAnnotationDefault(String eventId) {
        List<String> received = new ArrayList<>();
        Object subscriber = new Object() {
            @Subscribe(eventId = "annotated")
            public void onEvent(String event) {
                received.add(event);
            }
        };
        String selectedId = eventId == null || eventId.isEmpty() ? "annotated" : eventId;
        String otherId = selectedId.equals("annotated") ? "override" : "annotated";

        eventBus.register(subscriber, eventId);
        eventBus.post(selectedId, "matching").post(otherId, "ignored").post("unqualified");

        assertEquals(List.of("matching"), received);
        assertEquals(List.of(subscriber), eventBus.subscribers(selectedId, String.class));
        assertTrue(eventBus.subscribers(otherId, String.class).isEmpty());
    }

    @Test
    void register_whenSameInstanceIsRegisteredAgain_replacesPreviousChannel() {
        StringSubscriber subscriber = new StringSubscriber();
        eventBus.register(subscriber, "id1");
        eventBus.register(subscriber, "id2");

        assertEquals(1, eventBus.allSubscribers().size());

        eventBus.post("id1", "msg1");
        eventBus.post("id2", "msg2");

        assertEquals(List.of("msg2"), subscriber.receivedEvents);

        eventBus.unregister(subscriber);
    }

    @Test
    void register_whenSubscribersAreEqual_tracksEachInstanceSeparately() {
        EqualSubscriber first = new EqualSubscriber("same");
        EqualSubscriber second = new EqualSubscriber("same");

        eventBus.register(first);
        eventBus.register(second);
        eventBus.post("event");

        assertEquals(List.of("event"), first.events);
        assertEquals(List.of("event"), second.events);
        assertEquals(2, eventBus.allSubscribers().size());

        eventBus.unregister(first);
        eventBus.post("event2");

        assertEquals(List.of("event"), first.events);
        assertEquals(List.of("event", "event2"), second.events);
    }

    @Test
    void register_whenNamedObjectSubscriberHasNoId_rejectsUntilIdProvided() {
        final NamedObjectSubscriber subscriber = new NamedObjectSubscriber();

        assertThrows(IllegalArgumentException.class, () -> eventBus.register(subscriber));

        eventBus.register(subscriber, "named-object");
        eventBus.post("named-object", "hello");
        eventBus.post("hello-without-id");

        assertEquals(List.of("hello"), subscriber.received);
        eventBus.unregister(subscriber);
    }

    @Test
    void register_whenNoSubscriberMethodsExist_rejectsSubscriber() {
        Object noMethodSubscriber = new Object();

        assertThrows(IllegalArgumentException.class, () -> eventBus.register(noMethodSubscriber));
    }

    @Test
    void register_whenSubscriberIsNull_rejectsArgument() {
        assertThrows(IllegalArgumentException.class, () -> eventBus.register(null));
        assertThrows(IllegalArgumentException.class, () -> eventBus.register((Object) null, "id"));
        assertThrows(IllegalArgumentException.class, () -> eventBus.register(null, ThreadMode.DEFAULT));
        assertThrows(IllegalArgumentException.class, () -> eventBus.register((Object) null, "id", ThreadMode.DEFAULT));
        assertThrows(IllegalArgumentException.class, () -> eventBus.register((Subscriber<?>) null, "id"));
        assertThrows(IllegalArgumentException.class, () -> eventBus.register((Subscriber<?>) null, "id", ThreadMode.DEFAULT));
        assertEquals(0, eventBus.countOfSubscribers());
    }

    @ParameterizedTest(name = "privateMethod={0}")
    @ValueSource(booleans = { false, true })
    void register_whenAnnotatedMethodIsStatic_rejectsRegardlessOfVisibility(boolean privateMethod) {
        Object subscriber = privateMethod ? new PrivateStaticAnnotatedSubscriber() : new StaticAnnotatedSubscriber();

        IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> eventBus.register(subscriber));

        assertTrue(failure.getMessage().contains("must not be static"), failure.getMessage());
        assertTrue(eventBus.allSubscribers().isEmpty());
    }

    @Test
    void register_whenOnlyAnnotatedMethodIsPrivate_rejectsNonPublicSubscriberMethod() {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> eventBus.register(new PrivateOnlyAnnotatedSubscriber()));
        assertTrue(e.getMessage().contains("must be public"), e.getMessage());
    }

    @Test
    void register_whenNonPublicAnnotatedMethodCoexistsWithPublicHandler_rejectsRegistration() {
        class PackagePrivateHandler {
            @Subscribe
            public void valid(String event) {
            }

            @Subscribe
            void forgottenPublic(Integer event) {
            }
        }
        class ProtectedHandler {
            @Subscribe
            protected void onEvent(String event) {
            }
        }

        assertTrue(assertThrows(IllegalArgumentException.class, () -> eventBus.register(new PackagePrivateHandler())).getMessage().contains("must be public"));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> eventBus.register(new ProtectedHandler())).getMessage().contains("must be public"));
        assertEquals(0, eventBus.countOfSubscribers());
    }

    @Test
    void register_whenInterfaceDeclaresPrivateAnnotatedHelper_ignoresPrivateInterfaceMethod() {
        List<String> received = new ArrayList<>();
        PrivateInterfaceHelperSubscriber subscriber = received::add;

        eventBus.register(subscriber).post("delivered");

        assertEquals(List.of("delivered"), received);
    }

    @Test
    void register_whenTypedLambdaOrMethodReferencePassedDirectly_compilesAndDelivers() {
        List<String> fromLambda = new ArrayList<>();
        List<String> fromMethodRef = new ArrayList<>();
        java.util.function.Consumer<String> sink = fromMethodRef::add;

        eventBus.register((String s) -> fromLambda.add(s), "typed");
        eventBus.register(sink::accept, "typed", ThreadMode.DEFAULT);
        eventBus.post("typed", "hello");

        assertEquals(List.of("hello"), fromLambda);
        assertEquals(List.of("hello"), fromMethodRef);
    }

    @Test
    void unregister_whenNull_isNoOpAndReturnsBus() {
        StringSubscriber registered = new StringSubscriber();
        eventBus.register(registered);
        assertSame(eventBus, eventBus.unregister(null));
        assertEquals(1, eventBus.countOfSubscribers());
    }

    @ParameterizedTest(name = "parameterCount={0}")
    @ValueSource(ints = { 0, 2 })
    void register_whenAnnotatedArityIsInvalid_leavesRegistryEmpty(int parameterCount) {
        class NoParameters {
            @Subscribe
            public void onEvent() {
            }
        }
        class TwoParameters {
            @Subscribe
            public void onEvent(String first, String second) {
            }
        }
        Object subscriber = parameterCount == 0 ? new NoParameters() : new TwoParameters();

        IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> eventBus.register(subscriber));

        assertTrue(failure.getMessage().contains(parameterCount + " parameters"), failure.getMessage());
        assertTrue(eventBus.allSubscribers().isEmpty(), "Invalid methods must not leave partial registrations");
    }

    @ParameterizedTest
    @NullAndEmptySource
    void register_whenLambdaEventIdIsMissing_rejectsRegistration(String eventId) {
        Subscriber<String> subscriber = event -> {
        };

        assertThrows(IllegalArgumentException.class, () -> eventBus.register(subscriber, eventId));
        assertThrows(IllegalArgumentException.class, () -> eventBus.register(subscriber, eventId, ThreadMode.DEFAULT));
        assertEquals(0, eventBus.countOfSubscribers());
    }

    @Test
    void register_whenLambdaUsesUnqualifiedOverload_requiresEventId() {
        List<String> received = new ArrayList<>();
        Subscriber<String> subscriber = received::add;

        assertThrows(IllegalArgumentException.class, () -> eventBus.register(subscriber));
        eventBus.register(subscriber, "required");
        eventBus.post("required", "value");
        assertEquals(List.of("value"), received);
    }

    @Test
    void register_whenReplacementIsInvalid_preservesExistingSubscription() {
        List<String> received = new ArrayList<>();
        Subscriber<String> subscriber = received::add;
        eventBus.register(subscriber, "existing");

        assertThrows(IllegalArgumentException.class, () -> eventBus.register(subscriber));

        assertEquals(List.of(subscriber), eventBus.allSubscribers());
        assertEquals(List.of(subscriber), eventBus.subscribers("existing", String.class));
        eventBus.post("existing", "still registered");
        assertEquals(List.of("still registered"), received);
    }

    @ParameterizedTest(name = "lambdaSubscriber={0}")
    @ValueSource(booleans = { false, true })
    void unregister_whenSubscriberIsRemoved_stopsDeliveryAndRemainsIdempotent(boolean lambdaSubscriber) {
        List<String> received = new ArrayList<>();
        Object subscriber = lambdaSubscriber ? (Subscriber<String>) received::add : new StringSubscriber(received);
        String eventId = lambdaSubscriber ? "callback" : null;
        eventBus.register(subscriber, eventId);
        eventBus.post(eventId, "before");
        assertEquals(List.of("before"), received);

        assertSame(eventBus, eventBus.unregister(subscriber));
        assertSame(eventBus, eventBus.unregister(subscriber));
        eventBus.post(eventId, "after");

        assertEquals(List.of("before"), received);
        assertTrue(eventBus.allSubscribers().isEmpty());
        assertTrue(eventBus.subscribers(eventId, String.class).isEmpty());
    }

    @Test
    void unregister_whenSubscriberIsUnknown_preservesRegisteredSubscribers() {
        StringSubscriber registered = new StringSubscriber();
        eventBus.register(registered);

        assertSame(eventBus, eventBus.unregister(new StringSubscriber()));

        assertEquals(List.of(registered), eventBus.allSubscribers());
        eventBus.post("still registered");
        assertEquals(List.of("still registered"), registered.receivedEvents);
    }

    enum RegistrationOverload {
        SUBSCRIBER(null), SUBSCRIBER_AND_ID("named"), SUBSCRIBER_AND_MODE(null), SUBSCRIBER_ID_AND_MODE("named");

        final String eventId;

        RegistrationOverload(String eventId) {
            this.eventId = eventId;
        }

        EventBus register(EventBus bus, Object subscriber) {
            return switch (this) {
                case SUBSCRIBER -> bus.register(subscriber);
                case SUBSCRIBER_AND_ID -> bus.register(subscriber, eventId);
                case SUBSCRIBER_AND_MODE -> bus.register(subscriber, ThreadMode.DEFAULT);
                case SUBSCRIBER_ID_AND_MODE -> bus.register(subscriber, eventId, ThreadMode.DEFAULT);
            };
        }
    }

    enum CallbackStyle {
        LAMBDA, METHOD_REFERENCE, ANONYMOUS;

        Subscriber<String> create(List<String> received) {
            return switch (this) {
                case LAMBDA -> event -> received.add(event);
                case METHOD_REFERENCE -> received::add;
                case ANONYMOUS -> new Subscriber<>() {
                    @Override
                    public void on(String event) {
                        received.add(event);
                    }
                };
            };
        }
    }

    static final class EqualSubscriber {
        final String id;
        final List<String> events = new ArrayList<>();

        EqualSubscriber(String id) {
            this.id = id;
        }

        @Subscribe
        public void onEvent(String event) {
            events.add(event);
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof EqualSubscriber other && id.equals(other.id);
        }

        @Override
        public int hashCode() {
            return id.hashCode();
        }
    }

    public static class StringSubscriber {
        final List<String> receivedEvents;

        StringSubscriber() {
            this(new ArrayList<>());
        }

        StringSubscriber(List<String> receivedEvents) {
            this.receivedEvents = receivedEvents;
        }

        @Subscribe
        public void onEvent(String event) {
            receivedEvents.add(event);
        }
    }

    public static class StaticAnnotatedSubscriber {
        @Subscribe
        public static void onEvent(String event) {
        }
    }

    public static class NamedObjectSubscriber implements Subscriber<Object> {
        final List<Object> received = new ArrayList<>();

        @Override
        public void on(Object event) {
            received.add(event);
        }
    }

    public static class PrivateStaticAnnotatedSubscriber {
        @Subscribe
        private static void onEvent(String event) {
        }
    }

    public static class PrivateOnlyAnnotatedSubscriber {
        @Subscribe
        private void onEvent(String event) {
        }
    }

    interface PrivateInterfaceHelperSubscriber extends Subscriber<String> {
        @Subscribe
        private void helper(String event) {
            throw new AssertionError("Private interface methods are never inherited");
        }
    }

    private static Stream<Arguments> callbackRegistrations() {
        return Stream.of(CallbackStyle.values()).flatMap(style -> Stream.of(Arguments.of(style, false), Arguments.of(style, true)));
    }

    @Test
    void unregister_whenOneSubscriberSurvivesBurst_releasesPeakTableAndKeepsRegistration() throws Exception {
        final java.lang.reflect.Field registrations = EventBus.class.getDeclaredField("registrations");
        registrations.setAccessible(true);
        final EventBus bus = EventBus.create();
        final List<Object> received = new ArrayList<>();
        final Subscriber<Object> survivor = received::add;
        bus.register(survivor, "id");
        final List<Subscriber<Object>> burst = new ArrayList<>();
        for (int i = 0; i < 1_000; i++) {
            final int index = i;
            // Capture a value so every lambda evaluation creates a distinct instance.
            final Subscriber<Object> subscriber = event -> assertTrue(index >= 0);
            burst.add(subscriber);
            bus.register(subscriber, "id");
        }
        final Object peakTable = registrations.get(bus);

        burst.forEach(bus::unregister);

        assertNotSame(peakTable, registrations.get(bus), "IdentityHashMap never shrinks, so the peak-sized map must be replaced");
        assertEquals(1, bus.countOfSubscribers());
        assertEquals(List.of(survivor), bus.allSubscribers());
        assertTrue(bus.hasAnySubscribers(String.class));
        bus.post("id", "event");
        assertEquals(List.of("event"), received);
        bus.unregister(survivor);
        assertEquals(0, bus.countOfSubscribers());
        assertFalse(bus.hasAnySubscribers(String.class));
    }

    @Test
    void unregister_whenCompactionRunsOutOfMemory_leavesQueriesConsistent() throws Exception {
        final List<Object> subscribers = new ArrayList<>();
        for (int i = 0; i < 64; i++) {
            final Object subscriber = i == 8 ? new IntegerHandler() : new StringSubscriber();
            subscribers.add(subscriber);
            eventBus.register(subscriber);
        }
        for (int i = 63; i > 8; i--) {
            eventBus.unregister(subscribers.get(i));
        }
        // Cache the snapshot that the next removal must invalidate.
        assertTrue(eventBus.hasAnySubscribers(Integer.class));
        replaceWithUncopyableMap(eventBus, "registrations");

        // Going from nine subscribers to eight reaches the compaction threshold.
        assertThrows(OutOfMemoryError.class, () -> eventBus.unregister(subscribers.get(8)));

        assertEquals(8, eventBus.allSubscribers().size());
        assertEquals(8, eventBus.countOfSubscribers());
        assertFalse(eventBus.hasAnySubscribers(Integer.class), "The removed handler must not stay in the cached snapshot");
    }

    public static class IntegerHandler {
        @Subscribe
        public void on(final Integer event) {
        }
    }

    /** Unregistering a burst from a replayed callback replaces the map that the running replay looks itself up in. */
    @Test
    void register_whenReplayCompactsRegistrations_finishesItsOwnReplay() {
        final List<Subscriber<Object>> burst = new ArrayList<>();
        for (int i = 0; i < 128; i++) {
            final int index = i;
            final Subscriber<Object> subscriber = event -> assertTrue(index >= 0);
            burst.add(subscriber);
            eventBus.register(subscriber, "burst");
        }
        eventBus.postSticky("first").postSticky("second").postSticky("third");
        final List<String> received = new ArrayList<>();
        eventBus.register(new Object() {
            @Subscribe(sticky = true)
            public void on(final String event) {
                received.add(event);
                burst.forEach(eventBus::unregister);
            }
        });

        assertHaveSameElements(List.of("first", "second", "third"), received);
        assertEquals(1, eventBus.countOfSubscribers());
    }

    @ParameterizedTest(name = "eventId={0}")
    @ValueSource(strings = { "", "id" })
    void unregister_whenOneHandlerSurvivesBurst_releasesPeakRouteTable(final String eventId) throws Exception {
        final List<StringSubscriber> burst = registerBurst(eventId);
        final StringSubscriber survivor = burst.removeFirst();
        final Object peakTable = routeHandlers(eventId);

        burst.forEach(eventBus::unregister);

        assertNotSame(peakTable, routeHandlers(eventId), "Hash tables never shrink, so the peak-sized set must be replaced");
        assertEquals(List.of(survivor), eventBus.subscribers(eventId, String.class));
        eventBus.unregister(survivor);
        assertFalse(eventBus.hasSubscribers(eventId, String.class));
    }

    @Test
    void register_whenBurstMovesToAnotherId_releasesPeakTableOfOldRoute() throws Exception {
        final List<StringSubscriber> burst = registerBurst("old");
        final StringSubscriber survivor = burst.removeFirst();
        final Object peakTable = routeHandlers("old");

        burst.forEach(subscriber -> eventBus.register(subscriber, "new"));

        assertNotSame(peakTable, routeHandlers("old"));
        assertEquals(List.of(survivor), eventBus.subscribers("old", String.class));
        assertEquals(burst.size(), eventBus.subscribers("new", String.class).size());
    }

    private List<StringSubscriber> registerBurst(final String eventId) {
        final List<StringSubscriber> burst = new ArrayList<>();
        for (int i = 0; i < 1_000; i++) {
            burst.add(new StringSubscriber());
            eventBus.register(burst.get(i), eventId);
        }
        return burst;
    }

    private Object route(final String eventId) throws Exception {
        final java.lang.reflect.Method routeFor = EventBus.class.getDeclaredMethod("routeFor", String.class);
        routeFor.setAccessible(true);
        return routeFor.invoke(eventBus, eventId.isEmpty() ? null : eventId);
    }

    private Object routeHandlers(final String eventId) throws Exception {
        final Object route = route(eventId);
        final java.lang.reflect.Field handlers = route.getClass().getDeclaredField("handlers");
        handlers.setAccessible(true);
        return handlers.get(route);
    }

    @ParameterizedTest(name = "survivors={0}")
    @ValueSource(ints = { 0, 1 })
    void unregister_whenBurstOfEventIdsEnds_releasesPeakRouteMap(final int survivors) throws Exception {
        final java.lang.reflect.Field routes = EventBus.class.getDeclaredField("routes");
        routes.setAccessible(true);
        final List<StringSubscriber> burst = new ArrayList<>();
        for (int i = 0; i < 1_000; i++) {
            burst.add(new StringSubscriber());
            eventBus.register(burst.get(i), "id" + i);
        }
        final Object peakTable = routes.get(eventBus);

        burst.subList(survivors, burst.size()).forEach(eventBus::unregister);

        assertNotSame(peakTable, routes.get(eventBus), "ConcurrentHashMap never shrinks, so the peak-sized map must be replaced");
        assertEquals(burst.subList(0, survivors), eventBus.subscribers("id0", String.class));
        assertFalse(eventBus.hasSubscribers("id999", String.class));
        eventBus.register(burst.get(999), "id999");
        assertEquals(List.of(burst.get(999)), eventBus.subscribers("id999", String.class));
    }

    @ParameterizedTest(name = "eventId={0}")
    @ValueSource(strings = { "", "id" })
    void unregister_whenRouteCompactionRunsOutOfMemory_leavesQueriesConsistent(final String eventId) throws Exception {
        final List<StringSubscriber> subscribers = new ArrayList<>();
        for (int i = 0; i < 64; i++) {
            subscribers.add(new StringSubscriber());
            eventBus.register(subscribers.get(i), eventId);
        }
        for (int i = 63; i > 8; i--) {
            eventBus.unregister(subscribers.get(i));
        }
        // Cache the snapshots that the next removal must invalidate.
        assertEquals(9, eventBus.subscribers(eventId, String.class).size());
        final Object route = route(eventId);
        final java.lang.reflect.Field handlers = route.getClass().getDeclaredField("handlers");
        handlers.setAccessible(true);
        handlers.set(route, new java.util.LinkedHashSet<Object>((java.util.Set<?>) handlers.get(route)) {
            private static final long serialVersionUID = 1L;

            @Override
            public java.util.Iterator<Object> iterator() {
                throw new OutOfMemoryError("simulated");
            }
        });

        // Going from nine handlers to eight reaches the compaction threshold.
        assertThrows(OutOfMemoryError.class, () -> eventBus.unregister(subscribers.get(8)));

        assertEquals(8, eventBus.countOfSubscribers());
        assertEquals(subscribers.subList(0, 8), eventBus.subscribers(eventId, String.class));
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

    /** A failed attempt must leave neither a subscriber nor a route, whether the caller retries or removes it. */
    @ParameterizedTest(name = "handlers={0}, retry={1}")
    @CsvSource({ "1, false", "1, true", "2, false", "2, true" })
    void register_whenRouteCreationRunsOutOfMemory_allowsRetryAndRemoval(final int handlers, final boolean retry) throws Exception {
        final java.lang.reflect.Field routes = EventBus.class.getDeclaredField("routes");
        routes.setAccessible(true);
        final Object original = routes.get(eventBus);
        routes.set(eventBus, new java.util.concurrent.ConcurrentHashMap<>() {
            private static final long serialVersionUID = 1L;

            @Override
            public Object computeIfAbsent(final Object key, final java.util.function.Function<? super Object, ?> mapping) {
                throw new OutOfMemoryError("simulated");
            }
        });
        final StringSubscriber single = new StringSubscriber();
        final TwoChannelHandler pair = new TwoChannelHandler();
        final Object subscriber = handlers == 1 ? single : pair;
        final String eventId = handlers == 1 ? "first" : null;
        assertThrows(OutOfMemoryError.class, () -> eventBus.register(subscriber, eventId));
        routes.set(eventBus, original);
        assertEquals(0, eventBus.countOfSubscribers());
        assertFalse(eventBus.hasAnySubscribers(String.class));

        if (retry) {
            eventBus.register(subscriber, eventId);
            assertEquals(1, eventBus.countOfSubscribers());
            assertEquals(List.of(subscriber), eventBus.allSubscribers());
            eventBus.post("first", "event").post("second", "event");
            assertEquals(handlers == 1 ? List.of("event") : List.of("first:event", "second:event"), handlers == 1 ? single.receivedEvents : pair.received);
        }

        eventBus.unregister(subscriber);
        assertEquals(0, eventBus.countOfSubscribers());
        assertEquals(List.of(), eventBus.allSubscribers());
        assertFalse(eventBus.hasAnySubscribers(String.class));
        assertFalse(eventBus.hasSubscribers("first", String.class));
    }

    @Test
    void register_whenSecondRouteFails_rollsBackBeforeUnrelatedReplacement() throws Exception {
        final java.lang.reflect.Field routes = EventBus.class.getDeclaredField("routes");
        routes.setAccessible(true);
        final var failing = new java.util.concurrent.ConcurrentHashMap<>() {
            private static final long serialVersionUID = 1L;

            @Override
            public Object computeIfAbsent(final Object key, final java.util.function.Function<? super Object, ?> mapping) {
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
        assertThrows(OutOfMemoryError.class, () -> eventBus.register(pair));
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
        final java.lang.reflect.Field routes = EventBus.class.getDeclaredField("routes");
        routes.setAccessible(true);
        final var failing = new java.util.concurrent.ConcurrentHashMap<>() {
            private static final long serialVersionUID = 1L;

            @Override
            public Object computeIfAbsent(final Object key, final java.util.function.Function<? super Object, ?> mapping) {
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
            assertThrows(OutOfMemoryError.class, () -> eventBus.register(subscriber, "new"));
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
        final Object route = route("");
        final java.lang.reflect.Field handlers = route.getClass().getDeclaredField("handlers");
        handlers.setAccessible(true);
        final var failing = new java.util.LinkedHashSet<>() {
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
        failing.addAll((java.util.Set<?>) handlers.get(route));
        handlers.set(route, failing);
        failing.fail = true;
        assertThrows(OutOfMemoryError.class, () -> eventBus.register(subscriber));
        eventBus.post("first").post("second");
        assertEquals(List.of("first", "second"), received);
        failing.fail = false;
        eventBus.register(subscriber).post("second").unregister(subscriber);
        assertEquals(List.of("first", "second", "second"), received);
        assertTrue(failing.isEmpty());
    }

    @Test
    void register_whenRetriedAfterRunningOutOfMemory_countsSubscriber() throws Exception {
        final Object route = route("");
        final java.lang.reflect.Field handlers = route.getClass().getDeclaredField("handlers");
        handlers.setAccessible(true);
        final Object original = handlers.get(route);
        handlers.set(route, new java.util.LinkedHashSet<>() {
            private static final long serialVersionUID = 1L;

            @Override
            public boolean add(final Object handler) {
                throw new OutOfMemoryError("simulated");
            }
        });
        final StringSubscriber subscriber = new StringSubscriber();
        assertThrows(OutOfMemoryError.class, () -> eventBus.register(subscriber));
        handlers.set(route, original);

        eventBus.register(subscriber);

        assertEquals(1, eventBus.countOfSubscribers());
        assertEquals(List.of(subscriber), eventBus.allSubscribers());
        eventBus.post("event");
        assertEquals(List.of("event"), subscriber.receivedEvents);
    }
}
