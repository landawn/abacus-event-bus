package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import java.util.stream.Stream;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.eventbus.StringSubscriberFixtures.CallbackStyle;
import com.landawn.abacus.eventbus.StringSubscriberFixtures.StringSubscriber;
import com.landawn.abacus.util.ThreadMode;

@Tag("unit")
public class EventBusRegistrationTest extends TestBase {

    private final EventBus eventBus = EventBus.create();

    // Annotated subscribers and replacement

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

    @ParameterizedTest(name = "override={0}, effective ID={1}")
    @CsvSource(nullValues = "null", value = { "null,     annotated, override", "'',       annotated, override", "override, override,  annotated" })
    void register_whenIdOverrideIsProvided_usesOverrideOrAnnotationDefault(String eventId, String selectedId, String otherId) {
        List<String> received = new ArrayList<>();
        Object subscriber = new Object() {
            @Subscribe(eventId = "annotated")
            public void onEvent(String event) {
                received.add(event);
            }
        };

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
    }

    @Test
    void register_whenSwitchingBetweenNamedAndUnqualifiedChannels_routesOnlyToCurrentRegistration() {
        List<String> received = new ArrayList<>();
        Subscriber<String> subscriber = new Subscriber<>() {
            @Override
            public void on(final String event) {
                received.add(event);
            }
        };

        eventBus.register(subscriber).post("a");
        eventBus.register(subscriber, "id").post("b").post("id", "c");
        eventBus.register(subscriber).register(subscriber).post("d").post("id", "e");
        eventBus.unregister(subscriber).post("f").post("id", "g");

        assertEquals(List.of("a", "c", "d"), received);
        assertEquals(0, eventBus.countOfSubscribers());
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
    void register_whenSubscriberIsNull_rejectsArgument() {
        assertInvalidArgument(() -> eventBus.register(null), "subscriber");
        assertInvalidArgument(() -> eventBus.register((Object) null, "id"), "subscriber");
        assertInvalidArgument(() -> eventBus.register(null, ThreadMode.DEFAULT), "subscriber");
        assertInvalidArgument(() -> eventBus.register((Object) null, "id", ThreadMode.DEFAULT), "subscriber");
        assertInvalidArgument(() -> eventBus.register((Subscriber<?>) null, "id"), "subscriber");
        assertInvalidArgument(() -> eventBus.register((Subscriber<?>) null, "id", ThreadMode.DEFAULT), "subscriber");
        assertEquals(0, eventBus.countOfSubscribers());
    }

    // Subscriber callbacks and event ID requirements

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

    @Test
    void register_whenTypedLambdaOrMethodReferencePassedDirectly_compilesAndDelivers() {
        List<String> fromLambda = new ArrayList<>();
        List<String> fromMethodRef = new ArrayList<>();
        Consumer<String> sink = fromMethodRef::add;

        eventBus.register((String s) -> fromLambda.add(s), "typed");
        eventBus.register(sink::accept, "typed", ThreadMode.DEFAULT);
        eventBus.post("typed", "hello");

        assertEquals(List.of("hello"), fromLambda);
        assertEquals(List.of("hello"), fromMethodRef);
    }

    @Test
    void register_whenNamedObjectSubscriberHasNoId_rejectsUntilIdProvided() {
        final NamedObjectSubscriber subscriber = new NamedObjectSubscriber();

        assertInvalidArgument(() -> eventBus.register(subscriber), "requires a non-empty event ID");
        assertEquals(0, eventBus.countOfSubscribers());

        eventBus.register(subscriber, "named-object");
        eventBus.post("named-object", "hello");
        eventBus.post("hello-without-id");

        assertEquals(List.of("hello"), subscriber.received);
    }

    @ParameterizedTest(name = "eventId={0}")
    @NullAndEmptySource
    void register_whenLambdaEventIdIsMissing_rejectsRegistration(String eventId) {
        Subscriber<String> subscriber = event -> {
        };

        assertInvalidArgument(() -> eventBus.register(subscriber, eventId), "requires a non-empty event ID");
        assertInvalidArgument(() -> eventBus.register(subscriber, eventId, ThreadMode.DEFAULT), "requires a non-empty event ID");
        assertInvalidArgument(() -> eventBus.register((Object) subscriber, ThreadMode.DEFAULT), "requires a non-empty event ID");
        assertEquals(0, eventBus.countOfSubscribers());
    }

    @Test
    void register_whenMethodReferenceUsesUnqualifiedOverload_requiresEventId() {
        List<String> received = new ArrayList<>();
        Subscriber<String> subscriber = received::add;

        assertInvalidArgument(() -> eventBus.register(subscriber), "requires a non-empty event ID");
        eventBus.register(subscriber, "required");
        eventBus.post("required", "value");
        assertEquals(List.of("value"), received);
    }

    @Test
    void register_whenReplacementIsInvalid_preservesExistingSubscription() {
        List<String> received = new ArrayList<>();
        Subscriber<String> subscriber = received::add;
        eventBus.register(subscriber, "existing");

        assertInvalidArgument(() -> eventBus.register(subscriber), "requires a non-empty event ID");

        assertEquals(List.of(subscriber), eventBus.allSubscribers());
        assertEquals(List.of(subscriber), eventBus.subscribers("existing", String.class));
        eventBus.post("existing", "still registered");
        assertEquals(List.of("still registered"), received);
    }

    // Removal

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
    void unregister_whenNull_isNoOpAndReturnsBus() {
        StringSubscriber registered = new StringSubscriber();
        eventBus.register(registered);
        assertSame(eventBus, eventBus.unregister(null));
        assertEquals(1, eventBus.countOfSubscribers());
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

    public static class NamedObjectSubscriber implements Subscriber<Object> {
        final List<Object> received = new ArrayList<>();

        @Override
        public void on(Object event) {
            received.add(event);
        }
    }

    private static void assertInvalidArgument(Executable action, String expectedFragment) {
        IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, action);
        assertTrue(failure.getMessage().contains(expectedFragment), failure.getMessage());
    }

    private static Stream<Arguments> callbackRegistrations() {
        return Stream.of(CallbackStyle.values()).flatMap(style -> Stream.of(Arguments.of(style, false), Arguments.of(style, true)));
    }
}
