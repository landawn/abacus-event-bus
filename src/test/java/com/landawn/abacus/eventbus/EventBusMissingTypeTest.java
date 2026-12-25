package com.landawn.abacus.eventbus;

import static com.landawn.abacus.eventbus.FixtureClassLoader.fixtureLoader;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.eventbus.SubscriberFixtures.DisposableEvent;
import com.landawn.abacus.eventbus.SubscriberFixtures.EventRecorder;
import com.landawn.abacus.eventbus.SubscriberFixtures.MidSubscriber;
import com.landawn.abacus.eventbus.SubscriberFixtures.OptionalElement;
import com.landawn.abacus.eventbus.SubscriberFixtures.UnrelatedGeneric;

/** Checks which event types remain safe to route after losing part of a generic signature. */
@Tag("unit")
public class EventBusMissingTypeTest extends TestBase {

    // Subscriber and default-method contracts

    @Test
    void register_whenUnrelatedSuperinterfaceReferencesMissingClass_deliversToIndependentHandler() throws Exception {
        ClassLoader loader = fixtureLoader(OptionalElement.class, EventBusMissingTypeTest.class, SubscriberFixtures.class, UnrelatedGeneric.class,
                HandlerWithMissingMarkerArgument.class);
        Class<?> type = loader.loadClass(HandlerWithMissingMarkerArgument.class.getName());
        Object listener = type.getConstructor().newInstance();
        assertThrows(TypeNotPresentException.class, type::getGenericInterfaces);

        EventBus bus = EventBus.create().register(listener);
        assertFalse(bus.hasSubscribers(Integer.class));
        bus.post(1).post("delivered");
        assertEquals("delivered", type.getField("received").get(listener));
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(classes = { TypedSubscriberWithMissingSibling.class, MultiHopSubscriberWithMissingSibling.class,
            NonGenericDefaultSubWithMissingSibling.class })
    void register_whenSiblingHidesGenericInterfaces_recoversStringHandler(Class<?> fixture) throws Exception {
        ClassLoader loader = fixtureLoader(OptionalElement.class, EventBusMissingTypeTest.class, SubscriberFixtures.class, UnrelatedGeneric.class,
                MidSubscriber.class, DefaultGenericHandler.class, ConcreteDefaultStringSub.class, fixture);
        Class<?> type = loader.loadClass(fixture.getName());
        Object listener = type.getConstructor().newInstance();
        assertThrows(TypeNotPresentException.class, type::getGenericInterfaces);

        EventBus.create().register(listener).post(42).post("hello");

        assertEquals(List.of("hello"), type.getField("received").get(listener));
    }

    @Test
    void register_whenCallbackErasesToObject_distinguishesExplicitObjectFromAMissingArgument() throws Exception {
        ClassLoader loader = fixtureLoader(OptionalElement.class, EventBusMissingTypeTest.class, SubscriberFixtures.class, UnrelatedGeneric.class,
                GenericCallback.class, ObjectCallbackWithMissingSibling.class, MissingCallback.class);
        Class<?> type = loader.loadClass(ObjectCallbackWithMissingSibling.class.getName());
        Object listener = type.getConstructor().newInstance();
        Object unknown = loader.loadClass(MissingCallback.class.getName()).getConstructor().newInstance();
        EventBus bus = EventBus.create();

        TypeNotPresentException failure = assertThrows(TypeNotPresentException.class, () -> bus.register(unknown, "any"));
        assertEquals(OptionalElement.class.getName(), failure.typeName());
        assertThrows(IllegalArgumentException.class, () -> bus.register(listener));
        assertEquals(0, bus.countOfSubscribers());
        bus.register(listener, "any").post("ignored").post("any", 3).post("any", "ok");
        assertEquals(List.of(3, "ok"), type.getField("received").get(listener));
    }

    @Test
    void register_whenSiblingHidesTheTypeOfAnInheritedDefault_rejectsRegistration() throws Exception {
        ClassLoader defaultLoader = fixtureLoader(OptionalElement.class, EventBusMissingTypeTest.class, SubscriberFixtures.class, UnrelatedGeneric.class,
                DefaultGenericHandler.class, InheritedDefaultWithMissingSibling.class);
        Class<?> defaultType = defaultLoader.loadClass(InheritedDefaultWithMissingSibling.class.getName());
        Object inheritedDefault = defaultType.getConstructor().newInstance();
        assertThrows(TypeNotPresentException.class, defaultType::getGenericInterfaces);

        EventBus bus = EventBus.create();
        TypeNotPresentException unqualified = assertThrows(TypeNotPresentException.class, () -> bus.register(inheritedDefault));
        assertEquals(OptionalElement.class.getName(), unqualified.typeName());
        assertEquals(0, bus.countOfSubscribers());

        TypeNotPresentException named = assertThrows(TypeNotPresentException.class, () -> bus.register(inheritedDefault, "id"));
        assertEquals(OptionalElement.class.getName(), named.typeName());
        assertEquals(0, bus.countOfSubscribers());
    }

    // Erased method parameters

    @Test
    void register_whenGenericElementClassIsMissing_routesByRawClassAndPreservesOtherBindings() throws Exception {
        ClassLoader loader = fixtureLoader(OptionalElement.class, EventBusMissingTypeTest.class, CollectionListener.class, IntegerListener.class);
        Class<?> type = loader.loadClass(IntegerListener.class.getName());
        Object listener = type.getConstructor().newInstance();
        assertThrows(TypeNotPresentException.class, type.getMethod("onList", List.class)::getGenericParameterTypes);

        EventBus.create().register(listener).post(List.of()).post(42).post("ignored");
        assertEquals(1, type.getField("lists").getInt(listener));
        assertEquals(1, type.getField("values").getInt(listener));
    }

    /**
     * The argument's own class file is present, but its superclass is not. Reflection then reports a
     * {@link NoClassDefFoundError} instead of the {@link TypeNotPresentException} of an entirely missing argument.
     */
    @Test
    void register_whenTypeArgumentHasMissingSuperclass_routesByRawClass() throws Exception {
        ClassLoader loader = fixtureLoader(DisposableEvent.class, EventBusMissingTypeTest.class, OptionalSubtype.class, UnlinkableArgumentHandler.class);
        Class<?> type = loader.loadClass(UnlinkableArgumentHandler.class.getName());
        Object listener = type.getConstructor().newInstance();
        assertThrows(NoClassDefFoundError.class, type.getMethod("onList", List.class)::getGenericParameterTypes);

        EventBus bus = EventBus.create().register(listener);
        bus.post(List.of("raw match")).post("ignored").post("contract", 1);

        assertEquals(List.of(List.of("raw match"), 1), type.getField("received").get(listener));
    }

    @Test
    void register_whenBothContractAndInheritedMethodLoseElementType_keepsRawListFiltering() throws Exception {
        ClassLoader loader = fixtureLoader(OptionalElement.class, EventBusMissingTypeTest.class, OptionalListBase.class, InheritedOptionalList.class);
        Class<?> type = loader.loadClass(InheritedOptionalList.class.getName());
        Object listener = type.getConstructor().newInstance();
        EventBus bus = EventBus.create().register(listener);

        bus.post("ignored").post(List.of("event"));
        assertFalse(bus.hasSubscribers(String.class));
        assertEquals(List.of(List.of("event")), type.getField("received").get(listener));
    }

    /** Wildcard bounds load lazily, so they fail only when read, for a missing class as well as for a missing superclass. */
    @ParameterizedTest(name = "missing {0}")
    @ValueSource(classes = { DisposableEvent.class, OptionalSubtype.class })
    void register_whenWildcardBoundIsMissing_routesByRawClass(Class<?> missing) throws Exception {
        ClassLoader loader = fixtureLoader(missing, EventBusMissingTypeTest.class, OptionalSubtype.class, SubscriberFixtures.class, UnrelatedGeneric.class,
                WildcardArguments.class, WildcardOverload.class);
        Object wildcard = loader.loadClass(WildcardArguments.class.getName()).getConstructor().newInstance();
        Object overload = loader.loadClass(WildcardOverload.class.getName()).getConstructor().newInstance();

        EventBus.create().register(wildcard).register(overload).post(List.of()).post("text");

        assertEquals(List.of(List.of()), wildcard.getClass().getField("received").get(wildcard));
        assertEquals(List.of("text"), overload.getClass().getField("received").get(overload));
    }

    /** The bound cannot be read, but the descriptor still says that the method only takes a List. */
    @ParameterizedTest(name = "missing {0}")
    @ValueSource(classes = { DisposableEvent.class, OptionalSubtype.class })
    void register_whenTypeVariableBoundIsMissing_filtersByErasedParameter(Class<?> missing) throws Exception {
        ClassLoader loader = fixtureLoader(missing, EventBusMissingTypeTest.class, OptionalSubtype.class, MissingBound.class);
        Object listener = loader.loadClass(MissingBound.class.getName()).getConstructor().newInstance();

        EventBus bus = EventBus.create().register(listener);

        assertTrue(bus.subscribers(String.class).isEmpty());
        bus.post("ignored").post(List.of());
        assertEquals(List.of(List.of()), listener.getClass().getField("received").get(listener));
    }

    // Wildcard bounds supplied by the owner of an inherited handler

    @ParameterizedTest(name = "missing {0}")
    @ValueSource(classes = { DisposableEvent.class, OptionalSubtype.class })
    void register_whenHandlerIgnoresMissingWildcardBoundOfOwner_deliversOnlyStrings(Class<?> missing) throws Exception {
        ClassLoader loader = fixtureLoader(missing, EventBusMissingTypeTest.class, OptionalSubtype.class, UnrelatedOwner.class, UnrelatedOwner.Base.class,
                UnrelatedWildcardHandler.class);
        EventRecorder handler = (EventRecorder) loader.loadClass(UnrelatedWildcardHandler.class.getName()).getConstructor().newInstance();

        EventBus.create().register(handler).post("accepted").post(1);

        assertEquals(List.of("accepted"), handler.received);
    }

    @Test
    void register_whenFirstOwnerWildcardLosesItsBound_preservesTheIndependentEventBound() throws Exception {
        ClassLoader loader = fixtureLoader(OptionalElement.class, EventBusMissingTypeTest.class, MixedOwner.class, MixedOwner.Listener.class,
                MixedOwnerListener.class);
        Class<?> type = loader.loadClass(MixedOwnerListener.class.getName());
        Object listener = type.getConstructor().newInstance();

        EventBus bus = EventBus.create().register(listener);
        bus.post("ignored").post(1);
        assertFalse(bus.hasSubscribers(String.class));
        assertEquals(List.of(1), type.getField("received").get(listener));
    }

    /** Here the event type itself depends on the missing bound, so registration must fail with the documented exception. */
    @ParameterizedTest(name = "missing {0}")
    @ValueSource(classes = { DisposableEvent.class, OptionalSubtype.class })
    void register_whenEventTypeDependsOnMissingWildcardBound_throwsTypeNotPresent(Class<?> missing) throws Exception {
        ClassLoader loader = fixtureLoader(missing, EventBusMissingTypeTest.class, OptionalSubtype.class, WildcardOwner.class, WildcardOwner.Handler.class,
                WildcardOwnerSubscriber.class);
        Object listener = loader.loadClass(WildcardOwnerSubscriber.class.getName()).getConstructor().newInstance();

        EventBus bus = EventBus.create();
        TypeNotPresentException failure = assertThrows(TypeNotPresentException.class, () -> bus.register(listener));
        String expectedTypeName = missing == DisposableEvent.class ? missing.getName().replace('.', '/') : missing.getName();
        assertEquals(expectedTypeName, failure.typeName());
        assertEquals(0, bus.countOfSubscribers());
    }

    public static class HandlerWithMissingMarkerArgument implements UnrelatedGeneric<OptionalElement> {
        public String received;

        @Subscribe
        public void on(String event) {
            received = event;
        }
    }

    public static class TypedSubscriberWithMissingSibling implements Subscriber<String>, UnrelatedGeneric<OptionalElement> {
        public final List<String> received = new ArrayList<>();

        @Override
        public void on(String event) {
            received.add(event);
        }
    }

    public static class MultiHopSubscriberWithMissingSibling implements MidSubscriber<String>, UnrelatedGeneric<OptionalElement> {
        public final List<String> received = new ArrayList<>();

        @Override
        public void on(String event) {
            received.add(event);
        }
    }

    public interface DefaultGenericHandler<T> {
        @Subscribe
        default void on(T event) {
            received().add(event);
        }

        List<Object> received();
    }

    public static class InheritedDefaultWithMissingSibling implements DefaultGenericHandler<String>, UnrelatedGeneric<OptionalElement> {
        public final List<Object> received = new ArrayList<>();

        @Override
        public List<Object> received() {
            return received;
        }
    }

    public interface ConcreteDefaultStringSub extends DefaultGenericHandler<String> {
    }

    public static class NonGenericDefaultSubWithMissingSibling implements ConcreteDefaultStringSub, UnrelatedGeneric<OptionalElement> {
        public final List<Object> received = new ArrayList<>();

        @Override
        public List<Object> received() {
            return received;
        }
    }

    public static class GenericCallback<T> {
        public final List<Object> received = new ArrayList<>();

        public void on(T event) {
            received.add(event);
        }
    }

    public static class ObjectCallbackWithMissingSibling extends GenericCallback<Object> implements Subscriber<Object>, UnrelatedGeneric<OptionalElement> {
    }

    public static class MissingCallback extends GenericCallback<OptionalElement> implements Subscriber<OptionalElement> {
    }

    public static class CollectionListener<T> {
        public int lists;
        public int values;

        @Subscribe
        public void onList(List<OptionalElement> list) {
            lists++;
        }

        @Subscribe
        public void onValue(T value) {
            values++;
        }
    }

    public static class IntegerListener extends CollectionListener<Integer> {
    }

    public static class OptionalListBase<T> {
        public final List<Object> received = new ArrayList<>();

        public void on(List<OptionalElement> event) {
            received.add(event);
        }
    }

    public static class InheritedOptionalList extends OptionalListBase<String> implements Subscriber<List<OptionalElement>> {
    }

    public static class OptionalSubtype extends DisposableEvent {
    }

    public static class UnlinkableArgumentHandler<T> implements Subscriber<T> {
        public final List<Object> received = new ArrayList<>();

        @Override
        @Subscribe(eventId = "contract")
        public void on(T value) {
            received.add(value);
        }

        @Subscribe
        public void onList(List<OptionalSubtype> values) {
            received.add(values);
        }
    }

    public static class WildcardArguments implements UnrelatedGeneric<List<? super OptionalSubtype>>, Subscriber<List<? extends OptionalSubtype>> {
        public final List<Object> received = new ArrayList<>();

        @Override
        @Subscribe
        public void on(List<? extends OptionalSubtype> values) {
            received.add(values);
        }
    }

    public static class WildcardOverload implements Subscriber<String> {
        public final List<Object> received = new ArrayList<>();

        @Override
        @Subscribe
        public void on(String value) {
            received.add(value);
        }

        public void on(List<? extends OptionalSubtype> unrelated) {
            throw new AssertionError("An unannotated overload must be ignored");
        }
    }

    public static class MissingBound {
        public final List<Object> received = new ArrayList<>();

        @Subscribe
        public <T extends List<OptionalSubtype>> void on(T values) {
            received.add(values);
        }
    }

    public static class UnrelatedOwner<T> {
        public class Base extends EventRecorder {
        }
    }

    public static class UnrelatedWildcardHandler extends UnrelatedOwner<? extends OptionalSubtype>.Base {
        public UnrelatedWildcardHandler() {
            new UnrelatedOwner<OptionalSubtype>().super();
        }

        @Subscribe
        public void on(String event) {
            received.add(event);
        }
    }

    public static class MixedOwner<M extends OptionalElement, E extends Number> {
        public class Listener {
            public final List<Object> received = new ArrayList<>();

            @Subscribe
            public void on(E event) {
                received.add(event);
            }
        }
    }

    public static class MixedOwnerListener extends MixedOwner<?, ?>.Listener {
        public MixedOwnerListener() {
            new MixedOwner<>().super();
        }
    }

    public static class WildcardOwner<T> {
        public class Handler {
            @Subscribe
            public void on(T event) {
            }
        }
    }

    public static class WildcardOwnerSubscriber extends WildcardOwner<? extends OptionalSubtype>.Handler {
        public WildcardOwnerSubscriber() {
            new WildcardOwner<OptionalSubtype>().super();
        }
    }
}
