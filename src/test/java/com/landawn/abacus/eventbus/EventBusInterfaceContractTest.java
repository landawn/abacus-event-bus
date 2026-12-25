package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.TestBase;

/** Resolves inherited annotations, adapter signatures and competing callback declarations. */
@Tag("unit")
public class EventBusInterfaceContractTest extends TestBase {

    // Matching declarations and registration settings

    @Test
    void register_whenSiblingInterfacesUseZeroAndNegativeInterval_treatsMetadataAsEquivalent() {
        final EventBus bus = EventBus.create();
        final EquivalentIntervalImpl impl = new EquivalentIntervalImpl();
        bus.register(impl).post("a").post("b");
        assertEquals(List.of("a", "b"), impl.events);
    }

    /** getMethod can return either sibling when the child inherits the same descriptor twice. */
    @Test
    void register_whenLambdaInheritsMatchingCallbacksFromUnrelatedParents_invokesOnce() {
        final List<String> received = new ArrayList<>();
        final SharedTextCallback listener = received::add;
        EventBus.create().register(listener).post("once").post(1);
        assertEquals(List.of("once"), received);
    }

    // Adapter overrides and overloads

    @Test
    void register_whenProxyInheritsGenericArrayAndMethodVariableOverloads_filtersBothParameters() {
        final List<Object> events = new ArrayList<>();
        final Object proxy = Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] { TextArrayCallback.class }, (self, method, args) -> {
            events.add(args[0]);
            return null;
        });
        final String[] array = { "accepted" };
        EventBus.create().register(proxy).post(new Integer[] { 1 }).post(array).post(List.of(2));
        assertEquals(List.of(array, List.of(2)), events);
    }

    @ParameterizedTest(name = "text interface first = {0}")
    @ValueSource(booleans = { true, false })
    void register_whenProxyOverridesSameHandlerWithDifferentParameters_rejectsRegistration(boolean textFirst) {
        final Class<?>[] contracts = textFirst ? new Class<?>[] { TextOverride.class, IntegerOverride.class }
                : new Class<?>[] { IntegerOverride.class, TextOverride.class };
        final Object proxy = Proxy.newProxyInstance(getClass().getClassLoader(), contracts, (self, method, args) -> null);
        final EventBus bus = EventBus.create();
        final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> bus.register(proxy));
        assertTrue(failure.getMessage().contains("Conflicting interface overrides"), failure.getMessage());
        assertEquals(0, bus.countOfSubscribers());
    }

    // Conflicting handler declarations

    @Test
    void register_whenEqualAnnotationsDisagreeOnEventType_requiresAnnotatedOverrideInEitherOrder() {
        EventBus bus = EventBus.create();
        IllegalArgumentException genericFirst = assertThrows(IllegalArgumentException.class, () -> bus.register(new GenericFirstInteger()));
        assertTrue(genericFirst.getMessage().contains("Conflicting @Subscribe"), genericFirst.getMessage());
        IllegalArgumentException numberFirst = assertThrows(IllegalArgumentException.class, () -> bus.register(new NumberFirstInteger()));
        assertTrue(numberFirst.getMessage().contains("Conflicting @Subscribe"), numberFirst.getMessage());
        assertEquals(0, bus.countOfSubscribers());

        ExplicitNumbers listener = new ExplicitNumbers();
        bus.register(listener).post(1).post(2.5);
        assertEquals(List.of(1, 2.5), listener.events);
    }

    /** An annotation on one callback cannot resolve a conflict with another interface's generic binding. */
    @ParameterizedTest(name = "annotated interface first = {0}")
    @ValueSource(booleans = { false, true })
    void register_whenProxyAnnotatesOnlyOneOfTwoConflictingContracts_rejectsRegistration(boolean annotatedFirst) {
        final Class<?>[] order = annotatedFirst ? new Class<?>[] { AnnotatedIntegerContract.class, RunnableContract.class }
                : new Class<?>[] { RunnableContract.class, AnnotatedIntegerContract.class };
        final Object proxy = Proxy.newProxyInstance(getClass().getClassLoader(), order, (self, method, args) -> null);
        final EventBus bus = EventBus.create();
        final IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> bus.register(proxy));
        assertTrue(error.getMessage().contains("Conflicting generic bindings"), error.getMessage());
        assertEquals(0, bus.countOfSubscribers());
    }

    /** No event type satisfies both raw interfaces, but that only matters while one of their declarations is in effect. */
    @Test
    void register_whenRawInterfacesHaveIncompatibleBounds_requiresAnnotatedOverride() {
        final EventBus bus = EventBus.create();
        final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> bus.register(new UnannotatedRawOverride()));
        assertTrue(failure.getMessage().contains("Conflicting generic bindings"), failure.getMessage());
        assertEquals(0, bus.countOfSubscribers());

        final AnnotatedRawOverride handler = new AnnotatedRawOverride();
        bus.register(handler).post("inherited", 1).post("override", 2).post("override", "text");
        assertEquals(List.of(2, "text"), handler.events);
        assertEquals(1, bus.countOfSubscribers());
    }

    interface ZeroIntervalContract {
        @Subscribe(intervalMillis = 0)
        void on(String event);
    }

    interface NegativeIntervalContract {
        @Subscribe(intervalMillis = -1)
        void on(String event);
    }

    static final class EquivalentIntervalImpl implements ZeroIntervalContract, NegativeIntervalContract {
        final List<String> events = new ArrayList<>();

        @Override
        public void on(final String event) {
            events.add(event);
        }
    }

    interface TextSibling {
        @Subscribe
        void handle(String event);
    }

    interface AnotherTextSibling {
        @Subscribe
        void handle(String event);
    }

    interface SharedTextCallback extends TextSibling, AnotherTextSibling {
    }

    interface TextOverride extends BoundedCallback<String> {
        @Override
        void handle(String value);
    }

    interface IntegerOverride extends BoundedCallback<Integer> {
        @Override
        void handle(Integer value);
    }

    interface DependentArrayCallback<T> {
        @Subscribe
        <A, B extends A> void handle(List<B> event);

        @Subscribe
        void handle(T[] event);
    }

    interface TextArrayCallback extends DependentArrayCallback<String> {
    }

    interface GenericCallback<T> {
        @Subscribe
        void handle(T event);
    }

    interface NumberCallback {
        @Subscribe
        void handle(Number event);
    }

    static class GenericFirst<U extends Number> implements GenericCallback<U>, NumberCallback {
        @Override
        public void handle(Number event) {
        }
    }

    static class NumberFirst<U extends Number> implements NumberCallback, GenericCallback<U> {
        @Override
        public void handle(Number event) {
        }
    }

    static final class GenericFirstInteger extends GenericFirst<Integer> {
    }

    static final class NumberFirstInteger extends NumberFirst<Integer> {
    }

    static final class ExplicitNumbers extends GenericFirst<Integer> {
        final List<Number> events = new ArrayList<>();

        @Override
        @Subscribe
        public void handle(Number event) {
            events.add(event);
        }
    }

    interface RunnableContract extends Subscriber<Runnable> {
    }

    interface AnnotatedIntegerContract extends Subscriber<Integer> {
        @Override
        @Subscribe(eventId = "integers")
        void on(Integer event);
    }

    interface BoundedCallback<T> {
        @Subscribe(eventId = "inherited")
        void handle(T event);
    }

    interface BoundedNumberCallback<T extends Number> extends BoundedCallback<T> {
    }

    interface BoundedTextCallback<T extends CharSequence> extends BoundedCallback<T> {
    }

    @SuppressWarnings("rawtypes")
    static final class AnnotatedRawOverride implements BoundedNumberCallback, BoundedTextCallback {
        final List<Object> events = new ArrayList<>();

        @Override
        @Subscribe(eventId = "override")
        public void handle(final Object event) {
            events.add(event);
        }
    }

    @SuppressWarnings("rawtypes")
    static final class UnannotatedRawOverride implements BoundedNumberCallback, BoundedTextCallback {
        @Override
        public void handle(final Object event) {
        }
    }
}
