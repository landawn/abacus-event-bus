package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import com.landawn.abacus.TestBase;

/** Distinguishes generic overrides from independent overloads, including visibility bridges. */
@Tag("unit")
public class EventBusRawTypeTest extends TestBase {

    // Generic overrides and independent overloads

    @ParameterizedTest
    @MethodSource("textOverrides")
    void register_whenSubclassOverridesInheritedHandler_deliversOnce(Object handler, List<String> values) {
        EventBus.create().register(handler).post("text");
        assertEquals(List.of("override:text"), values);
    }

    @ParameterizedTest
    @MethodSource("namedOverrides")
    void register_whenRawOverrideHasAnEventId_usesOnlyOverrideMetadata(Object handler, List<String> values) {
        EventBus bus = EventBus.create().register(handler);
        bus.post("unqualified");
        bus.post("override", "qualified");
        assertEquals(List.of("override:qualified"), values);
        assertTrue(bus.subscribers(String.class).isEmpty());
    }

    // The bridge from Object reaches the override taking Number. Registering both would deliver twice.
    @ParameterizedTest
    @MethodSource("boundedOverrides")
    void register_whenPublicSubclassOverridesHiddenGenericMethodByErasure_deliversOnce(Object handler, List<String> values) {
        EventBus.create().register(handler).post(7).post("text");
        assertEquals(List.of("override:7"), values);
    }

    // Below a raw supertype a Number overload and the inherited Object method are separate handlers.
    // A visibility bridge can expose the inherited method on either the middle class or the leaf.
    @ParameterizedTest
    @MethodSource("rawOverloads")
    void register_whenRawSubclassAddsNumberOverload_deliversToBothMethods(Object handler, List<String> values, List<String> expected) {
        EventBus.create().register(handler).post(7).post("text");
        assertEquals(2, values.size());
        assertTrue(values.containsAll(expected));
    }

    // Raw superclasses and inherited callbacks

    @Test
    void register_whenRawSuperclassSuppliesTypedCallback_usesOnlyItsAnnotation() {
        final EventBus bus = EventBus.create();
        final RawTextSubscriber listener = new RawTextSubscriber();
        bus.postSticky("text", "retained").register(listener);

        assertFalse(bus.hasSubscribers(null, String.class));
        bus.post("ignored").post("text", "live");
        bus.register(listener, "other").post("other", "once");
        assertEquals(List.of("retained", "live", "once"), listener.events);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("rawObjectOverrides")
    void register_whenRawSubclassOverridesWithObject_requiresIdAndAcceptsAnyType(GenericSubBase<?> subscriber, int number, String text) {
        final EventBus bus = EventBus.create();
        assertThrows(IllegalArgumentException.class, () -> bus.register(subscriber));

        bus.register(subscriber, "raw");
        bus.post("raw", number).post("raw", text);
        assertEquals(List.of(number, text), subscriber.values);
    }

    /** The override accepts any Number. It is reached through the superclass's bridge, which used to hide it. */
    @Test
    void register_whenRawSubclassOverridesThroughInheritedBridge_widensEventType() {
        final RawNumberHandler handler = new RawNumberHandler();
        final AtomicInteger notComparable = new AtomicInteger(2);

        EventBus.create().register(handler).post(1).post(notComparable).post("ignored");

        assertEquals(List.of(1, notComparable), handler.events);
    }

    @Test
    void register_whenRawSuperclassImplementsParameterizedContract_deliversOnce() {
        final RawBatchHandler handler = new RawBatchHandler();

        EventBus.create().register(handler).post(List.of("batch")).post("ignored");

        assertEquals(List.of(List.of("batch")), handler.events);
    }

    @Test
    void register_whenRawSuperclassErasesMethodVariables_usesOnlyInheritedAnnotation() {
        final RawMethodHandler handler = new RawMethodHandler();
        final EventBus bus = EventBus.create().register(handler);
        assertFalse(bus.hasSubscribers(Integer.class));
        bus.post(1).post("numbers", 2).register(handler, "override").post("override", 3);
        assertEquals(List.of(2, 3), handler.events);
    }

    public static class GenericHandlerBase<T> {
        final List<String> values = new ArrayList<>();

        @Subscribe
        public void handle(T event) {
            values.add("base:" + event);
        }
    }

    public static class StringHandlerMiddle<X> extends GenericHandlerBase<String> {
    }

    @SuppressWarnings("rawtypes")
    public static class RawOverride extends StringHandlerMiddle {
        @Override
        @Subscribe
        public void handle(Object event) {
            values.add("override:" + event);
        }
    }

    @SuppressWarnings("rawtypes")
    public static class RawAnnotatedOverride extends StringHandlerMiddle {
        @Override
        @Subscribe(eventId = "override")
        public void handle(Object event) {
            values.add("override:" + event);
        }
    }

    public static class NumberHandlerMiddle<U extends Number> extends GenericHandlerBase<U> {
    }

    @SuppressWarnings("rawtypes")
    public static class RawNumberOverload extends NumberHandlerMiddle {
        @Subscribe
        public void handle(Number event) {
            values.add("overload:" + event);
        }
    }

    static class HiddenGenericHandlerBase<T> {
        final List<String> values = new ArrayList<>();

        @Subscribe
        public void handle(T event) {
            values.add("base:" + event);
        }
    }

    public static class PublicNumberHandlerMiddle<U extends Number> extends HiddenGenericHandlerBase<U> {
    }

    @SuppressWarnings("rawtypes")
    public static class RawNumberOverloadOfHiddenBase extends PublicNumberHandlerMiddle {
        @Subscribe
        public void handle(Number event) {
            values.add("overload:" + event);
        }
    }

    public static class HiddenBaseOverride extends HiddenGenericHandlerBase<String> {
        @Override
        @Subscribe
        public void handle(String event) {
            values.add("override:" + event);
        }
    }

    public static class BoundedHiddenBaseOverride<U extends Number> extends HiddenGenericHandlerBase<U> {
        @Override
        @Subscribe
        public void handle(Number event) {
            values.add("override:" + event);
        }
    }

    static class HiddenGenericSubscriberBase<T> implements Subscriber<T> {
        final List<String> values = new ArrayList<>();

        @Override
        public void on(T event) {
            values.add("contract:" + event);
        }
    }

    public static class BoundedHiddenContractOverride<U extends Number> extends HiddenGenericSubscriberBase<U> {
        @Override
        @Subscribe
        public void on(Number event) {
            values.add("override:" + event);
        }
    }

    static class HiddenNumberHandlerMiddle<U extends Number> extends HiddenGenericHandlerBase<U> {
    }

    @SuppressWarnings("rawtypes")
    public static class RawOverloadBesideVisibilityBridge extends HiddenNumberHandlerMiddle {
        @Subscribe
        public void handle(Number event) {
            values.add("overload:" + event);
        }
    }

    static class HiddenNumberSubscriberMiddle<U extends Number> extends HiddenGenericSubscriberBase<U> {
    }

    @SuppressWarnings("rawtypes")
    public static class RawContractOverloadBesideVisibilityBridge extends HiddenNumberSubscriberMiddle {
        @Subscribe
        public void on(Number event) {
            values.add("overload:" + event);
        }
    }

    public static class GenericSubscriberBase<T> implements Subscriber<T> {
        final List<String> values = new ArrayList<>();

        @Override
        public void on(T event) {
            values.add("base:" + event);
        }
    }

    public static class StringSubscriberMiddle<X> extends GenericSubscriberBase<String> {
    }

    @SuppressWarnings("rawtypes")
    public static class RawSubscriberOverride extends StringSubscriberMiddle {
        @Override
        @Subscribe(eventId = "override")
        public void on(Object event) {
            values.add("override:" + event);
        }
    }

    public static class NumberSubscriberMiddle<U extends Number> extends GenericSubscriberBase<U> {
    }

    @SuppressWarnings("rawtypes")
    public static class RawSubscriberOverload extends NumberSubscriberMiddle {
        @Subscribe
        public void on(Number event) {
            values.add("overload:" + event);
        }
    }

    static class TextBase<T> {
        final List<String> events = new ArrayList<>();

        @Subscribe(eventId = "text", sticky = true)
        public void on(String event) {
            events.add(event);
        }
    }

    // The raw use erases T, but the inherited on(String) still implements Subscriber<String>.
    @SuppressWarnings("rawtypes")
    public static final class RawTextSubscriber extends TextBase implements Subscriber<String> {
    }

    public static class GenericSubBase<T> implements Subscriber<T> {
        final List<Object> values = new ArrayList<>();

        @Override
        public void on(final T event) {
            values.add("base:" + event);
        }
    }

    public static class StringSubMid<X> extends GenericSubBase<String> {
    }

    @SuppressWarnings("rawtypes")
    public static class RawUnannotatedObjectOverride extends StringSubMid {
        @Override
        public void on(final Object event) {
            values.add(event);
        }
    }

    @SuppressWarnings("rawtypes")
    static class HiddenRawObjectOverride extends StringSubMid {
        @Override
        public void on(final Object event) {
            values.add(event);
        }
    }

    public static final class PublicChildOfHiddenRaw extends HiddenRawObjectOverride {
    }

    static class ComparableNumberHandler<T extends Number & Comparable<T>> implements Subscriber<T> {
        final List<Object> events = new ArrayList<>();

        @Override
        public void on(final T event) {
            throw new AssertionError("Overridden");
        }
    }

    @SuppressWarnings("rawtypes")
    static final class RawNumberHandler extends ComparableNumberHandler {
        @Override
        public void on(final Number event) {
            events.add(event);
        }
    }

    static class BatchHandler<T> {
        final List<Object> events = new ArrayList<>();

        @Subscribe
        public void on(final List<T> batch) {
            events.add(batch);
        }
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    static final class RawBatchHandler extends BatchHandler implements Subscriber<List<String>> {
    }

    public static class GenericMethodBase<T> {
        final List<Number> events = new ArrayList<>();

        @Subscribe(eventId = "numbers")
        public <U extends Number> void on(final U event) {
            events.add(event);
        }
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    public static class RawMethodHandler extends GenericMethodBase implements Subscriber<Number> {
    }

    private static Stream<Arguments> textOverrides() {
        RawOverride raw = new RawOverride();
        HiddenBaseOverride hidden = new HiddenBaseOverride();
        return Stream.of(Arguments.argumentSet("raw superclass", raw, raw.values), Arguments.argumentSet("non-public superclass", hidden, hidden.values));
    }

    private static Stream<Arguments> namedOverrides() {
        RawAnnotatedOverride annotated = new RawAnnotatedOverride();
        RawSubscriberOverride subscriber = new RawSubscriberOverride();
        return Stream.of(Arguments.argumentSet("annotated handler", annotated, annotated.values),
                Arguments.argumentSet("Subscriber.on", subscriber, subscriber.values));
    }

    private static Stream<Arguments> boundedOverrides() {
        BoundedHiddenBaseOverride<Integer> annotated = new BoundedHiddenBaseOverride<>();
        BoundedHiddenContractOverride<Integer> subscriber = new BoundedHiddenContractOverride<>();
        return Stream.of(Arguments.argumentSet("annotated handler", annotated, annotated.values),
                Arguments.argumentSet("Subscriber.on", subscriber, subscriber.values));
    }

    private static Stream<Arguments> rawOverloads() {
        RawNumberOverload publicBase = new RawNumberOverload();
        RawNumberOverloadOfHiddenBase hiddenBase = new RawNumberOverloadOfHiddenBase();
        RawOverloadBesideVisibilityBridge hiddenMiddle = new RawOverloadBesideVisibilityBridge();
        RawSubscriberOverload subscriber = new RawSubscriberOverload();
        RawContractOverloadBesideVisibilityBridge hiddenSubscriber = new RawContractOverloadBesideVisibilityBridge();
        List<String> expected = List.of("base:7", "overload:7");
        return Stream.of(Arguments.argumentSet("public handler", publicBase, publicBase.values, expected),
                Arguments.argumentSet("handler exposed by middle class", hiddenBase, hiddenBase.values, expected),
                Arguments.argumentSet("handler exposed by subclass", hiddenMiddle, hiddenMiddle.values, expected),
                Arguments.argumentSet("public Subscriber.on", subscriber, subscriber.values, expected),
                Arguments.argumentSet("Subscriber.on exposed by subclass", hiddenSubscriber, hiddenSubscriber.values, List.of("contract:7", "overload:7")));
    }

    private static Stream<Arguments> rawObjectOverrides() {
        return Stream.of(Arguments.of(Named.of("direct raw override", new RawUnannotatedObjectOverride()), 42, "hello"),
                Arguments.of(Named.of("visibility bridge to hidden raw override", new PublicChildOfHiddenRaw()), 99, "text"));
    }
}
