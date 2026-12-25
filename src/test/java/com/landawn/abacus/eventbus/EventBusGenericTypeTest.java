package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import com.landawn.abacus.TestBase;

/** Event types recovered from generic supertypes, enclosing owners and wildcard bounds. */
@Tag("unit")
public class EventBusGenericTypeTest extends TestBase {

    // Concrete type arguments and unresolved bounds

    @Test
    void register_whenGenericTypeIsResolvedThroughHierarchy_allowsUnqualifiedDelivery() {
        final EventBus bus = EventBus.create();
        final Strings handler = new Strings();
        bus.register(handler);
        bus.post("");
        bus.post("\u03bb\ud83d\ude00");
        bus.post(1);
        assertEquals(List.of("", "\u03bb\ud83d\ude00"), handler.values);
        assertFalse(bus.hasSubscribers(Integer.class));
        assertEquals(List.of(handler), bus.subscribers(String.class));
        bus.unregister(handler);
        assertFalse(bus.hasSubscribers(String.class));
        assertThrows(IllegalArgumentException.class, () -> bus.post(null));
    }

    @Test
    void register_whenLambdaTargetsSubinterfaceFixingType_filtersByThatType() {
        final EventBus bus = EventBus.create();
        final List<String> received = new ArrayList<>();
        final StringSubscriber subscriber = received::add;

        bus.register(subscriber); // the fixed type argument makes an event ID unnecessary
        bus.post("text");
        bus.post(42);

        assertEquals(List.of("text"), received);
        assertEquals(List.of(subscriber), bus.subscribers(String.class));
        assertTrue(bus.subscribers(Integer.class).isEmpty());
    }

    @Test
    void register_whenInheritedGenericHandlerIsStrict_preservesExactType() {
        final EventBus bus = EventBus.create();
        final AnnotatedStrings handler = new AnnotatedStrings();
        bus.register(handler);
        assertFalse(bus.hasAnySubscribers(String.class));
        assertTrue(bus.hasAnySubscribers(CharSequence.class));
        assertTrue(bus.hasSubscribers("inherited", CharSequence.class));
        assertFalse(bus.hasSubscribers(CharSequence.class));
        assertEquals(List.of(handler), bus.subscribers("inherited", CharSequence.class));
    }

    @Test
    void register_whenParameterIsGenericArray_resolvesComponentType() {
        final EventBus bus = EventBus.create();
        final StringArrays handler = new StringArrays();
        final String[] empty = new String[0];
        final String[] values = { "\u03bb", null };
        bus.register(handler);
        bus.post(empty);
        bus.post(values);
        bus.post(new Integer[] { 1 });
        assertEquals(2, handler.values.size());
        assertSame(empty, handler.values.get(0));
        assertSame(values, handler.values.get(1));
        assertFalse(bus.hasSubscribers(Integer[].class));
    }

    @Test
    void register_whenGenericBoundIsUnresolved_filtersByBound() {
        final EventBus bus = EventBus.create();
        final Bounded<Number> handler = new Bounded<>();
        bus.register(handler);
        bus.post(1);
        bus.post(Double.NaN);
        bus.post("wrong");
        assertEquals(List.of(1, Double.NaN), handler.values);
    }

    // Enclosing type arguments and wildcard capture

    @Test
    void register_whenNestedSubscriberUsesOwnerType_resolvesGenericArgument() {
        final EventBus bus = EventBus.create();
        final Owner<String>.Handler handler = new Owner<String>().new Handler() {
        };
        bus.register(handler);
        bus.post("\u03bb");
        bus.post(1);
        assertEquals(List.of("\u03bb"), handler.values);
        assertFalse(bus.hasSubscribers(Integer.class));
    }

    @Test
    void register_whenOwnerTypeIsRebound_preservesLexicalArguments() {
        final EventBus bus = EventBus.create();
        final SwappingOwner<String, Integer>.Swapped handler = new SwappingOwner<String, Integer>().new Swapped(new SwappingOwner<>()) {
        };
        bus.register(handler);
        bus.post("\u03bb");
        bus.post(1);
        assertEquals(List.of("\u03bb"), handler.values);
    }

    @ParameterizedTest
    @MethodSource("wildcardOwnerSubscribers")
    void register_whenOwnerTypeIsWildcard_routesUsingUpperBound(Owner<?>.Handler handler, List<Object> expected) {
        EventBus bus = EventBus.create();
        bus.register(handler, "wildcard");

        bus.post("wildcard", "text");
        bus.post("wildcard", 42);
        bus.post("other", "wrong channel");

        assertEquals(expected, handler.values);
        assertEquals(List.of(handler), bus.subscribers("wildcard", String.class));
    }

    @ParameterizedTest
    @MethodSource("boundedWildcardOwnerSubscribers")
    void register_whenWildcardOwnerVariableIsBounded_routesUsingDeclaredBound(NumberOwner<?>.Handler handler, List<Object> expected) {
        EventBus bus = EventBus.create();
        bus.register(handler); // the declared bound reifies the event type, so no event ID is needed

        bus.post(7);
        bus.post(7.5);
        bus.post("text");

        assertEquals(expected, handler.values);
        assertFalse(bus.hasSubscribers(String.class));
    }

    @Test
    void register_whenWildcardOwnerVariableIsBounded_annotatedHandlerMatchesOnlyDeclaredBound() {
        EventBus bus = EventBus.create();
        UnboundedNumberOwnerAnnotatedHandler handler = new UnboundedNumberOwnerAnnotatedHandler(new NumberOwner<>());
        bus.register(handler);

        bus.post(7);
        bus.post("text");

        assertEquals(List.of(7), handler.values);
        assertEquals(List.of(handler), bus.subscribers(Integer.class));
        assertTrue(bus.subscribers(String.class).isEmpty());
    }

    @Test
    void register_whenOwnerWildcardDependsOnIntersection_preservesAllBoundsAndSeparateCallback() {
        DependentWildcardListener listener = new DependentWildcardListener(new DependentOwner<Integer, Integer>());
        EventBus bus = EventBus.create().register(listener);
        // AtomicInteger is a Number but lacks Comparable. The dependent A must retain both bounds of B.
        bus.post("numeric", new AtomicInteger(1)).post("numeric", 2).post("text").post(3);
        assertFalse(bus.hasSubscribers("numeric", AtomicInteger.class));
        assertEquals(List.of(2, "text"), listener.values);
    }

    public static class GenericBase<T> implements Subscriber<T> {
        final List<T> values = new ArrayList<>();

        @Override
        public void on(T event) {
            values.add(event);
        }
    }

    public static class Middle<T> extends GenericBase<T> {
    }

    public static class Strings extends Middle<String> {
    }

    public interface StringSubscriber extends Subscriber<String> {
    }

    public static class AnnotatedBase<T> implements Subscriber<T> {
        final List<T> values = new ArrayList<>();

        @Override
        @Subscribe(eventId = "inherited", strictEventType = true)
        public void on(T event) {
            values.add(event);
        }
    }

    public static class AnnotatedStrings extends AnnotatedBase<CharSequence> {
    }

    public static class ArrayBase<T> implements Subscriber<T[]> {
        final List<T[]> values = new ArrayList<>();

        @Override
        public void on(T[] event) {
            values.add(event);
        }
    }

    public static class StringArrays extends ArrayBase<String> {
    }

    public static class Bounded<T extends Number> implements Subscriber<T> {
        final List<T> values = new ArrayList<>();

        @Override
        public void on(T event) {
            values.add(event);
        }
    }

    public static class Owner<T> {
        public class Handler implements Subscriber<T> {
            final List<T> values = new ArrayList<>();

            @Override
            public void on(T event) {
                values.add(event);
            }
        }
    }

    public static class UpperBoundOwnerHandler extends Owner<? extends CharSequence>.Handler {
        UpperBoundOwnerHandler(Owner<? extends CharSequence> owner) {
            owner.super();
        }
    }

    public static class LowerBoundOwnerHandler extends Owner<? super String>.Handler {
        LowerBoundOwnerHandler(Owner<? super String> owner) {
            owner.super();
        }
    }

    public static class UnboundedOwnerHandler extends Owner<?>.Handler {
        UnboundedOwnerHandler(Owner<?> owner) {
            owner.super();
        }
    }

    public static class SwappingOwner<A, B> {
        public class Base<T> implements Subscriber<T> {
            final List<T> values = new ArrayList<>();

            @Override
            public void on(T event) {
                values.add(event);
            }
        }

        public class Swapped extends SwappingOwner<B, A>.Base<A> {
            public Swapped(final SwappingOwner<B, A> owner) {
                owner.super();
            }
        }
    }

    public static class NumberOwner<T extends Number> {
        public class Handler implements Subscriber<T> {
            final List<Object> values = new ArrayList<>();

            @Override
            public void on(T event) {
                values.add(event);
            }
        }

        public class AnnotatedHandler {
            final List<Object> values = new ArrayList<>();

            @Subscribe
            public void handle(T event) {
                values.add(event);
            }
        }
    }

    public static class UnboundedNumberOwnerHandler extends NumberOwner<?>.Handler {
        UnboundedNumberOwnerHandler(NumberOwner<?> owner) {
            owner.super();
        }
    }

    public static class LowerBoundNumberOwnerHandler extends NumberOwner<? super Integer>.Handler {
        LowerBoundNumberOwnerHandler(NumberOwner<? super Integer> owner) {
            owner.super();
        }
    }

    public static class UpperBoundNumberOwnerHandler extends NumberOwner<? extends Integer>.Handler {
        UpperBoundNumberOwnerHandler(NumberOwner<? extends Integer> owner) {
            owner.super();
        }
    }

    public static class UnboundedNumberOwnerAnnotatedHandler extends NumberOwner<?>.AnnotatedHandler {
        UnboundedNumberOwnerAnnotatedHandler(NumberOwner<?> owner) {
            owner.super();
        }
    }

    public static class DependentOwner<A extends B, B extends Number & Comparable<?>> {
        public class Listener {
            final List<Object> values = new ArrayList<>();

            @Subscribe(eventId = "numeric")
            public void accept(A event) {
                values.add(event);
            }
        }
    }

    public static class DependentWildcardListener extends DependentOwner<?, ? super Integer>.Listener implements Subscriber<String> {
        DependentWildcardListener(DependentOwner<?, ? super Integer> owner) {
            owner.super();
        }

        @Override
        public void on(String event) {
            values.add(event);
        }
    }

    private static Stream<Arguments> wildcardOwnerSubscribers() {
        return Stream.of(Arguments.argumentSet("Owner<? extends CharSequence>", new UpperBoundOwnerHandler(new Owner<>()), List.of("text")),
                Arguments.argumentSet("Owner<? super String>", new LowerBoundOwnerHandler(new Owner<>()), List.of("text", 42)),
                Arguments.argumentSet("Owner<?>", new UnboundedOwnerHandler(new Owner<>()), List.of("text", 42)));
    }

    private static Stream<Arguments> boundedWildcardOwnerSubscribers() {
        return Stream.of(Arguments.argumentSet("NumberOwner<?>", new UnboundedNumberOwnerHandler(new NumberOwner<>()), List.of(7, 7.5)),
                Arguments.argumentSet("NumberOwner<? super Integer>", new LowerBoundNumberOwnerHandler(new NumberOwner<>()), List.of(7, 7.5)),
                Arguments.argumentSet("NumberOwner<? extends Integer>", new UpperBoundNumberOwnerHandler(new NumberOwner<>()), List.of(7)));
    }
}
