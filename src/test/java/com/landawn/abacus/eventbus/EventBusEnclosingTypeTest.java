package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;
import java.util.stream.Stream;

import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import com.landawn.abacus.TestBase;

/** Resolves type parameters shared by enclosing classes and nested subscribers. */
@Tag("unit")
public class EventBusEnclosingTypeTest extends TestBase {

    // Overrides in local and member classes

    @ParameterizedTest(name = "{0}")
    @MethodSource("localListeners")
    void register_whenGenericOwnerCreatesNestedListener_registersOverrideOnce(Function<GenericOuter<Integer>, Object> createListener) {
        final List<Object> events = new ArrayList<>();
        final Object listener = createListener.apply(new GenericOuter<>(events));
        final EventBus bus = EventBus.create().register(listener);
        bus.post("once").post(1);

        assertEquals(List.of("once"), events, listener.getClass().getName());
        assertFalse(bus.hasSubscribers(Integer.class), listener.getClass().getName());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("ownerOverrides")
    void register_whenOwnerTypeIsRebound_resolvesOverrideOnce(Subscriber<?> listener, List<?> events, String id, int ignored, int accepted, int override) {
        final EventBus bus = EventBus.create().register(listener);
        assertFalse(bus.hasSubscribers(null, Integer.class));

        bus.post(ignored).post(id, accepted);
        assertEquals(List.of(accepted), events);

        bus.register(listener, "all").post("all", override);
        assertEquals(List.of(accepted, override), events);
    }

    // Raw owners and erased superclasses

    @Test
    void register_whenRawNonStaticInnerSuperclassSitsBesideOverload_keepsBothHandlers() {
        final EventBus bus = EventBus.create();
        @SuppressWarnings("rawtypes")
        final RawOuterInnerChild child = new RawOuterInnerChild(new StringOuter());
        bus.register(child);

        assertTrue(bus.hasSubscribers("base", String.class));
        assertTrue(bus.hasSubscribers("overload", String.class));
        bus.post("base", "one").post("overload", "two");
        assertEquals(List.of("base:one"), child.baseEvents);
        assertEquals(List.of("two"), child.overloads);
    }

    /** RawMiddle extends the raw SharedOwner.Handler, so the String binding of its own owner does not apply to on(T). */
    @Test
    void register_whenInnerSuperclassIsRaw_ignoresBindingOfSharedOwner() {
        final SharedOwner<String> owner = new SharedOwner<>();
        EventBus.create().register(new RawInnerListener(owner)).post("text").post(1);
        assertEquals(List.of("text", 1), owner.events);
    }

    // Wildcard owners and dependent bounds

    @Test
    void register_whenWildcardDependsOnLaterTypeParameters_propagatesBounds() {
        final EventBus bus = EventBus.create();
        final WildcardHandler handler = new WildcardHandler(new Owner<>());
        bus.register(handler);

        bus.post(1).post(2.5).post("ignored");

        assertEquals(List.of(1, 2.5), handler.events);
        assertFalse(bus.hasSubscribers(String.class));
    }

    /** Local and anonymous classes of a generic class. Their simple names are not raw types. */
    static class GenericOuter<X> {
        final List<Object> events;
        final Object initializerListener;

        GenericOuter(final List<Object> events) {
            this.events = events;
        }

        {
            abstract class Base implements Subscriber<String> {
            }
            class Listener extends Base {
                @Override
                @Subscribe
                public void on(final String event) {
                    events().add(event);
                }
            }
            initializerListener = new Listener();
        }

        List<Object> events() {
            return events;
        }

        Object localListener() {
            abstract class Base implements Subscriber<String> {
            }
            class Listener extends Base {
                @Override
                @Subscribe
                public void on(final String event) {
                    events.add(event);
                }
            }
            return new Listener();
        }

        Object anonymousListener() {
            abstract class Base implements Subscriber<String> {
            }
            return new Base() {
                @Override
                @Subscribe
                public void on(final String event) {
                    events.add(event);
                }
            };
        }

        Object multiLevelListener() {
            abstract class Base<T> {
                @Subscribe
                public void on(final T event) {
                    throw new AssertionError("overridden");
                }
            }
            abstract class Middle extends Base<String> {
            }
            class Listener extends Middle {
                @Override
                @Subscribe
                public void on(final String event) {
                    events.add(event);
                }
            }
            return new Listener();
        }
    }

    public static class SelfBoundOwner<A extends Number> {
        public class Base<T> implements Subscriber<T> {
            final List<T> events = new ArrayList<>();

            @Override
            public void on(final T event) {
                events.add(event);
            }
        }

        public class Child extends Base<A> {
            @Override
            @Subscribe(eventId = "child")
            public void on(final A event) {
                super.on(event);
            }
        }
    }

    public static class SwapBoundOwner<A extends Number, B extends Number> {
        public class Base<T> implements Subscriber<T> {
            final List<T> events = new ArrayList<>();

            @Override
            public void on(final T event) {
                events.add(event);
            }
        }

        public class Swapped extends SwapBoundOwner<B, A>.Base<A> {
            Swapped(final SwapBoundOwner<B, A> owner) {
                owner.super();
            }

            @Override
            @Subscribe(eventId = "swapped")
            public void on(final A event) {
                super.on(event);
            }
        }
    }

    public static class BoundedWildcardOwner<T extends Number> {
        public class Base implements Subscriber<T> {
            final List<Number> events = new ArrayList<>();

            @Override
            public void on(final T event) {
                events.add(event);
            }
        }
    }

    public static final class UnboundedWildcardChild extends BoundedWildcardOwner<?>.Base {
        UnboundedWildcardChild(final BoundedWildcardOwner<?> owner) {
            owner.super();
        }

        @Override
        @Subscribe(eventId = "child")
        public void on(final Number event) {
            events.add(event);
        }
    }

    public static final class LowerWildcardChild extends BoundedWildcardOwner<? super Integer>.Base {
        LowerWildcardChild(final BoundedWildcardOwner<? super Integer> owner) {
            owner.super();
        }

        @Override
        @Subscribe(eventId = "child")
        public void on(final Number event) {
            events.add(event);
        }
    }

    static class OuterForInner<T> {
        class Base {
            final List<Object> baseEvents = new ArrayList<>();

            @Subscribe(eventId = "base")
            public void handle(final T event) {
                baseEvents.add("base:" + event);
            }
        }
    }

    static class StringOuter<X> extends OuterForInner<String> {
        class Inner extends Base {
        }
    }

    @SuppressWarnings("rawtypes")
    public static final class RawOuterInnerChild extends StringOuter.Inner {
        final List<String> overloads = new ArrayList<>();

        RawOuterInnerChild(final StringOuter outer) {
            outer.super();
        }

        @Subscribe(eventId = "overload")
        public void handle(final String event) {
            overloads.add(event);
        }
    }

    static class SharedOwner<T> {
        final List<Object> events = new ArrayList<>();

        class Handler {
            @Subscribe
            public void on(final T event) {
                events.add(event);
            }
        }

        @SuppressWarnings("rawtypes")
        class RawMiddle extends SharedOwner.Handler {
            RawMiddle(final SharedOwner owner) {
                owner.super();
            }
        }
    }

    static final class RawInnerListener extends SharedOwner<String>.RawMiddle {
        RawInnerListener(final SharedOwner<String> owner) {
            owner.super(owner);
        }
    }

    static class Owner<T extends U, U extends V, V extends Number> {
        class Handler implements Subscriber<T> {
            final List<Object> events = new ArrayList<>();

            @Override
            public void on(final T event) {
                events.add(event);
            }
        }
    }

    static final class WildcardHandler extends Owner<?, ?, ?>.Handler {
        WildcardHandler(final Owner<?, ?, ?> owner) {
            owner.super();
        }
    }

    private static Stream<Named<Function<GenericOuter<Integer>, Object>>> localListeners() {
        return Stream.of(Named.of("local class", GenericOuter::localListener), Named.of("anonymous class", GenericOuter::anonymousListener),
                Named.of("multi-level hierarchy", GenericOuter::multiLevelListener), Named.of("initializer", outer -> outer.initializerListener));
    }

    private static Stream<Arguments> ownerOverrides() {
        final SelfBoundOwner<Integer>.Child self = new SelfBoundOwner<Integer>().new Child();
        final SwapBoundOwner<Integer, Double>.Swapped swapped = new SwapBoundOwner<Integer, Double>().new Swapped(new SwapBoundOwner<>());
        final UnboundedWildcardChild unbounded = new UnboundedWildcardChild(new BoundedWildcardOwner<>());
        final LowerWildcardChild lower = new LowerWildcardChild(new BoundedWildcardOwner<>());

        return Stream.of(Arguments.of(Named.of("self-bound owner", self), self.events, "child", 1, 2, 3),
                Arguments.of(Named.of("swapped owner", swapped), swapped.events, "swapped", 10, 20, 30),
                Arguments.of(Named.of("unbounded wildcard", unbounded), unbounded.events, "child", 1, 2, 3),
                Arguments.of(Named.of("lower-bounded wildcard", lower), lower.events, "child", 10, 20, 30));
    }
}
