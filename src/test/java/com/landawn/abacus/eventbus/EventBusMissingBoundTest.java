package com.landawn.abacus.eventbus;

import static com.landawn.abacus.eventbus.FixtureClassLoader.fixtureLoader;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.eventbus.SubscriberFixtures.AnnotatedNumericBase;
import com.landawn.abacus.eventbus.SubscriberFixtures.EventRecorder;
import com.landawn.abacus.eventbus.SubscriberFixtures.MissingRoot;
import com.landawn.abacus.eventbus.SubscriberFixtures.OptionalInterface;

/** Distinguishes recoverable erased parameters from missing intersection bounds that prevent safe routing. */
@Tag("unit")
public class EventBusMissingBoundTest extends TestBase {

    // Effective parameters of Subscriber implementations and annotated handlers

    @ParameterizedTest(name = "{0}, missing {1}")
    @MethodSource("numericFixtures")
    void register_whenBoundIsMissingButNumberIsKnown_deliversOnlyNumbers(Class<?> fixture, Class<?> missing) throws Exception {
        ClassLoader loader = fixtureLoader(missing, EventBusMissingBoundTest.class, SubscriberFixtures.class, OptionalInterface.class, EventRecorder.class,
                NumericSubscriber.class, AnnotatedNumericBase.class, DependentBase.class, fixture);
        Object listener = loader.loadClass(fixture.getName()).getConstructor().newInstance();

        EventBus bus = EventBus.create().register(listener);

        assertTrue(bus.subscribers(String.class).isEmpty());
        assertEquals(List.of(listener), bus.subscribers(Integer.class));
        bus.post("ignored").post(7);
        assertEquals(List.of(7), listener.getClass().getField("received").get(listener));
    }

    /** Routing an Integer to the bridge would fail its cast and consume the throttle interval before the valid event. */
    @ParameterizedTest(name = "{0}, missing {1}")
    @MethodSource("narrowOverrides")
    void register_whenOverrideIsNarrowerThanRecoverableBound_filtersBeforeDelivery(Class<?> fixture, Class<?> missing) throws Exception {
        ClassLoader loader = fixtureLoader(missing, EventBusMissingBoundTest.class, SubscriberFixtures.class, OptionalInterface.class, EventRecorder.class,
                NumericSubscriber.class, ThrottledBase.class, DecimalSubscriber.class, DecimalHandler.class);
        Object listener = loader.loadClass(fixture.getName()).getConstructor().newInstance();
        EventBus bus = EventBus.create().register(listener);
        bus.post(42).post(BigDecimal.ONE);
        assertEquals(List.of(BigDecimal.ONE), listener.getClass().getField("received").get(listener), fixture.getName());
        assertTrue(bus.subscribers(Integer.class).isEmpty(), fixture.getName());
        assertEquals(List.of(listener), bus.subscribers(BigDecimal.class));
    }

    /** Reflection can enumerate these overloads in either order. Only T implements Subscriber<T>. */
    @ParameterizedTest(name = "{0}, missing {1}")
    @MethodSource("overloadOrders")
    void register_whenBothOverloadsHaveMissingBounds_keepsTheirChannelsSeparate(Class<?> fixture, Class<?> missing) throws Exception {
        ClassLoader loader = fixtureLoader(missing, EventBusMissingBoundTest.class, SubscriberFixtures.class, OptionalInterface.class, EventRecorder.class,
                NumericFirst.class, TextFirst.class);
        Object listener = loader.loadClass(fixture.getName()).getConstructor().newInstance();
        EventBus bus = EventBus.create().register(listener);
        assertEquals(List.of(listener), bus.subscribers(Integer.class), fixture.getName());
        assertTrue(bus.subscribers(String.class).isEmpty());
        bus.post("ignored").post(7).post("text", "accepted").post("text", 8);
        assertEquals(List.of(7, "accepted"), listener.getClass().getField("received").get(listener));
    }

    /** No method narrows the parameter here, so accepting every event would be the only alternative to failing. */
    @ParameterizedTest(name = "missing {0}")
    @ValueSource(classes = { MissingRoot.class, OptionalInterface.class })
    void register_whenMissingSubscriberBoundCannotBeRecovered_throwsTypeNotPresent(Class<?> missing) throws Exception {
        ClassLoader loader = fixtureLoader(missing, EventBusMissingBoundTest.class, SubscriberFixtures.class, OptionalInterface.class, Relay.class,
                IntersectionRelay.class);
        Object listener = loader.loadClass(IntersectionRelay.class.getName()).getConstructor().newInstance();

        EventBus bus = EventBus.create();
        TypeNotPresentException failure = assertThrows(TypeNotPresentException.class, () -> bus.register(listener, "id"));
        assertEquals(expectedMissingTypeName(missing), failure.typeName());
        assertEquals(0, bus.countOfSubscribers());
    }

    // Wildcard capture by an enclosing type

    /** The direct method still declares Number, but Relay.on erases its parameter to Object. */
    @ParameterizedTest(name = "missing {0}")
    @ValueSource(classes = { MissingRoot.class, OptionalInterface.class })
    void register_whenWildcardOwnerBoundIsMissing_requiresARecoverableParameter(Class<?> missing) throws Exception {
        ClassLoader loader = fixtureLoader(missing, EventBusMissingBoundTest.class, SubscriberFixtures.class, OptionalInterface.class, IntersectionOwner.class,
                IntersectionOwner.Indirect.class, IntersectionOwner.Direct.class, InheritedWildcardHandler.class, DirectWildcardHandler.class, Relay.class);
        EventRecorder direct = (EventRecorder) loader.loadClass(DirectWildcardHandler.class.getName()).getConstructor().newInstance();
        EventBus.create().register(direct).post("ignored").post(7);
        assertEquals(List.of(7), direct.received);

        Object inherited = loader.loadClass(InheritedWildcardHandler.class.getName()).getConstructor().newInstance();
        EventBus bus = EventBus.create();
        TypeNotPresentException failure = assertThrows(TypeNotPresentException.class, () -> bus.register(inherited, "id"));
        assertEquals(expectedMissingTypeName(missing), failure.typeName());
        assertEquals(0, bus.countOfSubscribers());
    }

    /** An upper-bounded wildcard still intersects with T's unloadable bounds and must not drop Number & OptionalInterface. */
    @ParameterizedTest(name = "missing {0}")
    @ValueSource(classes = { MissingRoot.class, OptionalInterface.class })
    void register_whenUpperBoundedWildcardOwnerHasMissingBound_throwsTypeNotPresent(Class<?> missing) throws Exception {
        ClassLoader loader = fixtureLoader(missing, EventBusMissingBoundTest.class, SubscriberFixtures.class, OptionalInterface.class, IntersectionOwner.class,
                IntersectionOwner.Indirect.class, UpperWildcardHandler.class, Relay.class);
        Object inherited = loader.loadClass(UpperWildcardHandler.class.getName()).getConstructor().newInstance();
        EventBus bus = EventBus.create();
        TypeNotPresentException failure = assertThrows(TypeNotPresentException.class, () -> bus.register(inherited, "id"));
        assertEquals(expectedMissingTypeName(missing), failure.typeName());
        assertEquals(0, bus.countOfSubscribers());
    }

    /** Lifting a degraded owner wildcard into an array relay still preserves the missing-bound failure. */
    @ParameterizedTest(name = "{0}, missing {1}")
    @MethodSource("arrayWildcardHandlers")
    void register_whenWildcardOwnerArrayRelayHasMissingBound_throwsTypeNotPresent(Class<?> fixture, Class<?> missing) throws Exception {
        ClassLoader loader = fixtureLoader(missing, EventBusMissingBoundTest.class, SubscriberFixtures.class, OptionalInterface.class, IntersectionOwner.class,
                IntersectionOwner.IndirectArray.class, ArrayRelay.class, fixture);
        Object inherited = loader.loadClass(fixture.getName()).getConstructor().newInstance();
        EventBus bus = EventBus.create();
        TypeNotPresentException failure = assertThrows(TypeNotPresentException.class, () -> bus.register(inherited, "id"));
        assertEquals(expectedMissingTypeName(missing), failure.typeName());
        assertEquals(0, bus.countOfSubscribers());
    }

    @ParameterizedTest(name = "missing {0}")
    @ValueSource(classes = { MissingRoot.class, OptionalInterface.class })
    void register_whenDirectWildcardOwnerLosesBound_keepsWildcardAndDescriptor(Class<?> missing) throws Exception {
        ClassLoader loader = fixtureLoader(missing, EventBusMissingBoundTest.class, SubscriberFixtures.class, OptionalInterface.class, IntersectionOwner.class,
                IntersectionOwner.Direct.class, DirectDecimalHandler.class, DirectComparableHandler.class);
        EventRecorder decimal = (EventRecorder) loader.loadClass(DirectDecimalHandler.class.getName()).getConstructor().newInstance();
        EventRecorder comparable = (EventRecorder) loader.loadClass(DirectComparableHandler.class.getName()).getConstructor().newInstance();
        EventBus bus = EventBus.create().register(decimal).register(comparable);
        assertEquals(List.of(comparable), bus.subscribers(Integer.class));
        assertTrue(bus.subscribers(AtomicInteger.class).isEmpty());
        assertTrue(bus.subscribers(String.class).isEmpty());
        assertEquals(List.of(comparable), bus.subscribers("array", Integer[].class));
        assertTrue(bus.subscribers("array", String[].class).isEmpty());
        assertTrue(bus.subscribers("array", AtomicInteger[].class).isEmpty());
        assertEquals(2, bus.subscribers("array", BigDecimal[].class).size());
        bus.post(1).post("text").post(new AtomicInteger(2)).post(BigDecimal.TEN);
        assertEquals(List.of(BigDecimal.TEN), decimal.received);
        assertEquals(List.of(1, BigDecimal.TEN), comparable.received);
    }

    /** Both the concrete bridge target and a bounded default method retain the owner's known wildcard. */
    @ParameterizedTest(name = "missing {0}")
    @ValueSource(classes = { MissingRoot.class, OptionalInterface.class })
    void register_whenSubscriberRecoversWildcardOwnerBound_keepsNarrowerUpperBound(Class<?> missing) throws Exception {
        ClassLoader loader = fixtureLoader(missing, EventBusMissingBoundTest.class, SubscriberFixtures.class, OptionalInterface.class, IntersectionOwner.class,
                IntersectionOwner.DirectSubscriber.class, IntersectionOwner.InheritedSubscriber.class, NumericSubscriber.class, DirectDecimalSubscriber.class,
                InheritedDecimalSubscriber.class);
        for (Class<?> fixture : List.of(DirectDecimalSubscriber.class, InheritedDecimalSubscriber.class)) {
            EventRecorder listener = (EventRecorder) loader.loadClass(fixture.getName()).getConstructor().newInstance();
            EventBus bus = EventBus.create().register(listener);
            assertTrue(bus.subscribers(Integer.class).isEmpty(), fixture.getName());
            assertEquals(List.of(listener), bus.subscribers(BigDecimal.class));
            bus.post(1).post(BigDecimal.TEN);
            assertEquals(List.of(BigDecimal.TEN), listener.received);
        }
    }

    public static class IntersectionSubscriber<T extends Number & OptionalInterface> implements Subscriber<T> {
        public final List<Object> received = new ArrayList<>();

        @Override
        public void on(T event) {
            received.add(event);
        }
    }

    public interface NumericSubscriber<N extends Number> extends Subscriber<N> {
        @Override
        default void on(N event) {
            ((EventRecorder) this).received.add(event);
        }
    }

    public static class InheritedDefault<T extends Number & OptionalInterface> extends EventRecorder implements NumericSubscriber<T> {
    }

    public static class InheritedDefaultWithOverload<T extends Number & OptionalInterface> extends EventRecorder implements NumericSubscriber<T> {
        public void on(String unrelated) {
            throw new AssertionError("An unannotated overload must be ignored");
        }
    }

    public static class OwnMethodWithOverload<T extends Number & OptionalInterface> extends EventRecorder implements Subscriber<T> {
        @Override
        public void on(T event) {
            received.add(event);
        }

        public void on(String unrelated) {
            throw new AssertionError("An unannotated overload must be ignored");
        }
    }

    public static class AnnotatedMethodWithOverload<T extends Number & OptionalInterface> extends EventRecorder implements Subscriber<T> {
        @Override
        @Subscribe
        public void on(T event) {
            received.add(event);
        }

        public void on(String unrelated) {
            throw new AssertionError("An unannotated overload must be ignored");
        }
    }

    public static class InheritedAnnotated<T extends Number & OptionalInterface> extends AnnotatedNumericBase<T> {
    }

    public static class InheritedAnnotatedWithOverload<T extends Number & OptionalInterface> extends AnnotatedNumericBase<T> {
        public void on(String unrelated) {
            throw new AssertionError("An unannotated overload must be ignored");
        }
    }

    public static class DependentBase<A extends B, B extends C, C extends Number> extends EventRecorder {
        @Subscribe
        public void on(A event) {
            received.add(event);
        }
    }

    public static class InheritedDependent<T extends Number & OptionalInterface> extends DependentBase<T, T, T> {
    }

    public static class UnannotatedOverloads<T extends Number & OptionalInterface, U extends CharSequence & OptionalInterface> extends EventRecorder
            implements Subscriber<T> {
        @Override
        public void on(T event) {
            received.add(event);
        }

        public void on(U unrelated) {
            throw new AssertionError("An unrelated type variable must not claim the subscriber contract");
        }
    }

    public static class DecimalSubscriber<T extends BigDecimal & OptionalInterface> extends EventRecorder implements NumericSubscriber<T> {
        @Override
        public void on(T event) {
            received.add(event);
        }
    }

    public abstract static class ThrottledBase<N extends Number> extends EventRecorder {
        @Subscribe(intervalMillis = 60_000)
        public abstract void on(N event);
    }

    public static class DecimalHandler<T extends BigDecimal & OptionalInterface> extends ThrottledBase<T> {
        @Override
        public void on(T event) {
            received.add(event);
        }
    }

    public static class NumericFirst<T extends Number & OptionalInterface, U extends CharSequence & OptionalInterface> extends EventRecorder
            implements Subscriber<T> {
        @Override
        public void on(T event) {
            received.add(event);
        }

        @Subscribe(eventId = "text")
        public void on(U event) {
            received.add(event);
        }
    }

    public static class TextFirst<T extends Number & OptionalInterface, U extends CharSequence & OptionalInterface> extends EventRecorder
            implements Subscriber<T> {
        @Subscribe(eventId = "text")
        public void on(U event) {
            received.add(event);
        }

        @Override
        public void on(T event) {
            received.add(event);
        }
    }

    public static class Relay<T> implements Subscriber<T> {
        @Override
        public void on(T event) {
        }
    }

    public static class ArrayRelay<T> implements Subscriber<T[]> {
        @Override
        public void on(T[] event) {
        }
    }

    public static class IntersectionRelay<T extends Number & OptionalInterface> extends Relay<T> {
    }

    public static class IntersectionOwner<T extends Number & OptionalInterface> {
        public class Indirect extends Relay<T> {
        }

        public class IndirectArray extends ArrayRelay<T> {
        }

        public class Direct extends EventRecorder {
            @Subscribe
            public void on(T event) {
                received.add(event);
            }

            @Subscribe(eventId = "array")
            public void onArray(T[] events) {
                received.add(events);
            }
        }

        public class DirectSubscriber extends EventRecorder implements Subscriber<T> {
            @Override
            public void on(T event) {
                received.add(event);
            }
        }

        public class InheritedSubscriber extends EventRecorder implements NumericSubscriber<T> {
        }
    }

    public static class InheritedWildcardHandler extends IntersectionOwner<?>.Indirect {
        public InheritedWildcardHandler() {
            new IntersectionOwner<>().super();
        }
    }

    public static class DirectWildcardHandler extends IntersectionOwner<?>.Direct {
        public DirectWildcardHandler() {
            new IntersectionOwner<>().super();
        }
    }

    public static class UpperWildcardHandler extends IntersectionOwner<? extends Comparable<?>>.Indirect {
        @SuppressWarnings({ "rawtypes", "unchecked" })
        public UpperWildcardHandler() {
            ((IntersectionOwner) new IntersectionOwner<>()).super();
        }
    }

    public static class InheritedArrayWildcardHandler extends IntersectionOwner<?>.IndirectArray {
        public InheritedArrayWildcardHandler() {
            new IntersectionOwner<>().super();
        }
    }

    public static class UpperArrayWildcardHandler extends IntersectionOwner<? extends Comparable<?>>.IndirectArray {
        @SuppressWarnings({ "rawtypes", "unchecked" })
        public UpperArrayWildcardHandler() {
            ((IntersectionOwner) new IntersectionOwner<>()).super();
        }
    }

    public static class DirectDecimalHandler extends IntersectionOwner<? extends BigDecimal>.Direct {
        @SuppressWarnings({ "rawtypes", "unchecked" })
        public DirectDecimalHandler() {
            ((IntersectionOwner) new IntersectionOwner<>()).super();
        }
    }

    public static class DirectComparableHandler extends IntersectionOwner<? extends Comparable<?>>.Direct {
        @SuppressWarnings({ "rawtypes", "unchecked" })
        public DirectComparableHandler() {
            ((IntersectionOwner) new IntersectionOwner<>()).super();
        }
    }

    public static class DirectDecimalSubscriber extends IntersectionOwner<? extends BigDecimal>.DirectSubscriber {
        @SuppressWarnings({ "rawtypes", "unchecked" })
        public DirectDecimalSubscriber() {
            ((IntersectionOwner) new IntersectionOwner<>()).super();
        }
    }

    public static class InheritedDecimalSubscriber extends IntersectionOwner<? extends BigDecimal>.InheritedSubscriber {
        @SuppressWarnings({ "rawtypes", "unchecked" })
        public InheritedDecimalSubscriber() {
            ((IntersectionOwner) new IntersectionOwner<>()).super();
        }
    }

    private static String expectedMissingTypeName(Class<?> missing) {
        return missing == MissingRoot.class ? missing.getName().replace('.', '/') : missing.getName();
    }

    private static Stream<Arguments> numericFixtures() {
        return missingBounds(IntersectionSubscriber.class, InheritedDefault.class, InheritedDefaultWithOverload.class, OwnMethodWithOverload.class,
                AnnotatedMethodWithOverload.class, InheritedAnnotated.class, InheritedAnnotatedWithOverload.class, InheritedDependent.class,
                UnannotatedOverloads.class);
    }

    private static Stream<Arguments> narrowOverrides() {
        return missingBounds(DecimalHandler.class, DecimalSubscriber.class);
    }

    private static Stream<Arguments> overloadOrders() {
        return missingBounds(NumericFirst.class, TextFirst.class);
    }

    private static Stream<Arguments> arrayWildcardHandlers() {
        return missingBounds(InheritedArrayWildcardHandler.class, UpperArrayWildcardHandler.class);
    }

    private static Stream<Arguments> missingBounds(Class<?>... fixtures) {
        return Stream.of(fixtures).flatMap(fixture -> Stream.of(Arguments.of(fixture, MissingRoot.class), Arguments.of(fixture, OptionalInterface.class)));
    }
}
