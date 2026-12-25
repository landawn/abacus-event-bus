package com.landawn.abacus.eventbus;

import static com.landawn.abacus.eventbus.FixtureClassLoader.definingLoader;
import static com.landawn.abacus.eventbus.FixtureClassLoader.fixtureDefinitions;
import static com.landawn.abacus.eventbus.FixtureClassLoader.rewriteFixture;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.objectweb.asm.ClassVisitor;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.eventbus.SubscriberFixtures.EventRecorder;
import com.landawn.abacus.eventbus.SubscriberFixtures.OptionalElement;

/** Distinguishes generic overrides from independent overloads, including visibility bridges. */
@Tag("unit")
public class EventBusRawTypeTest extends TestBase {

    // Generic overrides and independent overloads

    @Test
    void register_whenSubclassOverridesInheritedHandler_deliversOnce() {
        RawOverride handler = new RawOverride();
        EventBus.create().register(handler).post("text");
        assertEquals(List.of("override:text"), handler.values);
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

    // Below a raw supertype a Number overload and the inherited Object method are separate handlers.
    // A visibility bridge can expose the inherited method on either the middle class or the leaf.
    @ParameterizedTest
    @MethodSource("rawOverloads")
    void register_whenRawSubclassAddsNumberOverload_deliversToBothMethods(Object handler, List<String> values, List<String> expected) {
        EventBus.create().register(handler).post(7).post("text");
        assertHaveSameElements(expected, values);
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

    @ParameterizedTest(name = "{0}")
    @MethodSource("rawObjectOverrides")
    void register_whenRawSubclassOverridesWithObject_requiresIdAndAcceptsAnyType(GenericSubBase<?> subscriber, int number, String text) {
        final EventBus bus = EventBus.create();
        assertThrows(IllegalArgumentException.class, () -> bus.register(subscriber));
        assertEquals(0, bus.countOfSubscribers());

        bus.register(subscriber, "raw");
        bus.post("raw", number).post("raw", text);
        assertEquals(List.of(number, text), subscriber.values);
    }

    @Test
    void register_whenRawDerivedOverrideHasDegradedSuperclass_throwsTypeNotPresent() throws Exception {
        // Model a separately compiled or JVM-language raw-derived override whose erased on(Object) carries generic signature (TU;)V.
        Map<String, byte[]> definitions = fixtureDefinitions(EventBusRawTypeTest.class, SubscriberFixtures.class, EventRecorder.class,
                DegradedGenericBase.class, DegradedIntMid.class, DegradedRawMid.class, DegradedRawLeaf.class);
        definitions.put(DegradedRawMid.class.getName(), rewriteFixture(DegradedRawMid.class, writer -> new ClassVisitor(Opcodes.ASM9, writer) {
            @Override
            public MethodVisitor visitMethod(int access, String name, String descriptor, String signature, String[] exceptions) {
                if (name.equals("on") && descriptor.equals("(Ljava/lang/Object;)V")) {
                    signature = "(TU;)V";
                }
                return super.visitMethod(access, name, descriptor, signature, exceptions);
            }
        }));
        ClassLoader loader = definingLoader(OptionalElement.class, definitions, true);
        Object listener = loader.loadClass(DegradedRawLeaf.class.getName()).getConstructor().newInstance();

        EventBus bus = EventBus.create();
        TypeNotPresentException failure = assertThrows(TypeNotPresentException.class, () -> bus.register(listener));
        assertEquals(OptionalElement.class.getName(), failure.typeName());
        assertEquals(0, bus.countOfSubscribers());
    }

    @Test
    void register_whenRawSuperinterfaceIsImplementedByUnrelatedSuperclass_widensToObject() {
        final RawSubWithBase subscriber = new RawSubWithBase();
        final EventBus bus = EventBus.create();

        assertThrows(IllegalArgumentException.class, () -> bus.register(subscriber));
        assertEquals(0, bus.countOfSubscribers());

        bus.register(subscriber, "raw").post("raw", 42).post("raw", "hello");
        assertEquals(List.of(42, "hello"), subscriber.values);
    }

    @Test
    void register_whenRawSubclassOverridesWithEquivalentBound_keepsNumberType() {
        final RawSameWidthSub handler = new RawSameWidthSub();
        final EventBus bus = EventBus.create().register(handler);

        assertFalse(bus.hasSubscribers(String.class));
        assertTrue(bus.hasSubscribers(Integer.class));
        bus.post(1).post(2.5).post("ignored");

        assertEquals(List.of(1, 2.5), handler.received);
    }

    @Test
    void register_whenTwoRawPathsMeet_preservesObjectOverrideInEitherOrder() {
        for (ObjectBase listener : List.of(new RawNumberFirst(), new RawSubscriberFirst())) {
            EventBus bus = EventBus.create();
            assertThrows(IllegalArgumentException.class, () -> bus.register(listener));
            bus.register(listener, "raw").post("raw", "text").post("raw", 5);
            assertEquals(List.of("text", 5), listener.values);
        }
    }

    @Test
    void register_whenConcreteClassReachesNonGenericAndGenericAncestorsThroughTwoRawPaths_deliversOnce() {
        final ConcreteDualRawListener listener = new ConcreteDualRawListener();
        final EventBus bus = EventBus.create().register(listener);

        assertFalse(bus.hasSubscribers(Integer.class));
        bus.post(7).post("text").post("dual", "ok");

        assertEquals(List.of("text", "ok"), listener.received);
    }

    @Test
    void register_whenRawSubclassOverrideNarrowsWithIntersectionBound_keepsSuperclassBound() throws Exception {
        Map<String, byte[]> definitions = fixtureDefinitions(EventBusRawTypeTest.class, SameWidthBase.class, RawIntersectionNarrowingSub.class);
        definitions.put(RawIntersectionNarrowingSub.class.getName(),
                rewriteFixture(RawIntersectionNarrowingSub.class, writer -> new ClassVisitor(Opcodes.ASM9, writer) {
                    @Override
                    public MethodVisitor visitMethod(int access, String name, String descriptor, String signature, String[] exceptions) {
                        if (name.equals("on") && descriptor.equals("(Ljava/lang/Number;)V")) {
                            signature = "(TU;)V";
                        }
                        return super.visitMethod(access, name, descriptor, signature, exceptions);
                    }
                }));
        EventRecorder handler = (EventRecorder) definingLoader(null, definitions, true).loadClass(RawIntersectionNarrowingSub.class.getName())
                .getConstructor()
                .newInstance();
        final EventBus bus = EventBus.create().register(handler);
        final AtomicInteger nonComparable = new AtomicInteger(3);

        assertFalse(bus.hasSubscribers(String.class));
        assertTrue(bus.hasSubscribers(AtomicInteger.class));
        bus.post(1).post(nonComparable).post("ignored");

        assertEquals(List.of(1, nonComparable), handler.received);
    }

    public static class GenericHandlerBase<T> {
        final List<String> values = new ArrayList<>();

        @Subscribe
        public void handle(T event) {
            values.add("base:" + event);
        }
    }

    interface Numbers<X> extends Subscriber<Number> {
    }

    @SuppressWarnings("rawtypes")
    interface RawNumbers extends Numbers {
    }

    @SuppressWarnings("rawtypes")
    interface RawSubscriber extends Subscriber {
    }

    @SuppressWarnings("unchecked")
    static class RawNumberFirst extends ObjectBase implements RawNumbers, RawSubscriber {
    }

    @SuppressWarnings("unchecked")
    static class RawSubscriberFirst extends ObjectBase implements RawSubscriber, RawNumbers {
    }

    public static class StringHandlerMiddle<X> extends GenericHandlerBase<String> {
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    public static class RawOverride extends StringHandlerMiddle {
        @Override
        @Subscribe
        public void handle(Object event) {
            values.add("override:" + event);
        }
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    public static class RawAnnotatedOverride extends StringHandlerMiddle {
        @Override
        @Subscribe(eventId = "override")
        public void handle(Object event) {
            values.add("override:" + event);
        }
    }

    public static class NumberHandlerMiddle<U extends Number> extends GenericHandlerBase<U> {
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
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

    @SuppressWarnings({ "rawtypes", "unchecked" })
    public static class RawNumberOverloadOfHiddenBase extends PublicNumberHandlerMiddle {
        @Subscribe
        public void handle(Number event) {
            values.add("overload:" + event);
        }
    }

    static class HiddenGenericSubscriberBase<T> implements Subscriber<T> {
        final List<String> values = new ArrayList<>();

        @Override
        public void on(T event) {
            values.add("contract:" + event);
        }
    }

    static class HiddenNumberHandlerMiddle<U extends Number> extends HiddenGenericHandlerBase<U> {
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    public static class RawOverloadBesideVisibilityBridge extends HiddenNumberHandlerMiddle {
        @Subscribe
        public void handle(Number event) {
            values.add("overload:" + event);
        }
    }

    static class HiddenNumberSubscriberMiddle<U extends Number> extends HiddenGenericSubscriberBase<U> {
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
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

    @SuppressWarnings({ "rawtypes", "unchecked" })
    public static class RawSubscriberOverride extends StringSubscriberMiddle {
        @Override
        @Subscribe(eventId = "override")
        public void on(Object event) {
            values.add("override:" + event);
        }
    }

    public static class NumberSubscriberMiddle<U extends Number> extends GenericSubscriberBase<U> {
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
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
    @SuppressWarnings({ "rawtypes", "unchecked" })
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

    @SuppressWarnings({ "rawtypes", "unchecked" })
    public static class RawUnannotatedObjectOverride extends StringSubMid {
        @Override
        public void on(final Object event) {
            values.add(event);
        }
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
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

    @SuppressWarnings({ "rawtypes", "unchecked" })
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

    public static class DegradedGenericBase<T> extends EventRecorder {
        @Subscribe
        public void on(T event) {
            received.add("base:" + event);
        }
    }

    public static class DegradedIntMid<X> extends DegradedGenericBase<Integer> {
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    public static class DegradedRawMid<U, M> extends DegradedIntMid {
        @Override
        public void on(Object event) {
            received.add(event);
        }
    }

    public static class DegradedRawLeaf extends DegradedRawMid<Number, OptionalElement> {
    }

    public static class ObjectBase {
        final List<Object> values = new ArrayList<>();

        public void on(final Object event) {
            values.add(event);
        }
    }

    public interface StringSubInterfaceMid<X> extends Subscriber<String> {
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    public static class RawSubWithBase extends ObjectBase implements StringSubInterfaceMid {
    }

    public static class SameWidthBase<T extends Number> extends EventRecorder {
        @Subscribe
        public void on(T event) {
            received.add("base:" + event);
        }
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    public static class RawSameWidthSub extends SameWidthBase {
        @Override
        public void on(Number event) {
            received.add(event);
        }
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    public static class RawIntersectionNarrowingSub<U extends Number & Comparable<U>> extends SameWidthBase {
        @Override
        public void on(Number event) {
            received.add(event);
        }
    }

    public interface NonGenericStringBase {
        @Subscribe
        void on(String event);
    }

    public interface DualGenericBase<T> {
        List<Object> dualEvents();

        @Subscribe(eventId = "dual")
        default void handle(T event) {
            dualEvents().add(event);
        }
    }

    public interface ConcreteDualBaseA extends NonGenericStringBase, DualGenericBase<String> {
    }

    public interface ConcreteDualBaseB extends NonGenericStringBase, DualGenericBase<String> {
    }

    public interface GenericStringMidA<X> extends ConcreteDualBaseA {
    }

    public interface GenericStringMidB<Y> extends ConcreteDualBaseB {
    }

    @SuppressWarnings("rawtypes")
    public interface RawStringHopA extends GenericStringMidA {
    }

    @SuppressWarnings("rawtypes")
    public interface RawStringHopB extends GenericStringMidB {
    }

    @SuppressWarnings("unchecked")
    public static class ConcreteDualRawListener extends EventRecorder implements RawStringHopA, RawStringHopB {
        @Override
        public void on(String event) {
            received.add(event);
        }

        @Override
        public List<Object> dualEvents() {
            return received;
        }
    }

    private static Stream<Arguments> namedOverrides() {
        RawAnnotatedOverride annotated = new RawAnnotatedOverride();
        RawSubscriberOverride subscriber = new RawSubscriberOverride();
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
