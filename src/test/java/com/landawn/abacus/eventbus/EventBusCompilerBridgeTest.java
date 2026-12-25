package com.landawn.abacus.eventbus;

import static com.landawn.abacus.eventbus.BridgeFixtures.SCALA_UNBOXING_SUBSCRIBER;
import static com.landawn.abacus.eventbus.BridgeFixtures.UNBOXING_SUBSCRIBER;
import static com.landawn.abacus.eventbus.BridgeFixtures.forwardingBridges;
import static com.landawn.abacus.eventbus.BridgeFixtures.incompleteImplementation;
import static com.landawn.abacus.eventbus.BridgeFixtures.kotlinUnboxingBridge;
import static com.landawn.abacus.eventbus.BridgeFixtures.overloadedSubscriber;
import static com.landawn.abacus.eventbus.BridgeFixtures.unboxingSubscriber;
import static com.landawn.abacus.eventbus.BridgeFixtures.withEclipseBridge;
import static com.landawn.abacus.eventbus.FixtureClassLoader.definingLoader;
import static com.landawn.abacus.eventbus.FixtureClassLoader.fixtureDefinitions;
import static com.landawn.abacus.eventbus.FixtureClassLoader.fixtureLoader;
import static com.landawn.abacus.eventbus.FixtureClassLoader.rewriteFixture;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.objectweb.asm.ClassVisitor;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.eventbus.SubscriberFixtures.AnnotatedNumericBase;
import com.landawn.abacus.eventbus.SubscriberFixtures.EventRecorder;
import com.landawn.abacus.eventbus.SubscriberFixtures.NumberCallback;

/** Registers callbacks with compiler-specific bridges, missing bridges and primitive overloads. */
@Tag("unit")
public class EventBusCompilerBridgeTest extends TestBase {

    // Generated callbacks

    /** Generated bridges can forward directly to a delegate, leaving no narrower on method for reflection to find. */
    @ParameterizedTest
    @ValueSource(classes = { InheritedForwarder.class, DirectForwarder.class })
    void register_whenGeneratedBridgeHasNoVisibleOverload_usesTheSubscriberContract(Class<?> fixture) throws Exception {
        Class<?> owner = fixture.getMethod("on", Object.class).getDeclaringClass();
        Map<String, byte[]> definitions = fixtureDefinitions(EventBusCompilerBridgeTest.class, fixture);
        definitions.put(owner.getName(), forwardingBridges(owner));
        ClassLoader loader = definingLoader(null, definitions, true);
        EventRecorder listener = (EventRecorder) loader.loadClass(fixture.getName()).getConstructor().newInstance();
        EventBus bus = EventBus.create();
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> bus.register(listener));
        assertTrue(error.getMessage().contains("requires a non-empty event ID"), error.getMessage());
        assertEquals(0, bus.countOfSubscribers());
        bus.register(listener, "id").post("ignored").post("id", 7).post("id", "accepted");
        assertEquals(List.of(7, "accepted"), listener.received);
    }

    // Missing bridges and abstract methods

    @Test
    void register_whenAnnotatedAbstractHandlerLacksBridge_invokesConcreteOverloadWithInheritedSettings() throws Exception {
        EventRecorder relay = (EventRecorder) withEclipseBridge(AnnotatedStringRelay.class, null, null, CharSequence.class);
        EventBus bus = EventBus.create().register(relay);
        assertTrue(bus.subscribers("text", StringBuilder.class).isEmpty());
        bus.post("unqualified").post("text", "accepted");
        assertEquals(List.of("accepted"), relay.received);
    }

    @Test
    void register_whenUnannotatedBridgeEndsAtAbstractMethod_usesConcreteOverload() throws Exception {
        EventRecorder relay = (EventRecorder) withEclipseBridge(StringRelay.class, null, null, CharSequence.class);
        EventBus bus = EventBus.create().register(relay);
        assertTrue(bus.subscribers(StringBuilder.class).isEmpty());
        bus.post(new StringBuilder("ignored")).post("accepted");
        assertEquals(List.of("accepted"), relay.received);
    }

    /** Force the missing on(CharSequence) bridge even when the suite is compiled with javac. */
    @Test
    void register_whenBridgeEndsAtAbstractMethod_invokesSpecializedOverloadDirectly() throws Exception {
        TypedTextHandler<?> handler = (TypedTextHandler<?>) withEclipseBridge(OverloadedTextHandler.class, null, null, CharSequence.class);
        EventBus bus = EventBus.create().register(handler);
        assertTrue(bus.subscribers(String.class).isEmpty());
        bus.post("ignored").post("text", "accepted").register(handler, "all").post("all", "once");
        assertEquals(List.of("accepted", "once"), handler.events);
    }

    /** Public subclasses of non-public bases expose on(String) via a visibility bridge that specializedOverload must follow. */
    @Test
    void register_whenPublicSubclassOfHiddenAbstractBaseLacksGenericBridge_usesVisibilityBridge() throws Exception {
        // Keep the package-private superclass and public subclass in the same loader so they share a runtime package.
        Map<String, byte[]> definitions = fixtureDefinitions(EventBusCompilerBridgeTest.class, HiddenTextRelay.class, PublicStringRelay.class);
        definitions.put(PublicStringRelay.class.getName(), rewriteFixture(PublicStringRelay.class, writer -> new ClassVisitor(Opcodes.ASM9, writer) {
            @Override
            public MethodVisitor visitMethod(int access, String name, String descriptor, String signature, String[] exceptions) {
                boolean genericBridge = (access & Opcodes.ACC_BRIDGE) != 0 && name.equals("on") && descriptor.equals("(Ljava/lang/CharSequence;)V");
                return genericBridge ? null : super.visitMethod(access, name, descriptor, signature, exceptions);
            }
        }));
        EventRecorder relay = (EventRecorder) definingLoader(null, definitions, true).loadClass(PublicStringRelay.class.getName())
                .getConstructor()
                .newInstance();
        EventBus bus = EventBus.create().register(relay);
        assertTrue(bus.subscribers(StringBuilder.class).isEmpty());
        bus.post(new StringBuilder("ignored")).post("accepted");
        assertEquals(List.of("accepted"), relay.received);
    }

    @Test
    void register_whenAbstractObjectCallbackHasNoConcreteSpecialization_rejectsStaleImplementation() throws Exception {
        Object listener = incompleteImplementation(ObjectAbstractListener.class, 0, null);
        EventBus bus = EventBus.create();
        IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> bus.register(listener));
        assertTrue(failure.getMessage().contains("No concrete implementation"), failure.getMessage());
        assertEquals(0, bus.countOfSubscribers());
    }

    @Test
    void register_whenMissingBoundGenericSubscriberHasPrimitiveOverload_keepsNumberCallbackAndPrimitiveHandlerSeparate() throws Exception {
        ClassLoader loader = fixtureLoader(SubscriberFixtures.OptionalInterface.class, EventBusCompilerBridgeTest.class, SubscriberFixtures.class,
                MissingBoundWithPrimitiveOverload.class);
        EventRecorder listener = (EventRecorder) loader.loadClass(MissingBoundWithPrimitiveOverload.class.getName()).getConstructor().newInstance();
        EventBus bus = EventBus.create().register(listener);
        assertFalse(bus.hasSubscribers(String.class));
        assertTrue(bus.hasSubscribers(Number.class));
        assertTrue(bus.hasSubscribers("primitive", int.class));
        bus.post("ignored").post(2.5).post("primitive", 7);
        assertEquals(List.of(2.5, 7), listener.received);
    }

    /** Models an older implementation compiled before the interface added its abstract callback. */
    @ParameterizedTest(name = "{0}")
    @MethodSource("incompleteImplementations")
    void register_whenAbstractCallbackHasNoConcreteSpecialization_rejectsStaleImplementation(String kind, int flags, String descriptor) throws Exception {
        Object listener = incompleteImplementation(IncompleteListener.class, flags, descriptor);
        EventBus bus = EventBus.create();
        IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> bus.register(listener));
        assertTrue(failure.getMessage().contains("No concrete implementation"), kind + " " + failure);
        assertEquals(0, bus.countOfSubscribers());
    }

    // Chained bridges

    /** Check the route too. A second, broken bridge can throw AbstractMethodError without recording a delivery. */
    @Test
    void register_whenBridgeLeadsToAnotherBridge_usesOnlyFinalMethod() {
        final OverloadedTextHandler handler = new OverloadedTextHandler();
        final EventBus bus = EventBus.create().register(handler);

        assertFalse(bus.hasSubscribers(String.class));
        bus.post("ignored").post("text", "accepted");
        assertEquals(List.of("accepted"), handler.events);

        // An ID override puts every handler on one channel, where a second registration would deliver twice.
        handler.events.clear();
        bus.register(handler, "all").post("all", "once");
        assertEquals(List.of("once"), handler.events);
    }

    /** on(Object) calls on(Number), which IntegerRelay bridges to on(Integer). Its annotation must govern the whole chain. */
    @Test
    void register_whenEclipseOmitsRepeatedBridge_usesOnlyOverride() throws Exception {
        EventRecorder relay = (EventRecorder) withEclipseBridge(IntegerRelay.class, null, null);
        EventBus bus = EventBus.create().register(relay);

        assertTrue(bus.subscribers(Integer.class).isEmpty());
        bus.post(1).post("id", 2);
        assertEquals(List.of(2), relay.received);

        relay.received.clear();
        bus.register(relay, "all").post("all", 3);
        assertEquals(List.of(3), relay.received);
    }

    /** Erasing the raw superclass hides that its own on(Object) is already a bridge to on(String). */
    @Test
    void register_whenEclipseBridgesRawSuperclassAgain_usesOnlyOverride() throws Exception {
        EventRecorder handler = (EventRecorder) withEclipseBridge(RawTextHandler.class, TaggedTextHandler.class, String.class);

        EventBus.create().register(handler).post("base", "ignored").post("id", "accepted");

        assertEquals(List.of("accepted"), handler.received);
    }

    // Inherited interface defaults

    @ParameterizedTest(name = "{0} calls {1}")
    @MethodSource("defaultMethodBridges")
    void register_whenBridgeCallsInterfaceDefault_keepsPrimitiveAndBoxedHandlers(Class<?> fixture, Class<?> owner) throws Exception {
        EventRecorder counter = (EventRecorder) withEclipseBridge(fixture, owner, Integer.class);
        EventBus.create().register(counter).post(1).post("boxed", 2).post("primitive", 3);
        assertEquals(List.of(2, -3), counter.received);
    }

    // Boxed and primitive overloads

    /** javac can generate a bridge to a superclass method, including one whose descriptor still says Number. */
    @Test
    void register_whenJavaBridgeCallsInheritedOverload_keepsBothHandlersIndependent() {
        InheritedBoxed boxed = new InheritedBoxed();
        InheritedGeneric generic = new InheritedGeneric();
        EventBus bus = EventBus.create().register(boxed).register(generic);
        bus.post(1).post("boxed", 2).post("primitive", 3);
        assertEquals(List.of(2, -3), boxed.received);
        assertEquals(List.of(1, -3), generic.received);
    }

    @Test
    void register_whenBridgeUnboxesPrimitiveParameter_registersOverrideOnce() throws Exception {
        Object listener = unboxingSubscriber("UnboxingSubscriber", UNBOXING_SUBSCRIBER);

        EventBus bus = EventBus.create().register(listener);
        bus.post(7).post("ignored");

        assertEquals(1, listener.getClass().getField("calls").getInt(listener));
        assertEquals(List.of(listener), bus.subscribers(int.class));
        assertTrue(bus.subscribers(String.class).isEmpty());
    }

    @Test
    void register_whenUnboxingBridgeImplementsObjectContract_routesOnlyThePrimitiveWrapper() throws Exception {
        Object listener = unboxingSubscriber("ScalaUnboxingSubscriber", SCALA_UNBOXING_SUBSCRIBER);

        EventBus bus = EventBus.create().register(listener);
        bus.post(7).post(7L).post("ignored");

        assertEquals(1, listener.getClass().getField("calls").getInt(listener));
        assertEquals(List.of(listener), bus.subscribers(int.class));
        assertEquals(List.of(listener), bus.subscribers(Integer.class));
        assertTrue(bus.subscribers(Long.class).isEmpty());
        assertTrue(bus.subscribers(String.class).isEmpty());
    }

    @ParameterizedTest(name = "{0}, overload {1}")
    @MethodSource("unboxingOverloads")
    void register_whenUnboxingBridgeHasOverloads_deliversOnceToActualTarget(String fixture, String descriptor) throws Exception {
        Object listener = overloadedSubscriber(fixture, descriptor, true);
        EventBus bus = EventBus.create().register(listener);
        bus.post(7).post(7L).post("ignored");

        assertEquals(1, listener.getClass().getField("calls").getInt(listener));
        assertEquals(List.of(listener), bus.subscribers(Integer.class));
        assertTrue(bus.subscribers(Long.class).isEmpty());
        assertTrue(bus.subscribers(String.class).isEmpty());
    }

    @Test
    void register_whenAmbiguousBridgeCannotBeRead_failsBeforeRegisteringEitherOverload() throws Exception {
        Object listener = overloadedSubscriber(UNBOXING_SUBSCRIBER, "(Ljava/lang/Integer;)V", false);
        EventBus bus = EventBus.create();
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> bus.register(listener, "id"));
        assertTrue(error.getMessage().contains("Cannot identify the overload"), error.getMessage());
        assertEquals(0, bus.countOfSubscribers());
    }

    /** on(Number) cannot implement Subscriber<Integer>, so on(int) is the only target even if the bridge cannot be read. */
    @ParameterizedTest(name = "bytecode available: {0}")
    @ValueSource(booleans = { true, false })
    void register_whenUnboxingBridgeHasWiderOverload_keepsBothHandlersIndependent(boolean exposeBytecode) throws Exception {
        EventRecorder counter = primitiveSubscriber(WiderOverloadCounter.class, WiderOverloadCounter.class, exposeBytecode);
        EventBus bus = EventBus.create().register(counter);
        assertFalse(bus.hasSubscribers(Double.class));
        bus.post(1).post(1.5).post("number", 2).post("number", 2.5);
        assertEquals(List.of("int:1", "number:2", "number:2.5"), counter.received);
    }

    // Overridden primitive callbacks

    /** The inherited bridge makes a virtual call, so on(int) in the subclass replaces the superclass's handler and settings. */
    @ParameterizedTest(name = "{0}, bytecode available: {2}")
    @MethodSource("primitiveOverrides")
    void register_whenSubclassOverridesUnboxingTarget_usesOnlyOverride(Class<?> fixture, Class<?> bridgeOwner, boolean exposeBytecode) throws Exception {
        EventRecorder counter = primitiveSubscriber(fixture, bridgeOwner, exposeBytecode);
        EventBus bus = EventBus.create().register(counter);
        assertFalse(bus.hasSubscribers(Integer.class));
        bus.post(1).post("id", 2);
        assertEquals(List.of("override:2"), counter.received);

        // An ID override puts every handler on one channel, where a second registration would deliver twice.
        counter.received.clear();
        bus.register(counter, "all").post("all", 3).post("all", "ignored");
        assertEquals(List.of("override:3"), counter.received);
    }

    /** javac repeats on(int) as a visibility bridge in a public subclass of a non-public Kotlin class. */
    @Test
    void register_whenPublicSubclassInheritsHiddenUnboxingTarget_registersItOnce() throws Exception {
        EventRecorder counter = primitiveSubscriber(VisibleCounter.class, HiddenCounter.class, true);
        assertTrue(counter.getClass().getDeclaredMethod("on", int.class).isBridge());
        EventBus bus = EventBus.create().register(counter);
        assertFalse(bus.hasSubscribers(Integer.class));
        bus.post(1).post("id", 2).register(counter, "all").post("all", 3);
        assertEquals(List.of("hidden:2", "hidden:3"), counter.received);
    }

    /** A bridge that calls super.on(int) bypasses the subclass, which leaves two independent handlers. */
    @Test
    void register_whenUnboxingBridgeCallsSuperDirectly_keepsSubclassHandlerSeparate() throws Exception {
        EventRecorder counter = primitiveSubscriber(SuperCallOverride.class, SuperCallCounter.class, true);
        EventBus bus = EventBus.create().register(counter);
        bus.post(1).post("id", 2);
        assertEquals(List.of("base:1", "override:2"), counter.received);

        counter.received.clear();
        bus.register(counter, "all").post("all", 3);
        assertHaveSameElements(List.of("base:3", "override:3"), counter.received);
    }

    /** Both bridge owner and superclass declare on(int); the same primitive type does not make the bridge ambiguous. */
    @ParameterizedTest(name = "bytecode available: {0}")
    @ValueSource(booleans = { true, false })
    void register_whenUnboxingBridgeOverridesInheritedPrimitive_keepsOnlySubclassHandler(boolean exposeBytecode) throws Exception {
        EventRecorder counter = primitiveSubscriber(OverridingPrimitiveCounter.class, OverridingPrimitiveCounter.class, exposeBytecode);
        EventBus bus = EventBus.create().register(counter);
        assertFalse(bus.hasSubscribers(Integer.class));
        bus.post(1).post("id", 2);
        assertEquals(List.of("override:2"), counter.received);

        counter.received.clear();
        bus.register(counter, "all").post("all", 3).post("all", "ignored");
        assertEquals(List.of("override:3"), counter.received);
    }

    /** Without an override in the leaf subclass, virtual and super dispatch reach the same inherited on(int) without reading bytecode. */
    @Test
    void register_whenSubclassInheritsUnboxingBridgeWithoutOverridingTarget_usesInheritedTargetWithoutBytecode() throws Exception {
        EventRecorder counter = primitiveSubscriber(InheritedTargetSub.class, InheritedTargetCounter.class, false);
        EventBus bus = EventBus.create().register(counter);
        assertEquals(List.of(counter), bus.subscribers(Integer.class));
        assertTrue(bus.subscribers(String.class).isEmpty());
        bus.post(7).post("ignored");
        assertEquals(List.of("base:7"), counter.received);
    }

    /** A non-public inherited unboxing target cannot be publicly overridden via Subscriber, so bytecode inspection is skipped. */
    @Test
    void register_whenSubclassInheritsUnboxingBridgeToProtectedTarget_usesProtectedTargetWithoutBytecode() throws Exception {
        EventRecorder counter = primitiveSubscriber(ProtectedTargetSub.class, ProtectedTargetCounter.class, false);
        EventBus bus = EventBus.create().register(counter);
        assertEquals(List.of(counter), bus.subscribers(Integer.class));
        assertTrue(bus.subscribers(String.class).isEmpty());
        bus.post(7).post("ignored");
        assertEquals(List.of("protected:7"), counter.received);
    }

    public static class WiderOverloadCounter extends EventRecorder implements Subscriber<Object> {
        public void on(int event) {
            received.add("int:" + event);
        }

        @Subscribe(eventId = "number")
        public void on(Number event) {
            received.add("number:" + event);
        }

        @Override
        public void on(Object event) {
            on((int) event);
        }
    }

    public static class PlainCounter extends EventRecorder implements Subscriber<Object> {
        public void on(int event) {
            received.add("base:" + event);
        }

        @Override
        public void on(Object event) {
            on((int) event);
        }
    }

    public static class AnnotatedOverride extends PlainCounter {
        @Override
        @Subscribe(eventId = "id")
        public void on(int event) {
            received.add("override:" + event);
        }
    }

    public static class AnnotatedCounter extends EventRecorder implements Subscriber<Object> {
        @Subscribe(eventId = "id")
        public void on(int event) {
            received.add("base:" + event);
        }

        @Override
        public void on(Object event) {
            on((int) event);
        }
    }

    public static class UnannotatedOverride extends AnnotatedCounter {
        @Override
        public void on(int event) {
            received.add("override:" + event);
        }
    }

    public static class InheritingCounter extends UnannotatedOverride {
    }

    public static class PrimitiveBase extends EventRecorder {
        public void on(int event) {
            received.add("base:" + event);
        }
    }

    public static class InheritedTargetCounter extends PrimitiveBase implements Subscriber<Object> {
        @Override
        public void on(Object event) {
            on((int) event);
        }
    }

    public static class InheritedTargetOverride extends InheritedTargetCounter {
        @Override
        @Subscribe(eventId = "id")
        public void on(int event) {
            received.add("override:" + event);
        }
    }

    public static class InheritedTargetSub extends InheritedTargetCounter {
    }

    public static class OverridingPrimitiveCounter extends PrimitiveBase implements Subscriber<Object> {
        @Override
        @Subscribe(eventId = "id")
        public void on(int event) {
            received.add("override:" + event);
        }

        @Override
        public void on(Object event) {
            on((int) event);
        }
    }

    public static class ProtectedPrimitiveBase extends EventRecorder {
        protected void on(int event) {
            received.add("protected:" + event);
        }
    }

    public static class ProtectedTargetCounter extends ProtectedPrimitiveBase implements Subscriber<Object> {
        @Override
        public void on(Object event) {
            on((int) event);
        }
    }

    public static class ProtectedTargetSub extends ProtectedTargetCounter {
    }

    public static class SuperCallCounter extends PrimitiveBase implements Subscriber<Object> {
        @Override
        public void on(Object event) {
            super.on((int) event);
        }
    }

    public static class SuperCallOverride extends SuperCallCounter {
        @Override
        @Subscribe(eventId = "id")
        public void on(int event) {
            received.add("override:" + event);
        }
    }

    static class HiddenCounter extends EventRecorder implements Subscriber<Object> {
        @Subscribe(eventId = "id")
        public void on(int event) {
            received.add("hidden:" + event);
        }

        @Override
        public void on(Object event) {
            on((int) event);
        }
    }

    public static class VisibleCounter extends HiddenCounter {
    }

    public static class ForwardingBase extends EventRecorder {
        public void on(Object event) {
            received.add(event);
        }
    }

    public static class InheritedForwarder extends ForwardingBase implements Subscriber<Object> {
    }

    public static class DirectForwarder extends EventRecorder implements Subscriber<Object> {
        @Override
        public void on(Object event) {
            received.add(event);
        }
    }

    public static class IncompleteListener implements NumberCallback<Integer> {
        @Override
        public void on(Integer event) {
        }
    }

    public abstract static class TextRelay<T extends CharSequence> extends EventRecorder implements Subscriber<T> {
        @Override
        public abstract void on(T event);

        public void on(String event) {
            received.add(event);
        }
    }

    public static class StringRelay extends TextRelay<String> {
    }

    abstract static class HiddenTextRelay<T extends CharSequence> extends EventRecorder implements Subscriber<T> {
        @Override
        public abstract void on(T event);

        public void on(String event) {
            received.add(event);
        }
    }

    public static class PublicStringRelay extends HiddenTextRelay<String> {
    }

    public abstract static class AnnotatedRelay<T extends CharSequence> extends EventRecorder {
        @Subscribe(eventId = "text")
        public abstract void on(T event);

        public void on(String event) {
            received.add(event);
        }
    }

    public static class AnnotatedStringRelay extends AnnotatedRelay<String> {
    }

    public abstract static class TypedTextHandler<T extends CharSequence> implements Subscriber<T> {
        final List<Object> events = new ArrayList<>();

        @Override
        public abstract void on(T event);

        @Subscribe(eventId = "text")
        public void on(final String event) {
            events.add(event);
        }
    }

    /** on(T) becomes on(String) here, so the inherited overload implements the contract through two bridges. */
    public static class OverloadedTextHandler extends TypedTextHandler<String> {
    }

    public static class NumberRelay<N extends Number> extends EventRecorder implements Subscriber<N> {
        @Override
        public void on(N event) {
            received.add(event);
        }
    }

    public static class IntegerRelay extends NumberRelay<Integer> {
        @Override
        @Subscribe(eventId = "id")
        public void on(Integer event) {
            received.add(event);
        }
    }

    public static class GenericTextHandler<T> extends EventRecorder {
        @Subscribe(eventId = "base")
        public void on(T event) {
            received.add("base:" + event);
        }
    }

    public static class TaggedTextHandler<X> extends GenericTextHandler<String> {
        @Override
        @Subscribe(eventId = "id")
        public void on(String event) {
            received.add(event);
        }
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    public static class RawTextHandler extends TaggedTextHandler implements Subscriber<String> {
    }

    public interface Counter extends Subscriber<Integer> {
        void record(int value);

        @Override
        @Subscribe(eventId = "boxed")
        default void on(Integer event) {
            record(event);
        }

        @Subscribe(eventId = "primitive")
        default void on(int event) {
            record(-event);
        }
    }

    public static class DefaultCounter extends EventRecorder implements Counter {
        @Override
        public void record(int value) {
            received.add(value);
        }
    }

    public interface InheritedCounter extends Counter {
    }

    public static class InheritedDefaultCounter extends DefaultCounter implements InheritedCounter {
    }

    public static class BoxedBase {
        public final List<Object> received = new ArrayList<>();

        @Subscribe(eventId = "boxed")
        public void on(Integer event) {
            received.add(event);
        }
    }

    public static class InheritedBoxed extends BoxedBase implements Subscriber<Integer> {
        @Subscribe(eventId = "primitive")
        public void on(int event) {
            received.add(-event);
        }
    }

    public static class InheritedGeneric extends AnnotatedNumericBase<Integer> implements Subscriber<Integer> {
        @Subscribe(eventId = "primitive")
        public void on(int event) {
            received.add(-event);
        }
    }

    public static class ObjectAbstractListener implements Subscriber<Object> {
        @Override
        @Subscribe
        public void on(Object event) {
        }
    }

    public static class MissingBoundWithPrimitiveOverload<T extends Number & SubscriberFixtures.OptionalInterface> extends EventRecorder
            implements Subscriber<T> {
        @Override
        public void on(T event) {
            received.add(event);
        }

        @Subscribe(eventId = "primitive")
        public void on(int event) {
            received.add(event);
        }
    }

    private static Stream<Arguments> incompleteImplementations() {
        String signature = "(Ljava/lang/Integer;)V";
        return Stream.of(Arguments.of("missing", 0, null), Arguments.of("abstract", Opcodes.ACC_ABSTRACT, signature),
                Arguments.of("static", Opcodes.ACC_STATIC, signature), Arguments.of("bridge", Opcodes.ACC_BRIDGE | Opcodes.ACC_SYNTHETIC, signature),
                Arguments.of("wrong return type", 0, "(Ljava/lang/Integer;)Ljava/lang/Object;"));
    }

    private static Stream<Arguments> defaultMethodBridges() {
        return Stream.of(Arguments.of(DefaultCounter.class, Counter.class), Arguments.of(InheritedDefaultCounter.class, InheritedCounter.class));
    }

    /** Loads a subscriber whose {@code bridgeOwner} supplies a Kotlin-style bridge from on(Object) to on(int). */
    private static EventRecorder primitiveSubscriber(Class<?> fixture, Class<?> bridgeOwner, boolean exposeBytecode) throws Exception {
        List<Class<?>> fixtures = new ArrayList<>(List.of(EventBusCompilerBridgeTest.class));
        for (Class<?> type = fixture; type != EventRecorder.class; type = type.getSuperclass()) {
            fixtures.add(type);
        }
        Map<String, byte[]> definitions = fixtureDefinitions(fixtures.toArray(Class<?>[]::new));
        definitions.put(bridgeOwner.getName(), kotlinUnboxingBridge(bridgeOwner));
        return (EventRecorder) definingLoader(null, definitions, exposeBytecode).loadClass(fixture.getName()).getConstructor().newInstance();
    }

    private static Stream<Arguments> primitiveOverrides() {
        return Stream.of(true, false)
                .flatMap(exposeBytecode -> Stream.of(Arguments.of(Named.of("annotated override", AnnotatedOverride.class), PlainCounter.class, exposeBytecode),
                        Arguments.of(Named.of("inherited annotation", UnannotatedOverride.class), AnnotatedCounter.class, exposeBytecode),
                        Arguments.of(Named.of("override in the middle class", InheritingCounter.class), AnnotatedCounter.class, exposeBytecode),
                        Arguments.of(Named.of("target above the bridge", InheritedTargetOverride.class), InheritedTargetCounter.class, exposeBytecode)));
    }

    private static Stream<Arguments> unboxingOverloads() {
        return Stream.of("(Ljava/lang/Integer;)V", "(J)V")
                .flatMap(descriptor -> Stream.of(Arguments.of(Named.of("typed callback", UNBOXING_SUBSCRIBER), descriptor),
                        Arguments.of(Named.of("erased callback", SCALA_UNBOXING_SUBSCRIBER), descriptor)));
    }
}
