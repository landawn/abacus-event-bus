package com.landawn.abacus.eventbus;

import static com.landawn.abacus.eventbus.BridgeFixtures.SCALA_UNBOXING_SUBSCRIBER;
import static com.landawn.abacus.eventbus.BridgeFixtures.UNBOXING_SUBSCRIBER;
import static com.landawn.abacus.eventbus.BridgeFixtures.forwardingBridges;
import static com.landawn.abacus.eventbus.BridgeFixtures.incompleteImplementation;
import static com.landawn.abacus.eventbus.BridgeFixtures.overloadedSubscriber;
import static com.landawn.abacus.eventbus.BridgeFixtures.unboxingSubscriber;
import static com.landawn.abacus.eventbus.BridgeFixtures.withEclipseBridge;
import static com.landawn.abacus.eventbus.FixtureClassLoader.definingLoader;
import static com.landawn.abacus.eventbus.FixtureClassLoader.fixtureDefinitions;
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

    private static Stream<Arguments> incompleteImplementations() {
        String signature = "(Ljava/lang/Integer;)V";
        return Stream.of(Arguments.of("missing", 0, null), Arguments.of("abstract", Opcodes.ACC_ABSTRACT, signature),
                Arguments.of("static", Opcodes.ACC_STATIC, signature), Arguments.of("bridge", Opcodes.ACC_BRIDGE | Opcodes.ACC_SYNTHETIC, signature),
                Arguments.of("wrong return type", 0, "(Ljava/lang/Integer;)Ljava/lang/Object;"));
    }

    private static Stream<Arguments> defaultMethodBridges() {
        return Stream.of(Arguments.of(DefaultCounter.class, Counter.class), Arguments.of(InheritedDefaultCounter.class, InheritedCounter.class));
    }

    private static Stream<Arguments> unboxingOverloads() {
        return Stream.of("(Ljava/lang/Integer;)V", "(J)V")
                .flatMap(descriptor -> Stream.of(Arguments.of(Named.of("typed callback", UNBOXING_SUBSCRIBER), descriptor),
                        Arguments.of(Named.of("erased callback", SCALA_UNBOXING_SUBSCRIBER), descriptor)));
    }
}
