package com.landawn.abacus.eventbus;

import static com.landawn.abacus.eventbus.BridgeFixtures.inheritedBridgeCall;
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
import java.util.Set;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.objectweb.asm.ClassVisitor;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.eventbus.SubscriberFixtures.DisposableEvent;
import com.landawn.abacus.eventbus.SubscriberFixtures.EventRecorder;
import com.landawn.abacus.eventbus.SubscriberFixtures.NumberCallback;
import com.landawn.abacus.eventbus.SubscriberFixtures.OptionalElement;
import com.landawn.abacus.eventbus.SubscriberFixtures.UnrelatedGeneric;

/** Finds the implementation of an erased callback when generic metadata or bridge bytecode is unavailable. */
@Tag("unit")
public class EventBusBridgeFallbackTest extends TestBase {

    // Overloads on a Subscriber implementation

    @Test
    void register_whenUnrelatedOverloadReferencesMissingType_stillFindsBridgedContract() throws Exception {
        // Reflection resolves the owner of the parameterized superclass. Define the enclosing class
        // in the same loader so it agrees with its nested classes about their identities.
        ClassLoader loader = fixtureLoader(DisposableEvent.class, EventBusBridgeFallbackTest.class, GenericOverloads.class, OptionalOverload.class);
        Class<?> type = loader.loadClass(OptionalOverload.class.getName());
        Object listener = type.getConstructor().newInstance();
        // Only reading the generic signature requires the missing dependency.
        assertThrows(TypeNotPresentException.class, type.getMethod("on", List.class)::getGenericParameterTypes);
        assertThrows(TypeNotPresentException.class, type.getMethod("on", Set.class)::getGenericParameterTypes);

        EventBus bus = EventBus.create().register(listener);
        assertTrue(bus.subscribers(String.class).isEmpty());
        bus.post("text", "delivered");
        assertEquals("delivered", type.getField("received").get(listener));
    }

    @Test
    void register_whenJavaBridgeCallsBoxedOverload_preservesWrapperHandler() {
        PrimitiveOverload listener = new PrimitiveOverload();
        EventBus bus = EventBus.create().register(listener);
        assertTrue(bus.subscribers(String.class).isEmpty());
        bus.post("ignored").post(7);
        assertEquals(List.of(7), listener.received);
    }

    /** With the interfaces' type arguments lost, on(int) must not be mistaken for the unboxing target of the bridge. */
    @Test
    void register_whenTypeArgumentsAreLostAndPrimitiveOverloadExists_registersWrapperOverrideOnce() throws Exception {
        ClassLoader loader = fixtureLoader(DisposableEvent.class, EventBusBridgeFallbackTest.class, SubscriberFixtures.class, UnrelatedGeneric.class,
                PrimitiveOverload.class);
        Class<?> type = loader.loadClass(PrimitiveOverload.class.getName());
        Object listener = type.getConstructor().newInstance();
        assertThrows(TypeNotPresentException.class, type::getGenericInterfaces);

        EventBus.create().register(listener).post(7).post("ignored");

        assertEquals(List.of(7), type.getField("received").get(listener));
    }

    /** Reflection sees two candidates for the erased contract. The bridge's bytecode names the right one. */
    @Test
    void register_whenTypeArgumentsAreLostAndOverloadsCompete_followsBridge() throws Exception {
        ClassLoader loader = fixtureLoader(DisposableEvent.class, EventBusBridgeFallbackTest.class, SubscriberFixtures.class, UnrelatedGeneric.class,
                OverloadedText.class);
        EventRecorder listener = (EventRecorder) loader.loadClass(OverloadedText.class.getName()).getConstructor().newInstance();

        EventBus.create().register(listener).post("text").post(1).post("number", 2).post("number", "ignored");

        assertEquals(List.of("text", 2), listener.received);
    }

    /** The bridge could call the protected overload, but only the Integer method implements the public callback. */
    @Test
    void register_whenOnlyOnePublicOverrideFitsLostBinding_usesItWithoutBridgeBytecode() throws Exception {
        ClassLoader loader = fixtureLoader(DisposableEvent.class, false, EventBusBridgeFallbackTest.class, SubscriberFixtures.class, UnrelatedGeneric.class,
                NumberCallback.class, IntegerCallback.class);
        EventRecorder listener = (EventRecorder) loader.loadClass(IntegerCallback.class.getName()).getConstructor().newInstance();
        EventBus bus = EventBus.create().register(listener);
        assertTrue(bus.subscribers(Double.class).isEmpty());
        assertTrue(bus.subscribers(String.class).isEmpty());
        bus.post(5).post(3.5).post("ignored");
        assertEquals(List.of(5), listener.received);
    }

    @Test
    void register_whenTypeArgumentsAndBridgeBytecodeAreLost_rejectsCompetingPublicOverloads() throws Exception {
        ClassLoader loader = fixtureLoader(DisposableEvent.class, false, EventBusBridgeFallbackTest.class, SubscriberFixtures.class, UnrelatedGeneric.class,
                OverloadedText.class);
        Object listener = loader.loadClass(OverloadedText.class.getName()).getConstructor().newInstance();
        EventBus bus = EventBus.create();
        TypeNotPresentException failure = assertThrows(TypeNotPresentException.class, () -> bus.register(listener));
        assertEquals(DisposableEvent.class.getName(), failure.typeName());
        assertEquals(0, bus.countOfSubscribers());
    }

    // Overrides on a parameterized superclass

    @Test
    void register_whenSuperclassMetadataIsUnavailable_recoversFromAnOverrideWithTheSameErasure() throws Exception {
        ClassLoader loader = fixtureLoader(OptionalElement.class, EventBusBridgeFallbackTest.class, GenericParent.class, RecoveredParentArgument.class);
        Class<?> type = loader.loadClass(RecoveredParentArgument.class.getName());
        Object listener = type.getConstructor().newInstance();
        EventBus bus = EventBus.create();
        bus.register(listener).post("inherited", 1).post("inherited", "text");
        assertFalse(bus.hasSubscribers("inherited", String.class));
        assertEquals(List.of(1), type.getField("received").get(listener));
    }

    @Test
    void register_whenParentLosesTypeArgument_usesBridgeToDistinguishOverrideFromOverload() throws Exception {
        Object listener = specializedListener(true);

        EventBus bus = EventBus.create().register(listener);
        bus.post("inherited", 1.5).post("inherited", 2).post("overload", 3.5);

        assertFalse(bus.hasSubscribers("inherited", Double.class));
        assertFalse(bus.hasSubscribers("overload", Integer.class));
        assertEquals(List.of(2, 3.5), listener.getClass().getField("received").get(listener));
    }

    @Test
    void register_whenSuperclassMetadataIsUnavailableAndNotOverridden_throwsTypeNotPresent() throws Exception {
        ClassLoader loader = fixtureLoader(OptionalElement.class, EventBusBridgeFallbackTest.class, GenericParent.class, MissingParentArgument.class);
        Object erased = loader.loadClass(MissingParentArgument.class.getName()).getConstructor().newInstance();
        EventBus bus = EventBus.create();
        TypeNotPresentException failure = assertThrows(TypeNotPresentException.class, () -> bus.register(erased));
        assertEquals(OptionalElement.class.getName(), failure.typeName());
        assertEquals(0, bus.countOfSubscribers());
    }

    /** An inherited abstract re-declaration cannot recover a lost superclass type argument when the compiler omits the bridge. */
    @Test
    void register_whenSuperclassLosesTypeArgumentAndInheritedMethodIsAbstract_rejectsMissingBridge() throws Exception {
        Map<String, byte[]> definitions = fixtureDefinitions(EventBusBridgeFallbackTest.class, SubscriberFixtures.class, AbstractGenericParent.class,
                AbstractGenericMid.class, AbstractBridgeOmittedChild.class);
        definitions.put(AbstractBridgeOmittedChild.class.getName(),
                rewriteFixture(AbstractBridgeOmittedChild.class, writer -> new ClassVisitor(Opcodes.ASM9, writer) {
                    @Override
                    public MethodVisitor visitMethod(int access, String name, String descriptor, String signature, String[] exceptions) {
                        boolean genericBridge = (access & Opcodes.ACC_BRIDGE) != 0 && name.equals("handle") && descriptor.equals("(Ljava/lang/Number;)V");
                        return genericBridge ? null : super.visitMethod(access, name, descriptor, signature, exceptions);
                    }
                }));
        Object listener = definingLoader(OptionalElement.class, definitions, true).loadClass(AbstractBridgeOmittedChild.class.getName())
                .getConstructor()
                .newInstance();

        EventBus bus = EventBus.create();
        IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> bus.register(listener));
        assertTrue(failure.getMessage().contains("No concrete implementation"), failure.getMessage());
        assertEquals(0, bus.countOfSubscribers());
    }

    @Test
    void register_whenParentLosesTypeArgumentAndBridgeIsUnavailable_rejectsCompetingOverloads() throws Exception {
        Object listener = specializedListener(false);
        EventBus bus = EventBus.create();

        TypeNotPresentException failure = assertThrows(TypeNotPresentException.class, () -> bus.register(listener));
        assertEquals(OptionalElement.class.getName(), failure.typeName());
        assertEquals(0, bus.countOfSubscribers());
    }

    @Test
    void register_whenSuperclassLosesTypeArgumentBesidePrimitiveOverload_followsBridgeToSuperclass() throws Exception {
        ClassLoader loader = fixtureLoader(OptionalElement.class, EventBusBridgeFallbackTest.class, SubscriberFixtures.class, UnannotatedNumericParent.class,
                DegradedParentWithPrimitive.class);
        EventRecorder listener = (EventRecorder) loader.loadClass(DegradedParentWithPrimitive.class.getName()).getConstructor().newInstance();

        EventBus bus = EventBus.create().register(listener);
        bus.post(1).post("primitive", 2);

        assertEquals(List.of("boxed:1", "primitive:2"), listener.received);
    }

    @Test
    void register_whenSuperclassLosesTypeArgumentWithBroadDescriptorAndAnnotatedInterface_deduplicatesBridges() throws Exception {
        ClassLoader loader = fixtureLoader(OptionalElement.class, EventBusBridgeFallbackTest.class, SubscriberFixtures.class, UnannotatedNumericParent.class,
                IntCallback.class, DegradedParentWithAnnotatedInterface.class);
        EventRecorder listener = (EventRecorder) loader.loadClass(DegradedParentWithAnnotatedInterface.class.getName()).getConstructor().newInstance();

        EventBus bus = EventBus.create().register(listener);
        assertFalse(bus.hasSubscribers(null, Integer.class));
        bus.post(1).post("ints", 2);
        bus.register(listener, "all").post("all", 3);

        assertEquals(List.of("boxed:2", "boxed:3"), listener.received);
    }

    @Test
    void register_whenDegradedInterfaceListPrecedesSubinterfaceDefault_followsBridgeToSubinterface() throws Exception {
        ClassLoader loader = fixtureLoader(DisposableEvent.class, EventBusBridgeFallbackTest.class, SubscriberFixtures.class, UnrelatedGeneric.class,
                BaseDegradedDefault.class, SubDegradedDefault.class, DegradedDefaultOrderListener.class);
        EventRecorder listener = (EventRecorder) loader.loadClass(DegradedDefaultOrderListener.class.getName()).getConstructor().newInstance();

        EventBus bus = EventBus.create().register(listener, "defaults");
        bus.post("defaults", "ok");

        assertEquals(List.of("sub:ok"), listener.received);
    }

    /** With javac, the inherited on(Object) uses invokespecial to bypass the child's on(Number). */
    @Test
    void register_whenInheritedBridgeCallsSuperDirectly_keepsRawChildHandlerSeparate() throws Exception {
        for (Class<?> missing : new Class<?>[] { null, OptionalElement.class }) {
            EventRecorder listener = rawNumericChild(missing, true);
            EventBus bus = EventBus.create().register(listener);
            bus.post(1).post("child", 2).post(3.5).post("child", 4.5);
            assertEquals(List.of("boxed:1", "child:2", "child:4.5"), listener.received);
            listener.received.clear();
            bus.register(listener, "all").post("all", 3);
            assertHaveSameElements(List.of("boxed:3", "child:3"), listener.received);
        }
    }

    /** With the Eclipse compiler, the same bridge uses invokevirtual and reaches the child's on(Number). */
    @Test
    void register_whenInheritedBridgeCallsVirtually_usesOnlyRawChildHandler() throws Exception {
        for (Class<?> missing : new Class<?>[] { null, OptionalElement.class }) {
            EventRecorder listener = rawNumericChild(missing, false);
            EventBus bus = EventBus.create().register(listener);
            bus.post(1).post("child", 2).post(3.5).post("child", 4.5);
            assertEquals(List.of("child:2", "child:4.5"), listener.received);
            listener.received.clear();
            bus.register(listener, "all").post("all", 3);
            assertEquals(List.of("child:3"), listener.received);
        }
    }

    public static class GenericOverloads<T> {
        public void on(Set<DisposableEvent> unrelated) {
            throw new AssertionError("An inherited overload must be ignored");
        }
    }

    public static class OptionalOverload extends GenericOverloads<Integer> implements Subscriber<String> {
        public String received;

        @Override
        @Subscribe(eventId = "text")
        public void on(String value) {
            received = value;
        }

        public void on(List<DisposableEvent> unrelated) {
            throw new AssertionError("An unannotated overload must be ignored");
        }

        public void on(boolean unrelated) {
            throw new AssertionError("A primitive overload cannot implement Subscriber<String>");
        }
    }

    public static class PrimitiveOverload implements Subscriber<Integer>, UnrelatedGeneric<DisposableEvent> {
        public final List<Object> received = new ArrayList<>();

        @Override
        @Subscribe
        public void on(Integer value) {
            received.add(value);
        }

        public void on(int unrelated) {
            throw new AssertionError("An unannotated overload must be ignored");
        }
    }

    public static class OverloadedText extends EventRecorder implements Subscriber<String>, UnrelatedGeneric<DisposableEvent> {
        @Override
        public void on(String event) {
            received.add(event);
        }

        @Subscribe(eventId = "number")
        public void on(Integer event) {
            received.add(event);
        }
    }

    public static class NumberOverloads extends EventRecorder {
        protected void on(Double event) {
        }

        // The subclass is defined by another loader, so it cannot inherit this package-private overload.
        void on(Short event) {
        }
    }

    public static class IntegerBase extends NumberOverloads {
        public void on(Integer event) {
            received.add(event);
        }
    }

    public static class IntegerCallback extends IntegerBase implements NumberCallback<Integer>, UnrelatedGeneric<DisposableEvent> {
        @Override
        public void on(Integer event) {
            super.on(event);
        }

        private void on(Float event) {
        }

        public static void on(Long event) {
        }

        public void on(String event) {
        }

        public Runnable on() {
            return () -> received.clear();
        }

        public void handle(Integer event) {
        }
    }

    public static class GenericParent<T extends Number, M> {
        public final List<Object> received = new ArrayList<>();

        @Subscribe(eventId = "inherited")
        public void handle(T event) {
            received.add(event);
        }
    }

    public static class MissingParentArgument extends GenericParent<Integer, OptionalElement> {
    }

    public abstract static class AbstractGenericParent<T extends Number, M> extends EventRecorder {
        @Subscribe(eventId = "inherited")
        public abstract void handle(T event);
    }

    public abstract static class AbstractGenericMid<T extends Number, M> extends AbstractGenericParent<T, M> {
        @Override
        public abstract void handle(T event);
    }

    public static class AbstractBridgeOmittedChild extends AbstractGenericMid<Integer, OptionalElement> {
        @Override
        public void handle(Integer event) {
            received.add(event);
        }
    }

    public static class RecoveredParentArgument extends GenericParent<Number, OptionalElement> {
        @Override
        public void handle(Number event) {
            super.handle(event);
        }
    }

    public static class SpecializedParentArgument extends GenericParent<Integer, OptionalElement> {
        @Override
        public void handle(Integer event) {
            super.handle(event);
        }

        @Subscribe(eventId = "overload")
        public void handle(Double event) {
            received.add(event);
        }
    }

    public static class UnannotatedNumericParent<N extends Number, M> extends EventRecorder {
        public void on(N event) {
            received.add("boxed:" + event);
        }
    }

    public static class DegradedParentWithPrimitive extends UnannotatedNumericParent<Integer, OptionalElement> implements Subscriber<Integer> {
        @Subscribe(eventId = "primitive")
        public void on(int event) {
            received.add("primitive:" + event);
        }
    }

    public static class NumericBridge<X> extends UnannotatedNumericParent<Integer, OptionalElement> implements Subscriber<Integer> {
    }

    @SuppressWarnings("rawtypes")
    public static class RawNumericChild extends NumericBridge {
        @Override
        @Subscribe(eventId = "child")
        public void on(Number event) {
            received.add("child:" + event);
        }
    }

    public interface IntCallback {
        @Subscribe(eventId = "ints")
        void on(Integer event);
    }

    public static class DegradedParentWithAnnotatedInterface extends UnannotatedNumericParent<Integer, OptionalElement>
            implements Subscriber<Integer>, IntCallback {
    }

    public interface BaseDegradedDefault<T> extends Subscriber<T> {
        @Override
        default void on(T event) {
            ((EventRecorder) this).received.add("base:" + event);
        }
    }

    public interface SubDegradedDefault extends BaseDegradedDefault<Object> {
        @Override
        default void on(Object event) {
            ((EventRecorder) this).received.add("sub:" + event);
        }
    }

    public static class DegradedDefaultOrderListener extends EventRecorder
            implements BaseDegradedDefault<Object>, SubDegradedDefault, UnrelatedGeneric<DisposableEvent> {
        public void on(String unrelated) {
            throw new AssertionError("Unannotated overload must not be invoked");
        }
    }

    private static EventRecorder rawNumericChild(Class<?> missing, boolean superCall) throws Exception {
        Map<String, byte[]> definitions = fixtureDefinitions(EventBusBridgeFallbackTest.class, SubscriberFixtures.class, UnannotatedNumericParent.class,
                RawNumericChild.class);
        definitions.put(NumericBridge.class.getName(), inheritedBridgeCall(NumericBridge.class, superCall));
        return (EventRecorder) definingLoader(missing, definitions, true).loadClass(RawNumericChild.class.getName()).getConstructor().newInstance();
    }

    private static Object specializedListener(boolean exposeBytecode) throws Exception {
        ClassLoader loader = fixtureLoader(OptionalElement.class, exposeBytecode, EventBusBridgeFallbackTest.class, GenericParent.class,
                SpecializedParentArgument.class);
        return loader.loadClass(SpecializedParentArgument.class.getName()).getConstructor().newInstance();
    }
}
