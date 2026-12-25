package com.landawn.abacus.eventbus;

import static com.landawn.abacus.eventbus.FixtureClassLoader.definingLoader;
import static com.landawn.abacus.eventbus.FixtureClassLoader.fixtureDefinitions;
import static com.landawn.abacus.eventbus.FixtureClassLoader.fixtureLoader;
import static com.landawn.abacus.eventbus.FixtureClassLoader.rewriteFixture;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.MalformedParameterizedTypeException;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.objectweb.asm.ClassVisitor;
import org.objectweb.asm.ClassWriter;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.eventbus.SubscriberFixtures.DisposableEvent;
import com.landawn.abacus.eventbus.SubscriberFixtures.EventRecorder;

/** Discovers synthetic subscribers and recovers from mismatched owner and interface metadata. */
@Tag("unit")
public class EventBusClassLoaderTest extends TestBase {

    @Test
    void register_whenClassWithoutHandlersCannotLoadItsOwner_reportsInvalidSubscriber() throws Exception {
        ClassLoader loader = fixtureLoader(SubscriberFixtures.class, DisposableEvent.class);
        Object invalid = loader.loadClass(DisposableEvent.class.getName()).getConstructor().newInstance();
        EventBus bus = EventBus.create();

        IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> bus.register(invalid));

        assertTrue(failure.getMessage().contains(invalid.getClass().getName()));
        assertEquals(0, bus.countOfSubscribers());
    }

    /** A synthetic adapter can lose generic metadata without losing its usable interface callback. */
    @ParameterizedTest(name = "synthetic {0}")
    @ValueSource(classes = { GeneratedAdapter.class, GeneratedListener.class, GeneratedSubclass.class, PlainGeneratedListener.class })
    void register_whenClassIsSynthetic_discoversInterfaceOrOwnHandler(Class<?> fixture) throws Exception {
        Class<?> generated = loadSynthetic(fixture);
        assertTrue(generated.isSynthetic());
        Object listener = generated.getConstructor().newInstance();
        EventBus bus = EventBus.create().register(listener);
        assertTrue(bus.subscribers(List.class).isEmpty());
        bus.post("accepted");
        assertEquals("accepted", generated.getField("received").get(listener));
    }

    // Binary compatibility of inherited interfaces

    /** Without its outer class, a reloaded nested interface fails with IncompatibleClassChangeError when its type parameters are read. */
    @Test
    void register_whenNestedInterfaceIsLoadedWithoutOuterClass_routesByImplementation() throws Exception {
        ClassLoader loader = fixtureLoader(null, Marker.class, MarkedHandler.class, MarkedSubscriber.class);
        assertThrows(IncompatibleClassChangeError.class, loader.loadClass(MarkedHandler.class.getName())::getGenericInterfaces);
        assertMarkedFixturesRoute(loader);
    }

    /** Adding a type parameter is binary compatible, but older subclasses then have the wrong number of type arguments. */
    @Test
    void register_whenInterfaceGainedTypeParameter_routesByImplementation() throws Exception {
        String name = Type.getInternalName(Marker.class);
        ClassWriter marker = new ClassWriter(0);
        marker.visit(Opcodes.V21, Opcodes.ACC_PUBLIC | Opcodes.ACC_INTERFACE | Opcodes.ACC_ABSTRACT, name,
                "<T:Ljava/lang/Object;U:Ljava/lang/Object;>Ljava/lang/Object;", "java/lang/Object", null);
        marker.visitEnd();
        Map<String, byte[]> definitions = fixtureDefinitions(MarkedHandler.class, MarkedSubscriber.class);
        definitions.put(Marker.class.getName(), marker.toByteArray());
        ClassLoader loader = definingLoader(null, definitions, true);
        assertThrows(MalformedParameterizedTypeException.class, loader.loadClass(MarkedHandler.class.getName())::getGenericInterfaces);
        assertMarkedFixturesRoute(loader);
    }

    public interface OptionalCallback extends Consumer<String> {
        @Override
        @Subscribe
        void accept(String event);

        default void accept(List<DisposableEvent> unused) {
        }
    }

    public static class GeneratedAdapter implements OptionalCallback, Marker<DisposableEvent> {
        public String received;

        @Override
        public void accept(String event) {
            received = event;
        }
    }

    public static class GeneratedListener implements Runnable {
        public String received;

        @Subscribe
        public void on(String event) {
            received = event;
        }

        @Override
        public void run() {
        }
    }

    public static class GeneratedSubclass extends GeneratedListener {
    }

    public static class PlainGeneratedListener {
        public String received;

        @Subscribe
        public void on(String event) {
            received = event;
        }
    }

    public interface Marker<T> {
    }

    public static class MarkedHandler extends EventRecorder implements Marker<String> {
        @Subscribe
        public void on(List<String> event) {
            received.add(event);
        }
    }

    public static class MarkedSubscriber extends EventRecorder implements Marker<String>, Subscriber<String> {
        @Override
        public void on(String event) {
            received.add(event);
        }
    }

    private static Class<?> loadSynthetic(Class<?> fixture) throws Exception {
        Map<String, byte[]> definitions = fixtureDefinitions(EventBusClassLoaderTest.class, Marker.class, OptionalCallback.class);
        definitions.put(fixture.getName(), rewriteFixture(fixture, writer -> new ClassVisitor(Opcodes.ASM9, writer) {
            @Override
            public void visit(int version, int access, String name, String signature, String parent, String[] interfaces) {
                super.visit(version, access | Opcodes.ACC_SYNTHETIC, name, signature, parent, interfaces);
            }

            @Override
            public void visitInnerClass(String name, String owner, String inner, int access) {
                super.visitInnerClass(name, owner, inner, name.equals(Type.getInternalName(fixture)) ? access | Opcodes.ACC_SYNTHETIC : access);
            }
        }));
        ClassLoader loader = definingLoader(DisposableEvent.class, definitions, true);
        return loader.loadClass(fixture.getName());
    }

    private static void assertMarkedFixturesRoute(ClassLoader loader) throws Exception {
        EventRecorder handler = (EventRecorder) loader.loadClass(MarkedHandler.class.getName()).getConstructor().newInstance();
        EventBus.create().register(handler).post("ignored").post(List.of("accepted"));
        assertEquals(List.of(List.of("accepted")), handler.received);

        EventRecorder subscriber = (EventRecorder) loader.loadClass(MarkedSubscriber.class.getName()).getConstructor().newInstance();
        EventBus.create().register(subscriber).post(1).post("accepted");
        assertEquals(List.of("accepted"), subscriber.received);
    }
}
