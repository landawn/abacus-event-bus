package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.lang.ref.Reference;
import java.lang.ref.WeakReference;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.objectweb.asm.ClassReader;
import org.objectweb.asm.ClassVisitor;
import org.objectweb.asm.ClassWriter;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;

import com.landawn.abacus.TestBase;

@Tag("unit")
public class EventBusClassLoaderTest extends TestBase {

    @Test
    @Timeout(15)
    void unregister_whenSubscriberIsDiscarded_allowsClassLoaderCollection() throws Exception {
        EventBus bus = EventBus.create();
        WeakReference<ClassLoader> loader = registerDisposableSubscriber(bus);
        awaitCollected(loader);
        Reference.reachabilityFence(bus);
    }

    @Test
    @Timeout(15)
    void post_whenEventTypeDoesNotMatch_allowsClassLoaderCollection() throws Exception {
        EventBus bus = EventBus.create();
        ParentSubscriber subscriber = new ParentSubscriber();
        bus.register(subscriber);
        WeakReference<ClassLoader> loader = postDisposableEvent(bus);
        awaitCollected(loader);
        bus.post("still registered");
        assertEquals(1, subscriber.events);
        bus.unregister(subscriber);
    }

    public static class ParentSubscriber {
        int events;

        @Subscribe
        public void on(String value) {
            events++;
        }
    }

    public static class DisposableSubscriber {
        @Subscribe
        public void on(String value) {
        }
    }

    public static class DisposableEvent {
    }

    @Test
    void register_whenClassWithoutHandlersCannotLoadItsOwner_reportsInvalidSubscriber() throws Exception {
        ClassLoader loader = fixtureLoader(EventBusClassLoaderTest.class, DisposableEvent.class);
        Object invalid = loader.loadClass(DisposableEvent.class.getName()).getConstructor().newInstance();
        EventBus bus = EventBus.create();

        IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> bus.register(invalid));

        assertTrue(failure.getMessage().contains(invalid.getClass().getName()));
        assertEquals(0, bus.countOfSubscribers());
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
    }

    @Test
    void register_whenUnrelatedOverloadReferencesMissingType_stillFindsBridgedContract() throws Exception {
        // Reflection resolves the owner of the parameterized superclass. Define the enclosing class
        // in the same loader so it agrees with its nested classes about their identities.
        ClassLoader loader = fixtureLoader(DisposableEvent.class, EventBusClassLoaderTest.class, GenericOverloads.class, OptionalOverload.class);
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

    public static class OptionalSubtype extends DisposableEvent {
    }

    public static class UnlinkableArgumentHandler<T> implements Subscriber<T> {
        public final List<Object> received = new ArrayList<>();

        @Override
        @Subscribe(eventId = "contract")
        public void on(T value) {
            received.add(value);
        }

        @Subscribe
        public void onList(List<OptionalSubtype> values) {
            received.add(values);
        }
    }

    /**
     * The argument's own class file is present, but its superclass is not. Reflection then reports a
     * {@link NoClassDefFoundError} instead of the {@link TypeNotPresentException} of an entirely missing argument.
     */
    @Test
    void register_whenTypeArgumentHasMissingSuperclass_routesByRawClass() throws Exception {
        ClassLoader loader = fixtureLoader(DisposableEvent.class, EventBusClassLoaderTest.class, OptionalSubtype.class, UnlinkableArgumentHandler.class);
        Class<?> type = loader.loadClass(UnlinkableArgumentHandler.class.getName());
        Object listener = type.getConstructor().newInstance();
        assertThrows(NoClassDefFoundError.class, type.getMethod("onList", List.class)::getGenericParameterTypes);

        EventBus bus = EventBus.create().register(listener);
        bus.post(List.of("raw match")).post("ignored").post("contract", 1);

        assertEquals(List.of(List.of("raw match"), 1), type.getField("received").get(listener));
    }

    /**
     * Bytecode as kotlinc and scalac emit it for a callback bound to Int. javac cannot produce this shape:
     * <pre>{@code
     * public class UnboxingSubscriber implements Subscriber<Integer> {
     *     public int calls;
     *     @Subscribe public void on(int event) { calls++; }
     *     public synthetic bridge void on(Object event) { on(((Integer) event).intValue()); }
     * }
     * }</pre>
     */
    private static final String UNBOXING_SUBSCRIBER = """
            yv66vgAAAEEAHwEAElVuYm94aW5nU3Vic2NyaWJlcgcAAQEABWNhbGxzAQABSQEABjxpbml0PgEAAygpVgEAEGphdmEvbGFuZy9PYmplY3QHAAcMAAUABgoA
            CAAJAQACb24BAAQoSSlWDAADAAQJAAIADQEAFShMamF2YS9sYW5nL09iamVjdDspVgEAEWphdmEvbGFuZy9JbnRlZ2VyBwAQAQAIaW50VmFsdWUBAAMoKUkM
            ABIAEwoAEQAUDAALAAwKAAIAFgEAJmNvbS9sYW5kYXduL2FiYWN1cy9ldmVudGJ1cy9TdWJzY3JpYmVyBwAYAQAEQ29kZQEAGVJ1bnRpbWVWaXNpYmxlQW5u
            b3RhdGlvbnMBACdMY29tL2xhbmRhd24vYWJhY3VzL2V2ZW50YnVzL1N1YnNjcmliZTsBAAlTaWduYXR1cmUBAE9MamF2YS9sYW5nL09iamVjdDtMY29tL2xh
            bmRhd24vYWJhY3VzL2V2ZW50YnVzL1N1YnNjcmliZXI8TGphdmEvbGFuZy9JbnRlZ2VyOz47ACEAAgAIAAEAGQABAAEAAwAEAAAAAwABAAUABgABABoAAAAR
            AAEAAQAAAAUqtwAKsQAAAAAAAQALAAwAAgAbAAAABgABABwAAAAaAAAAFwADAAIAAAALKlm0AA4EYLUADrEAAAAAEEEACwAPAAEAGgAAABgAAgACAAAADCor
            wAARtgAVtgAXsQAAAAAAAQAdAAAAAgAe
            """;

    @Test
    void register_whenBridgeUnboxesPrimitiveParameter_registersOverrideOnce() throws Exception {
        byte[] bytes = Base64.getMimeDecoder().decode(UNBOXING_SUBSCRIBER);
        Class<?> type = new ClassLoader(EventBusClassLoaderTest.class.getClassLoader()) {
            Class<?> define() {
                return defineClass("UnboxingSubscriber", bytes, 0, bytes.length);
            }
        }.define();
        Object listener = type.getConstructor().newInstance();

        EventBus bus = EventBus.create().register(listener);
        bus.post(7).post("ignored");

        assertEquals(1, type.getField("calls").getInt(listener));
        assertEquals(List.of(listener), bus.subscribers(int.class));
        assertTrue(bus.subscribers(String.class).isEmpty());
    }

    public interface Marker<T> {
    }

    public static class PrimitiveOverload implements Subscriber<Integer>, Marker<DisposableEvent> {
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

    /** With the interfaces' type arguments lost, on(int) must not be mistaken for the unboxing target of the bridge. */
    @Test
    void register_whenTypeArgumentsAreLostAndPrimitiveOverloadExists_registersWrapperOverrideOnce() throws Exception {
        ClassLoader loader = fixtureLoader(DisposableEvent.class, EventBusClassLoaderTest.class, Marker.class, PrimitiveOverload.class);
        Class<?> type = loader.loadClass(PrimitiveOverload.class.getName());
        Object listener = type.getConstructor().newInstance();
        assertThrows(TypeNotPresentException.class, type::getGenericInterfaces);

        EventBus.create().register(listener).post(7).post("ignored");

        assertEquals(List.of(7), type.getField("received").get(listener));
    }

    public static class WildcardArguments implements Marker<List<? super OptionalSubtype>>, Subscriber<List<? extends OptionalSubtype>> {
        public final List<Object> received = new ArrayList<>();

        @Override
        @Subscribe
        public void on(List<? extends OptionalSubtype> values) {
            received.add(values);
        }
    }

    public static class WildcardOverload implements Subscriber<String> {
        public final List<Object> received = new ArrayList<>();

        @Override
        @Subscribe
        public void on(String value) {
            received.add(value);
        }

        public void on(List<? extends OptionalSubtype> unrelated) {
            throw new AssertionError("An unannotated overload must be ignored");
        }
    }

    /** Wildcard bounds load lazily, so they fail only when read, for a missing class as well as for a missing superclass. */
    @ParameterizedTest
    @ValueSource(classes = { DisposableEvent.class, OptionalSubtype.class })
    void register_whenWildcardBoundIsMissing_routesByRawClass(Class<?> missing) throws Exception {
        ClassLoader loader = fixtureLoader(missing, EventBusClassLoaderTest.class, OptionalSubtype.class, Marker.class, WildcardArguments.class,
                WildcardOverload.class);
        Object wildcard = loader.loadClass(WildcardArguments.class.getName()).getConstructor().newInstance();
        Object overload = loader.loadClass(WildcardOverload.class.getName()).getConstructor().newInstance();

        EventBus.create().register(wildcard).register(overload).post(List.of()).post("text");

        assertEquals(List.of(List.of()), wildcard.getClass().getField("received").get(wildcard));
        assertEquals(List.of("text"), overload.getClass().getField("received").get(overload));
    }

    public static class MissingBound {
        public final List<Object> received = new ArrayList<>();

        @Subscribe
        public <T extends List<OptionalSubtype>> void on(T values) {
            received.add(values);
        }
    }

    /** The bound cannot be read, but the descriptor still says that the method only takes a List. */
    @ParameterizedTest
    @ValueSource(classes = { DisposableEvent.class, OptionalSubtype.class })
    void register_whenTypeVariableBoundIsMissing_filtersByErasedParameter(Class<?> missing) throws Exception {
        ClassLoader loader = fixtureLoader(missing, EventBusClassLoaderTest.class, OptionalSubtype.class, MissingBound.class);
        Object listener = loader.loadClass(MissingBound.class.getName()).getConstructor().newInstance();

        EventBus bus = EventBus.create().register(listener);

        assertTrue(bus.subscribers(String.class).isEmpty());
        bus.post(List.of());
        assertEquals(List.of(List.of()), listener.getClass().getField("received").get(listener));
    }

    /** Like {@link #UNBOXING_SUBSCRIBER}, but scalac erases the type argument: {@code implements Subscriber<Object>}. */
    private static final String SCALA_UNBOXING_SUBSCRIBER = """
            yv66vgAAAEEAHwEAF1NjYWxhVW5ib3hpbmdTdWJzY3JpYmVyBwABAQAFY2FsbHMBAAFJAQAGPGluaXQ+AQADKClWAQAQamF2YS9sYW5nL09iamVjdAcABwwA
            BQAGCgAIAAkBAAJvbgEABChJKVYMAAMABAkAAgANAQAVKExqYXZhL2xhbmcvT2JqZWN0OylWAQARamF2YS9sYW5nL0ludGVnZXIHABABAAhpbnRWYWx1ZQEA
            AygpSQwAEgATCgARABQMAAsADAoAAgAWAQAmY29tL2xhbmRhd24vYWJhY3VzL2V2ZW50YnVzL1N1YnNjcmliZXIHABgBAARDb2RlAQAZUnVudGltZVZpc2li
            bGVBbm5vdGF0aW9ucwEAJ0xjb20vbGFuZGF3bi9hYmFjdXMvZXZlbnRidXMvU3Vic2NyaWJlOwEACVNpZ25hdHVyZQEATkxqYXZhL2xhbmcvT2JqZWN0O0xj
            b20vbGFuZGF3bi9hYmFjdXMvZXZlbnRidXMvU3Vic2NyaWJlcjxMamF2YS9sYW5nL09iamVjdDs+OwAhAAIACAABABkAAQABAAMABAAAAAMAAQAFAAYAAQAa
            AAAAEQABAAEAAAAFKrcACrEAAAAAAAEACwAMAAIAGwAAAAYAAQAcAAAAGgAAABcAAwACAAAACypZtAAOBGC1AA6xAAAAABBBAAsADwABABoAAAAYAAIAAgAA
            AAwqK8AAEbYAFbYAF7EAAAAAAAEAHQAAAAIAHg==
            """;

    @Test
    void register_whenUnboxingBridgeImplementsObjectContract_routesOnlyThePrimitiveWrapper() throws Exception {
        byte[] bytes = Base64.getMimeDecoder().decode(SCALA_UNBOXING_SUBSCRIBER);
        Class<?> type = new ClassLoader(EventBusClassLoaderTest.class.getClassLoader()) {
            Class<?> define() {
                return defineClass("ScalaUnboxingSubscriber", bytes, 0, bytes.length);
            }
        }.define();
        Object listener = type.getConstructor().newInstance();

        EventBus bus = EventBus.create().register(listener);
        bus.post(7).post(7L).post("ignored");

        assertEquals(1, type.getField("calls").getInt(listener));
        assertTrue(bus.subscribers(Long.class).isEmpty());
    }

    /** javac cannot emit an unboxing bridge. Add an unrelated overload to each compiler's bridge fixture. */
    private static Object overloadedSubscriber(String fixture, String descriptor, boolean exposeBytecode) throws Exception {
        ClassReader reader = new ClassReader(Base64.getMimeDecoder().decode(fixture));
        ClassWriter writer = new ClassWriter(reader, 0);
        reader.accept(new ClassVisitor(Opcodes.ASM9, writer) {
            @Override
            public void visitEnd() {
                MethodVisitor overload = visitMethod(Opcodes.ACC_PUBLIC, "on", descriptor, null, null);
                overload.visitCode();
                overload.visitInsn(Opcodes.RETURN);
                overload.visitMaxs(0, 3);
                overload.visitEnd();
                super.visitEnd();
            }
        }, 0);
        return defineWithResource(reader.getClassName(), writer.toByteArray(), exposeBytecode).getConstructor().newInstance();
    }

    private static Class<?> defineWithResource(String name, byte[] bytes, boolean exposeBytecode) {
        return new ClassLoader(EventBusClassLoaderTest.class.getClassLoader()) {
            @Override
            public InputStream getResourceAsStream(String resource) {
                if (resource.equals(name + ".class")) {
                    return exposeBytecode ? new ByteArrayInputStream(bytes) : null;
                }
                return super.getResourceAsStream(resource);
            }

            Class<?> define() {
                return defineClass(name.replace('/', '.'), bytes, 0, bytes.length);
            }
        }.define();
    }

    @ParameterizedTest
    @ValueSource(strings = { "(Ljava/lang/Integer;)V", "(J)V" })
    void register_whenUnboxingBridgeHasOverloads_deliversOnceToActualTarget(String descriptor) throws Exception {
        for (String fixture : List.of(UNBOXING_SUBSCRIBER, SCALA_UNBOXING_SUBSCRIBER)) {
            Object listener = overloadedSubscriber(fixture, descriptor, true);
            EventBus bus = EventBus.create().register(listener);
            bus.post(7).post(7L).post("ignored");
            assertEquals(1, listener.getClass().getField("calls").getInt(listener));
            assertEquals(List.of(listener), bus.subscribers(Integer.class));
            assertTrue(bus.subscribers(Long.class).isEmpty());
            assertTrue(bus.subscribers(String.class).isEmpty());
        }
    }

    @Test
    void register_whenAmbiguousBridgeCannotBeRead_failsBeforeRegisteringEitherOverload() throws Exception {
        Object listener = overloadedSubscriber(UNBOXING_SUBSCRIBER, "(Ljava/lang/Integer;)V", false);
        EventBus bus = EventBus.create();
        assertThrows(IllegalArgumentException.class, () -> bus.register(listener, "id"));
        assertEquals(0, bus.countOfSubscribers());
    }

    @Test
    void register_whenJavaBridgeCallsBoxedOverload_preservesWrapperHandler() {
        PrimitiveOverload listener = new PrimitiveOverload();
        EventBus.create().register(listener).post(7);
        assertEquals(List.of(7), listener.received);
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

    private static WeakReference<ClassLoader> registerDisposableSubscriber(EventBus bus) throws Exception {
        ClassLoader loader = fixtureLoader(null, DisposableSubscriber.class);
        Object subscriber = loader.loadClass(DisposableSubscriber.class.getName()).getConstructor().newInstance();
        bus.register(subscriber);
        bus.post("delivered");
        bus.unregister(subscriber);
        return new WeakReference<>(loader);
    }

    private static WeakReference<ClassLoader> postDisposableEvent(EventBus bus) throws Exception {
        ClassLoader loader = fixtureLoader(null, DisposableEvent.class);
        bus.post(loader.loadClass(DisposableEvent.class.getName()).getConstructor().newInstance());
        return new WeakReference<>(loader);
    }

    static ClassLoader fixtureLoader(Class<?> unavailable, Class<?>... fixtures) throws Exception {
        return fixtureLoader(unavailable, true, fixtures);
    }

    private static ClassLoader fixtureLoader(Class<?> unavailable, boolean exposeBytecode, Class<?>... fixtures) throws Exception {
        Map<String, byte[]> definitions = new HashMap<>();
        for (Class<?> fixture : fixtures) {
            String name = fixture.getName();
            try (var input = fixture.getResourceAsStream("/" + name.replace('.', '/') + ".class")) {
                assertNotNull(input, "Missing bytecode for class-loader fixture " + name);
                definitions.put(name, input.readAllBytes());
            }
        }
        return definingLoader(unavailable, definitions, exposeBytecode);
    }

    private static ClassLoader definingLoader(Class<?> unavailable, Map<String, byte[]> definitions, boolean exposeBytecode) {
        return new ClassLoader(EventBusClassLoaderTest.class.getClassLoader()) {
            @Override
            public InputStream getResourceAsStream(String resource) {
                return exposeBytecode || !resource.endsWith(".class") ? super.getResourceAsStream(resource) : null;
            }

            @Override
            protected Class<?> loadClass(String requested, boolean resolve) throws ClassNotFoundException {
                if (unavailable != null && requested.equals(unavailable.getName())) {
                    throw new ClassNotFoundException(requested);
                }
                byte[] bytes = definitions.get(requested);
                if (bytes == null) {
                    return super.loadClass(requested, resolve);
                }
                synchronized (getClassLoadingLock(requested)) {
                    Class<?> type = findLoadedClass(requested);
                    if (type == null) {
                        type = defineClass(requested, bytes, 0, bytes.length);
                    }
                    if (resolve) {
                        resolveClass(type);
                    }
                    return type;
                }
            }
        };
    }

    public static class WildcardOwner<T> {
        public class Handler {
            @Subscribe
            public void on(T event) {
            }
        }
    }

    public static class WildcardOwnerSubscriber extends WildcardOwner<? extends OptionalSubtype>.Handler {
        public WildcardOwnerSubscriber() {
            new WildcardOwner<OptionalSubtype>().super();
        }
    }

    /** Here the event type itself depends on the missing bound, so registration must fail with the documented exception. */
    @ParameterizedTest
    @ValueSource(classes = { DisposableEvent.class, OptionalSubtype.class })
    void register_whenEventTypeDependsOnMissingWildcardBound_throwsTypeNotPresent(Class<?> missing) throws Exception {
        ClassLoader loader = fixtureLoader(missing, EventBusClassLoaderTest.class, OptionalSubtype.class, WildcardOwner.class, WildcardOwner.Handler.class,
                WildcardOwnerSubscriber.class);
        Object listener = loader.loadClass(WildcardOwnerSubscriber.class.getName()).getConstructor().newInstance();

        EventBus bus = EventBus.create();
        assertThrows(TypeNotPresentException.class, () -> bus.register(listener));
        assertEquals(0, bus.countOfSubscribers());
    }

    public interface MissingRoot {
    }

    public interface OptionalInterface extends MissingRoot {
    }

    public static class IntersectionSubscriber<T extends Number & OptionalInterface> implements Subscriber<T> {
        public final List<Object> received = new ArrayList<>();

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

    public static class IntersectionRelay<T extends Number & OptionalInterface> extends Relay<T> {
    }

    /** One unloadable bound hides all of them, but the overriding method still says that it only takes a Number. */
    @ParameterizedTest
    @ValueSource(classes = { MissingRoot.class, OptionalInterface.class })
    void register_whenSubscriberBoundIsMissing_filtersByOverridingParameter(Class<?> missing) throws Exception {
        ClassLoader loader = fixtureLoader(missing, EventBusClassLoaderTest.class, OptionalInterface.class, IntersectionSubscriber.class);
        Object listener = loader.loadClass(IntersectionSubscriber.class.getName()).getConstructor().newInstance();

        EventBus bus = EventBus.create().register(listener);

        assertTrue(bus.subscribers(String.class).isEmpty());
        bus.post("ignored").post(7);
        assertEquals(List.of(7), listener.getClass().getField("received").get(listener));
    }

    /** No method narrows the parameter here, so accepting every event would be the only alternative to failing. */
    @ParameterizedTest
    @ValueSource(classes = { MissingRoot.class, OptionalInterface.class })
    void register_whenMissingSubscriberBoundCannotBeRecovered_throwsTypeNotPresent(Class<?> missing) throws Exception {
        ClassLoader loader = fixtureLoader(missing, EventBusClassLoaderTest.class, OptionalInterface.class, Relay.class, IntersectionRelay.class);
        Object listener = loader.loadClass(IntersectionRelay.class.getName()).getConstructor().newInstance();

        EventBus bus = EventBus.create();
        assertThrows(TypeNotPresentException.class, () -> bus.register(listener, "id"));
        assertEquals(0, bus.countOfSubscribers());
    }

    public static class IntersectionOwner<T extends Number & OptionalInterface> {
        public class Indirect extends Relay<T> {
        }

        public class Direct extends NumericFixture {
            @Subscribe
            public void on(T event) {
                received.add(event);
            }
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

    /** The direct method still declares Number, but Relay.on erases its parameter to Object. */
    @ParameterizedTest
    @ValueSource(classes = { MissingRoot.class, OptionalInterface.class })
    void register_whenWildcardOwnerBoundIsMissing_requiresARecoverableParameter(Class<?> missing) throws Exception {
        ClassLoader loader = fixtureLoader(missing, EventBusClassLoaderTest.class, OptionalInterface.class, IntersectionOwner.class,
                IntersectionOwner.Indirect.class, IntersectionOwner.Direct.class, InheritedWildcardHandler.class, DirectWildcardHandler.class, Relay.class);
        NumericFixture direct = (NumericFixture) loader.loadClass(DirectWildcardHandler.class.getName()).getConstructor().newInstance();
        EventBus.create().register(direct).post("ignored").post(7);
        assertEquals(List.of(7), direct.received);

        Object inherited = loader.loadClass(InheritedWildcardHandler.class.getName()).getConstructor().newInstance();
        EventBus bus = EventBus.create();
        assertThrows(TypeNotPresentException.class, () -> bus.register(inherited, "id"));
        assertEquals(0, bus.countOfSubscribers());
    }

    /** Fixtures for a type variable with an unloadable bound. Every one of them can still tell that it takes a Number. */
    public static class NumericFixture {
        public final List<Object> received = new ArrayList<>();
    }

    public interface NumericSubscriber<N extends Number> extends Subscriber<N> {
        @Override
        default void on(N event) {
            ((NumericFixture) this).received.add(event);
        }
    }

    public static class InheritedDefault<T extends Number & OptionalInterface> extends NumericFixture implements NumericSubscriber<T> {
    }

    public static class InheritedDefaultWithOverload<T extends Number & OptionalInterface> extends NumericFixture implements NumericSubscriber<T> {
        public void on(String unrelated) {
            throw new AssertionError("An unannotated overload must be ignored");
        }
    }

    public static class OwnMethodWithOverload<T extends Number & OptionalInterface> extends NumericFixture implements Subscriber<T> {
        @Override
        public void on(T event) {
            received.add(event);
        }

        public void on(String unrelated) {
            throw new AssertionError("An unannotated overload must be ignored");
        }
    }

    public static class AnnotatedMethodWithOverload<T extends Number & OptionalInterface> extends NumericFixture implements Subscriber<T> {
        @Override
        @Subscribe
        public void on(T event) {
            received.add(event);
        }

        public void on(String unrelated) {
            throw new AssertionError("An unannotated overload must be ignored");
        }
    }

    public static class AnnotatedNumericBase<N extends Number> extends NumericFixture {
        @Subscribe
        public void on(N event) {
            received.add(event);
        }
    }

    public static class InheritedAnnotated<T extends Number & OptionalInterface> extends AnnotatedNumericBase<T> {
    }

    public static class InheritedAnnotatedWithOverload<T extends Number & OptionalInterface> extends AnnotatedNumericBase<T> {
        public void on(String unrelated) {
            throw new AssertionError("An unannotated overload must be ignored");
        }
    }

    public static class DecimalSubscriber<T extends BigDecimal & OptionalInterface> extends NumericFixture implements NumericSubscriber<T> {
        @Override
        public void on(T event) {
            received.add(event);
        }
    }

    public abstract static class ThrottledBase<N extends Number> extends NumericFixture {
        @Subscribe(intervalMillis = 60_000)
        public abstract void on(N event);
    }

    public static class DecimalHandler<T extends BigDecimal & OptionalInterface> extends ThrottledBase<T> {
        @Override
        public void on(T event) {
            received.add(event);
        }
    }

    /** Routing an Integer to the bridge would fail its cast and consume the throttle interval before the valid event. */
    @ParameterizedTest
    @ValueSource(classes = { MissingRoot.class, OptionalInterface.class })
    void register_whenOverrideIsNarrowerThanRecoverableBound_filtersBeforeDelivery(Class<?> missing) throws Exception {
        ClassLoader loader = fixtureLoader(missing, EventBusClassLoaderTest.class, OptionalInterface.class, NumericFixture.class, NumericSubscriber.class,
                ThrottledBase.class, DecimalSubscriber.class, DecimalHandler.class);
        for (Class<?> fixture : List.of(DecimalHandler.class, DecimalSubscriber.class)) {
            Object listener = loader.loadClass(fixture.getName()).getConstructor().newInstance();
            EventBus bus = EventBus.create().register(listener);
            bus.post(42).post(BigDecimal.ONE);
            assertEquals(List.of(BigDecimal.ONE), listener.getClass().getField("received").get(listener), fixture.getName());
            assertTrue(bus.subscribers(Integer.class).isEmpty(), fixture.getName());
            assertEquals(List.of(listener), bus.subscribers(BigDecimal.class));
        }
    }

    public static class NumericFirst<T extends Number & OptionalInterface, U extends CharSequence & OptionalInterface> extends NumericFixture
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

    public static class TextFirst<T extends Number & OptionalInterface, U extends CharSequence & OptionalInterface> extends NumericFixture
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

    /** Reflection can enumerate these overloads in either order. Only T implements Subscriber<T>. */
    @ParameterizedTest
    @ValueSource(classes = { MissingRoot.class, OptionalInterface.class })
    void register_whenBothOverloadsHaveMissingBounds_keepsTheirChannelsSeparate(Class<?> missing) throws Exception {
        ClassLoader loader = fixtureLoader(missing, EventBusClassLoaderTest.class, OptionalInterface.class, NumericFixture.class, NumericFirst.class,
                TextFirst.class);
        for (Class<?> fixture : List.of(NumericFirst.class, TextFirst.class)) {
            Object listener = loader.loadClass(fixture.getName()).getConstructor().newInstance();
            EventBus bus = EventBus.create().register(listener);
            assertEquals(List.of(listener), bus.subscribers(Integer.class), fixture.getName());
            assertTrue(bus.subscribers(String.class).isEmpty());
            bus.post("ignored").post(7).post("text", "accepted").post("text", 8);
            assertEquals(List.of(7, "accepted"), listener.getClass().getField("received").get(listener));
        }
    }

    public static class DependentBase<A extends B, B extends C, C extends Number> extends NumericFixture {
        @Subscribe
        public void on(A event) {
            received.add(event);
        }
    }

    public static class InheritedDependent<T extends Number & OptionalInterface> extends DependentBase<T, T, T> {
    }

    public static class UnannotatedOverloads<T extends Number & OptionalInterface, U extends CharSequence & OptionalInterface> extends NumericFixture
            implements Subscriber<T> {
        @Override
        public void on(T event) {
            received.add(event);
        }

        public void on(U unrelated) {
            throw new AssertionError("An unrelated type variable must not claim the subscriber contract");
        }
    }

    @ParameterizedTest(name = "{0}, missing {1}")
    @MethodSource("numericFixtures")
    void register_whenBoundIsMissingButNumberIsKnown_deliversOnlyNumbers(Class<?> fixture, Class<?> missing) throws Exception {
        ClassLoader loader = fixtureLoader(missing, EventBusClassLoaderTest.class, OptionalInterface.class, NumericFixture.class, NumericSubscriber.class,
                AnnotatedNumericBase.class, DependentBase.class, fixture);
        Object listener = loader.loadClass(fixture.getName()).getConstructor().newInstance();

        EventBus bus = EventBus.create().register(listener);

        assertTrue(bus.subscribers(String.class).isEmpty());
        assertEquals(List.of(listener), bus.subscribers(Integer.class));
        bus.post("ignored").post(7);
        assertEquals(List.of(7), listener.getClass().getField("received").get(listener));
    }

    private static Stream<Arguments> numericFixtures() {
        return Stream
                .of(InheritedDefault.class, InheritedDefaultWithOverload.class, OwnMethodWithOverload.class, AnnotatedMethodWithOverload.class,
                        InheritedAnnotated.class, InheritedAnnotatedWithOverload.class, InheritedDependent.class, UnannotatedOverloads.class)
                .flatMap(fixture -> Stream.of(Arguments.of(fixture, MissingRoot.class), Arguments.of(fixture, OptionalInterface.class)));
    }

    public static class NumberRelay<N extends Number> extends NumericFixture implements Subscriber<N> {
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

    public static class DefaultCounter extends NumericFixture implements Counter {
        @Override
        public void record(int value) {
            received.add(value);
        }
    }

    public static class GenericTextHandler<T> extends NumericFixture {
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

    /**
     * Gives a fixture the bridges that the Eclipse compiler generates. This suite is normally compiled by javac, which
     * repeats an inherited on(Object) bridge in every subclass and calls inherited methods with invokespecial.
     *
     * @param target the type named as owner of the bridged method, or {@code null} to only drop the class's own bridge
     */
    private static Object withEclipseBridge(Class<?> fixture, Class<?> target, Class<?> parameter) throws Exception {
        return withEclipseBridge(fixture, target, parameter, Object.class);
    }

    private static Object withEclipseBridge(Class<?> fixture, Class<?> target, Class<?> parameter, Class<?> omitted) throws Exception {
        String name = fixture.getName().replace('.', '/');
        String omittedDescriptor = Type.getMethodDescriptor(Type.VOID_TYPE, Type.getType(omitted));
        ClassReader reader;
        try (InputStream input = fixture.getResourceAsStream("/" + name + ".class")) {
            reader = new ClassReader(input);
        }
        ClassWriter writer = new ClassWriter(reader, 0);
        reader.accept(new ClassVisitor(Opcodes.ASM9, writer) {
            @Override
            public MethodVisitor visitMethod(int access, String method, String descriptor, String signature, String[] exceptions) {
                boolean ownBridge = (access & Opcodes.ACC_BRIDGE) != 0 && method.equals("on") && descriptor.equals(omittedDescriptor);
                return ownBridge ? null : super.visitMethod(access, method, descriptor, signature, exceptions);
            }

            @Override
            public void visitEnd() {
                if (target != null) {
                    MethodVisitor bridge = super.visitMethod(Opcodes.ACC_PUBLIC | Opcodes.ACC_BRIDGE | Opcodes.ACC_SYNTHETIC, "on", "(Ljava/lang/Object;)V",
                            null, null);
                    bridge.visitCode();
                    bridge.visitVarInsn(Opcodes.ALOAD, 0);
                    bridge.visitVarInsn(Opcodes.ALOAD, 1);
                    bridge.visitTypeInsn(Opcodes.CHECKCAST, Type.getInternalName(parameter));
                    bridge.visitMethodInsn(target.isInterface() ? Opcodes.INVOKEINTERFACE : Opcodes.INVOKEVIRTUAL, Type.getInternalName(target), "on",
                            Type.getMethodDescriptor(Type.VOID_TYPE, Type.getType(parameter)), target.isInterface());
                    bridge.visitInsn(Opcodes.RETURN);
                    bridge.visitMaxs(2, 2);
                    bridge.visitEnd();
                }
                super.visitEnd();
            }
        }, 0);
        return defineWithResource(name, writer.toByteArray(), true).getConstructor().newInstance();
    }

    /** Force the missing on(CharSequence) bridge even when the suite is compiled with javac. */
    @Test
    void register_whenBridgeEndsAtAbstractMethod_invokesSpecializedOverloadDirectly() throws Exception {
        EventBusDiscoveryRegressionTest.TypedTextHandler<?> handler = (EventBusDiscoveryRegressionTest.TypedTextHandler<?>) withEclipseBridge(
                EventBusDiscoveryRegressionTest.OverloadedTextHandler.class, null, null, CharSequence.class);
        EventBus bus = EventBus.create().register(handler);
        assertTrue(bus.subscribers(String.class).isEmpty());
        bus.post("ignored").post("text", "accepted").register(handler, "all").post("all", "once");
        assertEquals(List.of("accepted", "once"), handler.events);
    }

    public abstract static class TextRelay<T extends CharSequence> extends NumericFixture implements Subscriber<T> {
        @Override
        public abstract void on(T event);

        public void on(String event) {
            received.add(event);
        }
    }

    public static class StringRelay extends TextRelay<String> {
    }

    @Test
    void register_whenUnannotatedBridgeEndsAtAbstractMethod_usesConcreteOverload() throws Exception {
        NumericFixture relay = (NumericFixture) withEclipseBridge(StringRelay.class, null, null, CharSequence.class);
        EventBus.create().register(relay).post(new StringBuilder("ignored")).post("accepted");
        assertEquals(List.of("accepted"), relay.received);
    }

    public abstract static class AnnotatedRelay<T extends CharSequence> extends NumericFixture {
        @Subscribe(eventId = "text")
        public abstract void on(T event);

        public void on(String event) {
            received.add(event);
        }
    }

    public static class AnnotatedStringRelay extends AnnotatedRelay<String> {
    }

    @Test
    void register_whenAnnotatedAbstractHandlerLacksBridge_invokesConcreteOverloadWithInheritedSettings() throws Exception {
        NumericFixture relay = (NumericFixture) withEclipseBridge(AnnotatedStringRelay.class, null, null, CharSequence.class);
        EventBus bus = EventBus.create().register(relay);
        assertTrue(bus.subscribers("text", StringBuilder.class).isEmpty());
        bus.post("unqualified").post("text", "accepted");
        assertEquals(List.of("accepted"), relay.received);
    }

    /** on(Object) calls on(Number), which IntegerRelay bridges to on(Integer). Its annotation must govern the whole chain. */
    @Test
    void register_whenEclipseOmitsRepeatedBridge_usesOnlyOverride() throws Exception {
        NumericFixture relay = (NumericFixture) withEclipseBridge(IntegerRelay.class, null, null);
        EventBus bus = EventBus.create().register(relay);

        assertTrue(bus.subscribers(Integer.class).isEmpty());
        bus.post(1).post("id", 2);
        assertEquals(List.of(2), relay.received);

        relay.received.clear();
        bus.register(relay, "all").post("all", 3);
        assertEquals(List.of(3), relay.received);
    }

    @Test
    void register_whenEclipseBridgeCallsInterfaceDefault_keepsPrimitiveAndBoxedHandlers() throws Exception {
        NumericFixture counter = (NumericFixture) withEclipseBridge(DefaultCounter.class, Counter.class, Integer.class);

        EventBus.create().register(counter).post(1).post("boxed", 2).post("primitive", 3);

        assertEquals(List.of(2, -3), counter.received);
    }

    public interface InheritedCounter extends Counter {
    }

    public static class InheritedDefaultCounter extends DefaultCounter implements InheritedCounter {
    }

    @Test
    void register_whenBridgeNamesSubinterfaceInheritingDefault_keepsPrimitiveAndBoxedHandlers() throws Exception {
        NumericFixture counter = (NumericFixture) withEclipseBridge(InheritedDefaultCounter.class, InheritedCounter.class, Integer.class);
        EventBus.create().register(counter).post(1).post("boxed", 2).post("primitive", 3);
        assertEquals(List.of(2, -3), counter.received);
    }

    /** Erasing the raw superclass hides that its own on(Object) is already a bridge to on(String). */
    @Test
    void register_whenEclipseBridgesRawSuperclassAgain_usesOnlyOverride() throws Exception {
        NumericFixture handler = (NumericFixture) withEclipseBridge(RawTextHandler.class, TaggedTextHandler.class, String.class);

        EventBus.create().register(handler).post("base", "ignored").post("id", "accepted");

        assertEquals(List.of("accepted"), handler.received);
    }

    public abstract static class OptionalService {
        public Object listener;
    }

    public static class ConstructorService extends OptionalService {
        public ConstructorService() {
            this(null);
        }

        ConstructorService(DisposableEvent optional) {
            listener = new NumericFixture() {
                @Subscribe
                public void on(String event) {
                    received.add(event);
                }
            };
        }
    }

    public static class MethodService extends OptionalService {
        public MethodService() {
            listener = listener(null);
        }

        private static Object listener(DisposableEvent optional) {
            return new NumericFixture() {
                @Subscribe
                public void on(String event) {
                    received.add(event);
                }
            };
        }
    }

    /** An optional dependency passed as null need not be on the class path, although reflection resolves it for the enclosing member. */
    @ParameterizedTest
    @ValueSource(classes = { ConstructorService.class, MethodService.class })
    void register_whenEnclosingMemberMentionsMissingClass_registersListener(Class<? extends OptionalService> service) throws Exception {
        Class<?> listenerType = service.getConstructor().newInstance().listener.getClass();
        ClassLoader loader = fixtureLoader(DisposableEvent.class, EventBusClassLoaderTest.class, OptionalService.class, service, listenerType);
        Object instance = loader.loadClass(service.getName()).getConstructor().newInstance();
        Object listener = instance.getClass().getField("listener").get(instance);

        EventBus.create().register(listener).post("accepted").post(1);

        assertEquals(List.of("accepted"), ((NumericFixture) listener).received);
    }

    public static class BoundedMethodService extends OptionalService {
        public BoundedMethodService() {
            listener = listener(null);
        }

        private static <T extends Number & Comparable<T>> Object listener(DisposableEvent optional) {
            return new NumericFixture() {
                @Subscribe(intervalMillis = 60_000)
                public void on(T event) {
                    received.add(event.compareTo(event));
                }
            };
        }
    }

    public static class BoundedConstructorService extends OptionalService {
        public BoundedConstructorService() {
            this(null);
        }

        <T extends Number & Comparable<T>> BoundedConstructorService(DisposableEvent optional) {
            listener = new NumericFixture() {
                // The method's own type parameter must not mask its dependency on the enclosing T.
                @Subscribe(intervalMillis = 60_000)
                public <U> void on(T event) {
                    received.add(event.compareTo(event));
                }
            };
        }
    }

    public static class IndirectBoundService extends OptionalService {
        public IndirectBoundService() {
            listener = listener(null);
        }

        private static <T extends Number & Comparable<T>> Object listener(DisposableEvent optional) {
            return new NumericFixture() {
                @Subscribe(intervalMillis = 60_000)
                public <U extends T> void on(U event) {
                    received.add(event.compareTo(event));
                }
            };
        }
    }

    public static class NestedBoundService extends OptionalService {
        public NestedBoundService() {
            listener = listener(null);
        }

        private static <T extends Number & Comparable<T>> Object listener(DisposableEvent optional) {
            class Factory {
                Object create() {
                    return new NumericFixture() {
                        @Subscribe(intervalMillis = 60_000)
                        public void on(T event) {
                            received.add(event.compareTo(event));
                        }
                    };
                }
            }

            return new Factory().create();
        }
    }

    /** Erasing the lexical T to Number would accept AtomicInteger and consume the next valid event's interval. */
    @ParameterizedTest
    @ValueSource(classes = { BoundedMethodService.class, BoundedConstructorService.class, IndirectBoundService.class, NestedBoundService.class })
    void register_whenMissingEnclosingMemberHidesIntersection_failsBeforeRegistering(Class<? extends OptionalService> service) throws Exception {
        NumericFixture available = (NumericFixture) service.getConstructor().newInstance().listener;
        EventBus.create().register(available).post(new java.util.concurrent.atomic.AtomicInteger(1)).post(2);
        assertEquals(List.of(0), available.received);

        ClassLoader loader = fixtureLoader(DisposableEvent.class, EventBusClassLoaderTest.class, OptionalService.class, service,
                available.getClass().getEnclosingClass(), available.getClass());
        Object instance = loader.loadClass(service.getName()).getConstructor().newInstance();
        Object listener = instance.getClass().getField("listener").get(instance);
        EventBus bus = EventBus.create();
        assertThrows(TypeNotPresentException.class, () -> bus.register(listener));
        assertEquals(0, bus.countOfSubscribers());
    }

    public static class ListService extends OptionalService {
        public ListService() {
            listener = listener(null);
        }

        private static Object listener(OptionalInterface optional) {
            return new NumericFixture() {
                @Subscribe
                public void on(List<OptionalInterface> event) {
                    received.add(event);
                }
            };
        }
    }

    public static class NestedListService extends OptionalService {
        public NestedListService() {
            listener = listener(null);
        }

        private static Object listener(OptionalInterface optional) {
            class Factory {
                Object create() {
                    return new NumericFixture() {
                        @Subscribe
                        public void on(List<OptionalInterface> event) {
                            received.add(event);
                        }
                    };
                }
            }

            return new Factory().create();
        }
    }

    public static class CapturedListService extends OptionalService {
        public CapturedListService() {
            listener = listener(null);
        }

        private static <T> Object listener(OptionalInterface optional) {
            return new NumericFixture() {
                @Subscribe
                public void on(List<T> event) {
                    received.add(event);
                }
            };
        }
    }

    public static class OwnBoundService extends OptionalService {
        public OwnBoundService() {
            listener = listener(null);
        }

        private static Object listener(OptionalInterface optional) {
            return new NumericFixture() {
                @Subscribe
                public <U extends Number & OptionalInterface> void on(U event) {
                    received.add(event);
                }
            };
        }
    }

    public static class LocalClassBoundService extends OptionalService {
        public LocalClassBoundService() {
            listener = listener(null);
        }

        private static Object listener(OptionalInterface optional) {
            class Local<U extends Number & OptionalInterface> extends NumericFixture {
                @Subscribe
                public void on(U event) {
                    received.add(event);
                }
            }

            return new Local<>();
        }
    }

    public static class InnerMethodBoundService extends OptionalService {
        public InnerMethodBoundService() {
            listener = listener(null);
        }

        private static Object listener(OptionalInterface optional) {
            class Factory {
                <U extends Number & OptionalInterface> Object create() {
                    return new NumericFixture() {
                        @Subscribe
                        public void on(U event) {
                            received.add(event);
                        }
                    };
                }
            }

            return new Factory().create();
        }
    }

    /** The enclosing member mentions the same missing type as the handler, but supplies none of the handler's bounds. */
    @ParameterizedTest
    @ValueSource(classes = { ListService.class, NestedListService.class, CapturedListService.class, OwnBoundService.class, LocalClassBoundService.class,
            InnerMethodBoundService.class })
    void register_whenEnclosingMemberSharesMissingTypeWithHandler_usesErasedParameter(Class<? extends OptionalService> service) throws Exception {
        List<String> list = List.of("list");
        Object listener = listenerWithoutOptionalInterface(service, true);

        EventBus.create().register(listener).post("ignored").post(7).post(list);

        Object expected = service.getSimpleName().contains("List") ? list : Integer.valueOf(7);
        assertEquals(List.of(expected), ((NumericFixture) listener).received);
    }

    public static class CapturedArrayService extends OptionalService {
        public CapturedArrayService() {
            listener = listener(null);
        }

        private static <T extends Number & Comparable<T>> Object listener(OptionalInterface optional) {
            return new NumericFixture() {
                @Subscribe
                public void on(T[] event) {
                    received.add(event);
                }
            };
        }
    }

    public static class DependentBoundService extends OptionalService {
        public DependentBoundService() {
            listener = listener(null);
        }

        private static <T extends Number & Comparable<T>> Object listener(OptionalInterface optional) {
            return new NumericFixture() {
                @Subscribe
                public <U extends Number & Comparable<T>> void on(U event) {
                    received.add(event);
                }
            };
        }
    }

    /** T cannot be read, so neither can the Comparable bound that depends on it. */
    @ParameterizedTest
    @ValueSource(classes = { CapturedArrayService.class, DependentBoundService.class })
    void register_whenHandlerBoundDependsOnLostVariable_failsBeforeRegistering(Class<? extends OptionalService> service) throws Exception {
        Object listener = listenerWithoutOptionalInterface(service, true);
        EventBus bus = EventBus.create();
        assertThrows(TypeNotPresentException.class, () -> bus.register(listener));
        assertEquals(0, bus.countOfSubscribers());
    }

    /** Without the class file, List<OptionalInterface> cannot be told apart from a captured type variable. */
    @Test
    void register_whenLostVariableCannotBeRuledOut_failsBeforeRegistering() throws Exception {
        Object listener = listenerWithoutOptionalInterface(ListService.class, false);
        EventBus bus = EventBus.create();
        assertThrows(TypeNotPresentException.class, () -> bus.register(listener));
        assertEquals(0, bus.countOfSubscribers());
    }

    private static Object listenerWithoutOptionalInterface(Class<? extends OptionalService> service, boolean exposeBytecode) throws Exception {
        List<Class<?>> fixtures = new ArrayList<>(List.of(EventBusClassLoaderTest.class, OptionalService.class, service));
        for (Class<?> type = service.getConstructor().newInstance().listener.getClass(); type != service; type = type.getEnclosingClass()) {
            fixtures.add(type);
        }
        ClassLoader loader = fixtureLoader(OptionalInterface.class, exposeBytecode, fixtures.toArray(Class<?>[]::new));
        Object instance = loader.loadClass(service.getName()).getConstructor().newInstance();
        return instance.getClass().getField("listener").get(instance);
    }

    public static class MarkedHandler extends NumericFixture implements Marker<String> {
        @Subscribe
        public void on(List<String> event) {
            received.add(event);
        }
    }

    public static class MarkedSubscriber extends NumericFixture implements Marker<String>, Subscriber<String> {
        @Override
        public void on(String event) {
            received.add(event);
        }
    }

    /** Without its outer class, a reloaded nested interface fails with IncompatibleClassChangeError when its type parameters are read. */
    @Test
    void register_whenNestedInterfaceIsLoadedWithoutOuterClass_routesByImplementation() throws Exception {
        ClassLoader loader = fixtureLoader(null, Marker.class, MarkedHandler.class, MarkedSubscriber.class);
        assertMarkedFixturesRoute(loader);
    }

    /** Adding a type parameter is binary compatible, but older subclasses then have the wrong number of type arguments. */
    @Test
    void register_whenInterfaceGainedTypeParameter_routesByImplementation() throws Exception {
        String name = Marker.class.getName().replace('.', '/');
        ClassWriter marker = new ClassWriter(0);
        marker.visit(Opcodes.V21, Opcodes.ACC_PUBLIC | Opcodes.ACC_INTERFACE | Opcodes.ACC_ABSTRACT, name,
                "<T:Ljava/lang/Object;U:Ljava/lang/Object;>Ljava/lang/Object;", "java/lang/Object", null);
        marker.visitEnd();
        Map<String, byte[]> definitions = new HashMap<>();
        definitions.put(Marker.class.getName(), marker.toByteArray());
        for (Class<?> fixture : List.of(MarkedHandler.class, MarkedSubscriber.class)) {
            try (InputStream input = fixture.getResourceAsStream("/" + fixture.getName().replace('.', '/') + ".class")) {
                definitions.put(fixture.getName(), input.readAllBytes());
            }
        }
        ClassLoader loader = definingLoader(null, definitions, true);
        assertThrows(java.lang.reflect.MalformedParameterizedTypeException.class, loader.loadClass(MarkedHandler.class.getName())::getGenericInterfaces);
        assertMarkedFixturesRoute(loader);
    }

    private static void assertMarkedFixturesRoute(ClassLoader loader) throws Exception {
        NumericFixture handler = (NumericFixture) loader.loadClass(MarkedHandler.class.getName()).getConstructor().newInstance();
        EventBus.create().register(handler).post("ignored").post(List.of("accepted"));
        assertEquals(List.of(List.of("accepted")), handler.received);

        NumericFixture subscriber = (NumericFixture) loader.loadClass(MarkedSubscriber.class.getName()).getConstructor().newInstance();
        EventBus.create().register(subscriber).post(1).post("accepted");
        assertEquals(List.of("accepted"), subscriber.received);
    }

    public static class UnrelatedOwner<T> {
        public class Base extends NumericFixture {
        }
    }

    public static class UnrelatedWildcardHandler extends UnrelatedOwner<? extends OptionalSubtype>.Base {
        public UnrelatedWildcardHandler() {
            new UnrelatedOwner<OptionalSubtype>().super();
        }

        @Subscribe
        public void on(String event) {
            received.add(event);
        }
    }

    @ParameterizedTest
    @ValueSource(classes = { DisposableEvent.class, OptionalSubtype.class })
    void register_whenHandlerIgnoresMissingWildcardBoundOfOwner_registersHandler(Class<?> missing) throws Exception {
        ClassLoader loader = fixtureLoader(missing, EventBusClassLoaderTest.class, OptionalSubtype.class, UnrelatedOwner.class, UnrelatedOwner.Base.class,
                UnrelatedWildcardHandler.class);
        NumericFixture handler = (NumericFixture) loader.loadClass(UnrelatedWildcardHandler.class.getName()).getConstructor().newInstance();

        EventBus.create().register(handler).post("accepted").post(1);

        assertEquals(List.of("accepted"), handler.received);
    }

    public static class OverloadedText extends NumericFixture implements Subscriber<String>, Marker<DisposableEvent> {
        @Override
        public void on(String event) {
            received.add(event);
        }

        @Subscribe(eventId = "number")
        public void on(Integer event) {
            received.add(event);
        }
    }

    /** Reflection sees two candidates for the erased contract. The bridge's bytecode names the right one. */
    @Test
    void register_whenTypeArgumentsAreLostAndOverloadsCompete_followsBridge() throws Exception {
        ClassLoader loader = fixtureLoader(DisposableEvent.class, EventBusClassLoaderTest.class, Marker.class, OverloadedText.class);
        NumericFixture listener = (NumericFixture) loader.loadClass(OverloadedText.class.getName()).getConstructor().newInstance();

        EventBus.create().register(listener).post("text").post(1).post("number", 2).post("number", "ignored");

        assertEquals(List.of("text", 2), listener.received);
    }
}
