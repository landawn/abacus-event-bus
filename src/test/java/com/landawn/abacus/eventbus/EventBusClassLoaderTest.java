package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.ref.Reference;
import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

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
        Map<String, byte[]> definitions = new HashMap<>();
        for (Class<?> fixture : fixtures) {
            String name = fixture.getName();
            try (var input = fixture.getResourceAsStream("/" + name.replace('.', '/') + ".class")) {
                assertNotNull(input, "Missing bytecode for class-loader fixture " + name);
                definitions.put(name, input.readAllBytes());
            }
        }
        return new ClassLoader(EventBusClassLoaderTest.class.getClassLoader()) {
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
}
