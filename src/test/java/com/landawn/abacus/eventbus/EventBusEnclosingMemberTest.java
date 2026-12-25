package com.landawn.abacus.eventbus;

import static com.landawn.abacus.eventbus.FixtureClassLoader.fixtureDefinitions;
import static com.landawn.abacus.eventbus.FixtureClassLoader.fixtureLoader;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.eventbus.SubscriberFixtures.DisposableEvent;
import com.landawn.abacus.eventbus.SubscriberFixtures.EventRecorder;
import com.landawn.abacus.eventbus.SubscriberFixtures.OptionalElement;
import com.landawn.abacus.eventbus.SubscriberFixtures.OptionalInterface;

/** Registers local, anonymous and member listeners when their enclosing metadata is incomplete. */
@Tag("unit")
public class EventBusEnclosingMemberTest extends TestBase {

    // Enclosing classes and separate class loaders

    @ParameterizedTest(name = "inConstructor={0}")
    @ValueSource(booleans = { true, false })
    void register_whenOnlyListElementIsUnavailableInLocalListener_routesByList(boolean inConstructor) throws Exception {
        Class<?> local = (inConstructor ? new Factory().listener : Factory.create()).getClass();
        ClassLoader loader = fixtureLoader(OptionalElement.class, EventBusEnclosingMemberTest.class, Factory.class, local);
        Class<?> factory = loader.loadClass(Factory.class.getName());
        EventRecorder listener = (EventRecorder) (inConstructor ? factory.getField("listener").get(factory.getConstructor().newInstance())
                : factory.getMethod("create").invoke(null));

        EventBus.create().register(listener).post(1).post(List.of(2));

        assertEquals(List.of(List.of(2)), listener.received);
    }

    @Test
    void register_whenMemberClassAndOwnerUseDifferentLoaders_keepsBothListHandlers() throws Exception {
        // The owner still exists, but its InnerClasses entry refers to the parent loader's copy.
        ClassLoader loader = fixtureLoader(OptionalElement.class, Member.class, Child.class);
        EventRecorder listener = (EventRecorder) loader.loadClass(Child.class.getName()).getConstructor(EventBusEnclosingMemberTest.class).newInstance(this);

        EventBus.create().register(listener).post("first", 1).post("second", 2).post("first", List.of("a")).post("second", List.of("b"));

        assertEquals(List.of(List.of("a"), List.of("b")), listener.received);
    }

    @Test
    void register_whenDetachedGenericSuperclassLosesItsArgument_keepsIndependentHandler() throws Exception {
        ClassLoader loader = fixtureLoader(OptionalElement.class, GenericMember.class, Specialized.class);
        EventRecorder listener = (EventRecorder) loader.loadClass(Specialized.class.getName())
                .getConstructor(EventBusEnclosingMemberTest.class)
                .newInstance(this);

        EventBus.create().register(listener).post(1).post("text");

        assertEquals(List.of("text"), listener.received);
    }

    // Missing dependencies of an enclosing method or constructor

    /** An optional dependency passed as null need not be on the class path, although reflection resolves it for the enclosing member. */
    @ParameterizedTest(name = "{0}")
    @ValueSource(classes = { ConstructorService.class, MethodService.class })
    void register_whenEnclosingMemberMentionsMissingClass_deliversToIndependentStringHandler(Class<? extends OptionalService> service) throws Exception {
        EventRecorder listener = isolatedListener(DisposableEvent.class, service, true);

        EventBus.create().register(listener).post("accepted").post(1);

        assertEquals(List.of("accepted"), listener.received);
    }

    /** Erasing the lexical T to Number would accept AtomicInteger and consume the next valid event's interval. */
    @ParameterizedTest(name = "{0}")
    @ValueSource(classes = { BoundedMethodService.class, BoundedConstructorService.class, IndirectBoundService.class, NestedBoundService.class })
    void register_whenMissingEnclosingMemberHidesIntersection_failsBeforeRegistering(Class<? extends OptionalService> service) throws Exception {
        EventRecorder available = (EventRecorder) service.getConstructor().newInstance().listener;
        EventBus.create().register(available).post(new java.util.concurrent.atomic.AtomicInteger(1)).post(2);
        assertEquals(List.of(0), available.received);

        EventRecorder listener = isolatedListener(DisposableEvent.class, service, true);
        EventBus bus = EventBus.create();
        TypeNotPresentException failure = assertThrows(TypeNotPresentException.class, () -> bus.register(listener));
        assertEquals(DisposableEvent.class.getName(), failure.typeName());
        assertEquals(0, bus.countOfSubscribers());
    }

    // Handler bounds that may depend on an enclosing member

    /** The enclosing member mentions the same missing type as the handler, but supplies none of the handler's bounds. */
    @ParameterizedTest(name = "{0} accepts {1}")
    @MethodSource("erasedParameters")
    void register_whenEnclosingMemberSharesMissingTypeWithHandler_usesErasedParameter(Class<? extends OptionalService> service, Object expected)
            throws Exception {
        EventRecorder listener = isolatedListener(OptionalInterface.class, service, true);

        EventBus.create().register(listener).post("ignored").post(7).post(List.of("list"));

        assertEquals(List.of(expected), listener.received);
    }

    /** When the enclosing member fails on a different missing type, the handler's own List argument falls back to List. */
    @Test
    void register_whenEnclosingMemberHasDifferentMissingType_usesErasedParameter() throws Exception {
        EventRecorder listener = isolatedListener(Set.of(OptionalInterface.class, OptionalElement.class), DifferentMissingEnclosingService.class, false);

        EventBus.create().register(listener).post("ignored").post(7).post(List.of("list"));

        assertEquals(List.of(List.of("list")), listener.received);
    }

    @ParameterizedTest
    @MethodSource("unrecoverableParameters")
    void register_whenCapturedBoundCannotBeRuledOut_failsBeforeRegistering(Class<? extends OptionalService> service, boolean exposeBytecode) throws Exception {
        EventRecorder listener = isolatedListener(OptionalInterface.class, service, exposeBytecode);
        EventBus bus = EventBus.create();

        TypeNotPresentException failure = assertThrows(TypeNotPresentException.class, () -> bus.register(listener));
        assertEquals(OptionalInterface.class.getName(), failure.typeName());
        assertEquals(0, bus.countOfSubscribers());
    }

    public static class Factory {
        public final EventRecorder listener;

        public Factory() {
            listener = new EventRecorder() {
                @Subscribe
                public void on(List<OptionalElement> event) {
                    received.add(event);
                }
            };
        }

        public static EventRecorder create() {
            return new EventRecorder() {
                @Subscribe
                public void on(List<OptionalElement> event) {
                    received.add(event);
                }
            };
        }
    }

    public class Member extends EventRecorder {
        @Subscribe(eventId = "first")
        public void first(List<OptionalElement> event) {
            received.add(event);
        }

        @Subscribe(eventId = "second")
        public <T> void second(List<OptionalElement> event) {
            received.add(event);
        }
    }

    public class Child extends Member {
    }

    public class GenericMember<T> extends EventRecorder {
        @Subscribe
        public void on(String event) {
            received.add(event);
        }
    }

    public class Specialized extends GenericMember<OptionalElement> {
    }

    public abstract static class OptionalService {
        public Object listener;
    }

    public static class ConstructorService extends OptionalService {
        public ConstructorService() {
            this(null);
        }

        ConstructorService(DisposableEvent optional) {
            listener = new EventRecorder() {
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
            return new EventRecorder() {
                @Subscribe
                public void on(String event) {
                    received.add(event);
                }
            };
        }
    }

    public static class BoundedMethodService extends OptionalService {
        public BoundedMethodService() {
            listener = listener(null);
        }

        private static <T extends Number & Comparable<T>> Object listener(DisposableEvent optional) {
            return new EventRecorder() {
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
            listener = new EventRecorder() {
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
            return new EventRecorder() {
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
                    return new EventRecorder() {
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

    public static class ListService extends OptionalService {
        public ListService() {
            listener = listener(null);
        }

        private static Object listener(OptionalInterface optional) {
            return new EventRecorder() {
                @Subscribe
                public void on(List<OptionalInterface> event) {
                    received.add(event);
                }
            };
        }
    }

    public static class DifferentMissingEnclosingService extends OptionalService {
        public DifferentMissingEnclosingService() {
            listener = listener(null);
        }

        private static Object listener(OptionalInterface optional) {
            return new EventRecorder() {
                @Subscribe
                public void on(List<OptionalElement> event) {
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
                    return new EventRecorder() {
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
            return new EventRecorder() {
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
            return new EventRecorder() {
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
            class Local<U extends Number & OptionalInterface> extends EventRecorder {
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
                    return new EventRecorder() {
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

    public static class CapturedArrayService extends OptionalService {
        public CapturedArrayService() {
            listener = listener(null);
        }

        private static <T extends Number & Comparable<T>> Object listener(OptionalInterface optional) {
            return new EventRecorder() {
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
            return new EventRecorder() {
                @Subscribe
                public <U extends Number & Comparable<T>> void on(U event) {
                    received.add(event);
                }
            };
        }
    }

    /** A is declared on on() itself, so reifying List<A> never evaluates A's bound T or the enclosing method. */
    public static class ReachableIntersectionArgService extends OptionalService {
        public ReachableIntersectionArgService() {
            listener = listener(null);
        }

        private static <T extends Number & Comparable<T>> Object listener(OptionalInterface optional) {
            return new EventRecorder() {
                @Subscribe
                public <A extends T, U extends List<A> & OptionalInterface> void on(U event) {
                    received.add(event);
                }
            };
        }
    }

    private static EventRecorder isolatedListener(Class<?> unavailable, Class<? extends OptionalService> service, boolean exposeBytecode) throws Exception {
        List<Class<?>> fixtures = new ArrayList<>(List.of(EventBusEnclosingMemberTest.class, OptionalService.class, service));
        for (Class<?> type = service.getConstructor().newInstance().listener.getClass(); type != service; type = type.getEnclosingClass()) {
            fixtures.add(type);
        }
        ClassLoader loader = fixtureLoader(unavailable, exposeBytecode, fixtures.toArray(Class<?>[]::new));
        Object instance = loader.loadClass(service.getName()).getConstructor().newInstance();
        return (EventRecorder) instance.getClass().getField("listener").get(instance);
    }

    private static EventRecorder isolatedListener(Set<Class<?>> unavailable, Class<? extends OptionalService> service, boolean exposeBytecode)
            throws Exception {
        List<Class<?>> fixtures = new ArrayList<>(List.of(EventBusEnclosingMemberTest.class, OptionalService.class, service));
        for (Class<?> type = service.getConstructor().newInstance().listener.getClass(); type != service; type = type.getEnclosingClass()) {
            fixtures.add(type);
        }
        Map<String, byte[]> definitions = fixtureDefinitions(fixtures.toArray(Class<?>[]::new));
        Set<String> hidden = unavailable.stream().map(Class::getName).collect(Collectors.toSet());
        ClassLoader loader = new ClassLoader(EventBusEnclosingMemberTest.class.getClassLoader()) {
            @Override
            public InputStream getResourceAsStream(String resource) {
                return !exposeBytecode && resource.endsWith(".class") ? null : super.getResourceAsStream(resource);
            }

            @Override
            protected Class<?> loadClass(String requested, boolean resolve) throws ClassNotFoundException {
                if (hidden.contains(requested)) {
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
        Object instance = loader.loadClass(service.getName()).getConstructor().newInstance();
        return (EventRecorder) instance.getClass().getField("listener").get(instance);
    }

    private static Stream<Arguments> erasedParameters() {
        List<String> list = List.of("list");
        return Stream.of(Arguments.of(ListService.class, list), Arguments.of(NestedListService.class, list), Arguments.of(CapturedListService.class, list),
                Arguments.of(ReachableIntersectionArgService.class, list), Arguments.of(OwnBoundService.class, 7),
                Arguments.of(LocalClassBoundService.class, 7), Arguments.of(InnerMethodBoundService.class, 7));
    }

    private static Stream<Arguments> unrecoverableParameters() {
        return Stream.of(Arguments.argumentSet("array of a lost variable", CapturedArrayService.class, true),
                Arguments.argumentSet("Comparable depends on a lost variable", DependentBoundService.class, true),
                // Without the class file, List<OptionalInterface> cannot be distinguished from a captured variable.
                Arguments.argumentSet("missing class file for a List handler", ListService.class, false));
    }
}
