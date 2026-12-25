package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.invoke.CallSite;
import java.lang.invoke.LambdaMetafactory;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandleProxies;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Registration through JDK proxies, lambdas, method references and method handle adapters. */
@Tag("unit")
public class EventBusInterfaceAdapterTest extends ProxySubscriberFixtures {

    // JDK proxies

    @ParameterizedTest
    @ValueSource(classes = { TextSubscriber.class, TextListener.class, CompositeSubscriber.class })
    void register_whenProxyImplementsGenericCallback_usesOnlySpecializedHandler(Class<?> contract) {
        final List<Object> events = new ArrayList<>();
        assertSpecializedDelivery(recordingProxy(events, Runnable.class, contract), events);
    }

    @ParameterizedTest(name = "raw parent {0}")
    @ValueSource(classes = { Subscriber.class, GenericListener.class })
    void register_whenProxyListsRawSuperinterfaceBeforeSpecializedSubinterface_preservesSpecialization(Class<?> parent) {
        List<Object> events = new ArrayList<>();
        Class<?> specialized = parent == Subscriber.class ? TextSubscriber.class : TextListener.class;
        assertSpecializedDelivery(recordingProxy(events, parent, specialized), events);
    }

    @Test
    void register_whenProxyInheritsAnIndependentOverload_keepsBothChannels() {
        List<Object> events = new ArrayList<>();
        Object proxy = recordingProxy(events, NumberCallback.class, CompositeSubscriber.class);

        EventBus bus = EventBus.create().register(proxy);
        bus.post("unqualified").post("numbers", "wrong").post("numbers", 1).post("text", "live");
        bus.register(proxy, "all").post("all", 2).post("all", "once");
        assertEquals(List.of(1, "live", 2, "once"), events);
    }

    // Generated callbacks

    @Test
    void register_whenPublicDefaultHasSameResolvedBound_dispatchesToHiddenLambda() {
        List<Integer> events = new ArrayList<>();
        HiddenNumberHandler<Integer> listener = events::add;
        EventBus.create().register(listener).post(1);
        assertEquals(List.of(1), events);
    }

    public interface DefaultOverload<T> {
        default void on(T value) {
            throw new AssertionError("This default is an independent overload");
        }
    }

    // The lambda implements on(Number). The inherited default still has its own on(Object) entry point.
    interface HiddenNumberHandler<T extends Number> extends DefaultOverload<Number> {
        @Subscribe
        void on(T value);
    }

    @ParameterizedTest
    @EnumSource(LambdaContract.class)
    void register_whenLambdaTargetsSpecializedOrCompositeContracts_usesOnlySpecializedHandler(LambdaContract contract) {
        List<Object> events = new ArrayList<>();
        Object listener = switch (contract) {
            case SUBSCRIBER -> (TextSubscriber) events::add;
            case LISTENER -> (TextListener) events::add;
            case COMPOSITE -> (CompositeSubscriber) events::add;
            case SUBSCRIBER_FIRST -> (StringSubscriber & TextCallback) events::add;
            case CALLBACK_FIRST -> (TextCallback & StringSubscriber) events::add;
        };
        assertSpecializedDelivery(listener, events);
    }

    @ParameterizedTest(name = "{0}, on({1}) bridged to on({2})")
    @MethodSource("lambdaBridgeSignatures")
    void register_whenAltMetafactoryLambdaEmitsBridgeStub_usesOnlySpecializedHandler(Class<?> contract, Class<?> primary, Class<?> bridge) throws Throwable {
        List<Object> events = new ArrayList<>();
        Object listener = altMetafactoryLambda(contract, MethodType.methodType(void.class, primary), MethodType.methodType(void.class, bridge), events);
        assertSpecializedDelivery(listener, events);
    }

    @ParameterizedTest
    @ValueSource(classes = { TextSubscriber.class, TextListener.class, CompositeSubscriber.class })
    void register_whenMethodHandleProxyImplementsGenericCallback_usesOnlySpecializedHandler(Class<?> contract) throws Throwable {
        List<Object> events = new ArrayList<>();
        MethodHandle add = MethodHandles.lookup().findVirtual(List.class, "add", MethodType.methodType(boolean.class, Object.class)).bindTo(events);
        Object listener = MethodHandleProxies.asInterfaceInstance(contract, add);

        assertSpecializedDelivery(listener, events);
    }

    @Test
    void register_whenLambdaFunctionalInterfaceDeclaresDefaultHandler_preservesDefaultAndFunctionalContracts() {
        List<String> events = new ArrayList<>();
        DefaultHandler listener = events::add;

        EventBus bus = EventBus.create().register(listener);
        assertTrue(bus.subscribers("base", Integer.class).isEmpty());
        bus.post("direct").post("base", 1).post("ping", 2).post(3);
        assertEquals(List.of("direct", "ping:2"), events);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("conflictingAdapters")
    void register_whenAdapterInheritsConflictingSpecializations_rejectsRegistration(ConflictingListener listener) {
        EventBus bus = EventBus.create();
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> bus.register(listener));
        assertTrue(error.getMessage().contains("Conflicting @Subscribe"), error.getMessage());
        assertEquals(0, bus.countOfSubscribers());
    }

    // Generated classes list a generic interface without its type arguments. The callback retains its fixed type.

    @ParameterizedTest
    @EnumSource(TextAdapter.class)
    void register_whenGenericCompositeExtendsTextCallback_deliversOnlyOnTextChannel(TextAdapter adapter) {
        List<Object> events = new ArrayList<>();
        Object listener = switch (adapter) {
            case LAMBDA -> (TaggedCompositeSubscriber<Integer>) events::add;
            case ANONYMOUS_CLASS -> new TaggedCompositeSubscriber<Integer>() {
                @Override
                public void on(String event) {
                    events.add(event);
                }
            };
            case PROXY -> recordingProxy(events, TaggedCompositeSubscriber.class);
        };

        EventBus bus = EventBus.create().register(listener).post("ignored").post("text", 42).post("text", "accepted");
        assertEquals(List.of("accepted"), events);
        assertFalse(bus.hasSubscribers(String.class));
    }

    @ParameterizedTest
    @EnumSource(BatchAdapter.class)
    void register_whenGenericCompositeExtendsBatchCallback_deliversOnlyOnTextChannel(BatchAdapter adapter) {
        List<Object> events = new ArrayList<>();
        Object listener = switch (adapter) {
            case LAMBDA -> (TaggedBatchSubscriber<Integer>) events::add;
            case PROXY -> recordingProxy(events, TaggedBatchSubscriber.class);
        };

        EventBus.create().register(listener).post(List.of("ignored")).post("text", List.of("accepted"));
        assertEquals(List.of(List.of("accepted")), events);
    }

    public interface TextSubscriber extends Subscriber<String> {
        @Override
        @Subscribe(eventId = "text")
        void on(String event);
    }

    public interface TextListener extends GenericListener<String> {
        @Override
        @Subscribe(eventId = "text")
        void on(String event);
    }

    // Both abstract declarations describe a single callback. Neither interface declares a bridge.
    public interface CompositeSubscriber extends Subscriber<String>, TextCallback {
    }

    public interface ConflictingListener extends GenericListener<String>, TextCallback {
    }

    interface DefaultBase {
        @Subscribe(eventId = "base")
        default void onPing(Integer event) {
            throw new AssertionError("Should be overridden by DefaultHandler");
        }
    }

    interface DefaultHandler extends Subscriber<String>, DefaultBase {
        @Override
        @Subscribe(eventId = "ping")
        default void onPing(Integer event) {
            on("ping:" + event);
        }
    }

    interface NumberCallback {
        @Subscribe(eventId = "numbers")
        void on(Number event);

        // This helper has the same erased signature as Subscriber.on but is never inherited.
        static void on(Object event) {
        }
    }

    private enum LambdaContract {
        SUBSCRIBER, LISTENER, COMPOSITE, SUBSCRIBER_FIRST, CALLBACK_FIRST
    }

    private enum TextAdapter {
        LAMBDA, ANONYMOUS_CLASS, PROXY
    }

    private enum BatchAdapter {
        LAMBDA, PROXY
    }

    // ECJ emits on(String) with an on(Object) bridge. The opposite order exercises an erased primary stub.
    private static Stream<Arguments> lambdaBridgeSignatures() {
        return Stream.of(TextSubscriber.class, TextListener.class, CompositeSubscriber.class)
                .flatMap(contract -> Stream.of(Arguments.of(contract, String.class, Object.class), Arguments.of(contract, Object.class, String.class)));
    }

    private static Stream<Named<ConflictingListener>> conflictingAdapters() {
        ConflictingListener jdkProxy = (ConflictingListener) Proxy.newProxyInstance(EventBusInterfaceAdapterTest.class.getClassLoader(),
                new Class<?>[] { ConflictingListener.class }, (obj, method, args) -> null);
        ConflictingListener lambda = event -> {
        };
        MethodHandle noop = MethodHandles.empty(MethodType.methodType(void.class, String.class));
        ConflictingListener methodHandleProxy = MethodHandleProxies.asInterfaceInstance(ConflictingListener.class, noop);
        return Stream.of(Named.of("JDK proxy", jdkProxy), Named.of("lambda", lambda), Named.of("method handle proxy", methodHandleProxy));
    }

    private static void assertSpecializedDelivery(Object listener, List<Object> events) {
        EventBus bus = EventBus.create().register(listener);
        assertTrue(bus.subscribers(String.class).isEmpty());
        assertTrue(bus.subscribers("parent", String.class).isEmpty());
        bus.post("ignored").post("parent", "ignored").post("text", 3).post("text", "first");
        bus.register(listener, "override").post("override", "second");
        assertEquals(List.of("first", "second"), events);
    }

    private static Object altMetafactoryLambda(Class<?> contract, MethodType samMethodType, MethodType bridgeMethodType, List<Object> events) throws Throwable {
        MethodHandles.Lookup lookup = MethodHandles.lookup();
        MethodHandle target = lookup.findVirtual(List.class, "add", MethodType.methodType(boolean.class, Object.class));
        CallSite site = LambdaMetafactory.altMetafactory(lookup, "on", MethodType.methodType(contract, List.class), samMethodType, target,
                MethodType.methodType(void.class, String.class), LambdaMetafactory.FLAG_BRIDGES, 1, bridgeMethodType);
        return site.getTarget().invoke(events);
    }
}
