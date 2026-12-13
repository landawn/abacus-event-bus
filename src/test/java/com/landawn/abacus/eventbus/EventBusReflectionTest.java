package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertEquals;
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

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.TestBase;

@Tag("unit")
public class EventBusReflectionTest extends TestBase {

    public interface TextSubscriber extends Subscriber<String> {
        @Override
        @Subscribe(eventId = "text")
        void on(String event);
    }

    public interface GenericListener<T> {
        @Subscribe(eventId = "parent")
        void on(T event);
    }

    public interface TextListener extends GenericListener<String> {
        @Override
        @Subscribe(eventId = "text")
        void on(String event);
    }

    public interface TextCallback {
        @Subscribe(eventId = "text")
        void on(String event);
    }

    // Both abstract declarations describe a single callback. Neither interface declares a bridge.
    public interface CompositeSubscriber extends Subscriber<String>, TextCallback {
    }

    public interface ConflictingListener extends GenericListener<String>, TextCallback {
    }

    interface StringSubscriber extends Subscriber<String> {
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

    @Test
    void register_whenProxyInheritsConflictingSpecializations_rejectsRegistration() {
        Object proxy = Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] { ConflictingListener.class }, (obj, method, args) -> null);
        EventBus bus = EventBus.create();

        assertThrows(IllegalArgumentException.class, () -> bus.register(proxy));
        assertEquals(0, bus.countOfSubscribers());
    }

    @ParameterizedTest
    @ValueSource(classes = { TextSubscriber.class, TextListener.class, CompositeSubscriber.class })
    void register_whenProxyImplementsGenericCallback_usesOnlySpecializedHandler(Class<?> contract) {
        final List<Object> events = new ArrayList<>();
        final Object proxy = recordingProxy(events, Runnable.class, contract);

        final EventBus bus = EventBus.create().register(proxy);
        assertTrue(bus.subscribers(String.class).isEmpty());
        assertTrue(bus.subscribers("parent", String.class).isEmpty());
        bus.post("text", 3).post("text", "first");
        bus.register(proxy, "override").post("override", "second");
        assertEquals(List.of("first", "second"), events);
    }

    @Test
    void register_whenProxyListsRawSuperinterfaceBeforeSpecializedSubinterface_preservesSpecialization() {
        List<Object> events = new ArrayList<>();
        Object subscriberProxy = recordingProxy(events, Subscriber.class, TextSubscriber.class);
        Object genericProxy = recordingProxy(events, GenericListener.class, TextListener.class);

        for (Object proxy : List.of(subscriberProxy, genericProxy)) {
            events.clear();
            EventBus bus = EventBus.create().register(proxy);
            assertTrue(bus.subscribers(String.class).isEmpty());
            assertTrue(bus.subscribers("parent", String.class).isEmpty());
            bus.post("ignored").post("parent", "ignored").post("text", 3).post("text", "first");
            bus.register(proxy, "override").post("override", "second");
            assertEquals(List.of("first", "second"), events);
        }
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

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void register_whenUnannotatedProxyInterfaceSharesErasure_keepsBothChannelsInEitherOrder(boolean genericFirst) {
        List<Object> events = new ArrayList<>();
        Object proxy = genericFirst ? recordingProxy(events, UnannotatedText.class, ObjectCallback.class, TextCallback.class)
                : recordingProxy(events, ObjectCallback.class, UnannotatedText.class, TextCallback.class);
        EventBus.create().register(proxy).post("object", 42).post("text", "text");
        assertEquals(List.of(42, "text"), events);
    }

    interface ObjectCallback {
        @Subscribe(eventId = "object")
        void on(Object event);
    }

    interface Unannotated<T> {
        void on(T event);
    }

    interface UnannotatedText extends Unannotated<String> {
    }

    @Test
    void register_whenProxyInheritsRawIntermediateInterface_keepsBothOverloads() {
        List<Object> events = new ArrayList<>();
        Object proxy = recordingProxy(events, RawListener.class);
        EventBus.create().register(proxy).post("parent", "first").post("parent", 1).post("child", "second");
        assertEquals(List.of("first", "second"), events);
    }

    interface Intermediate<T> extends GenericListener<String> {
    }

    @SuppressWarnings("rawtypes")
    interface RawListener extends Intermediate {
        @Subscribe(eventId = "child")
        void on(String event);
    }

    @Test
    void register_whenGenericArraysDifferOnlyInWildcardBounds_keepsBothProxyOverloads() {
        List<Object> events = new ArrayList<>();
        Object proxy = recordingProxy(events, UpperBoundArrays.class, LowerBoundArrays.class);
        List<?>[] upper = { List.of(1) };
        List<?>[] lower = { List.of(2) };
        EventBus.create().register(proxy).post("parent", upper).post("lower", lower);
        assertEquals(List.of(upper, lower), events);
    }

    interface UpperBoundArrays extends GenericListener<List<? extends Number>[]> {
    }

    interface LowerBoundArrays {
        @Subscribe(eventId = "lower")
        void on(List<? super Number>[] event);
    }

    @Test
    void register_whenProxyOverloadsShareRawType_keepsDistinctGenericSignatures() {
        List<Object> events = new ArrayList<>();
        Object proxy = recordingProxy(events, StringLists.class, IntegerLists.class);
        EventBus.create().register(proxy).post("parent", List.of("one")).post("ints", List.of(2));
        assertEquals(List.of(List.of("one"), List.of(2)), events);
    }

    interface ListListener<T> extends GenericListener<List<T>> {
    }

    interface StringLists extends ListListener<String> {
    }

    interface IntegerLists {
        @Subscribe(eventId = "ints")
        void on(List<Integer> event);
    }

    @ParameterizedTest
    @ValueSource(classes = { DirectIntegerLists.class, BoundedListMethod.class, BoundedListInterface.class })
    void register_whenOneProxyMethodHasConflictingAnnotations_rejectsEitherOrder(Class<?> other) {
        for (boolean reversed : new boolean[] { false, true }) {
            EventBus bus = EventBus.create();
            Object proxy = reversed ? recordingProxy(new ArrayList<>(), other, ParameterizedLists.class)
                    : recordingProxy(new ArrayList<>(), ParameterizedLists.class, other);
            IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> bus.register(proxy));
            assertTrue(error.getMessage().contains("Conflicting @Subscribe"));
            assertEquals(0, bus.countOfSubscribers());
        }
    }

    @ParameterizedTest
    @ValueSource(classes = { DirectIntegerLists.class, BoundedListMethod.class, BoundedListInterface.class })
    void register_whenOneProxyMethodHasMatchingAnnotations_deliversOnceInEitherOrder(Class<?> other) {
        for (boolean reversed : new boolean[] { false, true }) {
            List<Object> events = new ArrayList<>();
            Object proxy = reversed ? recordingProxy(events, other, DirectStringLists.class) : recordingProxy(events, DirectStringLists.class, other);
            EventBus bus = EventBus.create().register(proxy);
            bus.post(List.of("first")).post("ignored");
            bus.register(proxy, "all").post("all", List.of(2));
            assertEquals(List.of(List.of("first"), List.of(2)), events);
        }
    }

    @Test
    void register_whenSharedProxyMethodAlsoImplementsSpecializedSubscriber_deliversOnce() {
        // Only on(List<String>) matches Subscriber<T>, but both direct declarations call on(List).
        for (boolean reversed : new boolean[] { false, true }) {
            List<Object> events = new ArrayList<>();
            Object proxy = reversed ? recordingProxy(events, DirectIntegerLists.class, DirectStringLists.class, ListSubscriber.class)
                    : recordingProxy(events, ListSubscriber.class, DirectStringLists.class, DirectIntegerLists.class);
            EventBus.create().register(proxy).post(List.of("once"));
            assertEquals(List.of(List.of("once")), events);
        }
    }

    @Test
    void register_whenUnannotatedBoundedMethodSharesOneProxyStub_keepsIndependentOverloads() {
        List<Object> events = new ArrayList<>();
        Object proxy = recordingProxy(events, UnannotatedBoundedMethod.class, StringLists.class, IntegerLists.class);
        EventBus.create().register(proxy).post("parent", List.of("one")).post("ints", List.of(2));
        assertEquals(List.of(List.of("one"), List.of(2)), events);
    }

    interface DirectStringLists {
        @Subscribe
        void on(List<String> event);
    }

    interface DirectIntegerLists {
        @Subscribe
        void on(List<Integer> event);
    }

    interface BoundedListMethod {
        @Subscribe
        @SuppressWarnings("rawtypes")
        <T extends List> void on(T event);
    }

    @SuppressWarnings("rawtypes")
    interface BoundedListInterface<T extends List> {
        @Subscribe
        void on(T event);
    }

    interface UnannotatedBoundedMethod {
        @SuppressWarnings("rawtypes")
        <T extends List> void on(T event);
    }

    @Test
    void register_whenProxyOverloadsHaveMatchingTypeArguments_detectsConflict() {
        EventBus bus = EventBus.create();
        Object proxy = recordingProxy(new ArrayList<>(), IntegerLists.class, GenericIntegerLists.class);
        assertThrows(IllegalArgumentException.class, () -> bus.register(proxy));
        assertEquals(0, bus.countOfSubscribers());
    }

    interface GenericIntegerLists extends ListListener<Integer> {
    }

    @Test
    void register_whenProxyOverridesGenericMethodByErasure_followsItsOwnBridge() {
        List<Object> events = new ArrayList<>();
        Object proxy = recordingProxy(events, UnannotatedText.class, RawListOverride.class);
        EventBus bus = EventBus.create().register(proxy);
        assertTrue(bus.subscribers("parent", List.class).isEmpty());
        bus.post("lists", List.of("once"));
        assertEquals(List.of(List.of("once")), events);
    }

    interface RawListOverride extends GenericListener<List<String>> {
        @Override
        @SuppressWarnings("rawtypes")
        @Subscribe(eventId = "lists")
        void on(List event);
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void register_whenRawAndParameterizedProxyCallbacksDisagree_rejectsBothOrders(boolean rawFirst) {
        EventBus bus = EventBus.create();
        Object proxy = rawFirst ? recordingProxy(new ArrayList<>(), RawLists.class, IntegerLists.class)
                : recordingProxy(new ArrayList<>(), IntegerLists.class, RawLists.class);
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> bus.register(proxy));
        assertTrue(error.getMessage().contains("Conflicting @Subscribe"));
        assertEquals(0, bus.countOfSubscribers());
    }

    @Test
    void register_whenRawAndParameterizedProxyCallbacksAgree_deliversOnce() {
        List<Object> events = new ArrayList<>();
        Object proxy = recordingProxy(events, RawLists.class, ParameterizedLists.class);
        EventBus.create().register(proxy).post("lists", List.of("once"));
        assertEquals(List.of(List.of("once")), events);
    }

    @Test
    void register_whenProxyBindsSubscriberToRawList_usesParameterizedSiblingOnce() {
        List<Object> events = new ArrayList<>();
        Object proxy = recordingProxy(events, RawListSubscriber.class, ParameterizedLists.class);
        EventBus bus = EventBus.create().register(proxy);
        assertTrue(bus.subscribers(List.class).isEmpty());
        bus.post("lists", List.of("once"));
        assertEquals(List.of(List.of("once")), events);
    }

    @Test
    void register_whenProxyInheritsRawAndParameterizedArrayCallbacks_detectsConflict() {
        Object proxy = recordingProxy(new ArrayList<>(), UpperBoundArrays.class, RawListArrays.class);
        assertThrows(IllegalArgumentException.class, () -> EventBus.create().register(proxy));
    }

    @Test
    void register_whenProxyInheritsRawOnFromSibling_omitsImplicitContract() {
        List<Object> events = new ArrayList<>();
        Object proxy = recordingProxy(events, CompositeListSubscriber.class);
        EventBus bus = EventBus.create().register(proxy);
        assertTrue(bus.subscribers(List.class).isEmpty());
        bus.post(List.of("ignored")).post("lists", List.of("once"));
        assertEquals(List.of(List.of("once")), events);
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void register_whenSeparateProxyInterfaceDeclaresRawOn_omitsImplicitContractInBothOrders(boolean rawFirst) {
        List<Object> events = new ArrayList<>();
        Object proxy = rawFirst ? recordingProxy(events, RawLists.class, ListSubscriber.class) : recordingProxy(events, ListSubscriber.class, RawLists.class);
        EventBus bus = EventBus.create().register(proxy);
        assertTrue(bus.subscribers(List.class).isEmpty());
        bus.register(proxy, "all").post("all", List.of("once"));
        assertEquals(List.of(List.of("once")), events);
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void register_whenProxyOverridesOneGenericParentWithRawAndParameterizedMethods_inheritsOnce(boolean rawFirst) {
        List<Object> events = new ArrayList<>();
        Object proxy = rawFirst ? recordingProxy(events, RawOverride.class, ParameterizedOverride.class)
                : recordingProxy(events, ParameterizedOverride.class, RawOverride.class);
        EventBus.create().register(proxy).post("parent", "ignored").post("parent", List.of("once"));
        assertEquals(List.of(List.of("once")), events);
    }

    interface RawLists {
        @SuppressWarnings("rawtypes")
        @Subscribe(eventId = "lists")
        void on(List event);
    }

    interface ParameterizedLists {
        @Subscribe(eventId = "lists")
        void on(List<String> event);
    }

    interface ListSubscriber extends Subscriber<List<String>> {
    }

    @SuppressWarnings("rawtypes")
    interface RawListSubscriber extends Subscriber<List> {
    }

    interface RawListArrays {
        @SuppressWarnings("rawtypes")
        @Subscribe(eventId = "arrays")
        void on(List[] event);
    }

    interface CompositeListSubscriber extends Subscriber<List<String>>, RawLists {
    }

    interface RawOverride extends GenericListener<List<String>> {
        @Override
        @SuppressWarnings("rawtypes")
        void on(List event);
    }

    interface ParameterizedOverride extends GenericListener<List<String>> {
        @Override
        void on(List<String> event);
    }

    @ParameterizedTest
    @ValueSource(classes = { DirectIntegerLists.class, BoundedListMethod.class, BoundedListInterface.class })
    void register_whenUnannotatedBridgeTargetSharesMatchingCallback_invokesListMethodOnce(Class<?> sibling) {
        for (boolean reversed : new boolean[] { false, true }) {
            Class<?>[] contracts = reversed ? new Class<?>[] { sibling, StringListOverride.class } : new Class<?>[] { StringListOverride.class, sibling };
            List<Class<?>> parameters = new ArrayList<>();
            List<Object> events = new ArrayList<>();
            Object proxy = Proxy.newProxyInstance(getClass().getClassLoader(), contracts, (listener, method, args) -> {
                if (method.getDeclaringClass() == Object.class) {
                    return method.invoke(this, args);
                }
                parameters.add(method.getParameterTypes()[0]);
                events.add(args[0]);
                return null;
            });

            EventBus bus = EventBus.create().register(proxy);
            bus.post("ignored").post(List.of("first"));
            bus.register(proxy, "all").post("all", List.of(2));
            assertEquals(List.of(List.of("first"), List.of(2)), events);
            assertEquals(List.of(List.class, List.class), parameters);
        }
    }

    @ParameterizedTest
    @ValueSource(classes = { DirectIntegerLists.class, BoundedListMethod.class, BoundedListInterface.class })
    void register_whenUnannotatedBridgeTargetSharesConflictingCallback_rejectsEitherOrder(Class<?> sibling) {
        for (boolean reversed : new boolean[] { false, true }) {
            EventBus bus = EventBus.create();
            Object proxy = reversed ? recordingProxy(new ArrayList<>(), sibling, ParameterizedOverride.class)
                    : recordingProxy(new ArrayList<>(), ParameterizedOverride.class, sibling);
            IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> bus.register(proxy));
            assertTrue(error.getMessage().contains("Conflicting @Subscribe"));
            assertEquals(0, bus.countOfSubscribers());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void register_whenUnannotatedSubscriberOverrideSharesAnnotatedMethod_omitsImplicitContract(boolean reversed) {
        List<Object> events = new ArrayList<>();
        Object proxy = reversed ? recordingProxy(events, IntegerLists.class, OverridingListSubscriber.class)
                : recordingProxy(events, OverridingListSubscriber.class, IntegerLists.class);
        EventBus bus = EventBus.create().register(proxy);
        assertTrue(bus.subscribers(List.class).isEmpty());
        bus.post(List.of("ignored")).post("ints", List.of(1));
        bus.register(proxy, "all").post("all", List.of(2));
        assertEquals(List.of(List.of(1), List.of(2)), events);
    }

    interface UnqualifiedListener<T> {
        @Subscribe
        void on(T event);
    }

    interface StringListOverride extends UnqualifiedListener<List<String>> {
        @Override
        void on(List<String> event);
    }

    interface OverridingListSubscriber extends ListSubscriber {
        @Override
        void on(List<String> event);
    }

    public static class OptionalElement {
    }

    public static class CollectionListener<T> {
        public int lists;
        public int values;

        @Subscribe
        public void onList(List<OptionalElement> list) {
            lists++;
        }

        @Subscribe
        public void onValue(T value) {
            values++;
        }
    }

    public static class IntegerListener extends CollectionListener<Integer> {
    }

    @Test
    void register_whenGenericElementClassIsMissing_routesByRawClassAndPreservesOtherBindings() throws Exception {
        final ClassLoader loader = EventBusClassLoaderTest.fixtureLoader(OptionalElement.class, EventBusReflectionTest.class, CollectionListener.class,
                IntegerListener.class);
        final Class<?> type = loader.loadClass(IntegerListener.class.getName());
        final Object listener = type.getConstructor().newInstance();
        assertThrows(TypeNotPresentException.class, type.getMethod("onList", List.class)::getGenericParameterTypes);

        EventBus.create().register(listener).post(List.of()).post(42).post("ignored");
        assertEquals(1, type.getField("lists").getInt(listener));
        assertEquals(1, type.getField("values").getInt(listener));
    }

    @ParameterizedTest
    @ValueSource(classes = { TextSubscriber.class, TextListener.class, CompositeSubscriber.class })
    void register_whenAltMetafactoryLambdaEmitsBridgeStub_usesOnlySpecializedHandler(Class<?> contract) throws Throwable {
        MethodType stringType = MethodType.methodType(void.class, String.class);
        MethodType objectType = MethodType.methodType(void.class, Object.class);
        // Test both stub orders: ECJ emits sam=(String)V with bridge=(Object)V (on JDK 21 without ACC_BRIDGE),
        // while the reverse exercises an erased primary stub with a narrower alt bridge.
        for (boolean objectPrimary : new boolean[] { false, true }) {
            List<Object> events = new ArrayList<>();
            Object listener = altMetafactoryLambda(contract, objectPrimary ? objectType : stringType, objectPrimary ? stringType : objectType, events);

            EventBus bus = EventBus.create().register(listener);
            assertTrue(bus.subscribers(String.class).isEmpty());
            assertTrue(bus.subscribers("parent", String.class).isEmpty());
            bus.post("ignored").post("parent", "ignored").post("text", 3).post("text", "first");
            bus.register(listener, "override").post("override", "second");
            assertEquals(List.of("first", "second"), events);
        }
    }

    @Test
    void register_whenLambdaTargetsSpecializedOrCompositeContracts_usesOnlySpecializedHandler() {
        List<Object> events = new ArrayList<>();
        TextSubscriber textSubscriber = events::add;
        TextListener textListener = events::add;
        CompositeSubscriber composite = events::add;
        Object intersectionLeft = (StringSubscriber & TextCallback) events::add;
        Object intersectionRight = (TextCallback & StringSubscriber) events::add;

        for (Object listener : List.of(textSubscriber, textListener, composite, intersectionLeft, intersectionRight)) {
            events.clear();
            EventBus bus = EventBus.create().register(listener);
            assertTrue(bus.subscribers(String.class).isEmpty());
            assertTrue(bus.subscribers("parent", String.class).isEmpty());
            bus.post("ignored").post("parent", "ignored").post("text", 3).post("text", "first");
            bus.register(listener, "override").post("override", "second");
            assertEquals(List.of("first", "second"), events);
        }
    }

    @Test
    void register_whenLambdaOrMethodHandleProxyInheritsConflictingSpecializations_rejectsRegistration() throws Throwable {
        ConflictingListener lambda = event -> {
        };
        MethodHandle noop = MethodHandles.empty(MethodType.methodType(void.class, String.class));
        ConflictingListener mhProxy = MethodHandleProxies.asInterfaceInstance(ConflictingListener.class, noop);

        for (Object listener : List.of(lambda, mhProxy)) {
            EventBus bus = EventBus.create();
            IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> bus.register(listener));
            assertTrue(error.getMessage().contains("Conflicting @Subscribe"));
            assertEquals(0, bus.countOfSubscribers());
        }
    }

    @ParameterizedTest
    @ValueSource(classes = { TextSubscriber.class, TextListener.class, CompositeSubscriber.class })
    void register_whenMethodHandleProxyImplementsGenericCallback_usesOnlySpecializedHandler(Class<?> contract) throws Throwable {
        List<Object> events = new ArrayList<>();
        MethodHandle add = MethodHandles.lookup().findVirtual(List.class, "add", MethodType.methodType(boolean.class, Object.class)).bindTo(events);
        Object listener = MethodHandleProxies.asInterfaceInstance(contract, add);

        EventBus bus = EventBus.create().register(listener);
        assertTrue(bus.subscribers(String.class).isEmpty());
        assertTrue(bus.subscribers("parent", String.class).isEmpty());
        bus.post("ignored").post("parent", "ignored").post("text", 3).post("text", "first");
        bus.register(listener, "override").post("override", "second");
        assertEquals(List.of("first", "second"), events);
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

    private static Object altMetafactoryLambda(Class<?> contract, MethodType samMethodType, MethodType bridgeMethodType, List<Object> events) throws Throwable {
        MethodHandles.Lookup lookup = MethodHandles.lookup();
        MethodHandle target = lookup.findVirtual(List.class, "add", MethodType.methodType(boolean.class, Object.class));
        CallSite site = LambdaMetafactory.altMetafactory(lookup, "on", MethodType.methodType(contract, List.class), samMethodType, target,
                MethodType.methodType(void.class, String.class), LambdaMetafactory.FLAG_BRIDGES, 1, bridgeMethodType);
        return site.getTarget().invoke(events);
    }

    private Object recordingProxy(List<Object> events, Class<?>... contracts) {
        return Proxy.newProxyInstance(getClass().getClassLoader(), contracts, (listener, method, args) -> {
            if (method.getDeclaringClass() == Object.class) {
                return method.invoke(this, args);
            }
            events.add(args[0]);
            return null;
        });
    }
}
