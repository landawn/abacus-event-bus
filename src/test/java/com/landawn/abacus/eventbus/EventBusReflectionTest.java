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
import java.util.Arrays;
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

    @Test
    void register_whenProxyOverridesGenericMethodArrayParameter_usesOnlySpecializedHandler() {
        List<Object> events = new ArrayList<>();
        Object proxy = recordingProxy(events, ConcreteArrayInterface.class);
        EventBus bus = EventBus.create().register(proxy);

        assertTrue(bus.subscribers("base", String[].class).isEmpty());
        String[] payload = { "ok" };
        bus.post("base", payload).post("child", payload);
        assertEquals(List.of((Object) payload), events);
    }

    interface GenericArrayInterface<A> {
        @Subscribe(eventId = "base")
        <B extends A> void on(B[] event);
    }

    interface ConcreteArrayInterface extends GenericArrayInterface<String> {
        @Override
        @Subscribe(eventId = "child")
        void on(String[] event);
    }

    @Test
    void register_whenProxyOrLambdaHasAlphaEquivalentGenericOverrides_deliversOnce() {
        List<Object> proxyEvents = new ArrayList<>();
        Object proxy = recordingProxy(proxyEvents, LeftAlphaList.class, RightAlphaList.class);
        EventBus.create().register(proxy).post("same", List.of("v"));
        assertEquals(List.of(List.of("v")), proxyEvents);

        List<Object> fBoundedEvents = new ArrayList<>();
        Object fProxy = recordingProxy(fBoundedEvents, LeftFBounded.class, RightFBounded.class);
        EventBus.create().register(fProxy).post("fbound", List.of("a"));
        assertEquals(List.of(List.of("a")), fBoundedEvents);
    }

    interface RootAlphaList {
        @Subscribe(eventId = "same")
        <T> void on(List<T> event);
    }

    interface LeftAlphaList extends RootAlphaList {
        @Override
        <U> void on(List<U> event);
    }

    interface RightAlphaList extends RootAlphaList {
        @Override
        <V> void on(List<V> event);
    }

    interface RootFBounded {
        @Subscribe(eventId = "fbound")
        <T extends Comparable<T>> void on(List<T> event);
    }

    interface LeftFBounded extends RootFBounded {
        @Override
        <U extends Comparable<U>> void on(List<U> event);
    }

    interface RightFBounded extends RootFBounded {
        @Override
        <V extends Comparable<V>> void on(List<V> event);
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void register_whenProxyHasIndirectRawSuperinterfaceBeforeSpecialized_preservesSpecializationInEitherOrder(boolean rawFirst) {
        List<Object> events = new ArrayList<>();
        Object proxy = rawFirst ? recordingProxy(events, IndirectRawSubscriber.class, StringSubscriber.class)
                : recordingProxy(events, StringSubscriber.class, IndirectRawSubscriber.class);

        EventBus bus = EventBus.create().register(proxy);
        bus.post(42).post("hello");
        assertEquals(List.of("hello"), events);
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void register_whenProxyHasMultiHopRawSuperinterfaceBeforeSpecialized_preservesSpecializationInEitherOrder(boolean rawFirst) {
        List<Object> events = new ArrayList<>();
        Object proxy = rawFirst ? recordingProxy(events, MultiHopRawSub.class, MultiHopStringSub.class)
                : recordingProxy(events, MultiHopStringSub.class, MultiHopRawSub.class);

        EventBus.create().register(proxy).post(42).post("hello");
        assertEquals(List.of("hello"), events);
    }

    interface TypedSubscriberMid<T> extends Subscriber<T> {
    }

    @SuppressWarnings("rawtypes")
    interface MultiHopRawSub extends TypedSubscriberMid {
    }

    interface MultiHopStringSub extends TypedSubscriberMid<String> {
    }

    interface PlainRunnableSub extends Subscriber<Runnable> {
    }

    interface IntersectionRunnableSub<T extends Runnable & CharSequence> extends Subscriber<T> {
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void register_whenProxyCombinesDifferentIntersectionBoundsOnSameInterface_rejectsInEitherOrder(boolean plainFirst) {
        Object proxy = plainFirst ? recordingProxy(new ArrayList<>(), PlainRunnableSub.class, IntersectionRunnableSub.class)
                : recordingProxy(new ArrayList<>(), IntersectionRunnableSub.class, PlainRunnableSub.class);

        assertThrows(IllegalArgumentException.class, () -> EventBus.create().register(proxy));
    }

    @SuppressWarnings("rawtypes")
    interface IndirectRawSubscriber extends Subscriber {
    }

    interface IntegerSubscriber extends Subscriber<Integer> {
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void register_whenProxyCombinesConflictingParameterizationsOfSameInterface_rejectsInEitherOrder(boolean stringFirst) {
        Object proxy = stringFirst ? recordingProxy(new ArrayList<>(), StringSubscriber.class, IntegerSubscriber.class)
                : recordingProxy(new ArrayList<>(), IntegerSubscriber.class, StringSubscriber.class);

        assertThrows(IllegalArgumentException.class, () -> EventBus.create().register(proxy));
    }

    interface IntGenericListener<T> {
        @Subscribe(eventId = "ints")
        void on(T event);
    }

    interface IntSpecializedListener extends IntGenericListener<Integer> {
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void register_whenProxySubscriberCollidesWithIncompatibleAnnotatedInterface_rejectsInEitherOrder(boolean subscriberFirst) {
        Object proxy = subscriberFirst ? recordingProxy(new ArrayList<>(), StringSubscriber.class, IntSpecializedListener.class)
                : recordingProxy(new ArrayList<>(), IntSpecializedListener.class, StringSubscriber.class);

        assertThrows(IllegalArgumentException.class, () -> EventBus.create().register(proxy));
    }

    public interface UnrelatedGeneric<X> {
    }

    public static class ListenerWithMissingSuperInterfaceTypeArg implements UnrelatedGeneric<OptionalElement> {
        public String received;

        @Subscribe
        public void on(String event) {
            received = event;
        }
    }

    @Test
    void register_whenUnrelatedSuperinterfaceReferencesMissingClass_registersCleanly() throws Exception {
        ClassLoader loader = EventBusClassLoaderTest.fixtureLoader(OptionalElement.class, EventBusReflectionTest.class, UnrelatedGeneric.class,
                ListenerWithMissingSuperInterfaceTypeArg.class);
        Class<?> type = loader.loadClass(ListenerWithMissingSuperInterfaceTypeArg.class.getName());
        Object listener = type.getConstructor().newInstance();
        assertThrows(TypeNotPresentException.class, type::getGenericInterfaces);

        EventBus.create().register(listener).post("delivered");
        assertEquals("delivered", type.getField("received").get(listener));
    }

    public static class TypedSubscriberWithMissingSibling implements Subscriber<String>, UnrelatedGeneric<OptionalElement> {
        public final List<String> received = new ArrayList<>();

        @Override
        public void on(String event) {
            received.add(event);
        }
    }

    public interface ProxySubscriberWithMissingSibling extends Subscriber<String>, UnrelatedGeneric<OptionalElement> {
    }

    public interface ProxyMidSubscriberWithMissingSibling extends MidSubscriber<String>, UnrelatedGeneric<OptionalElement> {
    }

    public interface PublicCharSeqBoundedSubscriberMid<T extends CharSequence> extends Subscriber<T> {
    }

    public interface PublicStringSubscriber extends Subscriber<String> {
    }

    public interface PublicMidCharSeqBounded<T extends CharSequence> extends MidSubscriber<T> {
    }

    public interface PublicMidStringSubscriber extends MidSubscriber<String> {
    }

    public interface MissingMarkerInterface extends UnrelatedGeneric<OptionalElement> {
    }

    @Test
    void register_whenSubscriberSharesClassWithMissingGenericInterface_preservesTypeOrFailsFast() throws Exception {
        ClassLoader concreteLoader = EventBusClassLoaderTest.fixtureLoader(OptionalElement.class, EventBusReflectionTest.class, UnrelatedGeneric.class,
                TypedSubscriberWithMissingSibling.class);
        Class<?> concreteType = concreteLoader.loadClass(TypedSubscriberWithMissingSibling.class.getName());
        Object concrete = concreteType.getConstructor().newInstance();
        assertThrows(TypeNotPresentException.class, concreteType::getGenericInterfaces);

        EventBus bus = EventBus.create().register(concrete);
        bus.post(42).post("hello");
        assertEquals(List.of("hello"), concreteType.getField("received").get(concrete));

        // When no concrete bridge target exists to recover E, fail fast instead of widening to Object.
        ClassLoader proxyLoader = EventBusClassLoaderTest.fixtureLoader(OptionalElement.class, EventBusReflectionTest.class, UnrelatedGeneric.class,
                ProxySubscriberWithMissingSibling.class);
        Class<?> proxyIface = proxyLoader.loadClass(ProxySubscriberWithMissingSibling.class.getName());
        Object proxy = Proxy.newProxyInstance(proxyLoader, new Class<?>[] { proxyIface }, (p, m, a) -> null);
        assertThrows(TypeNotPresentException.class, () -> EventBus.create().register(proxy, "id"));
    }

    @Test
    void register_whenProxyCombinesDegradedAndRawOrConcreteSubscribers_failsFastInEveryOrder() throws Exception {
        ClassLoader loader = EventBusClassLoaderTest.fixtureLoader(OptionalElement.class, EventBusReflectionTest.class, UnrelatedGeneric.class,
                MidSubscriber.class, ProxySubscriberWithMissingSibling.class, ProxyMidSubscriberWithMissingSibling.class,
                PublicCharSeqBoundedSubscriberMid.class, PublicStringSubscriber.class, PublicMidCharSeqBounded.class, PublicMidStringSubscriber.class,
                MissingMarkerInterface.class);
        Class<?> degradedDirect = loader.loadClass(ProxySubscriberWithMissingSibling.class.getName());
        Class<?> degradedMid = loader.loadClass(ProxyMidSubscriberWithMissingSibling.class.getName());
        Class<?> rawCharSeq = loader.loadClass(PublicCharSeqBoundedSubscriberMid.class.getName());
        Class<?> concreteString = loader.loadClass(PublicStringSubscriber.class.getName());
        Class<?> rawMidCharSeq = loader.loadClass(PublicMidCharSeqBounded.class.getName());
        Class<?> concreteMidString = loader.loadClass(PublicMidStringSubscriber.class.getName());
        Class<?> unrelatedMissing = loader.loadClass(MissingMarkerInterface.class.getName());

        // [Degraded, Raw] must fail fast in both orders rather than delivering StringBuilder via raw CharSequence.
        for (Class<?>[] pair : new Class<?>[][] { { degradedDirect, rawCharSeq }, { rawCharSeq, degradedDirect } }) {
            Object proxy = Proxy.newProxyInstance(loader, pair, (p, m, a) -> null);
            assertThrows(TypeNotPresentException.class, () -> EventBus.create().register(proxy));
            assertThrows(TypeNotPresentException.class, () -> EventBus.create().register(proxy, "id"));
        }

        // [Degraded, Raw, Concrete] must behave identically across all 6 permutations (direct and intermediate).
        for (Class<?>[] perm : permutations(degradedDirect, rawCharSeq, concreteString)) {
            Object proxy = Proxy.newProxyInstance(loader, perm, (p, m, a) -> null);
            assertThrows(TypeNotPresentException.class, () -> EventBus.create().register(proxy));
        }
        for (Class<?>[] perm : permutations(degradedMid, rawCharSeq, concreteString)) {
            Object proxy = Proxy.newProxyInstance(loader, perm, (p, m, a) -> null);
            assertThrows(TypeNotPresentException.class, () -> EventBus.create().register(proxy));
        }
        for (Class<?>[] perm : permutations(degradedMid, rawMidCharSeq, concreteMidString)) {
            Object proxy = Proxy.newProxyInstance(loader, perm, (p, m, a) -> null);
            assertThrows(TypeNotPresentException.class, () -> EventBus.create().register(proxy));
        }

        // An unrelated degraded marker interface must NOT affect a healthy Subscriber<String> in either order.
        for (Class<?>[] pair : new Class<?>[][] { { concreteString, unrelatedMissing }, { unrelatedMissing, concreteString } }) {
            List<Object> events = new ArrayList<>();
            Object proxy = Proxy.newProxyInstance(loader, pair, (p, m, a) -> {
                if (m.getDeclaringClass() == Object.class) {
                    return m.invoke(this, a);
                }
                events.add(a[0]);
                return null;
            });
            EventBus.create().register(proxy).post(42).post("ok");
            assertEquals(List.of("ok"), events);
        }
    }

    public interface MidSubscriber<T> extends Subscriber<T> {
    }

    public static class MultiHopSubscriberWithMissingSibling implements MidSubscriber<String>, UnrelatedGeneric<OptionalElement> {
        public final List<String> received = new ArrayList<>();

        @Override
        public void on(String event) {
            received.add(event);
        }
    }

    public interface DefaultGenericHandler<T> {
        @Subscribe
        default void on(T event) {
            received().add(event);
        }

        List<Object> received();
    }

    public static class InheritedDefaultWithMissingSibling implements DefaultGenericHandler<String>, UnrelatedGeneric<OptionalElement> {
        public final List<Object> received = new ArrayList<>();

        @Override
        public List<Object> received() {
            return received;
        }
    }

    public interface ConcreteDefaultStringSub extends DefaultGenericHandler<String> {
    }

    public static class NonGenericDefaultSubWithMissingSibling implements ConcreteDefaultStringSub, UnrelatedGeneric<OptionalElement> {
        public final List<Object> received = new ArrayList<>();

        @Override
        public List<Object> received() {
            return received;
        }
    }

    @Test
    void register_whenMultiHopSubscriberOrInheritedDefaultSharesMissingSibling_preservesTypeOrFailsFast() throws Exception {
        ClassLoader multiHopLoader = EventBusClassLoaderTest.fixtureLoader(OptionalElement.class, EventBusReflectionTest.class, UnrelatedGeneric.class,
                MidSubscriber.class, MultiHopSubscriberWithMissingSibling.class);
        Class<?> multiHopType = multiHopLoader.loadClass(MultiHopSubscriberWithMissingSibling.class.getName());
        Object multiHop = multiHopType.getConstructor().newInstance();
        assertThrows(TypeNotPresentException.class, multiHopType::getGenericInterfaces);

        EventBus.create().register(multiHop).post(42).post("hello");
        assertEquals(List.of("hello"), multiHopType.getField("received").get(multiHop));

        ClassLoader defaultLoader = EventBusClassLoaderTest.fixtureLoader(OptionalElement.class, EventBusReflectionTest.class, UnrelatedGeneric.class,
                DefaultGenericHandler.class, InheritedDefaultWithMissingSibling.class);
        Class<?> defaultType = defaultLoader.loadClass(InheritedDefaultWithMissingSibling.class.getName());
        Object inheritedDefault = defaultType.getConstructor().newInstance();
        assertThrows(TypeNotPresentException.class, defaultType::getGenericInterfaces);
        assertThrows(TypeNotPresentException.class, () -> EventBus.create().register(inheritedDefault));
        assertThrows(TypeNotPresentException.class, () -> EventBus.create().register(inheritedDefault, "id"));

        ClassLoader concreteSubLoader = EventBusClassLoaderTest.fixtureLoader(OptionalElement.class, EventBusReflectionTest.class, UnrelatedGeneric.class,
                DefaultGenericHandler.class, ConcreteDefaultStringSub.class, NonGenericDefaultSubWithMissingSibling.class);
        Class<?> concreteSubType = concreteSubLoader.loadClass(NonGenericDefaultSubWithMissingSibling.class.getName());
        Object concreteSub = concreteSubType.getConstructor().newInstance();
        assertThrows(TypeNotPresentException.class, concreteSubType::getGenericInterfaces);

        EventBus.create().register(concreteSub).post(42).post("hello");
        assertEquals(List.of("hello"), concreteSubType.getField("received").get(concreteSub));
    }

    interface NumberBoundedSubscriberMid<T extends Number> extends Subscriber<T> {
    }

    interface CharSeqBoundedSubscriberMid<T extends CharSequence> extends Subscriber<T> {
    }

    interface SerializableBoundedSubscriberMid<T extends java.io.Serializable> extends Subscriber<T> {
    }

    interface MultiHopBoundedMid<T> extends Subscriber<T> {
    }

    interface MultiHopCharSeqMid<T extends CharSequence> extends MultiHopBoundedMid<T> {
    }

    interface MultiHopSerializableMid<T extends java.io.Serializable> extends MultiHopBoundedMid<T> {
    }

    interface MultiHopStringMid extends MultiHopBoundedMid<String> {
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void register_whenProxyCombinesTwoRawSubscriberPaths_mergesOrderIndependently(boolean unboundedFirst) {
        List<Object> events = new ArrayList<>();
        Object proxy = unboundedFirst ? recordingProxy(events, MultiHopRawSub.class, NumberBoundedSubscriberMid.class)
                : recordingProxy(events, NumberBoundedSubscriberMid.class, MultiHopRawSub.class);

        EventBus.create().register(proxy).post("ignored").post(7);
        assertEquals(List.of(7), events);
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void register_whenProxyCombinesIncomparableRawSubscriberPaths_rejectsInEitherOrder(boolean numberFirst) {
        Object proxy = numberFirst ? recordingProxy(new ArrayList<>(), NumberBoundedSubscriberMid.class, CharSeqBoundedSubscriberMid.class)
                : recordingProxy(new ArrayList<>(), CharSeqBoundedSubscriberMid.class, NumberBoundedSubscriberMid.class);

        assertThrows(IllegalArgumentException.class, () -> EventBus.create().register(proxy));
    }

    @Test
    void register_whenProxyCombinesThreeCompatibleSubscriberInterfaces_succeedsInAllSixPermutations() {
        Class<?>[][] directPerms = permutations(CharSeqBoundedSubscriberMid.class, SerializableBoundedSubscriberMid.class, StringSubscriber.class);
        for (Class<?>[] contracts : directPerms) {
            List<Object> events = new ArrayList<>();
            Object proxy = recordingProxy(events, contracts);
            EventBus bus = EventBus.create().register(proxy);
            assertTrue(bus.hasSubscribers(String.class));
            assertFalse(bus.hasSubscribers(StringBuilder.class));
            assertFalse(bus.hasSubscribers(Integer.class));
            bus.post(42).post(new StringBuilder("sb")).post("ok");
            assertEquals(List.of("ok"), events);
        }

        Class<?>[][] multiHopPerms = permutations(MultiHopCharSeqMid.class, MultiHopSerializableMid.class, MultiHopStringMid.class);
        for (Class<?>[] contracts : multiHopPerms) {
            List<Object> events = new ArrayList<>();
            Object proxy = recordingProxy(events, contracts);
            EventBus bus = EventBus.create().register(proxy);
            bus.post(42).post(new StringBuilder("sb")).post("hop");
            assertEquals(List.of("hop"), events);
        }
    }

    @Test
    void register_whenProxyCombinesThreeIncompatibleSubscriberInterfaces_rejectsInAllSixPermutations() {
        Class<?>[][] perms = permutations(NumberBoundedSubscriberMid.class, CharSeqBoundedSubscriberMid.class, IntegerSubscriber.class);
        for (Class<?>[] contracts : perms) {
            Object proxy = recordingProxy(new ArrayList<>(), contracts);
            assertThrows(IllegalArgumentException.class, () -> EventBus.create().register(proxy));
        }
    }

    private static Class<?>[][] permutations(Class<?> a, Class<?> b, Class<?> c) {
        return new Class<?>[][] { { a, b, c }, { a, c, b }, { b, a, c }, { b, c, a }, { c, a, b }, { c, b, a } };
    }

    interface TwoParamHandler<E, M> {
        @Subscribe(eventId = "shared")
        void on(E event);
    }

    interface TwoParamInt extends TwoParamHandler<String, Integer> {
    }

    interface TwoParamLong extends TwoParamHandler<String, Long> {
    }

    interface MarkerInterface<X> {
    }

    interface StringSubWithIntMarker extends Subscriber<String>, MarkerInterface<Integer> {
    }

    interface LongMarker extends MarkerInterface<Long> {
    }

    @Test
    void register_whenProxyConflictsOnlyOnUnusedTypeParameters_registersCompatibleHandler() {
        List<Object> sharedEvents = new ArrayList<>();
        Object sharedProxy = recordingProxy(sharedEvents, TwoParamInt.class, TwoParamLong.class);
        EventBus.create().register(sharedProxy).post("shared", 42).post("shared", "ok");
        assertEquals(List.of("ok"), sharedEvents);

        List<Object> markerEvents = new ArrayList<>();
        Object markerProxy = recordingProxy(markerEvents, StringSubWithIntMarker.class, LongMarker.class);
        EventBus.create().register(markerProxy).post(42).post("marked");
        assertEquals(List.of("marked"), markerEvents);
    }

    @Test
    void register_whenNonProxyAnnotatedSubscriberRegisters_usesDirectSubscriberDispatch() throws Exception {
        class AnnotatedInternalSubscriber implements Subscriber<String> {
            final List<String> events = new ArrayList<>();

            @Override
            @Subscribe(sticky = true)
            public void on(String event) {
                events.add(event);
            }
        }

        EventBus bus = EventBus.create();
        bus.postSticky("replayed");
        AnnotatedInternalSubscriber subscriber = new AnnotatedInternalSubscriber();
        bus.register(subscriber).post("live");

        assertEquals(List.of("replayed", "live"), subscriber.events);
        var field = EventBus.class.getDeclaredField("classMetaSubMap");
        field.setAccessible(true);
        List<?> handlers = (List<?>) ((ClassValue<?>) field.get(null)).get(AnnotatedInternalSubscriber.class);
        EventBus.SubIdentifier prototype = (EventBus.SubIdentifier) handlers.getFirst();
        assertTrue(prototype.directSubscriber, "Non-proxy annotated Subscriber must dispatch directly without reflection");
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

    interface DirectNumberListener extends GenericListener<Number> {
    }

    interface TaggedNumberListener<X> extends DirectNumberListener {
    }

    interface DirectIntegerListener extends GenericListener<Integer> {
    }

    /** A proxy lists TaggedNumberListener without its type argument. That must not weaken Number to a mere raw bound. */
    @Test
    void register_whenProxyReachesNonGenericInterfaceThroughRawSibling_detectsConflictInEveryOrder() {
        // DirectNumberListener is already inherited. Listing it explicitly must not change the outcome.
        for (Class<?>[] contracts : List.of(new Class<?>[] { TaggedNumberListener.class, DirectIntegerListener.class },
                new Class<?>[] { DirectIntegerListener.class, TaggedNumberListener.class })) {
            EventBus bus = EventBus.create();
            assertThrows(IllegalArgumentException.class, () -> bus.register(recordingProxy(new ArrayList<>(), contracts)), Arrays.toString(contracts));
            assertEquals(0, bus.countOfSubscribers());
        }
        for (Class<?>[] contracts : permutations(DirectNumberListener.class, TaggedNumberListener.class, DirectIntegerListener.class)) {
            EventBus bus = EventBus.create();
            assertThrows(IllegalArgumentException.class, () -> bus.register(recordingProxy(new ArrayList<>(), contracts)), Arrays.toString(contracts));
        }
    }

    /** A generic contract can precede its own specialization or an independent specialized sibling. */
    @ParameterizedTest
    @ValueSource(classes = { MultiHopStringSub.class, StringSubscriber.class, TaggedCompositeSubscriber.class })
    void register_whenProxyCombinesTypedAndUnboundContracts_usesOnlyTextCallback(Class<?> specialization) {
        for (Class<?>[] contracts : permutations(TypedSubscriberMid.class, specialization, TextCallback.class)) {
            List<Object> events = new ArrayList<>();
            Object proxy = recordingProxy(events, contracts);
            EventBus bus = EventBus.create().register(proxy);
            assertFalse(bus.hasSubscribers(String.class), Arrays.toString(contracts));
            bus.post("ignored").post("text", "first").register(proxy, "all").post("all", "second");
            assertEquals(List.of("first", "second"), events, Arrays.toString(contracts));
        }
    }

    public interface TaggedCompositeSubscriber<X> extends Subscriber<String>, TextCallback {
    }

    public interface BatchCallback {
        @Subscribe(eventId = "text")
        void on(List<String> events);
    }

    public interface TaggedBatchSubscriber<X> extends BatchCallback, Subscriber<List<String>> {
    }

    public interface VariableBatchSubscriber<X> extends Subscriber<List<X>> {
    }

    @Test
    void register_whenProxyCombinesFixedAndVariableListElements_deliversOnceInEveryOrder() {
        for (Class<?>[] contracts : permutations(VariableBatchSubscriber.class, TaggedBatchSubscriber.class, BatchCallback.class)) {
            List<Object> events = new ArrayList<>();
            Object proxy = recordingProxy(events, contracts);
            EventBus bus = EventBus.create().register(proxy);
            assertFalse(bus.hasSubscribers(List.class), Arrays.toString(contracts));
            bus.post("text", List.of("first")).register(proxy, "all").post("all", List.of("second"));
            assertEquals(List.of(List.of("first"), List.of("second")), events, Arrays.toString(contracts));
        }
    }

    /** Generated classes list a generic interface without its type arguments, which is not the same as using it raw. */
    @Test
    void register_whenAdapterTargetsGenericCompositeInterface_deliversOnceLikeAClass() {
        List<Object> events = new ArrayList<>();
        TaggedCompositeSubscriber<Integer> textLambda = events::add;
        TaggedCompositeSubscriber<Integer> textClass = new TaggedCompositeSubscriber<>() {
            @Override
            public void on(String event) {
                events.add(event);
            }
        };
        for (Object listener : List.of(textLambda, textClass, recordingProxy(events, TaggedCompositeSubscriber.class))) {
            events.clear();
            EventBus bus = EventBus.create().register(listener).post("ignored").post("text", 42).post("text", "accepted");
            assertEquals(List.of("accepted"), events);
            assertFalse(bus.hasSubscribers(String.class));
        }

        TaggedBatchSubscriber<Integer> batchLambda = events::add;
        for (Object listener : List.of(batchLambda, recordingProxy(events, TaggedBatchSubscriber.class))) {
            events.clear();
            EventBus.create().register(listener).post(List.of("ignored")).post("text", List.of("accepted"));
            assertEquals(List.of(List.of("accepted")), events);
        }
    }
}
