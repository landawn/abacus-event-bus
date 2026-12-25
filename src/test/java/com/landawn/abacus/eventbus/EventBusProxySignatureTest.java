package com.landawn.abacus.eventbus;

import static com.landawn.abacus.eventbus.FixtureClassLoader.definingLoader;
import static com.landawn.abacus.eventbus.FixtureClassLoader.fixtureDefinitions;
import static com.landawn.abacus.eventbus.FixtureClassLoader.rewriteFixture;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.objectweb.asm.ClassVisitor;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;

import com.landawn.abacus.util.ThreadMode;

/** How inherited declarations, erased signatures and bridge targets map to proxy methods. */
@Tag("unit")
public class EventBusProxySignatureTest extends ProxySubscriberFixtures {

    // Distinct generic signatures behind a shared erased method

    @ParameterizedTest(name = "{0}")
    @MethodSource("sharedErasure")
    void register_whenUnannotatedProxyInterfaceSharesErasure_keepsBothChannels(Class<?>[] contracts) {
        List<Object> events = new ArrayList<>();
        Object proxy = recordingProxy(events, contracts);
        EventBus.create().register(proxy).post("object", 42).post("text", "text");
        assertEquals(List.of(42, "text"), events);
    }

    @Test
    void register_whenProxyInheritsRawIntermediateInterface_keepsBothOverloads() {
        List<Object> events = new ArrayList<>();
        Object proxy = recordingProxy(events, RawListener.class);
        EventBus.create().register(proxy).post("parent", "first").post("parent", 1).post("child", "second");
        assertEquals(List.of("first", "second"), events);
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

    @ParameterizedTest(name = "{0}")
    @MethodSource("distinctGenericOverloads")
    void register_whenProxyOverloadsShareRawType_keepsDistinctGenericSignatures(Class<?>[] contracts) {
        List<Object> events = new ArrayList<>();
        Object proxy = recordingProxy(events, contracts);
        EventBus.create().register(proxy).post("parent", List.of("one")).post("ints", List.of(2));
        assertEquals(List.of(List.of("one"), List.of(2)), events);
    }

    @Test
    void register_whenProxyOverloadsHaveMatchingTypeArguments_detectsConflict() {
        EventBus bus = EventBus.create();
        Object proxy = recordingProxy(new ArrayList<>(), IntegerLists.class, GenericIntegerLists.class);
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> bus.register(proxy));
        assertTrue(error.getMessage().contains("Conflicting @Subscribe"), error.getMessage());
        assertEquals(0, bus.countOfSubscribers());
    }

    // Annotations on declarations that resolve to a single proxy method

    @ParameterizedTest(name = "{0}")
    @MethodSource("matchingAnnotations")
    void register_whenOneProxyMethodHasMatchingAnnotations_deliversOnce(Class<?>[] contracts) {
        List<Object> events = new ArrayList<>();
        Object proxy = recordingProxy(events, contracts);
        EventBus bus = EventBus.create().register(proxy);
        bus.post(List.of("first")).post("ignored");
        bus.register(proxy, "all").post("all", List.of(2));
        assertEquals(List.of(List.of("first"), List.of(2)), events);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("specializedSubscriber")
    void register_whenSharedProxyMethodAlsoImplementsSpecializedSubscriber_deliversOnce(Class<?>[] contracts) {
        // Only on(List<String>) matches Subscriber<T>, but both direct declarations call on(List).
        List<Object> events = new ArrayList<>();
        Object proxy = recordingProxy(events, contracts);
        EventBus.create().register(proxy).post(List.of("once"));
        assertEquals(List.of(List.of("once")), events);
    }

    @Test
    void register_whenRawAndParameterizedProxyCallbacksAgree_deliversOnce() {
        List<Object> events = new ArrayList<>();
        Object proxy = recordingProxy(events, RawLists.class, ParameterizedLists.class);
        EventBus.create().register(proxy).post("lists", List.of("once"));
        assertEquals(List.of(List.of("once")), events);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource({ "conflictingAnnotations", "conflictingBridgeTargets", "conflictingRawCallbacks" })
    void register_whenOneProxyMethodHasConflictingAnnotations_rejectsRegistration(Class<?>[] contracts) {
        EventBus bus = EventBus.create();
        Object proxy = recordingProxy(new ArrayList<>(), contracts);
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> bus.register(proxy));
        assertTrue(error.getMessage().contains("Conflicting @Subscribe"), error.getMessage());
        assertEquals(0, bus.countOfSubscribers());
    }

    // Raw callbacks and implicit Subscriber.on handling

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
    void register_whenProxyInheritsRawOnFromSibling_omitsImplicitContract() {
        List<Object> events = new ArrayList<>();
        Object proxy = recordingProxy(events, CompositeListSubscriber.class);
        EventBus bus = EventBus.create().register(proxy);
        assertTrue(bus.subscribers(List.class).isEmpty());
        bus.post(List.of("ignored")).post("lists", List.of("once"));
        assertEquals(List.of(List.of("once")), events);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("rawSubscriberContracts")
    void register_whenSeparateProxyInterfaceDeclaresRawOn_omitsImplicitContract(Class<?>[] contracts) {
        List<Object> events = new ArrayList<>();
        Object proxy = recordingProxy(events, contracts);
        EventBus bus = EventBus.create().register(proxy);
        assertTrue(bus.subscribers(List.class).isEmpty());
        bus.register(proxy, "all").post("all", List.of("once"));
        assertEquals(List.of(List.of("once")), events);
    }

    // Overridden generic methods and their bridge targets

    @ParameterizedTest(name = "{0}")
    @MethodSource("rawAndParameterizedOverrides")
    void register_whenProxyOverridesOneGenericParentWithRawAndParameterizedMethods_inheritsOnce(Class<?>[] contracts) {
        List<Object> events = new ArrayList<>();
        Object proxy = recordingProxy(events, contracts);
        EventBus.create().register(proxy).post("parent", "ignored").post("parent", List.of("once"));
        assertEquals(List.of(List.of("once")), events);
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

    @ParameterizedTest(name = "{0}")
    @MethodSource("matchingBridgeTargets")
    void register_whenUnannotatedBridgeTargetSharesMatchingCallback_invokesListMethodOnce(Class<?>[] contracts) {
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

    @ParameterizedTest(name = "{0}")
    @MethodSource("subscriberOverrides")
    void register_whenUnannotatedSubscriberOverrideSharesAnnotatedMethod_omitsImplicitContract(Class<?>[] contracts) {
        List<Object> events = new ArrayList<>();
        Object proxy = recordingProxy(events, contracts);
        EventBus bus = EventBus.create().register(proxy);
        assertTrue(bus.subscribers(List.class).isEmpty());
        bus.post(List.of("ignored")).post("ints", List.of(1));
        bus.register(proxy, "all").post("all", List.of(2));
        assertEquals(List.of(List.of(1), List.of(2)), events);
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

    @ParameterizedTest
    @MethodSource("equivalentOverrides")
    void register_whenProxyOverridesRenameMethodTypeVariables_deliversOnce(Class<?> left, Class<?> right, String id, String value) {
        List<Object> events = new ArrayList<>();
        Object proxy = recordingProxy(events, left, right);
        EventBus.create().register(proxy).post(id, List.of(value));
        assertEquals(List.of(List.of(value)), events);
    }

    @Test
    void register_whenAdapterInheritsRawGenericInterface_erasesRawMembersAndDetectsConflicts() {
        List<Object> lambdaEvents = new ArrayList<>();
        CompositeRawBatch lambda = lambdaEvents::add;
        EventBus bus = EventBus.create().register(lambda);
        assertFalse(bus.hasSubscribers(null, List.class));
        bus.post(List.of("ignored")).post("batch", List.of(1));
        bus.register(lambda, "all").post("all", List.of(2));
        assertEquals(List.of(List.of(1), List.of(2)), lambdaEvents);

        List<Object> proxyEvents = new ArrayList<>();
        Object proxy = recordingProxy(proxyEvents, CompositeRawBatch.class);
        EventBus proxyBus = EventBus.create().register(proxy);
        assertFalse(proxyBus.hasSubscribers(null, List.class));
        proxyBus.post(List.of("ignored")).post("batch", List.of(3));
        proxyBus.register(proxy, "all").post("all", List.of(4));
        assertEquals(List.of(List.of(3), List.of(4)), proxyEvents);

        ConflictingRawBatch conflictingLambda = list -> {
        };
        IllegalArgumentException lambdaError = assertThrows(IllegalArgumentException.class, () -> EventBus.create().register(conflictingLambda));
        assertTrue(lambdaError.getMessage().contains("Conflicting @Subscribe"), lambdaError.getMessage());

        Object conflictingProxy = recordingProxy(new ArrayList<>(), ConflictingRawBatch.class);
        IllegalArgumentException proxyError = assertThrows(IllegalArgumentException.class, () -> EventBus.create().register(conflictingProxy));
        assertTrue(proxyError.getMessage().contains("Conflicting @Subscribe"), proxyError.getMessage());
    }

    @Test
    void register_whenTwoRawPathsReachBatchBase_usesOnlyAnnotatedCallback() {
        List<Object> events = new ArrayList<>();
        DiamondBatch listener = events::add;
        for (Object adapter : List.of(listener, recordingProxy(events, DiamondBatch.class))) {
            EventBus bus = EventBus.create().register(adapter);
            assertFalse(bus.hasSubscribers(List.class));
            bus.post("batch", List.of(1)).register(adapter, "all").post("all", List.of(2));
            assertEquals(List.of(List.of(1), List.of(2)), events);
            events.clear();
        }
    }

    @Test
    void register_whenProxyInterfaceOmitsOuterBridgeInChain_followsBridgeChain() throws Exception {
        // ECJ omits the repeated on(Object) bridge on OverridingListSub, leaving only CollectionMid.on(Object) -> on(Collection) -> on(List).
        Map<String, byte[]> defs = fixtureDefinitions(EventBusProxySignatureTest.class, CollectionMid.class, OverridingListSub.class, IntegerLists.class);
        defs.put(OverridingListSub.class.getName(), rewriteFixture(OverridingListSub.class, writer -> new ClassVisitor(Opcodes.ASM9, writer) {
            @Override
            public MethodVisitor visitMethod(int access, String name, String descriptor, String signature, String[] exceptions) {
                if ((access & Opcodes.ACC_BRIDGE) != 0 && name.equals("on") && descriptor.equals("(Ljava/lang/Object;)V")) {
                    return null;
                }
                return super.visitMethod(access, name, descriptor, signature, exceptions);
            }
        }));
        ClassLoader loader = definingLoader(null, defs, true);
        Class<?> sub = loader.loadClass(OverridingListSub.class.getName());
        Class<?> ints = loader.loadClass(IntegerLists.class.getName());
        List<Object> events = new ArrayList<>();
        Object proxy = Proxy.newProxyInstance(loader, new Class<?>[] { sub, ints }, (self, method, args) -> {
            if (method.getDeclaringClass() == Object.class) {
                return method.invoke(this, args);
            }
            events.add(args[0]);
            return null;
        });

        EventBus bus = EventBus.create().register(proxy);
        assertFalse(bus.hasSubscribers(null, List.class));
        bus.post(List.of("ignored")).post("ints", List.of(1));
        bus.register(proxy, "all").post("all", List.of(2));
        assertEquals(List.of(List.of(1), List.of(2)), events);
    }

    @ParameterizedTest
    @MethodSource("equivalentTextContracts")
    void register_whenProxyInterfacesHaveEqualOrIncomparableErasedTypes_selectsDeterministicallyInAnyOrder(Class<?> left, Class<?> right) throws Exception {
        // For equal erased signatures, JDK Proxy passes its foremost interface's Method to the InvocationHandler,
        // but EventBus must still select the same SubIdentifier.method deterministically (critical for JPMS access).
        Object proxyAB = recordingProxy(new ArrayList<>(), left, right);
        Object proxyBA = recordingProxy(new ArrayList<>(), right, left);
        EventBus busAB = EventBus.create().register(proxyAB);
        EventBus busBA = EventBus.create().register(proxyBA);
        Method resolveAll = EventBus.class.getDeclaredMethod("resolveAllHandlers");
        resolveAll.setAccessible(true);
        EventBus.SubIdentifier[] handlersAB = (EventBus.SubIdentifier[]) resolveAll.invoke(busAB);
        EventBus.SubIdentifier[] handlersBA = (EventBus.SubIdentifier[]) resolveAll.invoke(busBA);
        assertEquals(1, handlersAB.length);
        assertEquals(1, handlersBA.length);
        assertEquals(String.class, handlersAB[0].parameterType);
        assertEquals(handlersAB[0].method, handlersBA[0].method, "Selected handler Method must not depend on interface array order");
    }

    @Test
    void register_whenSameInterfaceDeclaresIncomparableOverloadsResolvingToSameType_selectsLexicographicallyFirstErasedType() throws Exception {
        List<Object> events = new ArrayList<>();
        Object proxy = recordingProxy(events, BoundSameInterfaceOverloads.class);
        EventBus bus = EventBus.create().register(proxy);

        Method resolveAll = EventBus.class.getDeclaredMethod("resolveAllHandlers");
        resolveAll.setAccessible(true);
        EventBus.SubIdentifier[] handlers = (EventBus.SubIdentifier[]) resolveAll.invoke(bus);
        assertEquals(1, handlers.length);
        assertEquals(String.class, handlers[0].parameterType);
        assertEquals(SameInterfaceEquivalentOverloads.class.getMethod("on", java.io.Serializable.class), handlers[0].method);

        bus.post("ignored").post("same", 123).post("same", "ok");
        assertEquals(List.of("ok"), events);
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

    interface Intermediate<T> extends GenericListener<String> {
    }

    @SuppressWarnings("rawtypes")
    interface RawListener extends Intermediate {
        @Subscribe(eventId = "child")
        void on(String event);
    }

    interface UpperBoundArrays extends GenericListener<List<? extends Number>[]> {
    }

    interface LowerBoundArrays {
        @Subscribe(eventId = "lower")
        void on(List<? super Number>[] event);
    }

    interface ListListener<T> extends GenericListener<List<T>> {
    }

    interface StringLists extends ListListener<String> {
    }

    interface IntegerLists {
        @Subscribe(eventId = "ints")
        void on(List<Integer> event);
    }

    interface GenericIntegerLists extends ListListener<Integer> {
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

    interface RawLists {
        @SuppressWarnings("rawtypes")
        @Subscribe(eventId = "lists")
        void on(List event);
    }

    interface ParameterizedLists {
        @Subscribe(eventId = "lists")
        void on(List<String> event);
    }

    // Each sibling changes one setting while keeping the same channel and signature.
    interface ThreadedLists {
        @Subscribe(eventId = "lists", threadMode = ThreadMode.THREAD_POOL_EXECUTOR)
        void on(List<String> event);
    }

    interface StrictLists {
        @Subscribe(eventId = "lists", strictEventType = true)
        void on(List<String> event);
    }

    interface StickyLists {
        @Subscribe(eventId = "lists", sticky = true)
        void on(List<String> event);
    }

    interface ThrottledLists {
        @Subscribe(eventId = "lists", intervalMillis = 1)
        void on(List<String> event);
    }

    interface DeduplicatedLists {
        @Subscribe(eventId = "lists", deduplicate = true)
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

    interface RawListOverride extends GenericListener<List<String>> {
        @Override
        @SuppressWarnings("rawtypes")
        @Subscribe(eventId = "lists")
        void on(List event);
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

    interface GenericArrayInterface<A> {
        @Subscribe(eventId = "base")
        <B extends A> void on(B[] event);
    }

    interface ConcreteArrayInterface extends GenericArrayInterface<String> {
        @Override
        @Subscribe(eventId = "child")
        void on(String[] event);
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

    interface BatchBase<X> {
        @Subscribe(eventId = "batch")
        void on(List<X> event);
    }

    @SuppressWarnings("rawtypes")
    interface CompositeRawBatch extends BatchBase, Subscriber<List<Integer>> {
    }

    @SuppressWarnings("rawtypes")
    interface LeftBatch extends BatchBase {
    }

    @SuppressWarnings("rawtypes")
    interface RightBatch extends BatchBase {
    }

    interface DiamondBatch extends LeftBatch, RightBatch, Subscriber<List<Integer>> {
    }

    @SuppressWarnings("rawtypes")
    interface ConflictingRawBatch extends BatchBase, GenericListener<List<Integer>> {
    }

    public interface CollectionMid<C extends Collection<?>> extends Subscriber<C> {
        @Override
        default void on(C event) {
        }
    }

    public interface OverridingListSub extends CollectionMid<List<String>> {
        @Override
        default void on(List<String> event) {
        }
    }

    interface AlphaText {
        @Subscribe
        void on(String event);
    }

    interface BetaText {
        @Subscribe
        void on(String event);
    }

    interface CharSequenceHandler<T extends CharSequence> {
        @Subscribe
        void on(T value);
    }

    interface SerializableHandler<T extends java.io.Serializable> {
        @Subscribe
        void on(T value);
    }

    interface TextSequence extends CharSequenceHandler<String> {
    }

    interface SerializableText extends SerializableHandler<String> {
    }

    public interface SameInterfaceEquivalentOverloads<A extends CharSequence, B extends java.io.Serializable, C extends Comparable<?>> {
        @Subscribe(eventId = "same")
        void on(A event);

        @Subscribe(eventId = "same")
        void on(B event);

        @Subscribe(eventId = "same")
        void on(C event);
    }

    public interface BoundSameInterfaceOverloads extends SameInterfaceEquivalentOverloads<String, String, String> {
    }

    private static Stream<Arguments> equivalentTextContracts() {
        return Stream.of(Arguments.of(AlphaText.class, BetaText.class), Arguments.of(TextSequence.class, SerializableText.class));
    }

    private static Stream<Named<Class<?>[]>> sharedErasure() {
        return Stream.of(contractOrder(ObjectCallback.class, UnannotatedText.class, TextCallback.class),
                contractOrder(UnannotatedText.class, ObjectCallback.class, TextCallback.class));
    }

    private static Stream<Named<Class<?>[]>> distinctGenericOverloads() {
        return Stream.of(contractOrder(StringLists.class, IntegerLists.class),
                contractOrder(UnannotatedBoundedMethod.class, StringLists.class, IntegerLists.class));
    }

    private static Stream<Named<Class<?>[]>> matchingAnnotations() {
        return listCallbacks(DirectStringLists.class);
    }

    private static Stream<Named<Class<?>[]>> specializedSubscriber() {
        return Stream.of(contractOrder(ListSubscriber.class, DirectStringLists.class, DirectIntegerLists.class),
                contractOrder(DirectIntegerLists.class, DirectStringLists.class, ListSubscriber.class));
    }

    private static Stream<Named<Class<?>[]>> conflictingAnnotations() {
        return Stream.concat(listCallbacks(ParameterizedLists.class),
                bothOrders(ParameterizedLists.class, ThreadedLists.class, StrictLists.class, StickyLists.class, ThrottledLists.class, DeduplicatedLists.class));
    }

    private static Stream<Named<Class<?>[]>> conflictingBridgeTargets() {
        return listCallbacks(ParameterizedOverride.class);
    }

    private static Stream<Named<Class<?>[]>> conflictingRawCallbacks() {
        return Stream.concat(bothOrders(IntegerLists.class, RawLists.class), bothOrders(UpperBoundArrays.class, RawListArrays.class));
    }

    private static Stream<Named<Class<?>[]>> rawSubscriberContracts() {
        return bothOrders(ListSubscriber.class, RawLists.class);
    }

    private static Stream<Named<Class<?>[]>> rawAndParameterizedOverrides() {
        return bothOrders(ParameterizedOverride.class, RawOverride.class);
    }

    private static Stream<Named<Class<?>[]>> matchingBridgeTargets() {
        return listCallbacks(StringListOverride.class);
    }

    private static Stream<Named<Class<?>[]>> listCallbacks(Class<?> contract) {
        return bothOrders(contract, DirectIntegerLists.class, BoundedListMethod.class, BoundedListInterface.class);
    }

    private static Stream<Named<Class<?>[]>> subscriberOverrides() {
        return bothOrders(OverridingListSubscriber.class, IntegerLists.class);
    }

    private static Stream<Arguments> equivalentOverrides() {
        return Stream.of(Arguments.argumentSet("unbounded", LeftAlphaList.class, RightAlphaList.class, "same", "v"),
                Arguments.argumentSet("recursive bound", LeftFBounded.class, RightFBounded.class, "fbound", "a"));
    }
}
