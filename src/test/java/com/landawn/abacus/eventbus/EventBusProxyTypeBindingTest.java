package com.landawn.abacus.eventbus;

import static com.landawn.abacus.eventbus.FixtureClassLoader.fixtureLoader;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Proxy;
import java.lang.reflect.Type;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import com.landawn.abacus.eventbus.SubscriberFixtures.OptionalInterface;

/** Type constraints collected across independent proxy interfaces and their generic ancestors. */
@Tag("unit")
public class EventBusProxyTypeBindingTest extends ProxySubscriberFixtures {

    // Raw and specialized paths to the same callback

    @ParameterizedTest(name = "{0}")
    @MethodSource("rawAndSpecializedContracts")
    void register_whenRawAndSpecializedParentsMeet_preservesSpecialization(Class<?>[] contracts) {
        List<Object> events = new ArrayList<>();
        Object proxy = recordingProxy(events, contracts);
        EventBus.create().register(proxy).post(42).post("hello");
        assertEquals(List.of("hello"), events);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("sharedTextContracts")
    void register_whenRawAndParameterizedPathsReachTheSameCallback_preservesSpecialization(Class<?>[] contracts) {
        List<Object> events = new ArrayList<>();
        EventBus bus = EventBus.create().register(recordingProxy(events, contracts));
        bus.post(1).post("text");
        assertEquals(List.of("text"), events);
        assertFalse(bus.hasSubscribers(Integer.class));
    }

    /** A generic contract can precede its own specialization or an independent specialized sibling. */
    @ParameterizedTest(name = "{0}")
    @MethodSource("typedAndUnboundContracts")
    void register_whenProxyCombinesTypedAndUnboundContracts_usesOnlyTextCallback(Class<?>[] contracts) {
        List<Object> events = new ArrayList<>();
        Object proxy = recordingProxy(events, contracts);
        EventBus bus = EventBus.create().register(proxy);
        assertFalse(bus.hasSubscribers(String.class));
        bus.post("ignored").post("text", "first").register(proxy, "all").post("all", "second");
        assertEquals(List.of("first", "second"), events);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("batchContracts")
    void register_whenProxyCombinesFixedAndVariableListElements_deliversOnce(Class<?>[] contracts) {
        List<Object> events = new ArrayList<>();
        Object proxy = recordingProxy(events, contracts);
        EventBus bus = EventBus.create().register(proxy);
        assertFalse(bus.hasSubscribers(List.class));
        bus.post("text", List.of("first")).register(proxy, "all").post("all", List.of("second"));
        assertEquals(List.of(List.of("first"), List.of("second")), events);
    }

    // Compatible and conflicting type bindings

    @ParameterizedTest(name = "{0}")
    @MethodSource("rawContracts")
    void register_whenProxyCombinesTwoRawSubscriberPaths_keepsNumberBound(Class<?>[] contracts) {
        List<Object> events = new ArrayList<>();
        Object proxy = recordingProxy(events, contracts);
        EventBus.create().register(proxy).post("ignored").post(7);
        assertEquals(List.of(7), events);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource({ "compatibleContracts", "inheritedContracts" })
    void register_whenStringSatisfiesBothBounds_filtersByConcreteType(Class<?>[] contracts) {
        List<Object> events = new ArrayList<>();
        EventBus bus = EventBus.create().register(recordingProxy(events, contracts));
        assertTrue(bus.hasSubscribers(String.class));
        assertFalse(bus.hasSubscribers(StringBuilder.class));
        assertFalse(bus.hasSubscribers(Integer.class));
        bus.post(42).post(new StringBuilder("sb")).post("ok");
        assertEquals(List.of("ok"), events);
    }

    @Test
    void register_whenHandlersDisagreeOnUnusedTypeParameter_keepsSharedEventType() {
        List<Object> events = new ArrayList<>();
        Object proxy = recordingProxy(events, TwoParamInt.class, TwoParamLong.class);
        EventBus.create().register(proxy).post("shared", 42).post("shared", "ok");
        assertEquals(List.of("ok"), events);
    }

    @Test
    void register_whenMarkerInterfacesDisagree_keepsSubscriberEventType() {
        List<Object> events = new ArrayList<>();
        Object proxy = recordingProxy(events, StringSubWithIntMarker.class, LongMarker.class);
        EventBus.create().register(proxy).post(42).post("marked");
        assertEquals(List.of("marked"), events);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource({ "incompatibleContracts", "conflictingHandlerArguments", "conflictingRawContracts" })
    void register_whenProxyContractsDisagreeOnEventType_rejectsRegistration(Class<?>[] contracts) {
        EventBus bus = EventBus.create();
        Object proxy = recordingProxy(new ArrayList<>(), contracts);
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> bus.register(proxy));
        assertTrue(error.getMessage().contains("Conflicting"), error.getMessage());
        assertEquals(0, bus.countOfSubscribers());
    }

    // Array component bounds, specialization and wildcard owners

    @ParameterizedTest(name = "{0}")
    @MethodSource("arrayBounds")
    void register_whenArrayComponentBoundsAreReordered_requiresEveryBound(Class<?>[] contracts) {
        List<Object> events = new ArrayList<>();
        EventBus bus = EventBus.create().register(recordingProxy(events, contracts));
        String[] accepted = { "both" };
        bus.post(new CharSequence[0]).post(new java.io.Serializable[0]).post(accepted);
        assertEquals(List.of((Object) accepted), events);
        assertFalse(bus.hasSubscribers(CharSequence[].class));
        assertFalse(bus.hasSubscribers(java.io.Serializable[].class));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("specializedArrayContracts")
    void register_whenArrayComponentIsSpecializedAcrossProxyContracts_matchesOnlyTheConcreteArray(Class<?>[] contracts) {
        List<Object> events = new ArrayList<>();
        EventBus bus = EventBus.create().register(recordingProxy(events, contracts));
        String[] accepted = { "text" };
        bus.post(new StringBuilder[0]).post(accepted).post("scalar");
        assertEquals(List.of((Object) accepted), events);
        assertFalse(bus.hasSubscribers(StringBuilder[].class));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("wildcardOwnerContracts")
    void register_whenProxySpecializesAnArrayWithAWildcardOwner_usesOnlyTheAnnotatedChannel(Class<?>[] contracts) {
        List<Object> events = new ArrayList<>();
        EventBus bus = EventBus.create().register(recordingProxy(events, contracts));
        Batch<?>.Item[] accepted = { new Batch<String>().new Item() };
        bus.post(accepted).post("batches", "wrong type").post("batches", accepted);
        assertFalse(bus.hasSubscribers(Batch.Item[].class));
        assertEquals(List.of((Object) accepted), events);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("rawSubinterfaceConflictContracts")
    void register_whenProxyListsGenericContractBesideRawSubinterface_preservesConflict(Class<?>[] contracts) {
        EventBus bus = EventBus.create();
        Object proxy = recordingProxy(new ArrayList<>(), contracts);
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> bus.register(proxy));
        assertTrue(error.getMessage().contains("Conflicting"), error.getMessage());
        assertEquals(0, bus.countOfSubscribers());
    }

    @Test
    void parameterizesSuperinterface_whenDiamondRevisitsRawBranch_expandsSharedAncestorOnlyOnce() throws Exception {
        var lookup = EventBus.class.getDeclaredMethod("parameterizesSuperinterface", Type.class, Class.class, boolean.class, Set.class);
        lookup.setAccessible(true);
        List<Class<?>> visits = new ArrayList<>();
        Set<Class<?>> visited = new HashSet<>() {
            private static final long serialVersionUID = 1L;

            @Override
            public boolean add(Class<?> type) {
                if (type == RawTaggedStringSub.class) {
                    visits.add(type);
                }
                return super.add(type);
            }
        };
        // Count visits below the shared node, avoiding a timing assertion on the build machine.
        assertEquals(false, lookup.invoke(null, RawDiamond.class, TaggedStringSub.class, true, visited));
        assertEquals(List.of(RawTaggedStringSub.class), visits);
        assertEquals(true, lookup.invoke(null, TypedTaggedStringSub.class, TaggedStringSub.class, true, visited));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("rawSubinterfaceTextContracts")
    void register_whenProxyListsGenericContractBesideRawSubinterface_usesOnlyAnnotatedChannel(Class<?>[] contracts) {
        List<Object> events = new ArrayList<>();
        Object proxy = recordingProxy(events, contracts);
        EventBus bus = EventBus.create().register(proxy);
        assertFalse(bus.hasSubscribers(null, String.class));
        bus.post("ignored").post("text", "first");
        bus.register(proxy, "all").post("all", "second");
        assertEquals(List.of("first", "second"), events);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("rawSubinterfaceMissingBoundOrders")
    void register_whenProxyListsMissingBoundContractBesideRawSubinterface_throwsTypeNotPresent(Class<?>[] contracts) throws Exception {
        ClassLoader loader = fixtureLoader(OptionalInterface.class, EventBusProxyTypeBindingTest.class, ProxySubscriberFixtures.class, SubscriberFixtures.class,
                MissingBoundHandler.class, RawMissingBoundHandler.class);
        Class<?>[] isolated = new Class<?>[contracts.length];
        for (int i = 0; i < contracts.length; i++) {
            isolated[i] = loader.loadClass(contracts[i].getName());
        }
        Object proxy = Proxy.newProxyInstance(loader, isolated, (self, method, args) -> null);
        EventBus bus = EventBus.create();
        TypeNotPresentException error = assertThrows(TypeNotPresentException.class, () -> bus.register(proxy));
        assertEquals(OptionalInterface.class.getName(), error.typeName());
        assertEquals(0, bus.countOfSubscribers());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("unboundedAndBoundedNumberContracts")
    void register_whenProxyCombinesUnboundedAndBoundedGenericContracts_usesOnlyAnnotatedChannel(Class<?>[] contracts) {
        List<Object> events = new ArrayList<>();
        Object proxy = recordingProxy(events, contracts);
        EventBus bus = EventBus.create().register(proxy);
        assertFalse(bus.hasSubscribers(null, Number.class));
        bus.post(1).post("num", 2);
        bus.register(proxy, "all").post("all", 3);
        assertEquals(List.of(2, 3), events);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("rawObjectAndBoundedNumberContracts")
    void register_whenRawObjectMeetsBoundedVariable_prefersNumberSignature(Class<?>[] contracts) {
        List<Object> events = new ArrayList<>();
        Object proxy = recordingProxy(events, contracts);
        EventBus bus = EventBus.create().register(proxy);
        assertFalse(bus.hasSubscribers(Integer.class));
        bus.post(1).post("num", 2).register(proxy, "all").post("all", 3).post("all", "wrong");
        assertEquals(List.of(2, 3), events);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("rawConcreteAndUnboundedContracts")
    void register_whenProxyCombinesRawConcreteAndUnboundedContracts_usesOnlyAnnotatedChannel(Class<?>[] contracts) {
        List<Object> events = new ArrayList<>();
        Object proxy = recordingProxy(events, contracts);
        EventBus bus = EventBus.create().register(proxy);
        assertFalse(bus.hasSubscribers(null, String.class));
        bus.post("ignored").post("text", "first");
        bus.register(proxy, "all").post("all", "second");
        assertEquals(List.of("first", "second"), events);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("revisitedRawAncestorContracts")
    void register_whenTwoRawPathsRevisitSameParameterizedAncestor_deliversOnce(Class<?>[] contracts) {
        List<Object> events = new ArrayList<>();
        EventBus bus = EventBus.create().register(recordingProxy(events, contracts));
        assertFalse(bus.hasSubscribers(Integer.class));
        bus.post(42).post("ok");
        assertEquals(List.of("ok"), events);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("rawAndConcreteDegradedWildcardContracts")
    void register_whenConcretePathConfirmsRawDegradedWildcardAncestor_throwsTypeNotPresent(Class<?>[] contracts) throws Exception {
        ClassLoader loader = fixtureLoader(OptionalInterface.class, EventBusProxyTypeBindingTest.class, ProxySubscriberFixtures.class, SubscriberFixtures.class,
                WildcardDegradedBase.class, RawWildcardMid.class, RawWildcardPath.class, ConcreteWildcardPath.class);
        Class<?>[] isolated = new Class<?>[contracts.length];
        for (int i = 0; i < contracts.length; i++) {
            isolated[i] = loader.loadClass(contracts[i].getName());
        }
        Object proxy = Proxy.newProxyInstance(loader, isolated, (self, method, args) -> null);
        EventBus bus = EventBus.create();
        TypeNotPresentException error = assertThrows(TypeNotPresentException.class, () -> bus.register(proxy));
        assertEquals(OptionalInterface.class.getName(), error.typeName());
        assertEquals(0, bus.countOfSubscribers());
    }

    interface TypedSubscriberMid<T> extends Subscriber<T> {
    }

    @SuppressWarnings("rawtypes")
    interface MultiHopRawSub extends TypedSubscriberMid {
    }

    interface MultiHopStringSub extends TypedSubscriberMid<String> {
    }

    interface TaggedStrings<X> extends MultiHopStringSub {
    }

    @SuppressWarnings("rawtypes")
    interface RawTaggedStrings extends TaggedStrings {
    }

    interface IndependentStrings extends TypedSubscriberMid<String> {
    }

    public interface VariableBatchSubscriber<X> extends Subscriber<List<X>> {
    }

    interface ArraySubscriber<T> extends Subscriber<T[]> {
    }

    interface SerializableTextArray<T extends java.io.Serializable & CharSequence> extends ArraySubscriber<T> {
    }

    interface TextSerializableArray<T extends CharSequence & java.io.Serializable> extends ArraySubscriber<T> {
    }

    interface StringArraySubscriber extends ArraySubscriber<String> {
    }

    static class Batch<T> {
        class Item {
        }
    }

    interface GenericBatches<T> extends Subscriber<Batch<? extends T>.Item[]> {
    }

    interface TextBatches extends Subscriber<Batch<? extends String>.Item[]> {
    }

    interface BatchArrayCallback {
        @Subscribe(eventId = "batches")
        void on(Batch<? extends String>.Item[] values);
    }

    interface NumberBoundedSubscriberMid<T extends Number> extends Subscriber<T> {
    }

    interface ObjectSubscriber extends Subscriber<Object> {
    }

    interface TaggedObject<X> extends ObjectSubscriber {
    }

    @SuppressWarnings("rawtypes")
    interface RawTaggedObject extends TaggedObject {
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

    interface TwoParamLong extends TwoParamHandler<String, Long> {
    }

    interface TwoParamIntegerEvent extends TwoParamHandler<Integer, Long> {
    }

    interface MarkerInterface<X> {
    }

    interface StringSubWithIntMarker extends Subscriber<String>, MarkerInterface<Integer> {
    }

    interface LongMarker extends MarkerInterface<Long> {
    }

    interface PlainRunnableSub extends Subscriber<Runnable> {
    }

    interface IntersectionRunnableSub<T extends Runnable & CharSequence> extends Subscriber<T> {
    }

    interface IntegerSubscriber extends Subscriber<Integer> {
    }

    interface IntGenericListener<T> {
        @Subscribe(eventId = "ints")
        void on(T event);
    }

    interface IntSpecializedListener extends IntGenericListener<Integer> {
    }

    interface DirectNumberListener extends GenericListener<Number> {
    }

    interface TaggedNumberListener<X> extends DirectNumberListener {
    }

    interface DirectIntegerListener extends GenericListener<Integer> {
    }

    interface TaggedNumberDirect<X> extends GenericListener<Number> {
    }

    @SuppressWarnings("rawtypes")
    interface RawTaggedNumberDirect extends TaggedNumberDirect {
    }

    interface TaggedStringSub<X> extends Subscriber<String> {
    }

    @SuppressWarnings("rawtypes")
    interface RawTaggedStringSub extends TaggedStringSub {
    }

    interface SharedRawBranch extends RawTaggedStringSub {
    }

    interface LeftRawBranch extends SharedRawBranch {
    }

    interface RightRawBranch extends SharedRawBranch {
    }

    interface RawDiamond extends LeftRawBranch, RightRawBranch {
    }

    interface TypedTaggedStringSub extends TaggedStringSub<String> {
    }

    public interface MissingBoundHandler<T extends Object & OptionalInterface> {
        @Subscribe
        void on(T event);
    }

    @SuppressWarnings("rawtypes")
    public interface RawMissingBoundHandler extends MissingBoundHandler {
    }

    interface NumberCallback {
        @Subscribe(eventId = "num")
        void on(Number event);
    }

    interface SharedRawBase<T> {
        @Subscribe
        void on(T event);
    }

    interface ConcreteSharedRawA extends SharedRawBase<String> {
    }

    interface ConcreteSharedRawB extends SharedRawBase<String> {
    }

    interface RawBranchA<X> extends ConcreteSharedRawA {
    }

    interface RawBranchB<X> extends ConcreteSharedRawB {
    }

    @SuppressWarnings("rawtypes")
    interface RawHopA extends RawBranchA {
    }

    @SuppressWarnings("rawtypes")
    interface RawHopB extends RawBranchB {
    }

    public interface WildcardDegradedBase<T> extends Subscriber<T> {
    }

    public interface RawWildcardMid<T extends OptionalInterface> extends WildcardDegradedBase<T> {
    }

    @SuppressWarnings("rawtypes")
    public interface RawWildcardPath extends RawWildcardMid {
    }

    public interface ConcreteWildcardPath<U extends OptionalInterface> extends WildcardDegradedBase<U> {
    }

    private static Stream<Named<Class<?>[]>> rawAndSpecializedContracts() {
        return Stream.concat(bothOrders(IndirectRawSubscriber.class, StringSubscriber.class), bothOrders(MultiHopRawSub.class, MultiHopStringSub.class));
    }

    private static Stream<Named<Class<?>[]>> sharedTextContracts() {
        return Stream.concat(allOrders(RawTaggedStrings.class, MultiHopStringSub.class, IndependentStrings.class),
                allOrders(RawTaggedStrings.class, IndirectRawSubscriber.class, IndependentStrings.class));
    }

    private static Stream<Named<Class<?>[]>> typedAndUnboundContracts() {
        return Stream.of(MultiHopStringSub.class, StringSubscriber.class, TaggedCompositeSubscriber.class)
                .flatMap(type -> allOrders(TypedSubscriberMid.class, type, TextCallback.class));
    }

    private static Stream<Named<Class<?>[]>> batchContracts() {
        return allOrders(VariableBatchSubscriber.class, TaggedBatchSubscriber.class, BatchCallback.class);
    }

    private static Stream<Named<Class<?>[]>> rawContracts() {
        return bothOrders(MultiHopRawSub.class, NumberBoundedSubscriberMid.class);
    }

    private static Stream<Named<Class<?>[]>> compatibleContracts() {
        return allOrders(CharSeqBoundedSubscriberMid.class, SerializableBoundedSubscriberMid.class, StringSubscriber.class);
    }

    private static Stream<Named<Class<?>[]>> inheritedContracts() {
        return allOrders(MultiHopCharSeqMid.class, MultiHopSerializableMid.class, MultiHopStringMid.class);
    }

    private static Stream<Named<Class<?>[]>> incompatibleContracts() {
        return Stream
                .of(bothOrders(PlainRunnableSub.class, IntersectionRunnableSub.class),
                        bothOrders(StringSubscriber.class, IntegerSubscriber.class, IntSpecializedListener.class),
                        bothOrders(NumberBoundedSubscriberMid.class, CharSeqBoundedSubscriberMid.class),
                        allOrders(NumberBoundedSubscriberMid.class, CharSeqBoundedSubscriberMid.class, IntegerSubscriber.class))
                .flatMap(stream -> stream);
    }

    private static Stream<Named<Class<?>[]>> conflictingHandlerArguments() {
        return bothOrders(TwoParamIntegerEvent.class, TwoParamInt.class);
    }

    /** The raw TaggedNumberListener still inherits the concrete Number argument from DirectNumberListener. */
    private static Stream<Named<Class<?>[]>> conflictingRawContracts() {
        // DirectNumberListener is already inherited. Listing it explicitly must not change the outcome.
        return Stream.concat(bothOrders(TaggedNumberListener.class, DirectIntegerListener.class),
                allOrders(DirectNumberListener.class, TaggedNumberListener.class, DirectIntegerListener.class));
    }

    private static Stream<Named<Class<?>[]>> arrayBounds() {
        return bothOrders(SerializableTextArray.class, TextSerializableArray.class);
    }

    private static Stream<Named<Class<?>[]>> specializedArrayContracts() {
        return allOrders(SerializableTextArray.class, TextSerializableArray.class, StringArraySubscriber.class);
    }

    private static Stream<Named<Class<?>[]>> wildcardOwnerContracts() {
        return allOrders(GenericBatches.class, TextBatches.class, BatchArrayCallback.class);
    }

    private static Stream<Named<Class<?>[]>> rawSubinterfaceConflictContracts() {
        return allOrders(TaggedNumberDirect.class, RawTaggedNumberDirect.class, DirectIntegerListener.class);
    }

    private static Stream<Named<Class<?>[]>> rawSubinterfaceTextContracts() {
        return allOrders(TaggedStringSub.class, RawTaggedStringSub.class, TextCallback.class);
    }

    private static Stream<Named<Class<?>[]>> rawSubinterfaceMissingBoundOrders() {
        return bothOrders(MissingBoundHandler.class, RawMissingBoundHandler.class);
    }

    private static Stream<Named<Class<?>[]>> unboundedAndBoundedNumberContracts() {
        return allOrders(TypedSubscriberMid.class, NumberBoundedSubscriberMid.class, NumberCallback.class);
    }

    private static Stream<Named<Class<?>[]>> rawObjectAndBoundedNumberContracts() {
        return allOrders(RawTaggedObject.class, NumberBoundedSubscriberMid.class, NumberCallback.class);
    }

    private static Stream<Named<Class<?>[]>> rawConcreteAndUnboundedContracts() {
        return allOrders(RawTaggedStrings.class, TypedSubscriberMid.class, TextCallback.class);
    }

    private static Stream<Named<Class<?>[]>> revisitedRawAncestorContracts() {
        return bothOrders(RawHopA.class, RawHopB.class);
    }

    private static Stream<Named<Class<?>[]>> rawAndConcreteDegradedWildcardContracts() {
        return bothOrders(RawWildcardPath.class, ConcreteWildcardPath.class);
    }
}
