package com.landawn.abacus.eventbus;

import static com.landawn.abacus.eventbus.FixtureClassLoader.fixtureLoader;
import static com.landawn.abacus.eventbus.ProxySubscriberFixtures.allOrders;
import static com.landawn.abacus.eventbus.ProxySubscriberFixtures.bothOrders;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.lang.reflect.Type;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.eventbus.ProxySubscriberFixtures.IndirectRawSubscriber;
import com.landawn.abacus.eventbus.ProxySubscriberFixtures.TwoParamHandler;
import com.landawn.abacus.eventbus.ProxySubscriberFixtures.TwoParamInt;
import com.landawn.abacus.eventbus.SubscriberFixtures.MidSubscriber;
import com.landawn.abacus.eventbus.SubscriberFixtures.OptionalElement;
import com.landawn.abacus.eventbus.SubscriberFixtures.UnrelatedGeneric;

/** Resolves proxy contracts independently of interface order when a type argument or bound is unavailable. */
@Tag("unit")
public class EventBusProxyMissingTypeTest extends TestBase {

    @ParameterizedTest(name = "{0}")
    @MethodSource("unrelatedMarkerOrders")
    void register_whenOnlyAnUnrelatedMarkerIsMissing_keepsTheTypedCallback(Class<?>[] order) throws Exception {
        ClassLoader loader = proxyLoader();
        List<Object> events = new ArrayList<>();
        Object proxy = Proxy.newProxyInstance(loader, loadContracts(loader, order), (listener, method, args) -> {
            if (method.getDeclaringClass() == Object.class) {
                return switch (method.getName()) {
                    case "equals" -> listener == args[0];
                    case "hashCode" -> System.identityHashCode(listener);
                    case "toString" -> "RecordingProxy@" + Integer.toHexString(System.identityHashCode(listener));
                    default -> method.invoke(this, args);
                };
            }
            events.add(args[0]);
            return null;
        });

        EventBus.create().register(proxy).post(42).post("ok");

        assertEquals(List.of("ok"), events);
    }

    @Test
    void register_whenSiblingHidesTheProxySubscriberType_failsEvenWithAnEventId() throws Exception {
        // When no concrete bridge target exists to recover E, fail fast instead of widening to Object.
        ClassLoader loader = fixtureLoader(OptionalElement.class, EventBusProxyMissingTypeTest.class, SubscriberFixtures.class, UnrelatedGeneric.class,
                ProxySubscriberWithMissingSibling.class);
        Class<?> proxyIface = loader.loadClass(ProxySubscriberWithMissingSibling.class.getName());
        Object proxy = Proxy.newProxyInstance(loader, new Class<?>[] { proxyIface }, (p, m, a) -> null);
        EventBus bus = EventBus.create();

        TypeNotPresentException failure = assertThrows(TypeNotPresentException.class, () -> bus.register(proxy, "id"));
        assertEquals(OptionalElement.class.getName(), failure.typeName());
        assertEquals(0, bus.countOfSubscribers());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("missingAndRawOrders")
    void register_whenMissingAndRawProxyContractsMeet_rejectsNamedAndUnqualifiedRegistration(Class<?>[] order) throws Exception {
        ClassLoader loader = proxyLoader();
        Object proxy = Proxy.newProxyInstance(loader, loadContracts(loader, order), (p, m, a) -> null);
        EventBus bus = EventBus.create();

        TypeNotPresentException unqualified = assertThrows(TypeNotPresentException.class, () -> bus.register(proxy));
        assertEquals(OptionalElement.class.getName(), unqualified.typeName());
        assertEquals(0, bus.countOfSubscribers());

        TypeNotPresentException named = assertThrows(TypeNotPresentException.class, () -> bus.register(proxy, "id"));
        assertEquals(OptionalElement.class.getName(), named.typeName());
        assertEquals(0, bus.countOfSubscribers());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("missingRawAndConcreteOrders")
    void register_whenProxyCombinesMissingRawAndConcreteContracts_rejectsRegistration(Class<?>[] order) throws Exception {
        ClassLoader loader = proxyLoader();
        Class<?>[] contracts = loadContracts(loader, order);
        Object proxy = Proxy.newProxyInstance(loader, contracts, (p, m, a) -> null);
        EventBus bus = EventBus.create();

        TypeNotPresentException unqualified = assertThrows(TypeNotPresentException.class, () -> bus.register(proxy), Arrays.toString(contracts));
        assertEquals(OptionalElement.class.getName(), unqualified.typeName());
        assertEquals(0, bus.countOfSubscribers());

        TypeNotPresentException named = assertThrows(TypeNotPresentException.class, () -> bus.register(proxy, "id"), Arrays.toString(contracts));
        assertEquals(OptionalElement.class.getName(), named.typeName());
        assertEquals(0, bus.countOfSubscribers());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("multipleMissingOrders")
    void register_whenSeveralProxyPathsHaveMissingTypes_failsBeforePublishingAnyHandlers(Class<?>[] order) throws Exception {
        ClassLoader loader = fixtureLoader(OptionalElement.class, EventBusProxyMissingTypeTest.class, SubscriberFixtures.class, UnrelatedGeneric.class,
                MidSubscriber.class, ProxySubscriberWithMissingSibling.class, ProxyMidSubscriberWithMissingSibling.class, MissingBoundProxy.class,
                ProxySubscriberFixtures.class, IndirectRawSubscriber.class, RawMissingBoundProxy.class, PublicStringSubscriber.class);
        Class<?>[] contracts = loadContracts(loader, order);
        Object proxy = Proxy.newProxyInstance(loader, contracts, (p, m, a) -> null);
        EventBus bus = EventBus.create();

        // A named channel permits an erased Subscriber<Object>. A missing type must still fail.
        TypeNotPresentException failure = assertThrows(TypeNotPresentException.class, () -> bus.register(proxy, "channel"), Arrays.toString(contracts));
        assertEquals(OptionalElement.class.getName(), failure.typeName());
        assertEquals(0, bus.countOfSubscribers());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("missingMarkerOrders")
    void register_whenAnUnavailableMarkerHidesTheProxyEventType_rejectsEvenWithAConcreteSibling(Class<?>[] order) throws Exception {
        ClassLoader loader = fixtureLoader(OptionalElement.class, EventBusProxyMissingTypeTest.class, ProxySubscriberFixtures.class, TwoParamHandler.class,
                TwoParamInt.class, TwoParamMissingMarker.class);
        Object proxy = Proxy.newProxyInstance(loader, loadContracts(loader, order), (p, m, a) -> null);
        EventBus bus = EventBus.create();

        TypeNotPresentException failure = assertThrows(TypeNotPresentException.class, () -> bus.register(proxy));
        assertEquals(OptionalElement.class.getName(), failure.typeName());
        assertEquals(0, bus.countOfSubscribers());
    }

    @Test
    void typeBindings_whenProxyPathsAreReordered_preservesConstraintsAndMissingTypeProvenance() throws Exception {
        ClassLoader loader = fixtureLoader(OptionalElement.class, EventBusProxyMissingTypeTest.class, SubscriberFixtures.class, UnrelatedGeneric.class,
                ProxySubscriberWithMissingSibling.class, PublicCharSeqBoundedSubscriberMid.class, PublicStringSubscriber.class);
        Class<?> lost = loader.loadClass(ProxySubscriberWithMissingSibling.class.getName());
        Class<?> bounded = loader.loadClass(PublicCharSeqBoundedSubscriberMid.class.getName());
        Class<?> concrete = loader.loadClass(PublicStringSubscriber.class.getName());
        Map<?, ?> healthy = subscriberBindings(loader, bounded, concrete);
        Map<?, ?> degraded = subscriberBindings(loader, lost, bounded, concrete);
        Map<?, ?> reversed = subscriberBindings(loader, concrete, bounded, lost);

        // Compare the metadata itself. A successful or failed registration alone cannot tell us
        // whether a later path dropped a constraint or simply created a fresh exception instance.
        assertEquals(degraded, reversed);
        assertEquals(degraded.hashCode(), reversed.hashCode());
        Map<?, ?> healthyAgain = subscriberBindings(loader, bounded, concrete);
        assertEquals(healthy, healthyAgain);
        assertEquals(healthy.hashCode(), healthyAgain.hashCode());
        assertNotEquals(healthy, degraded);
        assertNotEquals(subscriberBindings(loader, concrete, lost), degraded);

        var resolve = EventBus.class.getDeclaredMethod("eventType", Type.class, Map.class);
        resolve.setAccessible(true);
        Type variable = Subscriber.class.getTypeParameters()[0];
        assertEquals(String.class, resolve.invoke(null, variable, healthy));
        // A single missing argument erases to Object. A merge must retain the failure even
        // when an independent path provides a concrete type.
        assertEquals(Object.class, resolve.invoke(null, variable, subscriberBindings(loader, lost)));
        InvocationTargetException failure = assertThrows(InvocationTargetException.class, () -> resolve.invoke(null, variable, degraded));
        assertEquals(OptionalElement.class.getName(), assertInstanceOf(TypeNotPresentException.class, failure.getCause()).typeName());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("rawTargetAndMissingSubOrders")
    void register_whenRawGenericContractMeetsMissingSubinterface_throwsTypeNotPresent(Class<?>[] order) throws Exception {
        ClassLoader loader = fixtureLoader(OptionalElement.class, EventBusProxyMissingTypeTest.class, DirectTarget.class, MissingSubTarget.class);
        Object proxy = Proxy.newProxyInstance(loader, loadContracts(loader, order), (p, m, a) -> null);
        EventBus bus = EventBus.create();

        TypeNotPresentException failure = assertThrows(TypeNotPresentException.class, () -> bus.register(proxy));
        assertEquals(OptionalElement.class.getName(), failure.typeName());
        assertEquals(0, bus.countOfSubscribers());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("degradedMidContractOrders")
    void register_whenMultipleDegradedMidContractsMeet_throwsTypeNotPresentInAnyOrder(Class<?>[] order) throws Exception {
        ClassLoader loader = fixtureLoader(OptionalElement.class, EventBusProxyMissingTypeTest.class, SubscriberFixtures.class, MidSubscriber.class,
                MissingWildcardMidContract.class, MissingBoundMidContract.class, SecondMissingBoundMidContract.class);
        Object proxy = Proxy.newProxyInstance(loader, loadContracts(loader, order), (p, m, a) -> null);
        EventBus bus = EventBus.create();

        TypeNotPresentException failure = assertThrows(TypeNotPresentException.class, () -> bus.register(proxy));
        assertEquals(OptionalElement.class.getName(), failure.typeName());
        assertEquals(0, bus.countOfSubscribers());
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

    public interface MissingBoundProxy<T extends OptionalElement> extends Subscriber<T> {
    }

    @SuppressWarnings("rawtypes")
    public interface RawMissingBoundProxy extends MissingBoundProxy {
    }

    interface TwoParamMissingMarker extends TwoParamHandler<String, OptionalElement> {
    }

    public interface DirectTarget<T> {
        @Subscribe
        void on(T event);
    }

    public interface MissingSubTarget extends DirectTarget<OptionalElement> {
    }

    public interface MissingWildcardMidContract extends MidSubscriber<OptionalElement> {
    }

    public interface MissingBoundMidContract<T extends OptionalElement> extends MidSubscriber<T> {
    }

    public interface SecondMissingBoundMidContract<U extends OptionalElement> extends MidSubscriber<U> {
    }

    private static ClassLoader proxyLoader() throws Exception {
        return fixtureLoader(OptionalElement.class, EventBusProxyMissingTypeTest.class, SubscriberFixtures.class, UnrelatedGeneric.class, MidSubscriber.class,
                ProxySubscriberWithMissingSibling.class, ProxyMidSubscriberWithMissingSibling.class, PublicCharSeqBoundedSubscriberMid.class,
                PublicStringSubscriber.class, PublicMidCharSeqBounded.class, PublicMidStringSubscriber.class, MissingMarkerInterface.class);
    }

    // JUnit supplies classes from the test loader. Every permutation needs its own isolated copies.
    private static Class<?>[] loadContracts(ClassLoader loader, Class<?>[] order) throws ClassNotFoundException {
        Class<?>[] contracts = new Class<?>[order.length];
        for (int i = 0; i < order.length; i++) {
            contracts[i] = loader.loadClass(order[i].getName());
        }
        return contracts;
    }

    private static Map<?, ?> subscriberBindings(ClassLoader loader, Class<?>... contracts) throws Exception {
        Class<?> adapter = Proxy.newProxyInstance(loader, contracts, (proxy, method, args) -> null).getClass();
        var collect = EventBus.class.getDeclaredMethod("typeBindings", Class.class, boolean.class, boolean.class);
        collect.setAccessible(true);
        Object bindings = collect.invoke(null, adapter, false, true);
        var map = accessibleField(bindings.getClass(), "map");
        return (Map<?, ?>) ((Map<?, ?>) map.get(bindings)).get(Subscriber.class);
    }

    private static Stream<Named<Class<?>[]>> unrelatedMarkerOrders() {
        return bothOrders(PublicStringSubscriber.class, MissingMarkerInterface.class);
    }

    private static Stream<Named<Class<?>[]>> missingAndRawOrders() {
        return bothOrders(ProxySubscriberWithMissingSibling.class, PublicCharSeqBoundedSubscriberMid.class);
    }

    private static Stream<Named<Class<?>[]>> missingRawAndConcreteOrders() {
        return Stream
                .of(allOrders(ProxySubscriberWithMissingSibling.class, PublicCharSeqBoundedSubscriberMid.class, PublicStringSubscriber.class),
                        allOrders(ProxyMidSubscriberWithMissingSibling.class, PublicCharSeqBoundedSubscriberMid.class, PublicStringSubscriber.class),
                        allOrders(ProxyMidSubscriberWithMissingSibling.class, PublicMidCharSeqBounded.class, PublicMidStringSubscriber.class))
                .flatMap(orders -> orders);
    }

    private static Stream<Named<Class<?>[]>> multipleMissingOrders() {
        return Stream.of(MissingBoundProxy.class, IndirectRawSubscriber.class, RawMissingBoundProxy.class, PublicStringSubscriber.class)
                .flatMap(sibling -> allOrders(ProxySubscriberWithMissingSibling.class, ProxyMidSubscriberWithMissingSibling.class, sibling));
    }

    private static Stream<Named<Class<?>[]>> missingMarkerOrders() {
        return bothOrders(TwoParamInt.class, TwoParamMissingMarker.class);
    }

    private static Stream<Named<Class<?>[]>> rawTargetAndMissingSubOrders() {
        return bothOrders(DirectTarget.class, MissingSubTarget.class);
    }

    private static Stream<Named<Class<?>[]>> degradedMidContractOrders() {
        return Stream.concat(bothOrders(MissingWildcardMidContract.class, MissingBoundMidContract.class),
                bothOrders(MissingBoundMidContract.class, SecondMissingBoundMidContract.class));
    }
}
