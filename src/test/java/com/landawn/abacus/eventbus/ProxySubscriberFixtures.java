package com.landawn.abacus.eventbus;

import java.lang.reflect.Proxy;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.junit.jupiter.api.Named;

import com.landawn.abacus.TestBase;

/** Contracts and helpers shared by proxy and generated interface adapter tests. */
public abstract class ProxySubscriberFixtures extends TestBase {

    public interface GenericListener<T> {
        @Subscribe(eventId = "parent")
        void on(T event);
    }

    public interface TextCallback {
        @Subscribe(eventId = "text")
        void on(String event);
    }

    interface StringSubscriber extends Subscriber<String> {
    }

    @SuppressWarnings("rawtypes")
    interface IndirectRawSubscriber extends Subscriber {
    }

    interface TwoParamHandler<E, M> {
        @Subscribe(eventId = "shared")
        void on(E event);
    }

    interface TwoParamInt extends TwoParamHandler<String, Integer> {
    }

    public interface TaggedCompositeSubscriber<X> extends Subscriber<String>, TextCallback {
    }

    public interface BatchCallback {
        @Subscribe(eventId = "text")
        void on(List<String> events);
    }

    public interface TaggedBatchSubscriber<X> extends BatchCallback, Subscriber<List<String>> {
    }

    static Class<?>[][] permutations(Class<?> a, Class<?> b, Class<?> c) {
        return new Class<?>[][] { { a, b, c }, { a, c, b }, { b, a, c }, { b, c, a }, { c, a, b }, { c, b, a } };
    }

    static Stream<Named<Class<?>[]>> bothOrders(Class<?> first, Class<?>... siblings) {
        return Arrays.stream(siblings).flatMap(other -> Stream.of(contractOrder(first, other), contractOrder(other, first)));
    }

    static Stream<Named<Class<?>[]>> allOrders(Class<?> first, Class<?> second, Class<?> third) {
        return Arrays.stream(permutations(first, second, third)).map(ProxySubscriberFixtures::contractOrder);
    }

    static Named<Class<?>[]> contractOrder(Class<?>... contracts) {
        String order = Arrays.stream(contracts).map(Class::getSimpleName).collect(Collectors.joining(", "));
        return Named.of(order, contracts);
    }

    Object recordingProxy(List<Object> events, Class<?>... contracts) {
        return Proxy.newProxyInstance(getClass().getClassLoader(), contracts, (listener, method, args) -> {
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
    }
}
