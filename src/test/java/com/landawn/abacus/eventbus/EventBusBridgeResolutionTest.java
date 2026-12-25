package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import com.landawn.abacus.CrossPackageBridgeMiddle;
import com.landawn.abacus.TestBase;

/** Selects the implementation reached through generic, visibility and erasure bridges. */
@Tag("unit")
public class EventBusBridgeResolutionTest extends TestBase {

    // Class implementations and inherited contracts

    @Test
    void register_whenInterfaceDelegatesToGenericImplementation_keepsClassSettings() {
        final EventBus bus = EventBus.create();
        final InheritedHandler handler = new InheritedHandler();
        bus.register(handler).post("interface", "ignored").post("base", "delivered");

        assertTrue(bus.subscribers("interface", String.class).isEmpty());
        assertEquals(List.of("delivered"), handler.events);
    }

    @Test
    void register_whenParameterizedOverrideMatchesThroughIntermediateClass_usesOverrideOnly() {
        StringLists listener = new StringLists();
        EventBus bus = EventBus.create().register(listener);
        assertFalse(bus.hasSubscribers("base", List.class));
        bus.post("strings", List.of("once"));
        assertEquals(List.of(List.of("once")), listener.events);
    }

    @Test
    void register_whenSubclassNarrowsType_usesBindingsOfBridgeOwner() {
        final EventBus bus = EventBus.create();
        final IntegerHandler handler = new IntegerHandler();
        bus.register(handler);

        bus.post("base", 1).post("numbers", 2).post("numbers", 3.5);

        assertEquals(List.of(2, 3.5), handler.events);
        assertTrue(bus.subscribers("base", Integer.class).isEmpty());
    }

    @Test
    void register_whenRawOverrideRetainsErasure_ignoresNonHandlerOverloads() {
        final RawObjectHandler listener = new RawObjectHandler();
        EventBus.create().register(listener).post("ignored").post("base", "text").post("base", 7L);
        assertEquals(List.of("text", 7L), listener.events);
    }

    // Visibility bridges and overloads

    @Test
    void register_whenVisibilityBridgeExposesHandler_findsAnnotatedContract() {
        final EventBus bus = EventBus.create();
        final PublicSubscriber handler = new PublicSubscriber();
        bus.register(handler);

        bus.post("unqualified").post("text", "qualified");

        assertEquals(List.of("qualified"), handler.events);
        assertTrue(bus.subscribers(String.class).isEmpty());
    }

    @Test
    void register_whenVisibilityBridgeExposesOverride_ignoresParentAnnotation() {
        final EventBus bus = EventBus.create();
        final ExposedHandler handler = new ExposedHandler();
        bus.postSticky("base", 1).postSticky("numbers", 2);
        bus.register(handler);
        bus.post("base", 3).post("numbers", 4).post("numbers", 4.5);

        assertTrue(bus.subscribers("base", Integer.class).isEmpty());
        assertEquals(List.of(2, 4), handler.events);

        // A registration-level ID would otherwise route both declarations to the same callback.
        bus.register(handler, "override").post("override", 5);
        assertEquals(List.of(2, 4, 5), handler.events);
    }

    @Test
    void register_whenVisibilityBridgeExposesAnnotatedOverride_omitsImplicitContract() {
        final EventBus bus = EventBus.create();
        final ExposedSubscriber listener = new ExposedSubscriber();
        bus.register(listener).post("ignored").post("text", "delivered");

        assertTrue(bus.subscribers(String.class).isEmpty());
        assertEquals(List.of("delivered"), listener.events);
    }

    @Test
    void register_whenVisibilityBridgeAndOverloadShareRawType_preservesBothHandlers() {
        ListHandler listener = new ListHandler();
        EventBus bus = EventBus.create().register(listener);
        bus.post("base", List.of("base")).post("child", List.of(1));
        assertEquals(List.of(List.of("base"), List.of(1)), listener.events);
    }

    @Test
    void register_whenVisibilityBridgeAndOverloadShareRawType_preservesImplicitContract() {
        ListSubscriber listener = new ListSubscriber();
        EventBus bus = EventBus.create().register(listener);
        assertTrue(bus.hasSubscribers(null, List.class));
        bus.post(List.of("contract")).post("ints", List.of(1));
        assertEquals(List.of(List.of("contract")), listener.events);
        assertEquals(List.of(1), listener.ints);
    }

    @Test
    void register_whenUnrelatedOverloadSitsBesideVisibilityBridge_keepsBothHandlers() {
        final EventBus bus = EventBus.create();
        final RawHandler handler = new RawHandler();
        bus.register(handler);

        bus.post("base", 1).post("numbers", 2).post("base", "ignored");

        assertEquals(List.of(1), handler.events);
        assertEquals(1, handler.calls);
    }

    @Test
    void register_whenGenericOverloadSitsBesideVisibilityBridge_invokesEachMethodOnItsOwnChannel() {
        final GenericOverloadHandler handler = new GenericOverloadHandler();

        EventBus.create().register(handler).post("inherited", 1).post("overload", 2);

        assertEquals(List.of("inherited:1", "overload:2"), handler.events);
    }

    @Test
    void register_whenPublicSubclassOverridesHiddenGenericHandler_deliversOnce() {
        final HiddenBaseOverride handler = new HiddenBaseOverride();
        EventBus.create().register(handler).post("text");
        assertEquals(List.of("override:text"), handler.values);
    }

    // The bridge from Object reaches the override taking Number. Registering both would deliver twice.
    @ParameterizedTest
    @MethodSource("boundedOverrides")
    void register_whenPublicSubclassOverridesHiddenGenericMethodByErasure_deliversOnce(Object handler, List<String> values) {
        EventBus.create().register(handler).post(7).post("text");
        assertEquals(List.of("override:7"), values);
    }

    // Overrides that widen method access

    @Test
    void register_whenPublicOverrideBridgesProtectedMethod_deliversOnlyOnce() {
        ProtectedSubscriber listener = new ProtectedSubscriber();
        EventBus.create().register(listener).post("once");
        assertEquals(List.of("once"), listener.events);
    }

    @Test
    void register_whenPublicOverrideBridgesPackageMethod_suppressesImplicitAndAnnotatedContracts() {
        EventBus bus = EventBus.create();
        PackageSubscriber subscriber = new PackageSubscriber();
        PackageListener listener = new PackageListener();
        bus.register(subscriber).register(listener);
        assertFalse(bus.hasSubscribers(null, String.class));
        assertFalse(bus.hasSubscribers("interface", String.class));
        bus.post("ignored").post("interface", "ignored").post("class", "accepted");
        assertEquals(List.of("accepted"), subscriber.events);
        assertEquals(List.of("accepted"), listener.events);
    }

    @Test
    void register_whenPackagePrivateMethodSharesErasureAcrossPackages_ignoresUninheritedMethod() {
        final EventBus bus = EventBus.create();
        final CrossPackageBridgeChild child = new CrossPackageBridgeChild();
        bus.register(child);

        assertFalse(bus.hasSubscribers(null, String.class));
        bus.post("ignored").post("child", "delivered");
        assertEquals(List.of("delivered"), child.events);

        bus.register(child, "all").post("all", "once");
        assertEquals(List.of("delivered", "once"), child.events);
    }

    // Parameterized method types and arrays

    @Test
    void register_whenMethodBoundResolvesToParameterizedType_usesOnlyRawOverride() {
        ListOverride listener = new ListOverride();
        EventBus bus = EventBus.create().register(listener);
        assertFalse(bus.hasSubscribers("base", List.class));
        bus.post("child", List.of("first"));
        bus.register(listener, "all").post("all", List.of("second"));
        assertEquals(List.of(List.of("first"), List.of("second")), listener.events);
    }

    @Test
    void register_whenMethodBoundResolvesToGenericArray_usesOnlyRawOverride() {
        ListArrayOverride listener = new ListArrayOverride();
        List<?>[] first = { List.of("first") };
        List<?>[] second = { List.of("second") };
        EventBus bus = EventBus.create().register(listener);
        assertFalse(bus.hasSubscribers("base", List[].class));
        bus.post("base", first).post("child", first);
        bus.register(listener, "all").post("all", second);
        assertEquals(List.of((Object) first, (Object) second), listener.events);
    }

    @ParameterizedTest(name = "{0} array override")
    @MethodSource("arrayOverrides")
    void register_whenGenericMethodArrayParameterIsOverridden_resolvesBridgeOnce(String id, GenericArrayBase<String> listener) {
        final EventBus bus = EventBus.create().register(listener);
        assertFalse(bus.hasSubscribers("base", String[].class));
        bus.post("base", new String[] { "a" }).post(id, new String[] { "b" });
        assertEquals(List.of(id), listener.events);

        bus.register(listener, "all").post("all", new String[] { "c" });
        assertEquals(List.of(id, id), listener.events);
    }

    static class GenericHandler<T> {
        final List<Object> events = new ArrayList<>();

        @Subscribe(eventId = "base")
        public void handle(final T event) {
            events.add(event);
        }
    }

    static class NumberHandler<U extends Number> extends GenericHandler<U> {
        @Override
        @Subscribe(eventId = "numbers")
        public void handle(final Number event) {
            events.add(event);
        }
    }

    static final class IntegerHandler extends NumberHandler<Integer> {
    }

    static class Lists<T> extends GenericHandler<List<T>> {
    }

    public static final class StringLists extends Lists<String> {
        @Override
        @Subscribe(eventId = "strings")
        public void handle(List<String> event) {
            events.add(event);
        }
    }

    interface TextHandler {
        @Subscribe(eventId = "interface")
        void handle(String value);
    }

    // Here the implementation has the broader erased parameter, the reverse of a typical override.
    public static final class InheritedHandler extends GenericHandler<String> implements TextHandler {
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    static final class RawObjectHandler extends GenericHandler {
        @Override
        public void handle(final Object event) {
            events.add(event);
        }

        public void handle() {
        }

        public static void handle(final Long event) {
        }

        private void handle(final String event) {
        }
    }

    static class HiddenHandler {
        final List<String> events = new ArrayList<>();

        @Subscribe(eventId = "text")
        public void on(final String event) {
            events.add(event);
        }
    }

    // javac generates both on(String) for visibility and on(Object) for Subscriber.
    public static final class PublicSubscriber extends HiddenHandler implements Subscriber<String> {
    }

    static class HiddenOverride<T extends Number> extends GenericHandler<T> {
        @Override
        @Subscribe(eventId = "numbers", sticky = true)
        public void handle(final T event) {
            events.add(event);
        }
    }

    public static final class ExposedHandler extends HiddenOverride<Integer> {
    }

    static class GenericSubscriber<T> implements Subscriber<T> {
        final List<T> events = new ArrayList<>();

        @Override
        public void on(final T event) {
            events.add(event);
        }
    }

    static class HiddenSubscriber extends GenericSubscriber<String> {
        @Override
        @Subscribe(eventId = "text")
        public void on(final String event) {
            events.add(event);
        }
    }

    public static final class ExposedSubscriber extends HiddenSubscriber {
    }

    public static final class ListHandler extends GenericHandler<List<String>> {
        @Subscribe(eventId = "child")
        public void handle(List<Integer> event) {
            events.add(event);
        }
    }

    public static final class ListSubscriber extends GenericSubscriber<List<String>> {
        final List<Integer> ints = new ArrayList<>();

        @Subscribe(eventId = "ints")
        public void on(List<Integer> event) {
            ints.addAll(event);
        }
    }

    public static class PublicHandler<T extends Number> extends GenericHandler<T> {
        public void handle(final String unrelated) {
            events.add(unrelated);
        }
    }

    @SuppressWarnings("rawtypes")
    public static final class RawHandler extends PublicHandler {
        int calls;

        @Subscribe(eventId = "numbers")
        public void handle(final Number event) {
            calls++;
        }
    }

    static class HiddenGenericHandler<U> {
        final List<Object> events = new ArrayList<>();

        @Subscribe(eventId = "inherited")
        public void handle(final U event) {
            events.add("inherited:" + event);
        }
    }

    /** The compiler adds a visibility bridge handle(Object) next to the overload, whose erasure is handle(Number). */
    public static class GenericOverloadHandler extends HiddenGenericHandler<Number> {
        @Subscribe(eventId = "overload")
        public <M extends Number> void handle(final M event) {
            events.add("overload:" + event);
        }
    }

    static class HiddenGenericHandlerBase<T> {
        final List<String> values = new ArrayList<>();

        @Subscribe
        public void handle(T event) {
            values.add("base:" + event);
        }
    }

    public static class HiddenBaseOverride extends HiddenGenericHandlerBase<String> {
        @Override
        @Subscribe
        public void handle(String event) {
            values.add("override:" + event);
        }
    }

    public static class BoundedHiddenBaseOverride<U extends Number> extends HiddenGenericHandlerBase<U> {
        @Override
        @Subscribe
        public void handle(Number event) {
            values.add("override:" + event);
        }
    }

    static class HiddenGenericSubscriberBase<T> implements Subscriber<T> {
        final List<String> values = new ArrayList<>();

        @Override
        public void on(T event) {
            values.add("contract:" + event);
        }
    }

    public static class BoundedHiddenContractOverride<U extends Number> extends HiddenGenericSubscriberBase<U> {
        @Override
        @Subscribe
        public void on(Number event) {
            values.add("override:" + event);
        }
    }

    static class ProtectedBase<T> {
        protected void on(T event) {
        }
    }

    public static class PublicOverride extends ProtectedBase<String> {
        final List<String> events = new ArrayList<>();

        @Override
        @Subscribe
        public void on(String event) {
            events.add(event);
        }
    }

    public static final class ProtectedSubscriber extends PublicOverride implements Subscriber<String> {
    }

    static class PackageBase<T> {
        void on(T event) {
        }
    }

    public static class QualifiedOverride extends PackageBase<String> {
        final List<String> events = new ArrayList<>();

        @Override
        @Subscribe(eventId = "class")
        public void on(String event) {
            events.add(event);
        }
    }

    interface AnnotatedCallback<T> {
        @Subscribe(eventId = "interface")
        void on(T event);
    }

    public static final class PackageSubscriber extends QualifiedOverride implements Subscriber<String> {
    }

    public static final class PackageListener extends QualifiedOverride implements AnnotatedCallback<String> {
    }

    public static class PackagePrivateObjectBase {
        void on(final Object event) {
        }
    }

    public static final class CrossPackageBridgeChild extends CrossPackageBridgeMiddle {
        final List<String> events = new ArrayList<>();

        @Override
        @Subscribe(eventId = "child")
        public void on(final String event) {
            events.add(event);
        }
    }

    public static class MethodBound<A> {
        final List<Object> events = new ArrayList<>();

        @Subscribe(eventId = "base")
        public <B extends A> void handle(B event) {
            events.add(event);
        }
    }

    public static final class ListOverride extends MethodBound<List<String>> {
        @Override
        @SuppressWarnings("rawtypes")
        @Subscribe(eventId = "child")
        public void handle(List event) {
            events.add(event);
        }
    }

    public static final class ListArrayOverride extends MethodBound<List<String>[]> {
        @Override
        @SuppressWarnings("rawtypes")
        @Subscribe(eventId = "child")
        public void handle(List[] event) {
            events.add(event);
        }
    }

    public static class GenericArrayBase<A> {
        final List<String> events = new ArrayList<>();

        @Subscribe(eventId = "base")
        public <B extends A> void handle(final B[] event) {
            events.add("base");
        }
    }

    public static final class ConcreteArrayChild extends GenericArrayBase<String> {
        @Override
        @Subscribe(eventId = "child")
        public void handle(final String[] event) {
            events.add("child");
        }
    }

    public static final class GenericArrayChild extends GenericArrayBase<String> {
        @Override
        @Subscribe(eventId = "generic")
        public <C extends String> void handle(final C[] event) {
            events.add("generic");
        }
    }

    private static Stream<Arguments> boundedOverrides() {
        BoundedHiddenBaseOverride<Integer> annotated = new BoundedHiddenBaseOverride<>();
        BoundedHiddenContractOverride<Integer> subscriber = new BoundedHiddenContractOverride<>();
        return Stream.of(Arguments.argumentSet("annotated handler", annotated, annotated.values),
                Arguments.argumentSet("Subscriber.on", subscriber, subscriber.values));
    }

    private static Stream<Arguments> arrayOverrides() {
        return Stream.of(Arguments.of("child", new ConcreteArrayChild()), Arguments.of("generic", new GenericArrayChild()));
    }
}
