package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.TestBase;

@Tag("unit")
public class EventBusDiscoveryRegressionTest extends TestBase {

    @Test
    void register_whenSubclassNarrowsType_usesBindingsOfBridgeOwner() {
        final EventBus bus = EventBus.create();
        final IntegerHandler handler = new IntegerHandler();
        bus.register(handler);

        bus.post("base", 1).post("numbers", 2).post("numbers", 3.5);

        assertEquals(List.of(2, 3.5), handler.events);
        assertTrue(bus.subscribers("base", Integer.class).isEmpty());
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
        List<?>[] event = { List.of("once") };
        EventBus bus = EventBus.create().register(listener);
        assertFalse(bus.hasSubscribers("base", List[].class));
        bus.register(listener, "all").post("all", event);
        assertEquals(List.of((Object) event), listener.events);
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

    @Test
    void register_whenPublicOverrideBridgesProtectedMethod_deliversOnlyOnce() {
        ProtectedSubscriber listener = new ProtectedSubscriber();
        EventBus.create().register(listener).post("once");
        assertEquals(List.of("once"), listener.events);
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

    @Test
    void register_whenVisibilityBridgeExposesHandler_findsAnnotatedContract() {
        final EventBus bus = EventBus.create();
        final PublicSubscriber handler = new PublicSubscriber();
        bus.register(handler);

        bus.post("unqualified").post("text", "qualified");

        assertEquals(List.of("qualified"), handler.events);
        assertTrue(bus.subscribers(String.class).isEmpty());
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

    @Test
    void register_whenRawSuperclassSuppliesTypedCallback_usesOnlyItsAnnotation() {
        final EventBus bus = EventBus.create();
        final RawTextSubscriber listener = new RawTextSubscriber();
        bus.postSticky("text", "retained").register(listener);

        assertFalse(bus.hasSubscribers(null, String.class));
        bus.post("ignored").post("text", "live");
        bus.register(listener, "other").post("other", "once");
        assertEquals(List.of("retained", "live", "once"), listener.events);
    }

    static class TextBase<T> {
        final List<String> events = new ArrayList<>();

        @Subscribe(eventId = "text", sticky = true)
        public void on(String event) {
            events.add(event);
        }
    }

    // The raw use erases T, but the inherited on(String) still implements Subscriber<String>.
    @SuppressWarnings("rawtypes")
    public static final class RawTextSubscriber extends TextBase implements Subscriber<String> {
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

    static class HiddenOverride<T extends Number> extends GenericHandler<T> {
        @Override
        @Subscribe(eventId = "numbers", sticky = true)
        public void handle(final T event) {
            events.add(event);
        }
    }

    public static final class ExposedHandler extends HiddenOverride<Integer> {
    }

    @Test
    void register_whenVisibilityBridgeExposesAnnotatedOverride_omitsImplicitContract() {
        final EventBus bus = EventBus.create();
        final ExposedSubscriber listener = new ExposedSubscriber();
        bus.register(listener).post("ignored").post("text", "delivered");

        assertTrue(bus.subscribers(String.class).isEmpty());
        assertEquals(List.of("delivered"), listener.events);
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

    @Test
    void register_whenVisibilityBridgeAndOverloadShareRawType_preservesBothHandlers() {
        ListHandler listener = new ListHandler();
        EventBus bus = EventBus.create().register(listener);
        bus.post("base", List.of("base")).post("child", List.of(1));
        assertEquals(List.of(List.of("base"), List.of(1)), listener.events);
    }

    public static final class ListHandler extends GenericHandler<List<String>> {
        @Subscribe(eventId = "child")
        public void handle(List<Integer> event) {
            events.add(event);
        }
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

    public static final class ListSubscriber extends GenericSubscriber<List<String>> {
        final List<Integer> ints = new ArrayList<>();

        @Subscribe(eventId = "ints")
        public void on(List<Integer> event) {
            ints.addAll(event);
        }
    }

    @Test
    void register_whenParameterizedOverrideMatchesThroughIntermediateClass_usesOverrideOnly() {
        StringLists listener = new StringLists();
        EventBus bus = EventBus.create().register(listener);
        assertFalse(bus.hasSubscribers("base", List.class));
        bus.post("strings", List.of("once"));
        assertEquals(List.of(List.of("once")), listener.events);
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

    @Test
    void register_whenEqualAnnotationsDisagreeOnEventType_requiresAnnotatedOverrideInEitherOrder() {
        EventBus bus = EventBus.create();
        assertThrows(IllegalArgumentException.class, () -> bus.register(new GenericFirstInteger()));
        assertThrows(IllegalArgumentException.class, () -> bus.register(new NumberFirstInteger()));
        assertEquals(0, bus.countOfSubscribers());

        ExplicitNumbers listener = new ExplicitNumbers();
        bus.register(listener).post(1).post(2.5);
        assertEquals(List.of(1, 2.5), listener.events);
    }

    interface GenericCallback<T> {
        @Subscribe
        void handle(T event);
    }

    interface NumberCallback {
        @Subscribe
        void handle(Number event);
    }

    static class GenericFirst<U extends Number> implements GenericCallback<U>, NumberCallback {
        @Override
        public void handle(Number event) {
        }
    }

    static class NumberFirst<U extends Number> implements NumberCallback, GenericCallback<U> {
        @Override
        public void handle(Number event) {
        }
    }

    static final class GenericFirstInteger extends GenericFirst<Integer> {
    }

    static final class NumberFirstInteger extends NumberFirst<Integer> {
    }

    static final class ExplicitNumbers extends GenericFirst<Integer> {
        final List<Number> events = new ArrayList<>();

        @Override
        @Subscribe
        public void handle(Number event) {
            events.add(event);
        }
    }

    @Test
    void register_whenInterfaceDelegatesToGenericImplementation_keepsClassSettings() {
        final EventBus bus = EventBus.create();
        final InheritedHandler handler = new InheritedHandler();
        bus.register(handler).post("interface", "ignored").post("base", "delivered");

        assertTrue(bus.subscribers("interface", String.class).isEmpty());
        assertEquals(List.of("delivered"), handler.events);
    }

    interface TextHandler {
        @Subscribe(eventId = "interface")
        void handle(String value);
    }

    // Here the implementation has the broader erased parameter, the reverse of a typical override.
    public static final class InheritedHandler extends GenericHandler<String> implements TextHandler {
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

    @Test
    void register_whenWildcardDependsOnLaterTypeParameters_propagatesBounds() {
        final EventBus bus = EventBus.create();
        final WildcardHandler handler = new WildcardHandler(new Owner<>());
        bus.register(handler);

        bus.post(1).post(2.5).post("ignored");

        assertEquals(List.of(1, 2.5), handler.events);
        assertFalse(bus.hasSubscribers(String.class));
    }

    static class Owner<T extends U, U extends V, V extends Number> {
        class Handler implements Subscriber<T> {
            final List<Object> events = new ArrayList<>();

            @Override
            public void on(final T event) {
                events.add(event);
            }
        }
    }

    static final class WildcardHandler extends Owner<?, ?, ?>.Handler {
        WildcardHandler(final Owner<?, ?, ?> owner) {
            owner.super();
        }
    }
}
