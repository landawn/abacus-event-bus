package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import javax.tools.JavaCompiler;
import javax.tools.ToolProvider;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.landawn.abacus.CrossPackageBridgeMiddle;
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

    @Test
    void register_whenInnerSubclassSelfOrSwapBindsOwnerTypeVariable_resolvesBridgeOnce() {
        final EventBus bus = EventBus.create();
        final SelfBoundOwner<Integer>.Child selfChild = new SelfBoundOwner<Integer>().new Child();
        bus.register(selfChild);
        assertFalse(bus.hasSubscribers(null, Integer.class));
        bus.post(1).post("child", 2);
        assertEquals(List.of(2), selfChild.events);
        bus.register(selfChild, "all").post("all", 3);
        assertEquals(List.of(2, 3), selfChild.events);

        final EventBus swapBus = EventBus.create();
        final SwapBoundOwner<Integer, Double>.Swapped swapped = new SwapBoundOwner<Integer, Double>().new Swapped(new SwapBoundOwner<>());
        swapBus.register(swapped);
        assertFalse(swapBus.hasSubscribers(null, Integer.class));
        swapBus.post(10).post("swapped", 20);
        assertEquals(List.of(20), swapped.events);
        swapBus.register(swapped, "all").post("all", 30);
        assertEquals(List.of(20, 30), swapped.events);
    }

    public static class SelfBoundOwner<A extends Number> {
        public class Base<T> implements Subscriber<T> {
            final List<T> events = new ArrayList<>();

            @Override
            public void on(final T event) {
                events.add(event);
            }
        }

        public class Child extends Base<A> {
            @Override
            @Subscribe(eventId = "child")
            public void on(final A event) {
                super.on(event);
            }
        }
    }

    public static class SwapBoundOwner<A extends Number, B extends Number> {
        public class Base<T> implements Subscriber<T> {
            final List<T> events = new ArrayList<>();

            @Override
            public void on(final T event) {
                events.add(event);
            }
        }

        public class Swapped extends SwapBoundOwner<B, A>.Base<A> {
            Swapped(final SwapBoundOwner<B, A> owner) {
                owner.super();
            }

            @Override
            @Subscribe(eventId = "swapped")
            public void on(final A event) {
                super.on(event);
            }
        }
    }

    @Test
    void register_whenWildcardOwnerSubclassOverridesByErasure_resolvesBridgeOnce() {
        final EventBus unboundedBus = EventBus.create();
        final UnboundedWildcardChild unbounded = new UnboundedWildcardChild(new BoundedWildcardOwner<>());
        unboundedBus.register(unbounded);
        assertFalse(unboundedBus.hasSubscribers(null, Integer.class));
        unboundedBus.post(1).post("child", 2);
        assertEquals(List.of(2), unbounded.events);
        unboundedBus.register(unbounded, "all").post("all", 3);
        assertEquals(List.of(2, 3), unbounded.events);

        final EventBus lowerBus = EventBus.create();
        final LowerWildcardChild lower = new LowerWildcardChild(new BoundedWildcardOwner<>());
        lowerBus.register(lower);
        assertFalse(lowerBus.hasSubscribers(null, Integer.class));
        lowerBus.post(10).post("child", 20);
        assertEquals(List.of(20), lower.events);
        lowerBus.register(lower, "all").post("all", 30);
        assertEquals(List.of(20, 30), lower.events);
    }

    public static class BoundedWildcardOwner<T extends Number> {
        public class Base implements Subscriber<T> {
            final List<Number> events = new ArrayList<>();

            @Override
            public void on(final T event) {
                events.add(event);
            }
        }
    }

    public static final class UnboundedWildcardChild extends BoundedWildcardOwner<?>.Base {
        UnboundedWildcardChild(final BoundedWildcardOwner<?> owner) {
            owner.super();
        }

        @Override
        @Subscribe(eventId = "child")
        public void on(final Number event) {
            events.add(event);
        }
    }

    public static final class LowerWildcardChild extends BoundedWildcardOwner<? super Integer>.Base {
        LowerWildcardChild(final BoundedWildcardOwner<? super Integer> owner) {
            owner.super();
        }

        @Override
        @Subscribe(eventId = "child")
        public void on(final Number event) {
            events.add(event);
        }
    }

    @Test
    void register_whenGenericMethodArrayParameterIsOverridden_resolvesBridgeOnce() {
        final EventBus concreteBus = EventBus.create();
        final ConcreteArrayChild concrete = new ConcreteArrayChild();
        concreteBus.register(concrete);
        assertFalse(concreteBus.hasSubscribers("base", String[].class));
        concreteBus.post("base", new String[] { "a" }).post("child", new String[] { "b" });
        assertEquals(List.of("child"), concrete.events);
        concreteBus.register(concrete, "all").post("all", new String[] { "c" });
        assertEquals(List.of("child", "child"), concrete.events);

        final EventBus genericBus = EventBus.create();
        final GenericArrayChild generic = new GenericArrayChild();
        genericBus.register(generic);
        assertFalse(genericBus.hasSubscribers("base", String[].class));
        genericBus.post("base", new String[] { "a" }).post("generic", new String[] { "b" });
        assertEquals(List.of("generic"), generic.events);
        genericBus.register(generic, "all").post("all", new String[] { "c" });
        assertEquals(List.of("generic", "generic"), generic.events);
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

    @Test
    void register_whenCrossPackagePackagePrivateMethodSharesErasedSignature_ignoresUninheritedMethod() {
        final EventBus bus = EventBus.create();
        final CrossPackageBridgeChild child = new CrossPackageBridgeChild();
        bus.register(child);

        assertFalse(bus.hasSubscribers(null, String.class));
        bus.post("ignored").post("child", "delivered");
        assertEquals(List.of("delivered"), child.events);

        bus.register(child, "all").post("all", "once");
        assertEquals(List.of("delivered", "once"), child.events);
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

    @Test
    void register_whenRawNonStaticInnerSuperclassSitsBesideOverload_keepsBothHandlers() {
        final EventBus bus = EventBus.create();
        @SuppressWarnings("rawtypes")
        final RawOuterInnerChild child = new RawOuterInnerChild(new StringOuter());
        bus.register(child);

        assertTrue(bus.hasSubscribers("base", String.class));
        assertTrue(bus.hasSubscribers("overload", String.class));
        bus.post("base", "one").post("overload", "two");
        assertEquals(List.of("base:one"), child.baseEvents);
        assertEquals(List.of("two"), child.overloads);
    }

    static class OuterForInner<T> {
        class Base {
            final List<Object> baseEvents = new ArrayList<>();

            @Subscribe(eventId = "base")
            public void handle(final T event) {
                baseEvents.add("base:" + event);
            }
        }
    }

    static class StringOuter<X> extends OuterForInner<String> {
        class Inner extends Base {
        }
    }

    @SuppressWarnings("rawtypes")
    public static final class RawOuterInnerChild extends StringOuter.Inner {
        final List<String> overloads = new ArrayList<>();

        RawOuterInnerChild(final StringOuter outer) {
            outer.super();
        }

        @Subscribe(eventId = "overload")
        public void handle(final String event) {
            overloads.add(event);
        }
    }

    @Test
    void register_whenRawSubclassDeclaresUnannotatedObjectOverride_widensEventTypeToObject() {
        final EventBus bus = EventBus.create();
        final RawUnannotatedObjectOverride subscriber = new RawUnannotatedObjectOverride();

        assertThrows(IllegalArgumentException.class, () -> bus.register(subscriber));
        bus.register(subscriber, "raw");
        bus.post("raw", 42).post("raw", "hello");
        assertEquals(List.of(42, "hello"), subscriber.values);
    }

    public static class GenericSubBase<T> implements Subscriber<T> {
        final List<Object> values = new ArrayList<>();

        @Override
        public void on(final T event) {
            values.add("base:" + event);
        }
    }

    public static class StringSubMid<X> extends GenericSubBase<String> {
    }

    @SuppressWarnings("rawtypes")
    public static class RawUnannotatedObjectOverride extends StringSubMid {
        @Override
        public void on(final Object event) {
            values.add(event);
        }
    }

    @Test
    void register_whenHandlerUsesIntersectionBounds_requiresEveryBound() {
        final EventBus bus = EventBus.create();
        final IntersectionClassHandler<?> classHandler = new IntersectionClassHandler<>();
        final IntersectionMethodHandler methodHandler = new IntersectionMethodHandler();
        final IntersectionSubscriber<?> subHandler = new IntersectionSubscriber<>();
        bus.register(classHandler).register(methodHandler).register(subHandler);

        final Runnable onlyRunnable = () -> {
        };
        final RunnableCharSequence both = new RunnableCharSequence("ok");

        assertFalse(bus.hasSubscribers(onlyRunnable.getClass()));
        assertTrue(bus.hasSubscribers(RunnableCharSequence.class));

        bus.post(onlyRunnable).post("only-charseq").post(both);

        assertEquals(List.of(2), classHandler.lengths);
        assertEquals(List.of(2), methodHandler.lengths);
        assertEquals(List.of(2), subHandler.lengths);
    }

    static final class IntersectionClassHandler<T extends Runnable & CharSequence> {
        final List<Integer> lengths = new ArrayList<>();

        @Subscribe
        public void on(final T event) {
            event.run();
            lengths.add(event.length());
        }
    }

    static final class IntersectionMethodHandler {
        final List<Integer> lengths = new ArrayList<>();

        @Subscribe
        public <T extends Runnable & CharSequence> void on(final T event) {
            event.run();
            lengths.add(event.length());
        }
    }

    static final class IntersectionSubscriber<T extends Runnable & CharSequence> implements Subscriber<T> {
        final List<Integer> lengths = new ArrayList<>();

        @Override
        public void on(final T event) {
            event.run();
            lengths.add(event.length());
        }
    }

    static final class RunnableCharSequence implements Runnable, CharSequence {
        final String text;

        RunnableCharSequence(final String text) {
            this.text = text;
        }

        @Override
        public void run() {
        }

        @Override
        public int length() {
            return text.length();
        }

        @Override
        public char charAt(final int index) {
            return text.charAt(index);
        }

        @Override
        public CharSequence subSequence(final int start, final int end) {
            return text.subSequence(start, end);
        }
    }

    @Test
    void register_whenSiblingInterfacesUseZeroAndNegativeInterval_treatsMetadataAsEquivalent() {
        final EventBus bus = EventBus.create();
        final EquivalentIntervalImpl impl = new EquivalentIntervalImpl();
        bus.register(impl).post("a").post("b");
        assertEquals(List.of("a", "b"), impl.events);
    }

    interface ZeroIntervalContract {
        @Subscribe(intervalMillis = 0)
        void on(String event);
    }

    interface NegativeIntervalContract {
        @Subscribe(intervalMillis = -1)
        void on(String event);
    }

    static final class EquivalentIntervalImpl implements ZeroIntervalContract, NegativeIntervalContract {
        final List<String> events = new ArrayList<>();

        @Override
        public void on(final String event) {
            events.add(event);
        }
    }

    @Test
    void register_whenAgreeingSiblingInterfacesHaveDifferentOrder_selectsNarrowerMethodDeterministically() throws Exception {
        final var field = EventBus.class.getDeclaredField("classMetaSubMap");
        field.setAccessible(true);
        final ClassValue<?> cache = (ClassValue<?>) field.get(null);
        final List<?> order1 = (List<?>) cache.get(NarrowFirstOrder.class);
        final List<?> order2 = (List<?>) cache.get(GenericFirstOrder.class);

        final EventBus.SubIdentifier sub1 = (EventBus.SubIdentifier) order1.getFirst();
        final EventBus.SubIdentifier sub2 = (EventBus.SubIdentifier) order2.getFirst();
        assertEquals(String.class, sub1.method.getParameterTypes()[0]);
        assertEquals(String.class, sub2.method.getParameterTypes()[0]);
    }

    interface AgreeingGeneric<T> {
        @Subscribe(eventId = "agree")
        void on(T event);
    }

    interface AgreeingString {
        @Subscribe(eventId = "agree")
        void on(String event);
    }

    static final class NarrowFirstOrder implements AgreeingString, AgreeingGeneric<String> {
        @Override
        public void on(final String event) {
        }
    }

    static final class GenericFirstOrder implements AgreeingGeneric<String>, AgreeingString {
        @Override
        public void on(final String event) {
        }
    }

    @Test
    void register_whenLocalOrAnonymousClassCapturesMethodIntersectionBounds_requiresEveryBound() {
        final List<Integer> received = new ArrayList<>();
        final Object handler = makeStaticGenericMethodHandler(received);
        final EventBus bus = EventBus.create().register(handler);

        final Runnable onlyRunnable = () -> {
        };
        final RunnableCharSequence both = new RunnableCharSequence("abc");
        assertFalse(bus.hasSubscribers(onlyRunnable.getClass()));
        assertTrue(bus.hasSubscribers(RunnableCharSequence.class));

        bus.post(onlyRunnable).post("text").post(both);
        assertEquals(List.of(3), received);
    }

    private static <T extends Runnable & CharSequence> Object makeStaticGenericMethodHandler(final List<Integer> received) {
        return new Object() {
            @Subscribe
            public void on(final T event) {
                event.run();
                received.add(event.length());
            }
        };
    }

    @Test
    void register_whenWildcardCapturesIntersectionOrIncomparableBounds_requiresEveryBound() {
        final EventBus bus = EventBus.create();
        final IntersectionWildcardSub intersectionSub = new IntersectionWildcardSub(new IntersectionWildcardOwner<>());
        final IncomparableWildcardSub incomparableSub = new IncomparableWildcardSub(new RunnableWildcardOwner<>());
        bus.register(intersectionSub).register(incomparableSub);

        final Runnable onlyRunnable = () -> {
        };
        final RunnableCharSequence both = new RunnableCharSequence("abcd");
        assertFalse(bus.hasSubscribers(onlyRunnable.getClass()));
        assertFalse(bus.hasSubscribers(String.class));
        assertTrue(bus.hasSubscribers(RunnableCharSequence.class));

        bus.post(onlyRunnable).post("only-charseq").post(both);
        assertEquals(List.of(4), intersectionSub.lengths);
        assertEquals(List.of(4), incomparableSub.lengths);
    }

    static class IntersectionWildcardOwner<T extends Runnable & CharSequence> {
        class Handler implements Subscriber<T> {
            final List<Integer> lengths = new ArrayList<>();

            @Override
            public void on(final T event) {
                event.run();
                lengths.add(event.length());
            }
        }
    }

    static final class IntersectionWildcardSub extends IntersectionWildcardOwner<?>.Handler {
        IntersectionWildcardSub(final IntersectionWildcardOwner<?> owner) {
            owner.super();
        }
    }

    static class RunnableWildcardOwner<T extends Runnable> {
        class Handler implements Subscriber<T> {
            final List<Integer> lengths = new ArrayList<>();

            @Override
            public void on(final T event) {
                event.run();
                lengths.add(((CharSequence) event).length());
            }
        }
    }

    static final class IncomparableWildcardSub extends RunnableWildcardOwner<? extends CharSequence>.Handler {
        IncomparableWildcardSub(final RunnableWildcardOwner<? extends CharSequence> owner) {
            owner.super();
        }
    }

    @Test
    void register_whenPublicSubclassInheritsHiddenRawOverride_widensThroughVisibilityBridge() {
        final EventBus bus = EventBus.create();
        final PublicChildOfHiddenRaw subscriber = new PublicChildOfHiddenRaw();

        assertThrows(IllegalArgumentException.class, () -> bus.register(subscriber));
        bus.register(subscriber, "raw");
        bus.post("raw", 99).post("raw", "text");
        assertEquals(List.of(99, "text"), subscriber.values);
    }

    @SuppressWarnings("rawtypes")
    static class HiddenRawObjectOverride extends StringSubMid {
        @Override
        public void on(final Object event) {
            values.add(event);
        }
    }

    public static final class PublicChildOfHiddenRaw extends HiddenRawObjectOverride {
    }

    @Test
    void register_whenHandlerUsesGenericArrayOfIntersectionBound_requiresEveryArrayBound() {
        final EventBus bus = EventBus.create();
        final IntersectionArrayHandler handler = new IntersectionArrayHandler();
        bus.register(handler);

        final Runnable[] onlyRunnableArray = { () -> {
        } };
        final RunnableCharSequence[] bothArray = { new RunnableCharSequence("xy") };

        assertFalse(bus.hasSubscribers(Runnable[].class));
        assertTrue(bus.hasSubscribers(RunnableCharSequence[].class));

        bus.post(onlyRunnableArray).post(new String[] { "a" }).post(bothArray);
        assertEquals(List.of(2), handler.lengths);
    }

    static final class IntersectionArrayHandler {
        final List<Integer> lengths = new ArrayList<>();

        @Subscribe
        public <T extends Runnable & CharSequence> void on(final T[] events) {
            for (final T event : events) {
                event.run();
                lengths.add(event.length());
            }
        }
    }

    @Test
    void register_whenUnannotatedSubscriberHasObjectAndSecondaryBound_allowsUnqualifiedRegistration() {
        final EventBus bus = EventBus.create();
        final ObjectAndCharSequenceSubscriber<?> subscriber = new ObjectAndCharSequenceSubscriber<>();

        bus.register(subscriber);
        assertFalse(bus.hasSubscribers(Integer.class));
        assertTrue(bus.hasSubscribers(String.class));
        bus.post(42).post("accepted");
        assertEquals(List.of("accepted"), subscriber.values);
    }

    static final class ObjectAndCharSequenceSubscriber<T extends Object & CharSequence> implements Subscriber<T> {
        final List<CharSequence> values = new ArrayList<>();

        @Override
        public void on(final T event) {
            values.add(event);
        }
    }

    @Test
    void register_whenGenericArrayBindingUsesIntersectionBound_preservesEveryArrayBound() {
        final EventBus bus = EventBus.create();
        final IntersectionArraySubscriber<?> sub = new IntersectionArraySubscriber<>();
        final InheritedIntersectionArrayHandler<?> inherited = new InheritedIntersectionArrayHandler<>();
        bus.register(sub).register(inherited);

        final Runnable[] onlyRunnableArray = { () -> {
        } };
        final RunnableCharSequence[] bothArray = { new RunnableCharSequence("abc") };

        assertFalse(bus.hasSubscribers(Runnable[].class));
        assertTrue(bus.hasSubscribers(RunnableCharSequence[].class));

        bus.post(onlyRunnableArray).post(new String[] { "a" }).post(bothArray);
        assertEquals(List.of(3), sub.lengths);
        assertEquals(List.of(3), inherited.lengths);
    }

    static final class IntersectionArraySubscriber<T extends Runnable & CharSequence> implements Subscriber<T[]> {
        final List<Integer> lengths = new ArrayList<>();

        @Override
        public void on(final T[] events) {
            for (final T event : events) {
                event.run();
                lengths.add(event.length());
            }
        }
    }

    static class GenericArrayParamBase<U> {
        final List<Object> raw = new ArrayList<>();

        @Subscribe
        public void handle(final U event) {
            raw.add(event);
        }
    }

    static final class InheritedIntersectionArrayHandler<T extends Runnable & CharSequence> extends GenericArrayParamBase<T[]> {
        final List<Integer> lengths = new ArrayList<>();

        @Override
        public void handle(final T[] events) {
            for (final T event : events) {
                event.run();
                lengths.add(event.length());
            }
        }
    }

    @Test
    void register_whenNonRawUnannotatedOverrideErasesAnnotatedIntersectionMethod_preservesBounds(@TempDir final Path directory) throws Exception {
        final Path classes = compileErasedIntersectionFixtures(directory);
        try (URLClassLoader loader = new URLClassLoader(new URL[] { classes.toUri().toURL() }, getClass().getClassLoader())) {
            final Class<?> implType = loader.loadClass("com.landawn.abacus.eventbus.ErasedIntersectionFixtures$ErasedIntersectionImpl");
            final Object impl = implType.getConstructor().newInstance();
            final EventBus bus = EventBus.create().register(impl);

            final Runnable onlyRunnable = () -> {
            };
            final RunnableCharSequence both = new RunnableCharSequence("ok");

            assertFalse(bus.hasSubscribers(onlyRunnable.getClass()));
            assertTrue(bus.hasSubscribers(RunnableCharSequence.class));

            bus.post(onlyRunnable).post(both);
            assertEquals(List.of(both), implType.getField("events").get(impl));
        }
    }

    public interface AnnotatedIntersectionContract {
        @Subscribe
        <T extends Runnable & CharSequence> void handle(T event);
    }

    @Test
    void register_whenUnrelatedRawIntermediateSuperclassInheritsErasedIntersectionImpl_preservesBounds(@TempDir final Path directory) throws Exception {
        final Path classes = compileErasedIntersectionFixtures(directory);
        try (URLClassLoader loader = new URLClassLoader(new URL[] { classes.toUri().toURL() }, getClass().getClassLoader())) {
            final Runnable onlyRunnable = () -> {
            };
            final RunnableCharSequence both = new RunnableCharSequence("ok");

            final Class<?> paramType = loader.loadClass("com.landawn.abacus.eventbus.ErasedIntersectionFixtures$ParameterizedIntersectionChild");
            final Object paramChild = paramType.getConstructor().newInstance();
            final EventBus paramBus = EventBus.create().register(paramChild);
            assertFalse(paramBus.hasSubscribers(onlyRunnable.getClass()));
            assertTrue(paramBus.hasSubscribers(RunnableCharSequence.class));
            paramBus.post(onlyRunnable).post(both);
            assertEquals(List.of(both), paramType.getField("events").get(paramChild));

            final Class<?> rawType = loader.loadClass("com.landawn.abacus.eventbus.ErasedIntersectionFixtures$RawIntersectionChild");
            final Object rawChild = rawType.getConstructor().newInstance();
            final EventBus rawBus = EventBus.create().register(rawChild);
            assertFalse(rawBus.hasSubscribers(onlyRunnable.getClass()));
            assertTrue(rawBus.hasSubscribers(RunnableCharSequence.class));
            rawBus.post(onlyRunnable).post(both);
            assertEquals(List.of(both), rawType.getField("events").get(rawChild));
        }
    }

    /**
     * Compiles fixtures that override a method taking a {@code T extends Runnable & CharSequence} with one
     * taking the erased {@code Runnable} via {@code javac} (permitted by JLS 8.4.2, but rejected at compile time
     * by Eclipse JDT).
     */
    private static Path compileErasedIntersectionFixtures(final Path directory) throws Exception {
        final JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
        assertNotNull(compiler, "This test requires a JDK");

        final Path sourceDir = Files.createDirectories(directory.resolve("src/com/landawn/abacus/eventbus"));
        final Path sourceFile = sourceDir.resolve("ErasedIntersectionFixtures.java");
        Files.writeString(sourceFile, """
                package com.landawn.abacus.eventbus;

                import java.util.ArrayList;
                import java.util.List;

                public final class ErasedIntersectionFixtures {
                    public static final class ErasedIntersectionImpl implements EventBusDiscoveryRegressionTest.AnnotatedIntersectionContract {
                        public final List<Runnable> events = new ArrayList<>();

                        @Override
                        public void handle(final Runnable event) {
                            events.add(event);
                        }
                    }

                    public static class GenericIntersectionMid<X> implements EventBusDiscoveryRegressionTest.AnnotatedIntersectionContract {
                        public final List<Runnable> events = new ArrayList<>();

                        @Override
                        public void handle(final Runnable event) {
                            events.add(event);
                        }
                    }

                    public static final class ParameterizedIntersectionChild extends GenericIntersectionMid<String> {
                    }

                    @SuppressWarnings("rawtypes")
                    public static final class RawIntersectionChild extends GenericIntersectionMid {
                    }

                    public static class LocalOverrideOuter<X extends Runnable & CharSequence> {
                        public Object listener(final List<Object> events) {
                            class Base {
                                @Subscribe
                                public void on(final X event) {
                                    throw new AssertionError("overridden");
                                }
                            }
                            class Listener extends Base {
                                @Override
                                public void on(final Runnable event) {
                                    events.add(event);
                                }
                            }
                            return new Listener();
                        }
                    }
                }
                """);

        final Path classes = Files.createDirectories(directory.resolve("classes"));
        final String classpath = String.join(File.pathSeparator,
                Path.of(EventBusDiscoveryRegressionTest.class.getProtectionDomain().getCodeSource().getLocation().toURI()).toString(),
                Path.of(EventBus.class.getProtectionDomain().getCodeSource().getLocation().toURI()).toString(),
                System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")));
        assertEquals(0, compiler.run(null, null, null, "-nowarn", "-classpath", classpath, "-d", classes.toString(), sourceFile.toString()));
        return classes;
    }

    @Test
    void register_whenRawIntermediateOverridesGenericIntersectionBase_widensConsistentlyAcrossSubclasses() {
        final Runnable onlyRunnable = () -> {
        };
        final RunnableCharSequence both = new RunnableCharSequence("ok");

        final ParameterizedChildOfRawMid paramChild = new ParameterizedChildOfRawMid();
        final EventBus paramBus = EventBus.create().register(paramChild);
        assertTrue(paramBus.hasSubscribers(onlyRunnable.getClass()));
        paramBus.post(onlyRunnable).post(both);
        assertEquals(List.of(onlyRunnable, both), paramChild.events);

        final RawChildOfRawMid rawChild = new RawChildOfRawMid();
        final EventBus rawBus = EventBus.create().register(rawChild);
        assertTrue(rawBus.hasSubscribers(onlyRunnable.getClass()));
        rawBus.post(onlyRunnable).post(both);
        assertEquals(List.of(onlyRunnable, both), rawChild.events);
    }

    interface GenericIntersectionBase<T extends Runnable & CharSequence> {
        @Subscribe
        void handle(T event);
    }

    @SuppressWarnings("rawtypes")
    static class RawIntersectionMid<X> implements GenericIntersectionBase {
        final List<Runnable> events = new ArrayList<>();

        @Override
        public void handle(final Runnable event) {
            events.add(event);
        }
    }

    static final class ParameterizedChildOfRawMid extends RawIntersectionMid<String> {
    }

    @SuppressWarnings("rawtypes")
    static final class RawChildOfRawMid extends RawIntersectionMid {
    }

    /** Local and anonymous classes of a generic class. Their simple names are not raw types. */
    static class GenericOuter<X> {
        final List<Object> events;
        final Object initializerListener;

        GenericOuter(final List<Object> events) {
            this.events = events;
        }

        {
            abstract class Base implements Subscriber<String> {
            }
            class Listener extends Base {
                @Override
                @Subscribe
                public void on(final String event) {
                    events().add(event);
                }
            }
            initializerListener = new Listener();
        }

        List<Object> events() {
            return events;
        }

        Object localListener() {
            abstract class Base implements Subscriber<String> {
            }
            class Listener extends Base {
                @Override
                @Subscribe
                public void on(final String event) {
                    events.add(event);
                }
            }
            return new Listener();
        }

        Object anonymousListener() {
            abstract class Base implements Subscriber<String> {
            }
            return new Base() {
                @Override
                @Subscribe
                public void on(final String event) {
                    events.add(event);
                }
            };
        }

        Object multiLevelListener() {
            abstract class Base<T> {
                @Subscribe
                public void on(final T event) {
                    throw new AssertionError("overridden");
                }
            }
            abstract class Middle extends Base<String> {
            }
            class Listener extends Middle {
                @Override
                @Subscribe
                public void on(final String event) {
                    events.add(event);
                }
            }
            return new Listener();
        }
    }

    @Test
    void register_whenLocalClassIsEnclosedByGenericClass_registersOverrideOnce() {
        final List<Object> events = new ArrayList<>();
        final GenericOuter<Integer> outer = new GenericOuter<>(events);
        final List<Object> listeners = List.of(outer.localListener(), outer.anonymousListener(), outer.multiLevelListener(), outer.initializerListener);

        for (final Object listener : listeners) {
            events.clear();
            final EventBus bus = EventBus.create().register(listener);
            bus.post("once").post(1);
            assertEquals(List.of("once"), events, listener.getClass().getName());
            assertFalse(bus.hasSubscribers(Integer.class), listener.getClass().getName());
        }
    }

    static class SharedOwner<T> {
        final List<Object> events = new ArrayList<>();

        class Handler {
            @Subscribe
            public void on(final T event) {
                events.add(event);
            }
        }

        @SuppressWarnings("rawtypes")
        class RawMiddle extends SharedOwner.Handler {
            RawMiddle(final SharedOwner owner) {
                owner.super();
            }
        }
    }

    static final class RawInnerListener extends SharedOwner<String>.RawMiddle {
        RawInnerListener(final SharedOwner<String> owner) {
            owner.super(owner);
        }
    }

    /** RawMiddle extends the raw SharedOwner.Handler, so the String binding of its own owner does not apply to on(T). */
    @Test
    void register_whenInnerSuperclassIsRaw_ignoresBindingOfSharedOwner() {
        final SharedOwner<String> owner = new SharedOwner<>();
        EventBus.create().register(new RawInnerListener(owner)).post("text").post(1);
        assertEquals(List.of("text", 1), owner.events);
    }

    interface RunnableTextComparable<T extends Runnable & CharSequence & Comparable<T>> {
        @Subscribe
        void handle(T event);
    }

    interface RunnableComparableText<T extends Runnable & Comparable<T> & CharSequence> {
        @Subscribe
        void handle(T event);
    }

    // The type parameters belong to the interfaces because ecj, unlike javac, does not let handle(Runnable)
    // override a method that declares them itself.
    @SuppressWarnings("rawtypes")
    static final class ReorderedBoundsListener implements RunnableTextComparable, RunnableComparableText {
        int calls;

        @Override
        public void handle(final Runnable event) {
            calls++;
        }
    }

    record RunnableText(String value) implements Runnable, CharSequence, Comparable<RunnableText> {
        @Override
        public void run() {
        }

        @Override
        public int length() {
            return value.length();
        }

        @Override
        public char charAt(final int index) {
            return value.charAt(index);
        }

        @Override
        public CharSequence subSequence(final int start, final int end) {
            return value.subSequence(start, end);
        }

        @Override
        public int compareTo(final RunnableText other) {
            return value.compareTo(other.value);
        }
    }

    /** The two declarations accept exactly the same events, so they do not conflict. */
    @Test
    void register_whenIntersectionBoundsDifferOnlyInOrder_registersOneHandler() {
        final ReorderedBoundsListener listener = new ReorderedBoundsListener();
        EventBus.create().register(listener).post(new RunnableText("all bounds"));
        assertEquals(1, listener.calls);

        final List<Object> proxied = new ArrayList<>();
        final Object proxy = java.lang.reflect.Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[] { RunnableTextComparable.class, RunnableComparableText.class }, (self, method, args) -> switch (method.getName()) {
                    case "handle" -> {
                        proxied.add(args[0]);
                        yield null;
                    }
                    case "hashCode" -> System.identityHashCode(self);
                    case "equals" -> self == args[0];
                    default -> "proxy";
                });
        EventBus.create().register(proxy).post(new RunnableText("proxy"));
        assertEquals(1, proxied.size());
    }

    /** Base is not raw here, so its unannotated override by erasure inherits both bounds instead of widening to Runnable. */
    @Test
    void register_whenLocalClassOverridesByErasureInGenericClass_preservesEnclosingBounds(@TempDir final Path directory) throws Exception {
        final Path classes = compileErasedIntersectionFixtures(directory);
        try (URLClassLoader loader = new URLClassLoader(new URL[] { classes.toUri().toURL() }, getClass().getClassLoader())) {
            final Class<?> outer = loader.loadClass("com.landawn.abacus.eventbus.ErasedIntersectionFixtures$LocalOverrideOuter");
            final List<Object> events = new ArrayList<>();
            final Object listener = outer.getMethod("listener", List.class).invoke(outer.getConstructor().newInstance(), events);
            final RunnableText match = new RunnableText("both bounds");
            final Runnable onlyRunnable = () -> {
            };

            EventBus.create().register(listener).post(match).post(onlyRunnable);

            assertEquals(List.of(match), events);
        }
    }

    interface RunnableContract extends Subscriber<Runnable> {
    }

    interface AnnotatedIntegerContract extends Subscriber<Integer> {
        @Override
        @Subscribe(eventId = "integers")
        void on(Integer event);
    }

    /** The annotated method implements the contract of only one interface. That must not hide the conflict with the other. */
    @Test
    void register_whenProxyAnnotatesOnlyOneOfTwoConflictingContracts_rejectsEitherOrder() {
        final Class<?>[][] orders = { { RunnableContract.class, AnnotatedIntegerContract.class }, { AnnotatedIntegerContract.class, RunnableContract.class } };
        for (final Class<?>[] order : orders) {
            final Object proxy = java.lang.reflect.Proxy.newProxyInstance(getClass().getClassLoader(), order,
                    (self, method, args) -> "hashCode".equals(method.getName()) ? (Object) System.identityHashCode(self) : null);
            final EventBus bus = EventBus.create();
            final IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> bus.register(proxy));
            assertTrue(error.getMessage().contains("Conflicting generic bindings"), error.getMessage());
            assertEquals(0, bus.countOfSubscribers());
        }
    }

    public abstract static class TypedTextHandler<T extends CharSequence> implements Subscriber<T> {
        final List<Object> events = new ArrayList<>();

        @Override
        public abstract void on(T event);

        @Subscribe(eventId = "text")
        public void on(final String event) {
            events.add(event);
        }
    }

    /** on(T) becomes on(String) here, so the inherited overload implements the contract through two bridges. */
    public static class OverloadedTextHandler extends TypedTextHandler<String> {
    }

    /** Check the route too. A second, broken bridge can throw AbstractMethodError without recording a delivery. */
    @Test
    void register_whenBridgeLeadsToAnotherBridge_usesOnlyFinalMethod() {
        final OverloadedTextHandler handler = new OverloadedTextHandler();
        final EventBus bus = EventBus.create().register(handler);

        assertFalse(bus.hasSubscribers(String.class));
        bus.post("ignored").post("text", "accepted");
        assertEquals(List.of("accepted"), handler.events);

        // An ID override puts every handler on one channel, where a second registration would deliver twice.
        handler.events.clear();
        bus.register(handler, "all").post("all", "once");
        assertEquals(List.of("once"), handler.events);
    }

    static class ComparableNumberHandler<T extends Number & Comparable<T>> implements Subscriber<T> {
        final List<Object> events = new ArrayList<>();

        @Override
        public void on(final T event) {
            throw new AssertionError("Overridden");
        }
    }

    @SuppressWarnings("rawtypes")
    static final class RawNumberHandler extends ComparableNumberHandler {
        @Override
        public void on(final Number event) {
            events.add(event);
        }
    }

    /** The override accepts any Number. It is reached through the superclass's bridge, which used to hide it. */
    @Test
    void register_whenRawSubclassOverridesThroughInheritedBridge_widensEventType() {
        final RawNumberHandler handler = new RawNumberHandler();
        final java.util.concurrent.atomic.AtomicInteger notComparable = new java.util.concurrent.atomic.AtomicInteger(2);

        EventBus.create().register(handler).post(1).post(notComparable).post("ignored");

        assertEquals(List.of(1, notComparable), handler.events);
    }

    static class BatchHandler<T> {
        final List<Object> events = new ArrayList<>();

        @Subscribe
        public void on(final List<T> batch) {
            events.add(batch);
        }
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    static final class RawBatchHandler extends BatchHandler implements Subscriber<List<String>> {
    }

    @Test
    void register_whenRawSuperclassImplementsParameterizedContract_deliversOnce() {
        final RawBatchHandler handler = new RawBatchHandler();

        EventBus.create().register(handler).post(List.of("batch")).post("ignored");

        assertEquals(List.of(List.of("batch")), handler.events);
    }

    static class HiddenGenericHandler<U> {
        final List<Object> events = new ArrayList<>();

        @Subscribe(eventId = "inherited")
        public void handle(final U event) {
            events.add("inherited:" + event);
        }
    }

    public static class GenericMethodBase<T> {
        final List<Number> events = new ArrayList<>();

        @Subscribe(eventId = "numbers")
        public <U extends Number> void on(final U event) {
            events.add(event);
        }
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    public static class RawMethodHandler extends GenericMethodBase implements Subscriber<Number> {
    }

    @Test
    void register_whenRawSuperclassErasesMethodVariables_usesOnlyInheritedAnnotation() {
        final RawMethodHandler handler = new RawMethodHandler();
        final EventBus bus = EventBus.create().register(handler);
        assertFalse(bus.hasSubscribers(Integer.class));
        bus.post(1).post("numbers", 2).register(handler, "override").post("override", 3);
        assertEquals(List.of(2, 3), handler.events);
    }

    /** The compiler adds a visibility bridge handle(Object) next to the overload, whose erasure is handle(Number). */
    public static class GenericOverloadHandler extends HiddenGenericHandler<Number> {
        @Subscribe(eventId = "overload")
        public <M extends Number> void handle(final M event) {
            events.add("overload:" + event);
        }
    }

    @Test
    void register_whenGenericOverloadSitsBesideVisibilityBridge_invokesEachMethodOnItsOwnChannel() {
        final GenericOverloadHandler handler = new GenericOverloadHandler();

        EventBus.create().register(handler).post("inherited", 1).post("overload", 2);

        assertEquals(List.of("inherited:1", "overload:2"), handler.events);
    }

    interface BoundedCallback<T> {
        @Subscribe(eventId = "inherited")
        void handle(T event);
    }

    interface BoundedNumberCallback<T extends Number> extends BoundedCallback<T> {
    }

    interface BoundedTextCallback<T extends CharSequence> extends BoundedCallback<T> {
    }

    @SuppressWarnings("rawtypes")
    static final class AnnotatedRawOverride implements BoundedNumberCallback, BoundedTextCallback {
        final List<Object> events = new ArrayList<>();

        @Override
        @Subscribe(eventId = "override")
        public void handle(final Object event) {
            events.add(event);
        }
    }

    @SuppressWarnings("rawtypes")
    static final class UnannotatedRawOverride implements BoundedNumberCallback, BoundedTextCallback {
        @Override
        public void handle(final Object event) {
        }
    }

    /** No event type satisfies both raw interfaces, but that only matters while one of their declarations is in effect. */
    @Test
    void register_whenRawInterfacesHaveIncompatibleBounds_requiresAnnotatedOverride() {
        final AnnotatedRawOverride handler = new AnnotatedRawOverride();
        final EventBus bus = EventBus.create().register(handler).post("inherited", 1).post("override", 2).post("override", "text");
        assertEquals(List.of(2, "text"), handler.events);

        assertThrows(IllegalArgumentException.class, () -> bus.register(new UnannotatedRawOverride()));
        assertEquals(1, bus.countOfSubscribers());
    }
}
