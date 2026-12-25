package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import com.landawn.abacus.TestBase;

/** Handler discovery, annotation precedence and implicit Subscriber callbacks. */
@Tag("unit")
public class EventBusHandlerInheritanceTest extends TestBase {

    // Inherited declarations and overrides

    @Test
    void register_whenSuperinterfaceDeclaresAnnotatedStaticMethod_ignoresIt() {
        final EventBus bus = EventBus.create();
        final StaticHelperImplementor handler = new StaticHelperImplementor();
        bus.register(handler);
        bus.post("text");
        assertEquals(List.of("text"), handler.values);
    }

    @Test
    void register_whenPublicHandlerIsInherited_deliversMatchingEvent() {
        EventBus eventBus = EventBus.create();
        InheritedSubscriberChild subscriber = new InheritedSubscriberChild();

        eventBus.register(subscriber, "inherited");
        eventBus.post("inherited", "inherited-event");

        assertEquals(List.of("inherited-event"), subscriber.receivedEvents);
    }

    @Test
    void register_whenSubclassOverridesHandler_usesSubclassMetadata() {
        EventBus eventBus = EventBus.create();
        ChildOverrideSubscriber subscriber = new ChildOverrideSubscriber();

        eventBus.register(subscriber);
        eventBus.post("base", "ignored");
        eventBus.post("child", "handled");

        assertEquals(List.of("handled"), subscriber.events);
    }

    @Test
    void register_whenGenericOverrideIsAnnotated_usesChildConfigurationOnce() {
        final EventBus bus = EventBus.create();
        final ConcreteHandler handler = new ConcreteHandler();
        bus.postSticky("parent", "wrong");
        bus.postSticky("child", "retained");
        bus.register(handler);
        bus.post("parent", "wrong");
        bus.post("child", "live");
        assertEquals(List.of("retained", "live"), handler.values);
        assertFalse(bus.hasSubscribers(Integer.class));
        assertTrue(bus.subscribers("parent", String.class).isEmpty());
    }

    @Test
    void register_whenGenericOverrideIsUnannotated_inheritsMetadataAndType() {
        final EventBus bus = EventBus.create();
        final InheritedAnnotation handler = new InheritedAnnotation();
        bus.register(handler);
        bus.post("parent", "\u03bb");
        assertEquals(List.of("\u03bb"), handler.values);
        assertFalse(bus.hasSubscribers(Integer.class));
    }

    @ParameterizedTest
    @MethodSource("overriddenSuperInterfaceSubscribers")
    void register_whenMultiplePathsReachAnOverriddenInterface_registersHandlerOnce(final StringHandle subscriber) {
        EventBus bus = EventBus.create();
        bus.register(subscriber);
        bus.post("event");

        assertEquals(List.of("event"), subscriber.events());
        assertEquals(List.of(subscriber), bus.subscribers(String.class));
    }

    @Test
    void register_whenSubinterfaceOverridesEventId_usesOnlyTheMostSpecificDeclaration() {
        EventBus bus = EventBus.create();
        IdOverrideAfterSuperInterface subscriber = new IdOverrideAfterSuperInterface();
        bus.register(subscriber);
        bus.post("unscoped");
        bus.post("strings", "scoped");

        assertEquals(List.of("scoped"), subscriber.events());
    }

    // Competing annotations on multiple inheritance paths

    @Test
    void register_whenClassAndInterfaceAnnotationsDiffer_prefersClassMetadata() {
        final EventBus bus = EventBus.create();
        final ClassWins handler = new ClassWins();
        bus.register(handler);
        bus.post("class", "correct");
        bus.post("interface", "wrong");
        assertEquals(List.of("correct"), handler.values);
    }

    @Test
    void register_whenDiamondInterfacesAgree_deliversSpecializedHandlerOnce() {
        EventBus bus = EventBus.create();
        DiamondHandler handler = new DiamondHandler();
        bus.register(handler);

        bus.post("diamond", "matching");
        bus.post("diamond", 42);
        bus.post("other", "wrong channel");

        assertEquals(List.of("matching"), handler.values);
        assertEquals(List.of(handler), bus.subscribers("diamond", String.class));
        assertFalse(bus.hasSubscribers(Integer.class));
    }

    @Test
    void register_whenInheritedAnnotationsConflict_requiresExplicitOverride() {
        final EventBus bus = EventBus.create();
        final IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> bus.register(new Conflicting()));
        assertTrue(error.getMessage().contains("Conflicting @Subscribe"));
        assertEquals(0, bus.countOfSubscribers());
        final ResolvedConflict handler = new ResolvedConflict();
        bus.register(handler);
        bus.post("resolved", "");
        bus.post("other", "wrong");
        assertEquals(1, handler.calls);
    }

    // Annotated overloads and the implicit Subscriber.on contract

    @Test
    void register_whenSubscriberHasOverloads_discoversOnlyGenericContract() {
        final EventBus bus = EventBus.create();
        final Overloaded handler = new Overloaded();
        bus.register(handler, "events");
        bus.post("events", "");
        bus.post("events", "\u03bb\ud83d\ude00");
        bus.post("events", Integer.MAX_VALUE);
        assertEquals(2, handler.strings);
        assertEquals(0, handler.integers);
        assertFalse(bus.hasSubscribers(Integer.class));
    }

    @Test
    void register_whenObjectSubscriberIsAnnotated_discoversContractAndAdditionalHandler() {
        EventBus bus = EventBus.create();
        AnnotatedObjectSubscriber handler = new AnnotatedObjectSubscriber();
        bus.register(handler);

        bus.post("text");
        bus.post(42);

        assertEquals(List.of("text", 42), handler.objects);
        assertEquals(List.of(42), handler.numbers);
        assertEquals(1, bus.countOfSubscribers());
    }

    @Test
    void register_whenPrimitiveAndBoxedOverloadsExist_keepsBothHandlers() {
        final EventBus bus = EventBus.create();
        final PrimitiveOverloads handler = new PrimitiveOverloads();
        bus.register(handler);
        bus.post(Integer.MIN_VALUE);
        assertEquals(1, handler.primitives);
        assertEquals(1, handler.boxes);
    }

    @Test
    void register_whenSubscriberContractIsOverriddenWithAnnotation_usesOverrideOnly() {
        // on(Object) is bridged to the annotated on(String), so the contract is that override, not a second handler.
        final EventBus bus = EventBus.create();
        final AnnotatedContractOverride handler = new AnnotatedContractOverride();
        bus.register(handler);
        bus.post("unqualified");
        bus.post("override", "qualified");
        assertEquals(List.of("qualified"), handler.values);
        assertTrue(bus.subscribers(String.class).isEmpty());
    }

    public interface StaticAnnotatedHelper {
        @Subscribe
        static void helper(String event) {
            throw new AssertionError("A static interface method is not a handler");
        }
    }

    public static class StaticHelperImplementor implements StaticAnnotatedHelper {
        final List<String> values = new ArrayList<>();

        @Subscribe
        public void onEvent(String event) {
            values.add(event);
        }
    }

    public static class Overloaded implements Subscriber<String> {
        int strings;
        int integers;

        @Override
        public void on(String event) {
            strings++;
        }

        public void on(Integer event) {
            integers++;
        }
    }

    public static class AnnotatedObjectSubscriber implements Subscriber<Object> {
        final List<Object> objects = new ArrayList<>();
        final List<Number> numbers = new ArrayList<>();

        @Override
        @Subscribe
        public void on(Object event) {
            objects.add(event);
        }

        @Subscribe
        public void onNumber(Number event) {
            numbers.add(event);
        }
    }

    public static class PrimitiveOverloads {
        int primitives;
        int boxes;

        @Subscribe
        public void handle(int value) {
            primitives++;
        }

        @Subscribe
        public void handle(Integer value) {
            boxes++;
        }
    }

    public static class AnnotatedContractOverride implements Subscriber<String> {
        final List<String> values = new ArrayList<>();

        @Override
        @Subscribe(eventId = "override")
        public void on(String event) {
            values.add(event);
        }
    }

    public static class InheritedSubscriberParent {
        final List<String> receivedEvents = new ArrayList<>();

        @Subscribe
        public void onEvent(String event) {
            receivedEvents.add(event);
        }
    }

    public static class InheritedSubscriberChild extends InheritedSubscriberParent {
    }

    public static class BaseOverrideSubscriber {
        @Subscribe(eventId = "base")
        public void onEvent(String event) {
            throw new AssertionError("Base subscriber metadata should be overridden");
        }
    }

    static final class ChildOverrideSubscriber extends BaseOverrideSubscriber {
        final List<String> events = new ArrayList<>();

        @Override
        @Subscribe(eventId = "child")
        public void onEvent(String event) {
            events.add(event);
        }
    }

    public interface GenericHandler<T> {
        @Subscribe(eventId = "parent", sticky = true)
        void handle(T event);
    }

    public static class ConcreteHandler implements GenericHandler<String> {
        final List<String> values = new ArrayList<>();

        @Override
        @Subscribe(eventId = "child", sticky = true)
        public void handle(String event) {
            values.add(event);
        }
    }

    public static class InheritedAnnotation implements GenericHandler<String> {
        final List<String> values = new ArrayList<>();

        @Override
        public void handle(String event) {
            values.add(event);
        }
    }

    interface GenericHandle<T> {
        @Subscribe
        void handle(T event);
    }

    interface StringHandle extends GenericHandle<String> {
        List<String> events();

        @Subscribe
        @Override
        default void handle(final String event) {
            events().add(event);
        }
    }

    // GenericHandle is a direct superinterface declared before StringHandle, so it is scanned first.
    static class SuperInterfaceDeclaredFirst implements GenericHandle<String>, StringHandle {
        final List<String> events = new ArrayList<>();

        @Override
        public List<String> events() {
            return events;
        }
    }

    static class SubInterfaceDeclaredFirst implements StringHandle, GenericHandle<String> {
        final List<String> events = new ArrayList<>();

        @Override
        public List<String> events() {
            return events;
        }
    }

    abstract static class AbstractGenericHandle implements GenericHandle<String> {
    }

    // GenericHandle is reached through the superclass, which is scanned before the declared StringHandle.
    static class SuperInterfaceViaSuperclass extends AbstractGenericHandle implements StringHandle {
        final List<String> events = new ArrayList<>();

        @Override
        public List<String> events() {
            return events;
        }
    }

    interface IdStringHandle extends GenericHandle<String> {
        List<String> events();

        @Subscribe(eventId = "strings")
        @Override
        default void handle(final String event) {
            events().add(event);
        }
    }

    static class IdOverrideAfterSuperInterface implements GenericHandle<String>, IdStringHandle {
        final List<String> events = new ArrayList<>();

        @Override
        public List<String> events() {
            return events;
        }
    }

    public interface ConfiguredInterface {
        @Subscribe(eventId = "interface")
        void handle(String event);
    }

    public static class ConfiguredBase {
        final List<String> values = new ArrayList<>();

        @Subscribe(eventId = "class")
        public void handle(String event) {
            values.add(event);
        }
    }

    public static class ClassWins extends ConfiguredBase implements ConfiguredInterface {
    }

    public interface DiamondRoot<T> {
        @Subscribe(eventId = "diamond")
        void handle(T event);
    }

    public interface DiamondLeft extends DiamondRoot<String> {
        @Override
        @Subscribe(eventId = "diamond")
        void handle(String event);
    }

    public interface DiamondRight extends DiamondRoot<String> {
        @Override
        @Subscribe(eventId = "diamond")
        void handle(String event);
    }

    public static class DiamondHandler implements DiamondLeft, DiamondRight {
        final List<String> values = new ArrayList<>();

        @Override
        public void handle(String event) {
            values.add(event);
        }
    }

    public interface OtherConfiguredInterface {
        @Subscribe(eventId = "other")
        void handle(String event);
    }

    public static class Conflicting implements ConfiguredInterface, OtherConfiguredInterface {
        @Override
        public void handle(String event) {
        }
    }

    public static class ResolvedConflict implements ConfiguredInterface, OtherConfiguredInterface {
        int calls;

        @Override
        @Subscribe(eventId = "resolved")
        public void handle(String event) {
            calls++;
        }
    }

    private static Stream<Arguments> overriddenSuperInterfaceSubscribers() {
        return Stream.of(Arguments.argumentSet("superinterface first", new SuperInterfaceDeclaredFirst()),
                Arguments.argumentSet("subinterface first", new SubInterfaceDeclaredFirst()),
                Arguments.argumentSet("superinterface inherited via superclass", new SuperInterfaceViaSuperclass()));
    }
}
