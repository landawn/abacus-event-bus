package com.landawn.abacus.eventbus;

import static com.landawn.abacus.eventbus.FixtureClassLoader.definingLoader;
import static com.landawn.abacus.eventbus.FixtureClassLoader.fixtureDefinitions;
import static com.landawn.abacus.eventbus.FixtureClassLoader.rewriteFixture;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.lang.reflect.Proxy;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import javax.tools.JavaCompiler;
import javax.tools.ToolProvider;

import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.objectweb.asm.ClassVisitor;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;

import com.landawn.abacus.TestBase;

/** Enforces all bounds of generic handlers and distinguishes equivalent intersection types. */
@Tag("unit")
public class EventBusIntersectionBoundTest extends TestBase {

    // Overrides by erasure

    @ParameterizedTest
    @ValueSource(strings = { "ErasedIntersectionImpl", "ParameterizedIntersectionChild", "RawIntersectionChild" })
    void register_whenOnlyTheMethodErasesAnIntersection_preservesBothBounds(String fixture, @TempDir final Path directory) throws Exception {
        final Path classes = compileErasedIntersectionFixtures(directory);
        try (URLClassLoader loader = new URLClassLoader(new URL[] { classes.toUri().toURL() }, getClass().getClassLoader())) {
            final Class<?> type = loader.loadClass("com.landawn.abacus.eventbus.ErasedIntersectionFixtures$" + fixture);
            final Object listener = type.getConstructor().newInstance();
            final EventBus bus = EventBus.create().register(listener);
            final Runnable onlyRunnable = () -> {
            };
            final RunnableCharSequence both = new RunnableCharSequence("ok");

            assertFalse(bus.hasSubscribers(onlyRunnable.getClass()));
            assertTrue(bus.hasSubscribers(RunnableCharSequence.class));
            bus.post(onlyRunnable).post(both);
            assertEquals(List.of(both), type.getField("events").get(listener));
        }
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

    @ParameterizedTest(name = "{0}")
    @MethodSource("rawIntersectionChildren")
    void register_whenRawIntermediateOverridesGenericIntersectionBase_acceptsRunnable(RawIntersectionMid<?> listener) {
        final Runnable onlyRunnable = () -> {
        };
        final RunnableCharSequence both = new RunnableCharSequence("ok");

        final EventBus bus = EventBus.create().register(listener);
        assertTrue(bus.hasSubscribers(onlyRunnable.getClass()));
        bus.post(onlyRunnable).post(both);
        assertEquals(List.of(onlyRunnable, both), listener.events);
    }

    // Equivalent and conflicting bounds

    /** The two declarations accept exactly the same events, so they do not conflict. */
    @Test
    void register_whenIntersectionBoundsDifferOnlyInOrder_registersOneHandler() {
        final ReorderedBoundsListener listener = new ReorderedBoundsListener();
        final EventBus bus = EventBus.create().register(listener);
        assertFalse(bus.hasSubscribers(String.class));
        bus.post("ignored").post(new RunnableText("all bounds"));
        assertEquals(1, listener.calls);
    }

    @Test
    void register_whenProxyInterfacesReorderEquivalentBounds_registersOneHandler() {
        final List<Object> proxied = new ArrayList<>();
        final Object proxy = Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] { RunnableTextComparable.class, RunnableComparableText.class },
                (self, method, args) -> switch (method.getName()) {
                    case "handle" -> {
                        proxied.add(args[0]);
                        yield null;
                    }
                    case "hashCode" -> System.identityHashCode(self);
                    case "equals" -> self == args[0];
                    default -> "proxy";
                });
        final RunnableText event = new RunnableText("proxy");
        final EventBus bus = EventBus.create().register(proxy);
        assertFalse(bus.hasSubscribers(RunnableCharSequence.class));
        bus.post(new RunnableCharSequence("missing comparable")).post(event);
        assertEquals(List.of(event), proxied);
    }

    @ParameterizedTest
    @ValueSource(classes = { LeftHandler.class, RightHandler.class })
    void register_whenTwoPathsDeclareEquivalentBoundsInDifferentOrders_enforcesBothBoundsOnce(Class<?> changedPath) throws Exception {
        // Model a dependency that changed one generic argument without changing the erased interface.
        // javac rejects inheriting BoundHandler<A> and BoundHandler<B> together in a single compilation.
        Map<String, byte[]> definitions = fixtureDefinitions(EventBusIntersectionBoundTest.class, BoundHandler.class, LeftHandler.class, RightHandler.class);
        definitions.put(DiamondHandler.class.getName(), rewriteFixture(DiamondHandler.class, writer -> new ClassVisitor(Opcodes.ASM9, writer) {
            @Override
            public void visit(int version, int access, String name, String signature, String superName, String[] interfaces) {
                String path = Type.getInternalName(changedPath);
                assertTrue(signature.contains(path + "<TA;>"));
                super.visit(version, access, name, signature.replace(path + "<TA;>", path + "<TB;>"), superName, interfaces);
            }
        }));
        Class<?> type = definingLoader(null, definitions, true).loadClass(DiamondHandler.class.getName());
        Object listener = type.getConstructor().newInstance();

        EventBus bus = EventBus.create().register(listener);
        bus.post(42).post(java.nio.CharBuffer.wrap("only text")).post("both");

        assertEquals(List.of("both"), type.getMethod("events").invoke(listener));
    }

    @Test
    void register_whenIntersectionBoundsDifferBeyondErasure_rejectsSharedProxyHandler() {
        final Object proxy = Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] { RunnableTextComparable.class, RunnableCloseable.class },
                (self, method, args) -> null);
        final EventBus bus = EventBus.create();
        final IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> bus.register(proxy));
        assertTrue(error.getMessage().contains("Conflicting @Subscribe"), error.getMessage());
        assertEquals(0, bus.countOfSubscribers());
    }

    // Resolved parameters, captured variables and arrays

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

    @Test
    void register_whenAnonymousClassCapturesMethodIntersectionBounds_requiresEveryBound() {
        final List<Integer> received = new ArrayList<>();
        final Object handler = capturingHandler(received);
        final EventBus bus = EventBus.create().register(handler);

        final Runnable onlyRunnable = () -> {
        };
        final RunnableCharSequence both = new RunnableCharSequence("abc");
        assertFalse(bus.hasSubscribers(onlyRunnable.getClass()));
        assertTrue(bus.hasSubscribers(RunnableCharSequence.class));

        bus.post(onlyRunnable).post("text").post(both);
        assertEquals(List.of(3), received);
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

    // Wildcard capture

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

    public interface AnnotatedIntersectionContract {
        @Subscribe
        <T extends Runnable & CharSequence> void handle(T event);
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

    interface RunnableTextComparable<T extends Runnable & CharSequence & Comparable<T>> {
        @Subscribe
        void handle(T event);
    }

    interface RunnableComparableText<T extends Runnable & Comparable<T> & CharSequence> {
        @Subscribe
        void handle(T event);
    }

    interface RunnableCloseable<T extends Runnable & AutoCloseable> {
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

    public interface BoundHandler<T> {
        List<Object> events();

        @Subscribe
        default void handle(T event) {
            events().add(event);
        }
    }

    public interface LeftHandler<T> extends BoundHandler<T> {
    }

    public interface RightHandler<T> extends BoundHandler<T> {
    }

    public static class DiamondHandler<A extends CharSequence & java.io.Serializable, B extends java.io.Serializable & CharSequence>
            implements LeftHandler<A>, RightHandler<A> {
        private final List<Object> events = new ArrayList<>();

        @Override
        public List<Object> events() {
            return events;
        }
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

    static final class ObjectAndCharSequenceSubscriber<T extends Object & CharSequence> implements Subscriber<T> {
        final List<CharSequence> values = new ArrayList<>();

        @Override
        public void on(final T event) {
            values.add(event);
        }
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

    private static Stream<Named<RawIntersectionMid<?>>> rawIntersectionChildren() {
        // Declare the type here: Eclipse does not infer RawIntersectionMid<?> for a subclass of the raw type.
        final RawIntersectionMid<?> parameterizedChild = new ParameterizedChildOfRawMid();
        final RawIntersectionMid<?> rawChild = new RawChildOfRawMid();
        return Stream.of(Named.of("parameterized child", parameterizedChild), Named.of("raw child", rawChild));
    }

    private static <T extends Runnable & CharSequence> Object capturingHandler(final List<Integer> received) {
        return new Object() {
            @Subscribe
            public void on(final T event) {
                event.run();
                received.add(event.length());
            }
        };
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
        Files.writeString(sourceFile, ERASED_INTERSECTION_SOURCE);

        final Path classes = Files.createDirectories(directory.resolve("classes"));
        final String classpath = String.join(File.pathSeparator,
                Path.of(EventBusIntersectionBoundTest.class.getProtectionDomain().getCodeSource().getLocation().toURI()).toString(),
                Path.of(EventBus.class.getProtectionDomain().getCodeSource().getLocation().toURI()).toString(),
                System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")));
        assertEquals(0, compiler.run(null, null, null, "-nowarn", "-classpath", classpath, "-d", classes.toString(), sourceFile.toString()));
        return classes;
    }

    private static final String ERASED_INTERSECTION_SOURCE = """
            package com.landawn.abacus.eventbus;

            import java.util.ArrayList;
            import java.util.List;

            public final class ErasedIntersectionFixtures {
                public static final class ErasedIntersectionImpl implements EventBusIntersectionBoundTest.AnnotatedIntersectionContract {
                    public final List<Runnable> events = new ArrayList<>();

                    @Override
                    public void handle(final Runnable event) {
                        events.add(event);
                    }
                }

                public static class GenericIntersectionMid<X> implements EventBusIntersectionBoundTest.AnnotatedIntersectionContract {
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
            """;
}
