package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;

import javax.tools.JavaCompiler;
import javax.tools.ToolProvider;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.util.ThreadMode;

/** Exercises the compiled library with different versions of the contracts visible at runtime. */
@Tag("unit")
public class EventBusCompatibilityTest extends TestBase {

    @Test
    void initialize_whenCallbackContractIsBinaryIncompatible_reportsMissingMethod(@TempDir Path classes) throws Exception {
        compile(classes, "Subscriber", """
                package com.landawn.abacus.eventbus;
                public interface Subscriber<E> {
                    void accept(E event);
                }
                """);
        try (URLClassLoader loader = libraryLoader(classes, Subscriber.class.getName())) {
            AssertionError failure = assertThrows(AssertionError.class, () -> Class.forName(EventBus.class.getName(), true, loader));
            assertInstanceOf(NoSuchMethodException.class, failure.getCause());
            assertTrue(failure.getCause().getMessage().contains("Subscriber.on"));
        }
    }

    @Test
    void register_whenDependencyAddsThreadMode_rejectsOverrideAndAnnotationWithoutChangingRegistration(@TempDir Path classes) throws Exception {
        compile(classes, "ThreadMode", """
                package com.landawn.abacus.util;
                import com.landawn.abacus.eventbus.Subscribe;
                public enum ThreadMode {
                    DEFAULT, THREAD_POOL_EXECUTOR, NEW_MODE;
                    public static class Listener {
                        @Subscribe(threadMode = NEW_MODE)
                        public void on(String value) {}
                    }
                }
                """);
        try (URLClassLoader loader = libraryLoader(classes, ThreadMode.class.getName())) {
            Class<?> type = loader.loadClass(EventBus.class.getName());
            Class<?> modes = loader.loadClass(ThreadMode.class.getName());
            Object mode = modes.getField("NEW_MODE").get(null);
            Object listener = loader.loadClass(modes.getName() + "$Listener").getConstructor().newInstance();
            Object bus = type.getMethod("create").invoke(null);
            Method register = type.getMethod("register", Object.class, String.class, modes);

            assertUnsupportedMode(assertThrows(InvocationTargetException.class, () -> register.invoke(bus, listener, "id", mode)));
            assertUnsupportedMode(assertThrows(InvocationTargetException.class, () -> register.invoke(bus, listener, "id", null)));
            assertEquals(0, type.getMethod("countOfSubscribers").invoke(bus));
        }
    }

    @Test
    void register_whenAsmIsUnavailableAndHandlerLosesCapturedBound_rejectsRegistration(@TempDir Path classes) throws Exception {
        compile(classes, "Factory", """
                package fixtures;
                import com.landawn.abacus.eventbus.Subscribe;
                public class Factory {
                    public final Object subscriber = listener(null);
                    private static <T extends Number & Comparable<T>> Object listener(org.objectweb.asm.ClassVisitor optional) {
                        return new Object() {
                            @Subscribe public void on(T value) { value.compareTo(value); }
                        };
                    }
                }
                """);
        try (URLClassLoader loader = libraryLoader(classes, "org.objectweb.asm.")) {
            assertThrows(ClassNotFoundException.class, () -> loader.loadClass("org.objectweb.asm.ClassReader"));
            Class<?> type = loader.loadClass(EventBus.class.getName());
            Object bus = type.getMethod("create").invoke(null);
            Class<?> factory = loader.loadClass("fixtures.Factory");
            Object listener = factory.getField("subscriber").get(factory.getConstructor().newInstance());
            Method register = type.getMethod("register", Object.class);

            InvocationTargetException failure = assertThrows(InvocationTargetException.class, () -> register.invoke(bus, listener));
            TypeNotPresentException cause = assertInstanceOf(TypeNotPresentException.class, failure.getCause());
            assertEquals("org.objectweb.asm.ClassVisitor", cause.typeName());
            assertEquals(0, type.getMethod("countOfSubscribers").invoke(bus));
        }
    }

    private static void assertUnsupportedMode(InvocationTargetException failure) {
        IllegalArgumentException cause = assertInstanceOf(IllegalArgumentException.class, failure.getCause());
        assertTrue(cause.getMessage().contains("NEW_MODE"), cause.getMessage());
    }

    private static void compile(Path classes, String name, String source) throws Exception {
        JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
        assertNotNull(compiler, "JDK compiler is required");
        Path file = Files.writeString(classes.resolve(name + ".java"), source);
        assertEquals(0, compiler.run(null, null, null, "--release", "21", "-proc:none", "-d", classes.toString(), file.toString()));
    }

    private static URLClassLoader libraryLoader(Path classes, String replaced) throws Exception {
        // Only the library and the incompatible dependency need fresh definitions. Share the remaining
        // dependencies with the test JVM so each fixture uses the normal logging and executor infrastructure.
        ClassLoader dependencies = new ClassLoader(EventBus.class.getClassLoader()) {
            @Override
            protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
                if (name.startsWith("com.landawn.abacus.eventbus.") || name.startsWith(replaced)) {
                    throw new ClassNotFoundException(name);
                }
                return super.loadClass(name, resolve);
            }
        };
        return new URLClassLoader(new URL[] { classes.toUri().toURL(), EventBus.class.getProtectionDomain().getCodeSource().getLocation() }, dependencies);
    }
}
