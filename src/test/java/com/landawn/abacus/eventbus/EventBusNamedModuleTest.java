package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.OutputStream;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import java.util.stream.Stream;

import javax.tools.JavaCompiler;
import javax.tools.ToolProvider;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.objectweb.asm.ClassReader;
import org.objectweb.asm.ClassVisitor;
import org.objectweb.asm.ClassWriter;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.util.ClassUtil;

/** Access to public, hidden and bridged subscribers across Java module boundaries. */
@Tag("unit")
public class EventBusNamedModuleTest extends TestBase {

    @ParameterizedTest(name = "opensTo={0}")
    @ValueSource(strings = { "abacus.event.bus", "abacus.common" })
    void register_whenNamedModuleOpensHandlerPackageToLibrary_deliversEvent(String opensTo, @TempDir Path directory) throws Exception {
        // Opening the package to abacus.common is what the ClassUtil.setAccessible fallback keeps working.
        assertEquals("delivered", runNamedModule(directory, "opens app.handlers to " + opensTo + ";", """
                package app.handlers;
                public class Main {
                    public static void main(String[] args) {
                        StringBuilder seen = new StringBuilder();
                        Object handler = new Object() {
                            @com.landawn.abacus.eventbus.Subscribe
                            public void on(String event) { seen.append(event); }
                        };
                        com.landawn.abacus.eventbus.EventBus.create().register(handler).post("delivered");
                        System.out.print("RESULT=" + seen);
                    }
                }
                """));
    }

    @Test
    void register_whenNamedModuleOnlyExportsPackage_invokesHiddenHandlersThroughPublicSupertypes(@TempDir Path directory) throws Exception {
        assertEquals("[class, interface, overload, final, boxed]", runNamedModule(directory, "exports app.handlers;", """
                package app.handlers;
                import com.landawn.abacus.eventbus.*;
                public class Main {
                    static final java.util.List<String> SEEN = new java.util.ArrayList<>();
                    public static class Base { public void handle(String event) { throw new AssertionError(); } }
                    public interface Handler<T> { void accept(T event); }
                    static class HiddenSubclass extends Base {
                        @Override @Subscribe public void handle(String event) { SEEN.add(event); }
                    }
                    static class HiddenImplementation implements Handler<String> {
                        @Override @Subscribe public void accept(String event) { SEEN.add(event); }
                    }
                    public static abstract class Overloads {
                        public void handle(String unrelated) { throw new AssertionError("wrong overload"); }
                        public abstract void handle(CharSequence event);
                    }
                    static class HiddenOverload extends Overloads {
                        @Override @Subscribe public void handle(CharSequence event) { SEEN.add(event.toString()); }
                    }
                    interface HiddenContract<T> { @Subscribe void on(T event); }
                    static class HiddenFinal { public final void on(String event) { SEEN.add(event); } }
                    // No visibility bridge is generated for a final method. The only public entry is the bridge on(Object).
                    public static class PublicBridge extends HiddenFinal implements HiddenContract<String> { }
                    // Reading this bridge's .class resource must work without opening the package.
                    static class HiddenBoxed implements Subscriber<Integer> {
                        @Override @Subscribe public void on(Integer event) { SEEN.add("boxed"); }
                        public void on(int unrelated) { throw new AssertionError("wrong overload"); }
                    }
                    public static void main(String[] args) {
                        EventBus.create().register(new HiddenSubclass()).post("class");
                        EventBus.create().register(new HiddenImplementation()).post("interface");
                        EventBus.create().register(new HiddenOverload()).post("overload");
                        EventBus.create().register(new PublicBridge()).post("final");
                        EventBus.create().register(new HiddenBoxed()).post(7);
                        System.out.print("RESULT=" + SEEN);
                    }
                }
                """));
    }

    /** Eclipse omits the bridge from on(CharSequence) to on(String) in these subscribers, so the bus calls on(String) reflectively. */
    @Test
    void register_whenHiddenSubscriberLacksBridge_invokesOverloadThroughExportedInterface(@TempDir Path directory) throws Exception {
        assertEquals("[annotated, plain]", runNamedModule(directory, "exports app.handlers;", """
                package app.handlers;
                import com.landawn.abacus.eventbus.*;
                public class Main {
                    static final java.util.List<String> SEEN = new java.util.ArrayList<>();
                    public interface TextHandler { void on(String event); }
                    static abstract class Annotated<T extends CharSequence> implements Subscriber<T> {
                        @Override @Subscribe public abstract void on(T event);
                        public void on(String event) { SEEN.add(event); }
                    }
                    static abstract class Plain<T extends CharSequence> implements Subscriber<T> {
                        @Override public abstract void on(T event);
                        public void on(String event) { SEEN.add(event); }
                    }
                    static class HiddenAnnotated extends Annotated<String> implements TextHandler { }
                    static class HiddenPlain extends Plain<String> implements TextHandler { }
                    public static void main(String[] args) {
                        EventBus.create().register(new HiddenAnnotated()).post("annotated");
                        EventBus.create().register(new HiddenPlain()).post("plain");
                        System.out.print("RESULT=" + SEEN);
                    }
                }
                """, "HiddenAnnotated", "HiddenPlain"));
    }

    /** Proxies receive the annotated Method reflectively. An ordinary Subscriber uses the direct interface call. */
    @Test
    void register_whenAnnotatedProxyInterfaceIsInClosedPackage_requiresAccessOnlyForProxy(@TempDir Path directory) throws Exception {
        assertEquals("direct,closed", runNamedModule(directory, "", """
                package app.handlers;
                import com.landawn.abacus.eventbus.*;
                import java.lang.reflect.*;
                public class Main {
                    public interface Listener extends Subscriber<String> {
                        @Override @Subscribe void on(String value);
                    }
                    public static void main(String[] args) {
                        StringBuilder seen = new StringBuilder();
                        Listener direct = new Listener() {
                            public void on(String value) { seen.append(value); }
                        };
                        EventBus bus = EventBus.create().register(direct).post("direct");
                        Object proxy = Proxy.newProxyInstance(Main.class.getClassLoader(), new Class<?>[] { Listener.class },
                                (self, method, parameters) -> null);
                        try {
                            bus.register(proxy);
                            throw new AssertionError("Proxy registration required an accessible annotated method");
                        } catch (InaccessibleObjectException expected) {
                            String message = expected.getMessage();
                            if (message == null || !message.contains("abacus.event.bus") || message.contains("abacus.common")) {
                                throw new AssertionError("Expected primary failure to name abacus.event.bus: " + message, expected);
                            }
                            Throwable[] suppressed = expected.getSuppressed();
                            if (suppressed.length != 1 || !(suppressed[0] instanceof InaccessibleObjectException)
                                    || suppressed[0].getMessage() == null || !suppressed[0].getMessage().contains("abacus.common")) {
                                throw new AssertionError("Expected single suppressed abacus.common failure", expected);
                            }
                            if (bus.countOfSubscribers() != 1) {
                                throw new AssertionError("Expected direct subscriber to remain registered: " + bus.countOfSubscribers());
                            }
                            seen.append(",closed");
                        }
                        System.out.print("RESULT=" + seen);
                    }
                }
                """));
    }

    @Test
    void register_whenNamedModuleLambdaExtendsPublicSuperinterface_invokesWithoutOpeningPackage(@TempDir Path directory) throws Exception {
        assertEquals("[consumer, exported, rejected]", runNamedModule(directory, "exports app.handlers;", """
                package app.handlers;
                import java.lang.reflect.InaccessibleObjectException;
                import java.util.function.Consumer;
                import com.landawn.abacus.eventbus.*;
                public class Main {
                    public interface PublicHandler<T> { void accept(T event); }
                    public interface GenericDefaultBase<T> {
                        default <M extends T> void on(M event) { throw new AssertionError("wrong generic default"); }
                    }
                    interface StringConsumer extends Consumer<String> {
                        @Override @Subscribe void accept(String event);
                    }
                    interface HiddenStringHandler extends PublicHandler<String> {
                        @Override @Subscribe void accept(String event);
                    }
                    interface HiddenOverloadSub extends GenericDefaultBase<String> {
                        @Subscribe void on(String event);
                    }
                    public static void main(String[] args) {
                        java.util.List<String> seen = new java.util.ArrayList<>();
                        StringConsumer consumer = seen::add;
                        HiddenStringHandler exported = seen::add;
                        EventBus.create().register(consumer).post("consumer");
                        EventBus.create().register(exported).post("exported");
                        HiddenOverloadSub unrelated = seen::add;
                        try {
                            EventBus.create().register(unrelated);
                            throw new AssertionError("Unrelated generic default overload must not satisfy access for HiddenOverloadSub.on(String)");
                        } catch (InaccessibleObjectException expected) {
                            seen.add("rejected");
                        }
                        System.out.print("RESULT=" + seen);
                    }
                }
                """));
    }

    @Test
    void register_whenProxyCombinesExportedAndHiddenInterfacesInEitherOrder_prefersExportedInterface(@TempDir Path directory) throws Exception {
        assertEquals("[first, second]", runNamedModule(directory, "exports app.handlers;", """
                package app.handlers;
                import java.lang.reflect.Proxy;
                import com.landawn.abacus.eventbus.*;
                public class Main {
                    public interface PublicIface { @Subscribe void on(String event); }
                    interface HiddenIface { @Subscribe void on(String event); }
                    public static void main(String[] args) {
                        java.util.List<String> seen = new java.util.ArrayList<>();
                        Object publicFirst = Proxy.newProxyInstance(Main.class.getClassLoader(),
                                new Class<?>[] { PublicIface.class, HiddenIface.class },
                                (self, method, params) -> { seen.add((String) params[0]); return null; });
                        Object hiddenFirst = Proxy.newProxyInstance(Main.class.getClassLoader(),
                                new Class<?>[] { HiddenIface.class, PublicIface.class },
                                (self, method, params) -> { seen.add((String) params[0]); return null; });
                        EventBus.create().register(publicFirst).post("first");
                        EventBus.create().register(hiddenFirst).post("second");
                        System.out.print("RESULT=" + seen);
                    }
                }
                """));
    }

    /**
     * Compiles {@code app.handlers.Main} into a named module, runs it in a child JVM and returns what it printed after {@code RESULT=}.
     *
     * @param withoutBridges nested classes of {@code Main} to strip of compiler bridges
     */
    private static String runNamedModule(Path directory, String packageDirective, String mainSource, String... withoutBridges) throws Exception {
        final Path modules = prepareModules(directory);
        final Path classes = compileModule(directory, modules, packageDirective, mainSource);
        for (final String nested : withoutBridges) {
            removeBridges(classes.resolve("app/handlers/Main$" + nested + ".class"));
        }
        return runModule(modules, classes, directory.resolve("output.txt"));
    }

    private static Path prepareModules(Path directory) throws Exception {
        // EventBus and abacus-common become separate automatic modules.
        final Path modules = Files.createDirectories(directory.resolve("modules"));
        final Path eventBusClasses = Path.of(EventBus.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        try (OutputStream out = Files.newOutputStream(modules.resolve("abacus-event-bus.jar"));
             JarOutputStream jar = new JarOutputStream(out);
             Stream<Path> files = Files.walk(eventBusClasses)) {
            // Skip unnamed-package classes (e.g. IDE-compiled tools in the same output folder): a module can't contain them.
            for (final Path file : (Iterable<Path>) files
                    .filter(p -> p.toString().endsWith(".class") && eventBusClasses.relativize(p).getNameCount() > 1)::iterator) {
                jar.putNextEntry(new JarEntry(eventBusClasses.relativize(file).toString().replace('\\', '/')));
                jar.write(Files.readAllBytes(file));
                jar.closeEntry();
            }
        }
        Files.copy(Path.of(ClassUtil.class.getProtectionDomain().getCodeSource().getLocation().toURI()), modules.resolve("abacus-common.jar"));
        Files.copy(Path.of(ClassReader.class.getProtectionDomain().getCodeSource().getLocation().toURI()), modules.resolve("asm.jar"));
        return modules;
    }

    private static Path compileModule(Path directory, Path modules, String packageDirective, String mainSource) throws Exception {
        final JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
        assertNotNull(compiler, "This test requires a JDK");
        final Path source = Files.createDirectories(directory.resolve("src/app/handlers"));
        Files.writeString(directory.resolve("src/module-info.java"), "module app { requires abacus.event.bus; " + packageDirective + " }");
        Files.writeString(source.resolve("Main.java"), mainSource);
        final Path classes = directory.resolve("classes");
        assertEquals(0, compiler.run(null, null, null, "-nowarn", "-d", classes.toString(), "--module-path", modules.toString(),
                directory.resolve("src/module-info.java").toString(), source.resolve("Main.java").toString()));
        return classes;
    }

    private static String runModule(Path modules, Path classes, Path output) throws Exception {
        final List<String> command = moduleCommand(modules, classes);
        final Process process = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(output.toFile()).start();
        try {
            // JVM startup alone can take over 15 seconds on a fully loaded machine.
            assertTrue(process.waitFor(60, TimeUnit.SECONDS), "Child JVM did not finish");
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
                // On Windows the child keeps the module JARs open until it is gone, which breaks @TempDir cleanup.
                assertTrue(process.waitFor(30, TimeUnit.SECONDS), "Child JVM did not terminate after cancellation");
            }
        }
        final String text = Files.readString(output, StandardCharsets.UTF_8);
        assertEquals(0, process.exitValue(), text);
        assertTrue(text.contains("RESULT="), text);
        return text.substring(text.indexOf("RESULT=") + "RESULT=".length()).lines().findFirst().orElse("");
    }

    private static List<String> moduleCommand(Path modules, Path classes) {
        final List<String> command = new ArrayList<>();
        command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
        // The fallback setAccessible path runs in this child. Inherit the agent so that execution is in the report.
        ManagementFactory.getRuntimeMXBean()
                .getInputArguments()
                .stream()
                .filter(argument -> argument.startsWith("-javaagent:") && argument.contains("jacoco"))
                .map(argument -> argument.contains("append=") ? argument : argument + ",append=true")
                .forEach(command::add);
        // Short-lived child JVM: avoid C2, G1, and large upfront reservations to shorten startup and reduce native commit.
        command.add("-Xms16m");
        command.add("-Xmx128m");
        command.add("-XX:+UseSerialGC");
        command.add("-XX:TieredStopAtLevel=1");
        command.add("-XX:CICompilerCount=2");
        command.add("-XX:ReservedCodeCacheSize=32m");
        // ALL-SYSTEM: abacus-common, as an automatic module, needs modules such as java.sql resolved.
        command.add("--add-modules");
        command.add("ALL-SYSTEM,org.objectweb.asm");
        command.add("--module-path");
        command.add(modules + File.pathSeparator + classes);
        command.add("-m");
        command.add("app/app.handlers.Main");
        return command;
    }

    /** Removes the bridges that javac, unlike Eclipse, generates in the given class file. */
    private static void removeBridges(Path classFile) throws Exception {
        final ClassReader reader = new ClassReader(Files.readAllBytes(classFile));
        final ClassWriter writer = new ClassWriter(reader, 0);
        final int[] removed = { 0 };
        reader.accept(new ClassVisitor(Opcodes.ASM9, writer) {
            @Override
            public MethodVisitor visitMethod(int access, String name, String descriptor, String signature, String[] exceptions) {
                if ((access & Opcodes.ACC_BRIDGE) != 0) {
                    removed[0]++;
                    return null;
                }
                return super.visitMethod(access, name, descriptor, signature, exceptions);
            }
        }, 0);
        assertTrue(removed[0] > 0, "Expected a bridge in " + classFile);
        Files.write(classFile, writer.toByteArray());
    }
}
