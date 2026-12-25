package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.lang.management.ManagementFactory;
import java.lang.ref.WeakReference;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;

/** Bounded child JVMs and hook inspection shared by the executor tests. */
final class EventBusJvmProbe {

    private EventBusJvmProbe() {
    }

    /** Runs a probe's main method in a bounded child JVM and requires its success marker line. */
    static void assertProbeSucceeds(Path directory, String successLine, Class<?> probe, String... args) throws Exception {
        assertProbeSucceeds(directory, successLine, Path.of(System.getProperty("java.home")), List.of(), false, null, probe, args);
    }

    static void assertProbeSucceeds(Path directory, String successLine, Path javaHome, List<String> jvmOptions, boolean recordCoverage, Class<?> probe,
            String... args) throws Exception {
        assertProbeSucceeds(directory, successLine, javaHome, jvmOptions, recordCoverage, null, probe, args);
    }

    static void assertProbeSucceeds(Path directory, String successLine, Path javaHome, List<String> jvmOptions, boolean recordCoverage, Path classpathPrefix,
            Class<?> probe, String... args) throws Exception {
        String executable = System.getProperty("os.name").startsWith("Windows") ? "java.exe" : "java";
        List<String> command = new ArrayList<>();
        command.add(javaHome.resolve("bin").resolve(executable).toString());
        // Short-lived probe JVMs do not benefit from C2, G1, or large upfront reservations; keep native commit low on loaded hosts.
        command.add("-Xms16m");
        command.add("-Xmx128m");
        command.add("-XX:+UseSerialGC");
        command.add("-XX:TieredStopAtLevel=1");
        command.add("-XX:CICompilerCount=2");
        command.add("-XX:ReservedCodeCacheSize=32m");
        if (recordCoverage) {
            command.addAll(jacocoAgentArguments());
        }
        command.addAll(jvmOptions);
        command.add("-cp");
        String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        if (classpathPrefix != null) {
            classpath = classpathPrefix + File.pathSeparator + classpath;
        }
        command.add(classpath);
        command.add(probe.getName());
        command.addAll(List.of(args));
        Path output = directory.resolve(probe.getSimpleName() + ".log");
        Process process = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(output.toFile()).start();
        try {
            // JVM startup alone can take over 15 seconds on a fully loaded machine.
            assertTrue(process.waitFor(60, TimeUnit.SECONDS), "Child JVM did not complete");
            String diagnostics = Files.readString(output);
            assertEquals(0, process.exitValue(), diagnostics);
            assertTrue(diagnostics.lines().anyMatch(successLine::equals), diagnostics);
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
                assertTrue(process.waitFor(5, TimeUnit.SECONDS), "Child JVM did not terminate after cancellation");
            }
        }
    }

    private static List<String> jacocoAgentArguments() {
        return ManagementFactory.getRuntimeMXBean()
                .getInputArguments()
                .stream()
                .filter(argument -> argument.startsWith("-javaagent:") && argument.contains("jacoco"))
                .map(argument -> argument + ",dumponexit=false,append=true")
                .toList();
    }

    static void dumpCoverageIfEnabled() throws ReflectiveOperationException {
        final Class<?> runtime;
        try {
            runtime = Class.forName("org.jacoco.agent.rt.RT");
        } catch (ClassNotFoundException noCoverageAgent) {
            return;
        }
        Object agent = runtime.getMethod("getAgent").invoke(null);
        Class.forName("org.jacoco.agent.rt.IAgent").getMethod("dump", boolean.class).invoke(agent, false);
    }

    /** The registry itself is its monitor. Callers synchronize on it while inspecting or changing entries. */
    @SuppressWarnings("unchecked")
    static List<WeakReference<ExecutorService>> trackedExecutors() throws ReflectiveOperationException {
        Field registry = EventBus.class.getDeclaredField("HOOKED_EXECUTORS");
        registry.setAccessible(true);
        return (List<WeakReference<ExecutorService>>) registry.get(null);
    }

    static Thread shutdownProbe() throws ReflectiveOperationException {
        Method probe = EventBus.class.getDeclaredMethod("shutdownProbe");
        probe.setAccessible(true);
        synchronized (trackedExecutors()) {
            return (Thread) probe.invoke(null);
        }
    }

    static void invokeShutdownHook() throws ReflectiveOperationException {
        Method shutdown = EventBus.class.getDeclaredMethod("shutdownTrackedExecutors");
        shutdown.setAccessible(true);
        shutdown.invoke(null);
    }

    static Thread findShutdownHook(String name) throws Exception {
        Class<?> hooksClass = Class.forName("java.lang.ApplicationShutdownHooks");
        Field hooksField = hooksClass.getDeclaredField("hooks");
        hooksField.setAccessible(true);
        synchronized (hooksClass) {
            Map<?, ?> hooks = (Map<?, ?>) hooksField.get(null);
            for (Object hook : hooks.keySet()) {
                if (hook instanceof Thread thread && name.equals(thread.getName())) {
                    return thread;
                }
            }
        }
        throw new AssertionError("Shutdown hook was not registered: " + name);
    }
}
