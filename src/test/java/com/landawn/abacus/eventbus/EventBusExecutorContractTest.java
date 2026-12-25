package com.landawn.abacus.eventbus;

import static com.landawn.abacus.eventbus.EventBusJvmProbe.assertProbeSucceeds;
import static com.landawn.abacus.eventbus.EventBusJvmProbe.dumpCoverageIfEnabled;
import static com.landawn.abacus.eventbus.EventBusJvmProbe.invokeShutdownHook;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import javax.tools.JavaCompiler;
import javax.tools.ToolProvider;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.util.ThreadMode;

/** Executor selection and the interaction between handler annotations and registration overrides. */
@Tag("unit")
@Timeout(90)
@ResourceLock("eventbus-shutdown-hooks")
public class EventBusExecutorContractTest extends TestBase {

    @Test
    void create_whenVendorReportsAndroid_usesAndroidThreadPool(@TempDir Path directory) throws Exception {
        Path classes = Files.createDirectories(directory.resolve("classes"));
        Path source = Files.createDirectories(directory.resolve("src/android/os")).resolve("AsyncTask.java");
        Files.writeString(source, """
                package android.os;
                import java.util.concurrent.Executor;
                import java.util.concurrent.Executors;
                public class AsyncTask {
                    public static final Executor SERIAL_EXECUTOR = Runnable::run;
                    public static final Executor THREAD_POOL_EXECUTOR = Executors.newFixedThreadPool(2, runnable -> {
                        Thread thread = new Thread(runnable, "android-stub-worker");
                        thread.setDaemon(true);
                        return thread;
                    });
                }
                """);
        JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
        assertNotNull(compiler, "This test requires a JDK");
        assertEquals(0, compiler.run(null, null, null, "-d", classes.toString(), source.toString()));

        assertProbeSucceeds(directory, "EVENTBUS_ANDROID_EXECUTOR_OK", Path.of(System.getProperty("java.home")), List.of(), true, classes,
                AndroidVendorProbe.class);
    }

    @Test
    void create_whenExecutorIsProvided_dispatchesThroughThatExecutor() throws InterruptedException {
        ExecutorService executor = Executors.newSingleThreadExecutor(task -> {
            Thread worker = new Thread(task, "eventbus-custom-executor");
            worker.setDaemon(true);
            return worker;
        });
        try {
            EventBus bus = EventBus.create("custom", executor);
            AtomicReference<Thread> callbackThread = new AtomicReference<>();
            AtomicReference<String> received = new AtomicReference<>();
            CountDownLatch delivered = new CountDownLatch(1);
            Object subscriber = new Object() {
                @Subscribe(threadMode = ThreadMode.THREAD_POOL_EXECUTOR)
                public void onEvent(String event) {
                    received.set(event);
                    callbackThread.set(Thread.currentThread());
                    delivered.countDown();
                }
            };
            bus.register(subscriber);
            bus.post("payload");

            assertTrue(delivered.await(5, TimeUnit.SECONDS), "Custom executor did not deliver the event");
            assertEquals("custom", bus.identifier());
            assertEquals("payload", received.get());
            assertNotSame(Thread.currentThread(), callbackThread.get());
            assertEquals("eventbus-custom-executor", callbackThread.get().getName());
        } finally {
            shutdownAndAwaitTermination(executor);
        }
    }

    @ParameterizedTest
    @NullSource
    @EnumSource(value = ThreadMode.class, names = { "DEFAULT", "THREAD_POOL_EXECUTOR" })
    void register_whenModeIsExplicitOrInherited_usesSelectedExecutorPolicy(ThreadMode override) {
        List<Runnable> queued = new ArrayList<>();
        EventBus bus = EventBus.create("mode-override", queued::add);
        Listener listener = new Listener();
        bus.register(listener, override);

        bus.post("payload");

        assertTrue(override == null || EventBus.isSupportedThreadMode(override));
        assertFalse(EventBus.isSupportedThreadMode(null));
        if (override == ThreadMode.DEFAULT) {
            assertTrue(queued.isEmpty());
        } else {
            assertNull(listener.value);
            assertEquals(1, queued.size());
            queued.getFirst().run();
        }
        assertEquals("payload", listener.value);
    }

    @Test
    void post_whenExecutorRunsInline_deliversOnPostingThread() {
        final EventBus bus = EventBus.create("direct-contract", Runnable::run);
        final Listener listener = new Listener();
        bus.register(listener);
        try {
            bus.post("你好🙂");
            assertSame(Thread.currentThread(), listener.thread);
            assertEquals("你好🙂", listener.value);
        } finally {
            bus.unregister(listener);
        }
    }

    @ParameterizedTest(name = "lambdaSubscriber={0}")
    @ValueSource(booleans = { false, true })
    void post_whenDefaultExecutorIsSelected_usesDaemonNormalPriorityWorker(boolean lambdaSubscriber) throws InterruptedException {
        EventBus bus = EventBus.create();
        CountDownLatch delivered = new CountDownLatch(1);
        AtomicReference<Thread> callbackThread = new AtomicReference<>();
        AtomicReference<String> received = new AtomicReference<>();
        Subscriber<String> callback = event -> {
            received.set(event);
            callbackThread.set(Thread.currentThread());
            delivered.countDown();
        };
        Object subscriber;
        if (lambdaSubscriber) {
            subscriber = callback;
            bus.register(callback, "worker", ThreadMode.THREAD_POOL_EXECUTOR);
        } else {
            subscriber = new Object() {
                @Subscribe(threadMode = ThreadMode.THREAD_POOL_EXECUTOR)
                public void onEvent(String event) {
                    callback.on(event);
                }
            };
            bus.register(subscriber, "worker");
        }
        bus.post("worker", "daemon-check \u03bb");

        assertTrue(delivered.await(5, TimeUnit.SECONDS), "Default executor did not deliver the event");
        Thread worker = callbackThread.get();
        assertNotNull(worker);
        assertNotSame(Thread.currentThread(), worker);
        assertTrue(worker.isDaemon(), "Default executor worker must be a daemon: " + worker.getName());
        assertEquals(Thread.NORM_PRIORITY, worker.getPriority());
        assertEquals("daemon-check \u03bb", received.get());
        bus.unregister(subscriber);
    }

    @Test
    void post_whenDefaultBusUsesMixedModes_honorsEachHandlerMode() throws InterruptedException {
        final EventBus bus = EventBus.getDefault();
        final CountDownLatch latch = new CountDownLatch(1);
        final AtomicReference<Thread> asyncThread = new AtomicReference<>();
        final AtomicReference<Thread> syncThread = new AtomicReference<>();
        final Object subscriber = new Object() {
            @Subscribe(threadMode = ThreadMode.THREAD_POOL_EXECUTOR, eventId = "daemon-async")
            public void onAsync(String event) {
                asyncThread.set(Thread.currentThread());
                latch.countDown();
            }

            @Subscribe(eventId = "daemon-sync")
            public void onSync(String event) {
                syncThread.set(Thread.currentThread());
            }
        };

        try {
            bus.register(subscriber);
            bus.post("daemon-sync", "s");
            bus.post("daemon-async", "a");

            assertTrue(latch.await(5, TimeUnit.SECONDS));
            assertTrue(asyncThread.get().isDaemon());
            // Regression guard: DEFAULT mode is unaffected by the executor change.
            assertEquals(Thread.currentThread(), syncThread.get());
        } finally {
            bus.unregister(subscriber);
        }
    }

    public static class Listener {
        Thread thread;
        String value;

        @Subscribe(threadMode = ThreadMode.THREAD_POOL_EXECUTOR)
        public void receive(String event) {
            thread = Thread.currentThread();
            value = event;
        }
    }

    /**
     * Loads EventBus with the vendor properties that select the Android executor and a stand-in {@code AsyncTask}
     * pool on the classpath. The desktop branch is what every other test runs.
     */
    public static final class AndroidVendorProbe {
        public static void main(String[] args) throws Exception {
            // The launcher overwrites -Djava.vendor, so set it before IOUtil reads the flag.
            System.setProperty("java.vendor", "Android");
            System.setProperty("java.vm.vendor", "Android");
            if (!com.landawn.abacus.util.IOUtil.IS_PLATFORM_ANDROID) {
                throw new AssertionError("java.vendor did not select the Android platform branch: " + System.getProperty("java.vendor"));
            }
            // A hook created from a system-group thread must still manage custom pools without
            // taking ownership of Android's shared executor.
            ThreadGroup system = Thread.currentThread().getThreadGroup();
            while (system.getParent() != null) {
                system = system.getParent();
            }
            EventBus bus = EventBus.create();
            try (ExecutorService first = Executors.newSingleThreadExecutor();
                 ExecutorService second = Executors.newSingleThreadExecutor()) {
                FutureTask<EventBus> create = new FutureTask<>(() -> EventBus.create("system", first));
                Thread.ofPlatform().group(system).daemon().start(create);
                create.get(5, TimeUnit.SECONDS);
                EventBus.create("main", second);
                invokeShutdownHook();
                if (!first.isShutdown() || !second.isShutdown()) {
                    throw new AssertionError("The Android branch failed to track both custom executors");
                }
            }
            CountDownLatch delivered = new CountDownLatch(1);
            AtomicReference<Thread> worker = new AtomicReference<>();
            AtomicReference<String> received = new AtomicReference<>();
            Subscriber<String> subscriber = event -> {
                worker.set(Thread.currentThread());
                received.set(event);
                delivered.countDown();
            };
            bus.register(subscriber, "android", ThreadMode.THREAD_POOL_EXECUTOR).post("android", "delivered");
            if (!delivered.await(5, TimeUnit.SECONDS)) {
                throw new AssertionError("Android executor did not deliver the event");
            }
            if (!"delivered".equals(received.get()) || worker.get() == Thread.currentThread() || !worker.get().isDaemon()) {
                throw new AssertionError("Incorrect Android executor delivery: " + received.get() + " on " + worker.get());
            }
            dumpCoverageIfEnabled();
            System.out.println("EVENTBUS_ANDROID_EXECUTOR_OK");
        }
    }
}
