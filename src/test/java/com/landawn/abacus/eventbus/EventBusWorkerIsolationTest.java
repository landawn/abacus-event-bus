package com.landawn.abacus.eventbus;

import static com.landawn.abacus.eventbus.EventBusJvmProbe.assertProbeSucceeds;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.ref.Reference;
import java.lang.ref.WeakReference;
import java.lang.reflect.Method;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.util.ThreadMode;

/** Default worker priority, application context isolation and first delivery. */
@Tag("unit")
@Timeout(15)
@ResourceLock("eventbus-shutdown-hooks")
class EventBusWorkerIsolationTest extends TestBase {

    @Test
    @Timeout(90)
    void newDefaultWorker_whenCreatorHasHighPriority_normalizesWorkerPriority() throws Exception {
        Method factory = defaultWorkerFactory();
        AtomicReference<Thread> created = new AtomicReference<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread creator = new Thread(() -> {
            int original = Thread.currentThread().getPriority();
            Thread.currentThread().setPriority(Thread.MAX_PRIORITY);
            try {
                if (Thread.currentThread().getPriority() == Thread.NORM_PRIORITY) {
                    throw new AssertionError("The creating thread kept normal priority, so the factory branch cannot be observed");
                }
                Thread worker = (Thread) factory.invoke(null, (Runnable) () -> {
                });
                created.set(worker);
            } catch (Throwable error) {
                failure.set(error);
            } finally {
                Thread.currentThread().setPriority(original);
            }
        }, "eventbus-priority-creator");
        creator.setPriority(Thread.MAX_PRIORITY);
        creator.setDaemon(true);
        creator.start();
        creator.join(5000);

        assertFalse(creator.isAlive());
        assertNull(failure.get());
        Thread worker = created.get();
        assertNotNull(worker);
        assertFalse(worker.isAlive(), "The factory must be observable without starting a pool worker");
        assertTrue(worker.isDaemon());
        assertTrue(worker.getName().startsWith("EventBus-worker-"), worker.getName());
        assertEquals(Thread.NORM_PRIORITY, worker.getPriority());
    }

    @Test
    @Timeout(90)
    void newDefaultWorker_whenCreatedByApplicationThread_doesNotInheritRequestContext() throws Exception {
        Method factory = defaultWorkerFactory();
        InheritableThreadLocal<Object> request = new InheritableThreadLocal<>() {
            @Override
            protected Object childValue(Object parentValue) {
                throw new IllegalStateException("Copying this request into a shared worker would abort submission");
            }
        };
        ClassLoader original = Thread.currentThread().getContextClassLoader();
        try {
            Thread.currentThread().setContextClassLoader(new ClassLoader(original) {
            });
            request.set(new Object());
            Thread worker = (Thread) factory.invoke(null, (Runnable) () -> {
            });
            assertSame(ClassLoader.getSystemClassLoader(), worker.getContextClassLoader());
        } finally {
            request.remove();
            Thread.currentThread().setContextClassLoader(original);
        }
    }

    @Test
    void newDefaultWorker_whenCallerIsUnloaded_releasesItsProtectionDomain() throws Exception {
        AtomicReference<Thread> worker = new AtomicReference<>();
        WeakReference<ClassLoader> application = createWorkerFromApplication(worker);
        assertNotNull(worker.get());
        awaitCollected(application);
        // A terminated worker releases its inherited context. Keep an unstarted one alive through the assertion.
        Reference.reachabilityFence(worker);
    }

    @Test
    @Timeout(90)
    void post_whenApplicationThreadStartsFirstDefaultWorker_runsWorkerInTopLevelGroup(@TempDir Path directory) throws Exception {
        assertProbeSucceeds(directory, "EVENTBUS_WORKER_GROUP_OK", DefaultWorkerGroupProbe.class);
    }

    public static class Application {
        public static Thread create(Method factory, Runnable task) throws ReflectiveOperationException {
            return (Thread) factory.invoke(null, task);
        }
    }

    /**
     * Starts the first default-executor worker from a thread in an application's own group: the worker must still
     * join the top-level group rather than the group of whichever thread happened to post first.
     */
    public static final class DefaultWorkerGroupProbe {
        public static void main(String[] args) throws Exception {
            System.out.println(describeFirstWorkerGroup(Thread.currentThread().getThreadGroup()));
        }

        static String describeFirstWorkerGroup(ThreadGroup expected) throws InterruptedException {
            EventBus bus = EventBus.create();
            AtomicReference<ThreadGroup> workerGroup = new AtomicReference<>();
            CountDownLatch delivered = new CountDownLatch(1);
            Subscriber<String> recorder = event -> {
                workerGroup.set(Thread.currentThread().getThreadGroup());
                delivered.countDown();
            };
            bus.register(recorder, "group", ThreadMode.THREAD_POOL_EXECUTOR);
            // In a fresh JVM no default worker exists yet, so this post creates one from the application thread.
            Thread poster = new Thread(new ThreadGroup("application"), () -> bus.post("group", "first"), "application-poster");
            poster.start();
            poster.join(5000);
            if (poster.isAlive() || !delivered.await(5, TimeUnit.SECONDS)) {
                return "Event was not delivered";
            }
            return workerGroup.get() == expected ? "EVENTBUS_WORKER_GROUP_OK" : "Worker joined group " + workerGroup.get().getName();
        }
    }

    private static Method defaultWorkerFactory() throws NoSuchMethodException {
        Method factory = EventBus.class.getDeclaredMethod("newDefaultWorker", Runnable.class);
        factory.setAccessible(true);
        return factory;
    }

    private static WeakReference<ClassLoader> createWorkerFromApplication(AtomicReference<Thread> worker) throws Exception {
        String name = Application.class.getName();
        byte[] bytes;
        try (var input = Application.class.getResourceAsStream("/" + name.replace('.', '/') + ".class")) {
            assertNotNull(input);
            bytes = input.readAllBytes();
        }
        var loader = new ClassLoader(Application.class.getClassLoader()) {
            Class<?> defineApplication() {
                return defineClass(name, bytes, 0, bytes.length);
            }
        };
        Method factory = defaultWorkerFactory();
        Method create = loader.defineApplication().getMethod("create", Method.class, Runnable.class);
        // Supply the task from the parent loader so the only application reference could be the creating stack.
        worker.set((Thread) create.invoke(null, factory, (Runnable) () -> {
        }));
        return new WeakReference<>(loader);
    }
}
