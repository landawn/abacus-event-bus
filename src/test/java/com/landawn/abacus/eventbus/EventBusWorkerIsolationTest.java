package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.lang.ref.Reference;
import java.lang.ref.WeakReference;
import java.lang.reflect.Method;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.ResourceLock;

import com.landawn.abacus.TestBase;

@Tag("unit")
@Timeout(15)
@ResourceLock("eventbus-shutdown-hooks")
class EventBusWorkerIsolationTest extends TestBase {

    @Test
    void defaultWorker_doesNotRetainCallingApplicationsProtectionDomain() throws Exception {
        AtomicReference<Thread> worker = new AtomicReference<>();
        WeakReference<ClassLoader> application = createWorkerFromApplication(worker);
        assertNotNull(worker.get());
        awaitCollected(application);
        // A terminated worker releases its inherited context. Keep an unstarted one alive through the assertion.
        Reference.reachabilityFence(worker);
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
        Method factory = EventBus.class.getDeclaredMethod("newDefaultWorker", Runnable.class);
        factory.setAccessible(true);
        Method create = loader.defineApplication().getMethod("create", Method.class, Runnable.class);
        // Supply the task from the parent loader so the only application reference could be the creating stack.
        worker.set((Thread) create.invoke(null, factory, (Runnable) () -> {
        }));
        return new WeakReference<>(loader);
    }

    public static class Application {
        public static Thread create(Method factory, Runnable task) throws ReflectiveOperationException {
            return (Thread) factory.invoke(null, task);
        }
    }

    @Test
    void topLevelThreadGroup_skipsVirtualThreadGroupForNestedPlatformThreads() throws Exception {
        ThreadGroup virtual = Thread.ofVirtual().unstarted(() -> {
        }).getThreadGroup();
        assertUsesMainGroup(new ThreadGroup(virtual, "application"));
    }

    @Test
    void topLevelThreadGroup_skipsApplicationDefinedSiblingOfMain() throws Exception {
        ThreadGroup system = Thread.currentThread().getThreadGroup();
        while (system.getParent() != null) {
            system = system.getParent();
        }
        // A container can put its own ThreadGroup subclass directly below the system group.
        // Retaining even the group object then keeps the defining application loader alive.
        ThreadGroup application = new ThreadGroup(system, "application") {
            @Override
            public int activeGroupCount() {
                if (Thread.currentThread().getThreadGroup() == this) {
                    throw new AssertionError("Selecting a worker group must not call application group methods");
                }
                return super.activeGroupCount();
            }
        };
        assertUsesMainGroup(application);
    }

    @Test
    void regularChildGroup_whenManyGroupsPrecedeMain_stillPrefersMain() throws Exception {
        ThreadGroup root = new ThreadGroup("root");
        // Retain all children so a partial enumeration cannot appear complete after GC.
        ThreadGroup[] groups = new ThreadGroup[32];
        for (int i = 0; i < groups.length; i++) {
            groups[i] = new ThreadGroup(root, "group-" + i);
        }
        ThreadGroup main = new ThreadGroup(root, "main");
        Method lookup = EventBus.class.getDeclaredMethod("regularChildGroup", ThreadGroup.class);
        lookup.setAccessible(true);

        assertSame(main, lookup.invoke(null, root));
        Reference.reachabilityFence(groups);
    }

    private static void assertUsesMainGroup(ThreadGroup postingGroup) throws Exception {
        Method topLevel = EventBus.class.getDeclaredMethod("topLevelThreadGroup");
        topLevel.setAccessible(true);
        FutureTask<ThreadGroup> lookup = new FutureTask<>(() -> (ThreadGroup) topLevel.invoke(null));
        Thread.ofPlatform().group(postingGroup).daemon().start(lookup);
        assertSame(topLevel.invoke(null), lookup.get(5, TimeUnit.SECONDS));
    }
}
