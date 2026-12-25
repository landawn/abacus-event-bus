package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.ref.Reference;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import com.landawn.abacus.TestBase;

/** Thread group selection shared by the default executor and shutdown hooks. */
@Tag("unit")
@Timeout(15)
public class EventBusThreadGroupTest extends TestBase {

    @Test
    void topLevelThreadGroup_whenCallerIsInSystemOrNestedGroup_returnsMainGroup() throws Exception {
        Method topLevel = topLevelThreadGroupMethod();
        ThreadGroup fromTestThread = (ThreadGroup) topLevel.invoke(null);
        ThreadGroup system = fromTestThread;
        while (system.getParent() != null) {
            system = system.getParent();
        }
        assertNotSame(system, fromTestThread);

        ThreadGroup fromSystem = resolveFrom(Thread.ofPlatform().group(system).daemon().name("eventbus-system-group"), topLevel);
        assertSame(fromTestThread, fromSystem, "A caller in the system group must resolve to a regular child group below system");

        ThreadGroup nested = new ThreadGroup(fromTestThread, "eventbus-nested");
        ThreadGroup deeper = new ThreadGroup(nested, "eventbus-deeper");
        ThreadGroup fromDeeper = resolveFrom(Thread.ofPlatform().group(deeper).daemon().name("eventbus-deeper-caller"), topLevel);
        assertSame(fromTestThread, fromDeeper, "The walk must climb to the group directly under the system group");
    }

    @Test
    void topLevelThreadGroup_whenCalledFromVirtualThread_skipsVirtualThreadGroup() throws Exception {
        Method topLevelThreadGroup = topLevelThreadGroupMethod();
        Object fromPlatformThread = topLevelThreadGroup.invoke(null);
        ThreadGroup fromVirtualThread = resolveFrom(Thread.ofVirtual(), topLevelThreadGroup);

        assertSame(fromPlatformThread, fromVirtualThread);
    }

    @Test
    void topLevelThreadGroup_whenPlatformThreadIsInVirtualThreadGroup_skipsVirtualThreadGroup() throws Exception {
        Method topLevelThreadGroup = topLevelThreadGroupMethod();
        Object fromPlatformThread = topLevelThreadGroup.invoke(null);
        ThreadGroup virtualThreadGroup = Thread.ofVirtual().unstarted(() -> {
        }).getThreadGroup();
        assertNotNull(virtualThreadGroup);

        // A platform thread created by a virtual thread, e.g. by Executors.defaultThreadFactory(), joins this group.
        ThreadGroup fromVirtualGroupMember = resolveFrom(Thread.ofPlatform().group(virtualThreadGroup).daemon(), topLevelThreadGroup);

        assertSame(fromPlatformThread, fromVirtualGroupMember);
    }

    @Test
    void topLevelThreadGroup_whenPlatformThreadIsNestedUnderVirtualGroup_returnsMainGroup() throws Exception {
        ThreadGroup virtual = Thread.ofVirtual().unstarted(() -> {
        }).getThreadGroup();
        assertUsesMainGroup(new ThreadGroup(virtual, "application"));
    }

    @Test
    void topLevelThreadGroup_whenApplicationDefinesSiblingOfMain_skipsApplicationGroup() throws Exception {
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
    void topLevelThreadGroup_whenCallerIsInLowPrioritySiblingOfMain_returnsMainGroup() throws Exception {
        ThreadGroup system = Thread.currentThread().getThreadGroup();
        while (system.getParent() != null) {
            system = system.getParent();
        }
        ThreadGroup lowPriority = new ThreadGroup(system, "eventbus-low-priority");
        lowPriority.setMaxPriority(Thread.MIN_PRIORITY);
        assertUsesMainGroup(lowPriority);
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

        assertSame(main, regularChildGroup(root));
        Reference.reachabilityFence(groups);
    }

    @Test
    void regularChildGroup_whenMainIsAbsent_prefersNormalPriorityWithoutRetainingApplicationGroups() throws Exception {
        ThreadGroup root = new ThreadGroup("root");
        ThreadGroup application = new ThreadGroup(root, "main") {
        };
        assertNull(regularChildGroup(root), "An application-defined group must be skipped even when named main");

        ThreadGroup lowPriority = new ThreadGroup(root, "background");
        lowPriority.setMaxPriority(Thread.MIN_PRIORITY);
        assertSame(lowPriority, regularChildGroup(root), "A low-priority group is usable as a last resort");

        // A plain group with this name is distinct from the JDK's synthetic group of virtual threads.
        ThreadGroup normalPriority = new ThreadGroup(root, "VirtualThreads");
        assertSame(normalPriority, regularChildGroup(root));

        // Even a group named "main" must yield to a normal-priority sibling when its maxPriority is lowered.
        ThreadGroup lowMainRoot = new ThreadGroup("low-main-root");
        ThreadGroup lowMain = new ThreadGroup(lowMainRoot, "main");
        lowMain.setMaxPriority(Thread.MIN_PRIORITY);
        ThreadGroup normalSibling = new ThreadGroup(lowMainRoot, "normal");
        assertSame(normalSibling, regularChildGroup(lowMainRoot));

        Reference.reachabilityFence(lowPriority);
        Reference.reachabilityFence(application);
        Reference.reachabilityFence(lowMain);
        Reference.reachabilityFence(normalSibling);
    }

    @Test
    void regularChildGroup_whenEnumerationAlwaysFillsBuffer_boundsGrowthAndUsesAvailableGroups() throws Exception {
        ThreadGroup virtual = Thread.ofVirtual().unstarted(() -> {
        }).getThreadGroup();
        ThreadGroup main = new ThreadGroup("main");
        ThreadGroup growing = new ThreadGroup("growing") {
            @Override
            public int enumerate(ThreadGroup[] groups, boolean recurse) {
                assertFalse(recurse);
                assertTrue(groups.length <= 1 << 16, "Enumeration should have a bounded working set");
                // Simulate concurrent additions without allocating thousands of real thread groups.
                Arrays.fill(groups, this);
                groups[0] = virtual;
                groups[groups.length - 1] = main;
                return groups.length;
            }
        };

        assertSame(main, regularChildGroup(growing));
    }

    @Test
    void regularChildGroup_whenEnumerationIsDenied_returnsNoGroup() throws Exception {
        ThreadGroup guarded = new ThreadGroup("guarded") {
            @Override
            public int enumerate(ThreadGroup[] groups, boolean recurse) {
                throw new SecurityException("thread group enumeration denied");
            }
        };
        assertNull(regularChildGroup(guarded));
    }

    private static Method topLevelThreadGroupMethod() throws NoSuchMethodException {
        Method topLevel = EventBus.class.getDeclaredMethod("topLevelThreadGroup");
        topLevel.setAccessible(true);
        return topLevel;
    }

    private static ThreadGroup resolveFrom(Thread.Builder caller, Method topLevel) throws InterruptedException {
        AtomicReference<ThreadGroup> group = new AtomicReference<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread thread = caller.start(() -> {
            try {
                group.set((ThreadGroup) topLevel.invoke(null));
            } catch (Throwable error) {
                failure.set(error);
            }
        });
        thread.join(5000);
        assertFalse(thread.isAlive());
        assertNull(failure.get());
        return group.get();
    }

    private static void assertUsesMainGroup(ThreadGroup postingGroup) throws Exception {
        Method topLevel = topLevelThreadGroupMethod();
        assertSame(topLevel.invoke(null), resolveFrom(Thread.ofPlatform().group(postingGroup).daemon(), topLevel));
    }

    private static ThreadGroup regularChildGroup(ThreadGroup root) throws ReflectiveOperationException {
        Method lookup = EventBus.class.getDeclaredMethod("regularChildGroup", ThreadGroup.class);
        lookup.setAccessible(true);
        return (ThreadGroup) lookup.invoke(null, root);
    }
}
