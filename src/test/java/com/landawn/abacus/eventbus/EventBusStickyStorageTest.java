package com.landawn.abacus.eventbus;

import static com.landawn.abacus.eventbus.FixtureClassLoader.definingLoader;
import static com.landawn.abacus.eventbus.FixtureClassLoader.fixtureDefinitions;
import static com.landawn.abacus.eventbus.FixtureClassLoader.rewriteFixture;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.objectweb.asm.ClassVisitor;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.eventbus.StringSubscriberFixtures.StickyStringSubscriber;

@Tag("unit")
public class EventBusStickyStorageTest extends TestBase {

    private final EventBus eventBus = EventBus.create();

    /** Compaction replaces the channel's map while the replay still holds tokens taken from the old one. */
    @Test
    void register_whenReplayTriggersCompaction_replaysEachSurvivorOnce() {
        List<Object> events = new ArrayList<>();
        for (int i = 0; i < 256; i++) {
            events.add(new Object());
            eventBus.postSticky(events.get(i));
        }
        List<Object> received = new ArrayList<>();
        List<Object> survivors = new ArrayList<>();
        eventBus.register(new Object() {
            @Subscribe(sticky = true)
            public void on(Object event) {
                received.add(event);
                if (received.size() == 1) {
                    for (Object candidate : events) {
                        if (candidate != event && survivors.size() < 4) {
                            survivors.add(candidate);
                        } else {
                            eventBus.removeStickyEvent(candidate);
                        }
                    }
                }
            }
        });

        assertEquals(5, received.size());
        assertHaveSameElements(survivors, received.subList(1, 5));
        assertHaveSameElements(survivors, eventBus.stickyEvents(Object.class));
    }

    @Test
    void removeStickyEvent_whenOneChannelSurvivesBurst_releasesPeakChannelTable() throws Exception {
        Field channels = accessibleField(EventBus.class, "stickyChannels");
        eventBus.postSticky("survivor", "kept");
        for (int i = 0; i < 1_000; i++) {
            eventBus.postSticky("burst" + i, "event");
        }
        Object peakTable = channels.get(eventBus);

        for (int i = 0; i < 1_000; i++) {
            assertTrue(eventBus.removeStickyEvent("burst" + i, "event"));
        }

        assertNotSame(peakTable, channels.get(eventBus), "ConcurrentHashMap never shrinks, so the peak-sized map must be replaced");
        assertEquals(List.of("kept"), eventBus.stickyEvents("survivor", String.class));
        StickyStringSubscriber subscriber = new StickyStringSubscriber();
        eventBus.register(subscriber, "survivor");
        assertEquals(List.of("kept"), subscriber.receivedEvents);
        assertTrue(eventBus.removeStickyEvent("survivor", "kept"));
        assertFalse(eventBus.removeAllStickyEvents());
    }

    @ParameterizedTest(name = "eventId={0}")
    @ValueSource(strings = { "", "channel" })
    void removeStickyEvent_whenCompactionRunsOutOfMemory_neverExposesRemovedEvent(String eventId) throws Exception {
        List<Object> events = new ArrayList<>();
        for (int i = 0; i < 64; i++) {
            events.add(new Object());
            eventBus.postSticky(eventId, events.get(i));
        }
        for (int i = 63; i > 8; i--) {
            assertTrue(eventBus.removeStickyEvent(eventId, events.get(i)));
        }
        // Cache a snapshot that the next removal must invalidate.
        assertEquals(9, eventBus.stickyEvents(eventId, Object.class).size());
        replaceWithUncopyableMap(stickyChannel(eventId), "events");

        // Going from nine events to eight reaches the compaction threshold.
        assertEquals("simulated", assertThrows(OutOfMemoryError.class, () -> eventBus.removeStickyEvent(eventId, events.get(8))).getMessage());

        List<Object> retained = eventBus.stickyEvents(eventId, Object.class);
        assertEquals(8, retained.size());
        assertFalse(retained.contains(events.get(8)), "A failed copy must not leave the removed event in the cached snapshot");
    }

    @ParameterizedTest(name = "eventId={0}")
    @ValueSource(strings = { "", "channel" })
    void removeStickyEvents_whenOneEventSurvivesBurst_releasesPeakTableAndKeepsRetention(String eventId) throws Exception {
        String survivor = "survivor";
        eventBus.postSticky(eventId, survivor);
        for (int i = 0; i < 1_000; i++) {
            eventBus.postSticky(eventId, i);
        }
        Object peakTable = retainedMap(eventId);

        assertTrue(eventBus.removeStickyEvents(eventId, Integer.class));

        assertNotSame(peakTable, retainedMap(eventId), "IdentityHashMap never shrinks, so the peak-sized map must be replaced");
        Object compacted = retainedMap(eventId);
        eventBus.postSticky(eventId, 1);
        assertTrue(eventBus.removeStickyEvent(eventId, 1));
        assertSame(compacted, retainedMap(eventId), "Small channels must not be copied on every removal");

        StickyStringSubscriber subscriber = new StickyStringSubscriber();
        eventBus.register(subscriber, eventId);
        assertEquals(List.of(survivor), subscriber.receivedEvents);
        assertEquals(List.of(survivor), eventBus.stickyEvents(eventId, Object.class));
        assertTrue(eventBus.removeStickyEvent(eventId, survivor));
        assertTrue(eventBus.stickyEvents(eventId, Object.class).isEmpty());
    }

    @Test
    void removeAllStickyEvents_whenChannelsCleared_replacesBackingChannelMap() throws Exception {
        Field channels = accessibleField(EventBus.class, "stickyChannels");
        for (int i = 0; i < 64; i++) {
            eventBus.postSticky("burst-" + i, "v" + i);
        }
        Object beforeClear = channels.get(eventBus);
        assertTrue(eventBus.removeAllStickyEvents());
        Object afterClear = channels.get(eventBus);
        assertNotSame(beforeClear, afterClear, "removeAllStickyEvents must replace stickyChannels to release peak table capacity");

        eventBus.postSticky("single", "only");
        Object beforeRemoveLast = channels.get(eventBus);
        assertTrue(eventBus.removeStickyEvent("single", "only"));
        Object afterRemoveLast = channels.get(eventBus);
        assertNotSame(beforeRemoveLast, afterRemoveLast, "Removing the last named sticky event must replace stickyChannels");
    }

    @Test
    void postSticky_whenFirstEventInsertionFails_doesNotPublishNamedChannel() throws Exception {
        // Replace only the retention map in an isolated copy of the bus. The outer channel map
        // still accepts writes, so publishing a channel before its first event would leave it visible.
        Class<?> channel = stickyChannel("").getClass();
        Map<String, byte[]> definitions = fixtureDefinitions(EventBus.class.getNestMembers());
        definitions.put(channel.getName(), rewriteFixture(channel, writer -> new ClassVisitor(Opcodes.ASM9, writer) {
            @Override
            public MethodVisitor visitMethod(int access, String name, String descriptor, String signature, String[] exceptions) {
                MethodVisitor method = super.visitMethod(access, name, descriptor, signature, exceptions);
                if (!"<init>".equals(name)) {
                    return method;
                }
                return new MethodVisitor(Opcodes.ASM9, method) {
                    private String replaceMap(String type) {
                        return Type.getInternalName(IdentityHashMap.class).equals(type) ? Type.getInternalName(FailingEventMap.class) : type;
                    }

                    @Override
                    public void visitTypeInsn(int opcode, String type) {
                        super.visitTypeInsn(opcode, replaceMap(type));
                    }

                    @Override
                    public void visitMethodInsn(int opcode, String owner, String name, String descriptor, boolean isInterface) {
                        super.visitMethodInsn(opcode, replaceMap(owner), name, descriptor, isInterface);
                    }
                };
            }
        }));
        Class<?> type = definingLoader(null, definitions, true).loadClass(EventBus.class.getName());
        Object isolated = type.getMethod("create").invoke(null);
        Method post = type.getMethod("postSticky", String.class, Object.class);
        InvocationTargetException failure = assertThrows(InvocationTargetException.class, () -> post.invoke(isolated, "new-id", "payload"));
        assertTrue(failure.getCause() instanceof OutOfMemoryError);
        assertEquals("initial event insertion", failure.getCause().getMessage());
        assertTrue(((Map<?, ?>) accessibleField(type, "stickyChannels").get(isolated)).isEmpty());
        assertEquals(false, type.getMethod("removeAllStickyEvents").invoke(isolated));
    }

    public static class FailingEventMap extends IdentityHashMap<Object, Object> {
        private static final long serialVersionUID = 1L;

        public FailingEventMap(int size) {
            super(size);
        }

        @Override
        public Object put(Object key, Object value) {
            throw new OutOfMemoryError("initial event insertion");
        }
    }

    @Test
    void postSticky_whenInsertingNewNamedChannelFails_doesNotLeakEmptyChannel() throws Exception {
        Field channelsField = accessibleField(EventBus.class, "stickyChannels");
        channelsField.set(eventBus, new ConcurrentHashMap<String, Object>() {
            private static final long serialVersionUID = 1L;

            @Override
            public Object put(String key, Object value) {
                throw new OutOfMemoryError("simulated");
            }
        });

        assertEquals("simulated", assertThrows(OutOfMemoryError.class, () -> eventBus.postSticky("new-id", "payload")).getMessage());
        assertTrue(eventBus.stickyEvents("new-id", String.class).isEmpty());
        assertFalse(eventBus.removeAllStickyEvents(), "A failed new-channel retention must not leave an empty channel behind");
    }

    @Test
    void removeStickyEvent_whenNamedChannelEmpties_detachesWithoutAllocatingReplacementMap() throws Exception {
        eventBus.postSticky("ephemeral", "value");
        Object detachedChannel = stickyChannel("ephemeral");
        Object originalMap = accessibleField(detachedChannel.getClass(), "events").get(detachedChannel);

        assertTrue(eventBus.removeStickyEvent("ephemeral", "value"));
        assertSame(originalMap, accessibleField(detachedChannel.getClass(), "events").get(detachedChannel),
                "Detaching an empty named channel must not allocate a fresh map on the discarded channel");
        assertTrue(((Map<?, ?>) accessibleField(EventBus.class, "stickyChannels").get(eventBus)).isEmpty());
        assertFalse(eventBus.removeAllStickyEvents());
    }

    @Test
    void removeAllStickyEvents_whenUnqualifiedChannelCleared_clearsEntriesBeforeTableReplacement() throws Exception {
        eventBus.postSticky("unqualified").postSticky("named", "value");
        Object unqualified = stickyChannel("");
        Map<?, ?> beforeMap = (Map<?, ?>) accessibleField(unqualified.getClass(), "events").get(unqualified);

        assertTrue(eventBus.removeAllStickyEvents());
        assertTrue(beforeMap.isEmpty(), "reset() must clear the prior map in place before allocating a replacement table");
        assertNotSame(beforeMap, accessibleField(unqualified.getClass(), "events").get(unqualified));
        assertTrue(eventBus.stickyEvents(String.class).isEmpty());
        assertTrue(eventBus.stickyEvents("named", String.class).isEmpty());
    }

    private Object retainedMap(String eventId) throws Exception {
        Object channel = stickyChannel(eventId);
        return accessibleField(channel.getClass(), "events").get(channel);
    }

    private Object stickyChannel(String eventId) throws Exception {
        Method channelFor = EventBus.class.getDeclaredMethod("stickyChannelFor", String.class);
        channelFor.setAccessible(true);
        return channelFor.invoke(eventBus, eventId.isEmpty() ? null : eventId);
    }
}
