package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.util.ThreadMode;

/** Executor submission, sticky replay, unregistration and filtering before queued callbacks run. */
@Tag("unit")
@Timeout(30)
public class EventBusAsyncDispatchTest extends TestBase {

    @Test
    void register_whenDirectExecutorReplaysAsyncSticky_runsOnRegisteringThreadBeforeReturning() {
        EventBus eventBus = EventBus.create("inline-sticky", Runnable::run);
        record Replay(String event, Thread thread, boolean registerReturned) {
        }

        Thread registeringThread = Thread.currentThread();
        AtomicBoolean registerReturned = new AtomicBoolean();
        List<Replay> observations = new ArrayList<>();
        class Handler {
            @Subscribe(threadMode = ThreadMode.THREAD_POOL_EXECUTOR, sticky = true)
            public void onEvent(String event) {
                observations.add(new Replay(event, Thread.currentThread(), registerReturned.get()));
            }
        }
        eventBus.postSticky("retained");

        eventBus.register(new Handler());
        registerReturned.set(true);

        assertEquals(1, observations.size());
        Replay replay = observations.getFirst();
        assertEquals("retained", replay.event());
        assertSame(registeringThread, replay.thread());
        assertFalse(replay.registerReturned());
    }

    @Test
    void unregister_whenCallbackIsAlreadyQueued_preservesAcceptedDeliveryAndStopsFuturePosts() {
        List<Runnable> queued = new ArrayList<>();
        EventBus bus = EventBus.create("unregister-queued", queued::add);
        AsyncUnfilteredSubscriber subscriber = new AsyncUnfilteredSubscriber();
        bus.register(subscriber);
        bus.post("accepted");
        assertEquals(1, queued.size());
        assertTrue(subscriber.received.isEmpty());

        bus.unregister(subscriber);
        bus.post("after removal");

        assertEquals(1, queued.size(), "Unregistration must prevent selection for future posts");
        assertEquals(0, bus.countOfSubscribers());
        queued.forEach(Runnable::run);
        assertEquals(List.of("accepted"), subscriber.received);
    }

    @Test
    void post_whenExecutorRetainsTasks_releasesSubmittingThreadAfterAcceptanceOrFailure() throws Exception {
        List<Runnable> queued = new ArrayList<>();
        AsyncUnfilteredSubscriber subscriber = new AsyncUnfilteredSubscriber();
        EventBus bus = EventBus.create("retained", task -> {
            queued.add(task);
            if (queued.size() == 2) {
                throw new AssertionError("submission failed");
            }
        }).register(subscriber);

        bus.post("accepted");
        assertEquals("submission failed", assertThrows(AssertionError.class, () -> bus.post("failed")).getMessage());
        assertEquals(2, queued.size());
        for (Runnable task : queued) {
            assertNull(accessibleField(task.getClass(), "submittingThread").get(task));
        }
        queued.getFirst().run();
        assertEquals(List.of("accepted"), subscriber.received);
    }

    @Test
    void post_whenAsyncFilteringIsDisabled_enqueuesEveryEvent() {
        final List<Runnable> queued = new ArrayList<>();
        final EventBus bus = EventBus.create("async-unfiltered", queued::add);
        final AsyncUnfilteredSubscriber subscriber = new AsyncUnfilteredSubscriber();
        bus.register(subscriber);

        bus.post("same");
        bus.post("same");
        bus.post("same");

        assertEquals(3, queued.size());
        assertTrue(subscriber.received.isEmpty());
        queued.forEach(Runnable::run);
        assertEquals(List.of("same", "same", "same"), subscriber.received);
    }

    @Test
    void post_whenAsyncIntervalExpires_acceptsEventsBeforeCallbacksRun() throws InterruptedException {
        List<Runnable> queued = new ArrayList<>();
        EventBus bus = EventBus.create("async-interval", queued::add);
        AsyncSubscribers.Throttled subscriber = new AsyncSubscribers.Throttled();
        bus.register(subscriber);

        bus.post("first");
        TimeUnit.MILLISECONDS.sleep(250);
        bus.post("second");
        TimeUnit.MILLISECONDS.sleep(250);
        bus.post("third");

        assertEquals(3, queued.size(), "Posts beyond the interval must be accepted before callbacks execute");
        assertTrue(subscriber.received.isEmpty());
        queued.forEach(Runnable::run);
        assertEquals(List.of("first", "second", "third"), subscriber.received);
    }

    @Test
    void post_whenAsyncIntervalSuppressesEvent_doesNotEnqueueCallback() {
        final List<Runnable> queued = new ArrayList<>();
        final EventBus bus = EventBus.create("async-suppressed", queued::add);
        final AsyncSubscribers.Throttled subscriber = new LongIntervalSubscriber();
        bus.register(subscriber);

        bus.post("e1");
        bus.post("e2");

        assertEquals(1, queued.size(), "a throttled event must not be enqueued");
        assertTrue(subscriber.received.isEmpty());
        queued.forEach(Runnable::run);
        assertEquals(List.of("e1"), subscriber.received);
    }

    @Test
    void post_whenAsyncEventsAreDuplicates_deduplicatesBeforeCallbacksRun() {
        final List<Runnable> queued = new ArrayList<>();
        final EventBus bus = EventBus.create("async-dedup", queued::add);
        final AsyncSubscribers.Deduplicating subscriber = new AsyncSubscribers.Deduplicating();
        bus.register(subscriber);

        bus.post("same");
        bus.post("same");

        assertEquals(1, queued.size(), "a consecutive duplicate must not be enqueued");
        assertTrue(subscriber.received.isEmpty());

        // Regression guard: a non-consecutive repeat is still delivered.
        bus.post("other");
        bus.post("same");
        assertEquals(3, queued.size());
        assertTrue(subscriber.received.isEmpty());

        // Unicode / empty events participate in equals() like any other.
        bus.post("\u03bb");
        bus.post("\u03bb");
        bus.post("");
        bus.post("");
        assertEquals(5, queued.size());
        assertTrue(subscriber.received.isEmpty());
        queued.forEach(Runnable::run);
        assertEquals(List.of("same", "other", "same", "\u03bb", ""), subscriber.received);
    }

    @Test
    void post_whenAsyncStickyRoutingAndDeduplicationCombine_preservesAcceptedEvents() {
        List<Runnable> queued = new ArrayList<>();
        EventBus eventBus = EventBus.create("combined-attributes", queued::add);
        List<String> received = new ArrayList<>();
        class Handler {
            @Subscribe(threadMode = ThreadMode.THREAD_POOL_EXECUTOR, eventId = "combined", sticky = true, strictEventType = true, deduplicate = true)
            public void onEvent(String event) {
                received.add(event);
            }
        }
        eventBus.postSticky("combined", "retained");
        eventBus.register(new Handler());
        eventBus.post("wrong-id", "ignored");
        eventBus.post("combined", new StringBuilder("wrong type"));
        eventBus.post("combined", "retained");
        eventBus.post("combined", "next");
        eventBus.post("combined", "next");

        assertTrue(received.isEmpty(), "Async callbacks must wait for the executor");
        assertEquals(2, queued.size(), "Sticky replay and one distinct live event should be queued");
        queued.forEach(Runnable::run);
        assertEquals(List.of("retained", "next"), received);
    }

    public static class LongIntervalSubscriber extends AsyncSubscribers.Throttled {
        @Override
        @Subscribe(threadMode = ThreadMode.THREAD_POOL_EXECUTOR, intervalMillis = Long.MAX_VALUE)
        public void onEvent(String event) {
            super.onEvent(event);
        }
    }

    public static class AsyncUnfilteredSubscriber {
        final List<String> received = Collections.synchronizedList(new ArrayList<>());

        @Subscribe(threadMode = ThreadMode.THREAD_POOL_EXECUTOR, intervalMillis = -1)
        public void onEvent(String event) {
            received.add(event);
        }
    }
}
