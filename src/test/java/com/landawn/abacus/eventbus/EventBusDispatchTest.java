package com.landawn.abacus.eventbus;

import static com.landawn.abacus.eventbus.AsyncSubscribers.asyncIdentifier;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.util.ThreadMode;

/** Direct dispatch to an executor, including failures before and after callback acceptance. */
@Tag("unit")
@Timeout(30)
public class EventBusDispatchTest extends TestBase {

    @Test
    void dispatch_whenUnfilteredFailedSubmissionRunsLater_stillDeliversEvent() throws Exception {
        final List<Runnable> queued = new ArrayList<>();
        final RejectedExecutionException rejection = new RejectedExecutionException("queued, then reported failure");
        final EventBus bus = EventBus.create("late-unfiltered-submission", task -> {
            queued.add(task);
            throw rejection;
        });
        final UnfilteredHandler subscriber = new UnfilteredHandler();
        final EventBus.SubIdentifier identifier = asyncIdentifier(subscriber);

        assertSame(rejection, assertThrows(RejectedExecutionException.class, () -> bus.dispatch(identifier, "late")));
        queued.forEach(Runnable::run);

        // Without throttling or deduplication there is no reservation, so no filter state for the late task to bypass.
        assertEquals(List.of("late"), subscriber.received);
    }

    @Test
    void dispatch_whenQueuedTasksAreAccepted_discardsHistoryAndAvoidsFilterMonitor() throws Exception {
        final List<Runnable> queued = new ArrayList<>();
        final EventBus bus = EventBus.create("accepted-queued-tasks", queued::add);
        final AsyncSubscribers.Deduplicating subscriber = new AsyncSubscribers.Deduplicating();
        final EventBus.SubIdentifier identifier = asyncIdentifier(subscriber);
        final Field current = accessibleField(EventBus.FilterState.class, "currentReservation");
        final Field previous = accessibleField(current.getType(), "previous");

        for (final String event : List.of("first", "second", "third")) {
            bus.dispatch(identifier, event);
            assertNull(previous.get(current.get(identifier.filterState)), "successful submission must not retain older event history");
        }
        bus.dispatch(identifier, "third");
        assertEquals(3, queued.size(), "successful submission must commit deduplication before task execution");
        assertTrue(subscriber.received.isEmpty());

        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final CountDownLatch completed = new CountDownLatch(1);
        final Thread worker = new Thread(() -> {
            try {
                queued.forEach(Runnable::run);
            } catch (Throwable e) {
                failure.set(e);
            } finally {
                completed.countDown();
            }
        }, "committed-eventbus-tasks");
        worker.setDaemon(true);
        try {
            synchronized (identifier) {
                worker.start();
                assertTrue(completed.await(5, TimeUnit.SECONDS), "permanently committed tasks must not reacquire the filter monitor");
            }
        } finally {
            worker.join(5000);
        }

        assertFalse(worker.isAlive());
        assertNull(failure.get());
        assertEquals(List.of("first", "second", "third"), subscriber.received);
    }

    @ParameterizedTest(name = "executor failure={0}")
    @MethodSource("executorFailures")
    void dispatch_whenExecutorFails_releasesReservationAndPreservesThrowable(Throwable expected) throws Exception {
        final AtomicInteger offered = new AtomicInteger();
        final EventBus bus = EventBus.create("executor-failure-cleanup", task -> {
            if (offered.getAndIncrement() == 0) {
                throwExecutorFailure(expected);
            }
            task.run();
        });
        final AsyncSubscribers.Deduplicating subscriber = new AsyncSubscribers.Deduplicating();
        final EventBus.SubIdentifier identifier = asyncIdentifier(subscriber);

        assertSame(expected, assertThrows(Throwable.class, () -> bus.dispatch(identifier, "retry")));
        bus.dispatch(identifier, "retry");

        assertEquals(2, offered.get(), "an executor failure before acceptance must not deduplicate the retry");
        assertEquals(List.of("retry"), subscriber.received);
    }

    @ParameterizedTest(name = "executor failure={0}")
    @MethodSource("allExecutorFailures")
    void dispatch_whenExecutorFailsRepeatedly_discardsReservationHistory(Throwable expected) throws Exception {
        final Field current = accessibleField(EventBus.FilterState.class, "currentReservation");

        final AtomicInteger offered = new AtomicInteger();
        final EventBus bus = EventBus.create("repeated-executor-failures", task -> {
            offered.incrementAndGet();
            throwExecutorFailure(expected);
        });
        final AsyncSubscribers.Deduplicating subscriber = new AsyncSubscribers.Deduplicating();
        final EventBus.SubIdentifier identifier = asyncIdentifier(subscriber);

        for (int i = 0; i < 128; i++) {
            assertSame(expected, assertThrows(Throwable.class, () -> bus.dispatch(identifier, "retry")));
            assertNull(current.get(identifier.filterState), "failed submissions must release their entire reservation history without a successful retry");
            assertNull(identifier.filterState.previousEvent, "a failed submission must not retain its event");
        }

        assertEquals(128, offered.get());
        assertTrue(subscriber.received.isEmpty());
    }

    @ParameterizedTest(name = "executor failure={0}")
    @MethodSource("executorFailures")
    void dispatch_whenExecutorFailsAfterCallback_keepsReservationCommitted(Throwable expected) throws Exception {
        final AtomicInteger offered = new AtomicInteger();
        final EventBus bus = EventBus.create("attempted-before-executor-failure", task -> {
            offered.incrementAndGet();
            task.run();
            throwExecutorFailure(expected);
        });
        final AsyncSubscribers.Deduplicating subscriber = new AsyncSubscribers.Deduplicating();
        final EventBus.SubIdentifier identifier = asyncIdentifier(subscriber);

        assertSame(expected, assertThrows(Throwable.class, () -> bus.dispatch(identifier, "same")));
        bus.dispatch(identifier, "same");

        assertEquals(1, offered.get());
        assertEquals(List.of("same"), subscriber.received);
    }

    @Test
    void dispatch_whenFailedSubmissionRunsLater_skipsCallbackAndKeepsDeduplication() throws Exception {
        final List<Runnable> queued = new ArrayList<>();
        final AtomicInteger offered = new AtomicInteger();
        final RejectedExecutionException rejection = new RejectedExecutionException("queued, then reported failure");
        final EventBus bus = EventBus.create("late-failed-submission", task -> {
            queued.add(task);
            if (offered.getAndIncrement() == 0) {
                throw rejection;
            }
        });
        final AsyncSubscribers.Deduplicating subscriber = new AsyncSubscribers.Deduplicating();
        final EventBus.SubIdentifier identifier = asyncIdentifier(subscriber);

        assertSame(rejection, assertThrows(RejectedExecutionException.class, () -> bus.dispatch(identifier, "same")));
        bus.dispatch(identifier, "same");
        assertEquals(2, offered.get(), "the released reservation must not deduplicate the retry");

        queued.forEach(Runnable::run);

        assertEquals(List.of("same"), subscriber.received, "a submission whose reservation was released must not also be delivered");
    }

    @ParameterizedTest(name = "executor failure={0}")
    @MethodSource("executorFailures")
    void dispatch_whenOlderSubmissionFails_preservesNewerAcceptedEvent(Throwable expected) throws Exception {
        final AtomicInteger offered = new AtomicInteger();
        final AtomicReference<EventBus> busReference = new AtomicReference<>();
        final AsyncSubscribers.Deduplicating subscriber = new AsyncSubscribers.Deduplicating();
        final EventBus.SubIdentifier identifier = asyncIdentifier(subscriber);
        final EventBus bus = EventBus.create("newer-accepted-before-failure", task -> {
            if (offered.getAndIncrement() == 0) {
                // "newer" commits inline, which cuts the reservation chain, so releasing "older" afterwards takes the
                // branch of SubIdentifier.release where the rejected reservation is no longer reachable.
                busReference.get().dispatch(identifier, "newer");
                throwExecutorFailure(expected);
            }
            task.run();
        });
        busReference.set(bus);

        assertSame(expected, assertThrows(Throwable.class, () -> bus.dispatch(identifier, "older")));
        bus.dispatch(identifier, "newer");
        assertEquals(2, offered.get());
        bus.dispatch(identifier, "older");
        assertEquals(List.of("newer", "older"), subscriber.received);
    }

    @ParameterizedTest(name = "rejectSubmission={0}")
    @ValueSource(booleans = { false, true })
    void dispatch_whenCallbackCommitsBeforeSubmissionFinishes_preservesAcceptedDelivery(boolean rejectSubmission) throws Exception {
        CountDownLatch queued = new CountDownLatch(1);
        CountDownLatch finishSubmission = new CountDownLatch(1);
        AtomicReference<Runnable> callback = new AtomicReference<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        AtomicInteger offered = new AtomicInteger();
        RejectedExecutionException rejection = new RejectedExecutionException("submission failed after scheduling");
        EventBus bus = EventBus.create("completion-race", task -> {
            offered.incrementAndGet();
            callback.set(task);
            queued.countDown();
            try {
                assertTrue(finishSubmission.await(5, TimeUnit.SECONDS), "Submission was not released");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
            if (rejectSubmission) {
                throw rejection;
            }
        });
        AsyncSubscribers.Deduplicating subscriber = new AsyncSubscribers.Deduplicating();
        EventBus.SubIdentifier identifier = asyncIdentifier(subscriber);
        Thread posting = new Thread(() -> {
            try {
                bus.dispatch(identifier, "accepted");
            } catch (Throwable error) {
                failure.set(error);
            }
        }, "eventbus-submission-completion");
        posting.setDaemon(true);
        try {
            posting.start();
            assertTrue(queued.await(5, TimeUnit.SECONDS), "Executor did not receive the callback");
            synchronized (identifier) {
                finishSubmission.countDown();
                // Pause commit/release after its fast check; the callback commits before it acquires the monitor.
                awaitBlocked(posting);
                callback.get().run();
            }
        } finally {
            finishSubmission.countDown();
            posting.join(5000);
        }

        assertFalse(posting.isAlive());
        assertSame(rejectSubmission ? rejection : null, failure.get());
        bus.dispatch(identifier, "accepted");
        assertEquals(1, offered.get(), "An attempted callback remains committed even if submission subsequently fails");
        assertEquals(List.of("accepted"), subscriber.received);
    }

    @ParameterizedTest(name = "rejectNewerFirst={0}")
    @ValueSource(booleans = { false, true })
    void dispatch_whenOverlappingIntervalSubmissionsFail_restoresAcceptedTimestamp(boolean rejectNewerFirst) throws Exception {
        RejectedExecutionException[] rejections = { new RejectedExecutionException("first rejection"), new RejectedExecutionException("second rejection") };
        OverlappingSubmissions executor = new OverlappingSubmissions(rejections[0], rejections[1]);
        EventBus bus = EventBus.create("overlapping-interval-rejections", executor);
        AsyncSubscribers.Throttled subscriber = new AsyncSubscribers.Throttled();
        EventBus.SubIdentifier identifier = asyncIdentifier(subscriber);
        bus.dispatch(identifier, "accepted");

        // Advance past the interval before each overlapping submission without delaying the posting threads.
        long priorAcceptedTime = System.nanoTime() - TimeUnit.SECONDS.toNanos(10);
        Method record = EventBus.SubIdentifier.class.getDeclaredMethod("recordReservation", long.class, Object.class);
        record.setAccessible(true);
        Method commit = EventBus.SubIdentifier.class.getDeclaredMethod("commit", record.getReturnType());
        synchronized (identifier) {
            commit.invoke(identifier, record.invoke(identifier, priorAcceptedTime, "accepted"));
        }

        executor.rejectBoth(rejectNewerFirst, index -> {
            var failure = assertThrows(RejectedExecutionException.class, () -> bus.dispatch(identifier, "rejected-" + index));
            assertSame(rejections[index], failure);
        }, () -> {
            synchronized (identifier) {
                identifier.filterState.lastPostTimeNanos = priorAcceptedTime;
                identifier.filterState.hasPosted = true;
            }
        });

        assertEquals(priorAcceptedTime, identifier.filterState.lastPostTimeNanos, "both rejections must restore the prior accepted timestamp exactly");
        assertTrue(identifier.filterState.hasPosted, "rejection must not erase the earlier accepted delivery");
        assertTrue(identifier.isWithinPostInterval(priorAcceptedTime + TimeUnit.MILLISECONDS.toNanos(199)));
        assertFalse(identifier.isWithinPostInterval(priorAcceptedTime + TimeUnit.MILLISECONDS.toNanos(200)));
        bus.dispatch(identifier, "retry");
        assertEquals(4, executor.submissions(), "the rejected submissions must not throttle a later eligible retry");
        assertEquals(List.of("accepted", "retry"), subscriber.received);
    }

    @Test
    void dispatch_whenDeduplicatingEqualityThrows_propagatesExceptionDirectly() throws Exception {
        final EventBus bus = EventBus.create("direct-dispatch-equality-failure", Runnable::run);
        final AsyncSubscribers.Deduplicating subscriber = new AsyncSubscribers.Deduplicating();
        final EventBus.SubIdentifier identifier = asyncIdentifier(subscriber);
        bus.dispatch(identifier, "first");

        final IllegalStateException expected = new IllegalStateException("equals boom");
        final Object failing = new Object() {
            @Override
            public boolean equals(Object other) {
                throw expected;
            }
        };

        IllegalStateException thrown = assertThrows(IllegalStateException.class, () -> bus.dispatch(identifier, failing));

        assertSame(expected, thrown);
        assertEquals(List.of("first"), subscriber.received);
    }

    public static class UnfilteredHandler {
        final List<String> received = Collections.synchronizedList(new ArrayList<>());

        @Subscribe(threadMode = ThreadMode.THREAD_POOL_EXECUTOR)
        public void onEvent(String event) {
            received.add(event);
        }
    }

    private static Stream<Throwable> executorFailures() {
        return Stream.of(new IllegalStateException("executor failure"), new AssertionError("executor error"),
                new Exception("executor escaped its declared throws contract"));
    }

    private static Stream<Throwable> allExecutorFailures() {
        return Stream.concat(Stream.of(new RejectedExecutionException("executor rejection")), executorFailures());
    }

    @SuppressWarnings("unchecked")
    private static <E extends Throwable> void throwExecutorFailure(final Throwable failure) throws E {
        throw (E) failure;
    }
}
