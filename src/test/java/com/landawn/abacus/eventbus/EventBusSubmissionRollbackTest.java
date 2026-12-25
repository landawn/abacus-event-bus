package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.util.ThreadMode;

/** Public posting after executor rejection, including reentrant and concurrent deduplication checks. */
@Tag("unit")
@Timeout(30)
@ResourceLock("eventbus-logger")
public class EventBusSubmissionRollbackTest extends TestBase {

    @Test
    void post_whenExecutorRejects_releasesThrottleReservation() {
        final AtomicInteger offered = new AtomicInteger();
        final Executor rejecting = task -> {
            offered.incrementAndGet();
            throw new RejectedExecutionException("expected rejection");
        };
        final EventBus bus = EventBus.create("async-rejected", rejecting);
        final AsyncSubscribers.Throttled subscriber = new AsyncSubscribers.Throttled();
        bus.register(subscriber);

        assertDoesNotThrow(() -> bus.post("e1"));
        assertDoesNotThrow(() -> bus.post("e2"));

        assertEquals(2, offered.get(), "e1 was never delivered, so the interval slot it reserved must be given back to e2");
        assertTrue(subscriber.received.isEmpty());
    }

    @Test
    void post_whenExecutorRejects_releasesDeduplicationReservation() {
        final AtomicInteger offered = new AtomicInteger();
        final Executor rejectingFirstTask = task -> {
            if (offered.getAndIncrement() == 0) {
                throw new RejectedExecutionException("expected rejection");
            }

            task.run();
        };
        final EventBus bus = EventBus.create("async-rejected-dedup", rejectingFirstTask);
        final AsyncSubscribers.Deduplicating subscriber = new AsyncSubscribers.Deduplicating();
        bus.register(subscriber);

        assertDoesNotThrow(() -> bus.post("same"));
        bus.post("same");

        assertEquals(2, offered.get(), "the rejected event was never delivered, so it must not become the previous event");
        assertEquals(List.of("same"), subscriber.received);
    }

    @Test
    void post_whenInlineExecutorRejectsAfterCallback_keepsDeduplicationCommitted() {
        final AtomicInteger offered = new AtomicInteger();
        final EventBus bus = EventBus.create("attempted-before-rejection", task -> {
            offered.incrementAndGet();
            task.run();
            throw new RejectedExecutionException("reported after callback attempt");
        });
        final AsyncSubscribers.Deduplicating subscriber = new AsyncSubscribers.Deduplicating();
        bus.register(subscriber);

        bus.post("same");
        bus.post("same");

        assertEquals(1, offered.get(), "an attempted callback still counts when execute subsequently throws");
        assertEquals(List.of("same"), subscriber.received);
    }

    @Test
    void post_whenNestedSubmissionsAreRejected_allowsRetry() {
        final AtomicInteger offered = new AtomicInteger();
        final AtomicReference<EventBus> reference = new AtomicReference<>();
        final EventBus bus = EventBus.create("nested-rejections", task -> {
            final int index = offered.incrementAndGet();
            if (index == 1) {
                reference.get().post("second");
            }
            if (index <= 2) {
                throw new RejectedExecutionException("expected rejection " + index);
            }
            task.run();
        });
        reference.set(bus);
        final AsyncSubscribers.Deduplicating subscriber = new AsyncSubscribers.Deduplicating();
        bus.register(subscriber);

        bus.post("first");
        bus.post("first");

        assertEquals(3, offered.get());
        assertEquals(List.of("first"), subscriber.received);
    }

    @ParameterizedTest(name = "reject submission {0}, keep {1}, retry {2}")
    @CsvSource({ "1, second, first", "2, first, second" })
    void post_whenOuterOrNestedSubmissionIsRejected_preservesAcceptedEvent(int rejected, String acceptedEvent, String retry) {
        AtomicInteger offered = new AtomicInteger();
        AtomicReference<EventBus> reference = new AtomicReference<>();
        EventBus bus = EventBus.create(rejected == 1 ? "successful-newer-submission" : "successful-outer-submission", task -> {
            int index = offered.incrementAndGet();
            if (index == 1) {
                reference.get().post("second");
            }
            if (index == rejected) {
                throw new RejectedExecutionException(index == 1 ? "expected outer rejection" : "expected nested rejection");
            }
            task.run();
        });
        reference.set(bus);
        AsyncSubscribers.Deduplicating subscriber = new AsyncSubscribers.Deduplicating();
        bus.register(subscriber);

        bus.post("first");
        bus.post(acceptedEvent);
        assertEquals(2, offered.get(), "The other successful submission must still suppress its duplicate");
        bus.post(retry);
        assertEquals(List.of(acceptedEvent, retry), subscriber.received);
    }

    @ParameterizedTest(name = "rejectNewerFirst={0}")
    @ValueSource(booleans = { false, true })
    void post_whenOverlappingSubmissionsAreRejected_restoresAcceptedEvent(boolean rejectNewerFirst) throws Exception {
        OverlappingSubmissions executor = new OverlappingSubmissions(new RejectedExecutionException("expected rejection 0"),
                new RejectedExecutionException("expected rejection 1"));
        EventBus bus = EventBus.create("overlapping-rejections", executor);
        AsyncSubscribers.Deduplicating subscriber = new AsyncSubscribers.Deduplicating();
        bus.register(subscriber);
        bus.post("accepted");

        executor.rejectBoth(rejectNewerFirst, index -> bus.post(index == 0 ? "first" : "second"), () -> {
        });

        bus.post("accepted");
        assertEquals(3, executor.submissions(), "Both rejected submissions must leave the last accepted event in place");
        bus.post("first");
        assertEquals(4, executor.submissions(), "A rejected event must be eligible for a later retry");
        assertEquals(List.of("accepted", "first"), subscriber.received);
    }

    @Test
    void post_whenEqualityTriggersRejectedSubmission_doesNotRetryUnchangedComparison() {
        AtomicInteger submissions = new AtomicInteger();
        EventBus bus = EventBus.create("reentrant-rejection", task -> {
            if (submissions.incrementAndGet() == 2) {
                throw new RejectedExecutionException("nested post rejected");
            }
            task.run();
        });
        List<Object> received = new ArrayList<>();
        bus.register(new DeduplicatingCollector(received));

        Object first = new Object();
        AtomicInteger comparisons = new AtomicInteger();
        Object next = new Object() {
            @Override
            public boolean equals(Object other) {
                // Bound the failure. Retrying after every rolled-back nested post can otherwise loop forever.
                assertEquals(1, comparisons.incrementAndGet(), "The rejected event did not change the previous event");
                assertSame(first, other);
                bus.post("nested");
                return this == other;
            }

            @Override
            public int hashCode() {
                return System.identityHashCode(this);
            }
        };

        bus.post(first).post(next).post(next);

        assertEquals(1, comparisons.get());
        assertEquals(3, submissions.get());
        assertEquals(2, received.size());
        assertSame(first, received.get(0));
        assertSame(next, received.get(1));
    }

    @ParameterizedTest(name = "matchesPending={0}")
    @ValueSource(booleans = { false, true })
    void post_whenComparedSubmissionIsRejected_rechecksAgainstRestoredEvent(boolean matchesPending) throws InterruptedException {
        CountDownLatch submitted = new CountDownLatch(1);
        CountDownLatch comparing = new CountDownLatch(1);
        CountDownLatch rolledBack = new CountDownLatch(1);
        AtomicInteger attempts = new AtomicInteger();
        EventBus bus = EventBus.create("rollback-during-equality", task -> {
            if (attempts.incrementAndGet() == 2) {
                submitted.countDown();
                await(comparing);
                throw new RejectedExecutionException("rejected during comparison");
            }
            task.run();
        });
        List<Object> received = new ArrayList<>();
        bus.register(new DeduplicatingCollector(received));
        Object first = new Object();
        Object pending = new Object();
        List<Object> compared = new ArrayList<>();
        Object next = new Object() {
            @Override
            public boolean equals(Object other) {
                compared.add(other);
                if (other == pending) {
                    // The executor rejects the very reservation being compared, so this result is stale.
                    comparing.countDown();
                    await(rolledBack);
                }
                return other == this || other == (matchesPending ? pending : first);
            }

            @Override
            public int hashCode() {
                return (matchesPending ? pending : first).hashCode();
            }
        };
        bus.post(first);
        runConcurrently(() -> {
            bus.post(pending);
            rolledBack.countDown();
        }, () -> {
            await(submitted);
            bus.post(next);
        });

        assertEquals(List.of(pending, first), compared);
        assertEquals(matchesPending ? List.of(first, next) : List.of(first), received);
        assertEquals(matchesPending ? 3 : 2, attempts.get());
    }

    private static final class DeduplicatingCollector {
        private final List<Object> received;

        DeduplicatingCollector(List<Object> received) {
            this.received = received;
        }

        @Subscribe(deduplicate = true, threadMode = ThreadMode.THREAD_POOL_EXECUTOR)
        public void accept(Object event) {
            received.add(event);
        }
    }

    private static void await(CountDownLatch signal) {
        try {
            assertTrue(signal.await(5, TimeUnit.SECONDS), "Expected the other posting thread to make progress");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }
}
