package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.util.ThreadMode;

@Tag("unit")
public class EventBusDispatchRegressionTest extends TestBase {

    @ParameterizedTest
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
        bus.register(new Object() {
            @Subscribe(deduplicate = true, threadMode = ThreadMode.THREAD_POOL_EXECUTOR)
            public void accept(Object event) {
                received.add(event);
            }
        });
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

    private static void await(CountDownLatch signal) {
        try {
            assertTrue(signal.await(5, TimeUnit.SECONDS), "Expected the other posting thread to make progress");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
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
        bus.register(new Object() {
            @Subscribe(deduplicate = true, threadMode = ThreadMode.THREAD_POOL_EXECUTOR)
            public void accept(Object event) {
                received.add(event);
            }
        });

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
}
