package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntConsumer;

/** Accepts the initial event, blocks two overlapping submissions until rejected, then accepts retries. */
final class OverlappingSubmissions implements Executor {
    private final RejectedExecutionException[] rejections;
    private final AtomicInteger offered = new AtomicInteger();
    private final CountDownLatch[] entered = { new CountDownLatch(1), new CountDownLatch(1) };
    private final CountDownLatch[] release = { new CountDownLatch(1), new CountDownLatch(1) };
    private final AtomicReference<Throwable> failure = new AtomicReference<>();

    OverlappingSubmissions(RejectedExecutionException first, RejectedExecutionException second) {
        rejections = new RejectedExecutionException[] { first, second };
    }

    @Override
    public void execute(Runnable task) {
        int index = offered.getAndIncrement() - 1;
        if (index < 0 || index >= rejections.length) {
            task.run();
            return;
        }
        entered[index].countDown();
        try {
            assertTrue(release[index].await(5, TimeUnit.SECONDS), "Submission was never released");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
        throw rejections[index];
    }

    int submissions() {
        return offered.get();
    }

    void rejectBoth(boolean rejectNewerFirst, IntConsumer post, Runnable beforeSecond) throws InterruptedException {
        Thread[] posting = { worker(post, 0), worker(post, 1) };
        try {
            posting[0].start();
            assertTrue(entered[0].await(5, TimeUnit.SECONDS));
            beforeSecond.run();
            posting[1].start();
            assertTrue(entered[1].await(5, TimeUnit.SECONDS));

            // Finish one rollback while the other submission is still pending.
            int firstRejected = rejectNewerFirst ? 1 : 0;
            release[firstRejected].countDown();
            posting[firstRejected].join(5000);
            assertFalse(posting[firstRejected].isAlive());
            release[1 - firstRejected].countDown();
        } finally {
            release[0].countDown();
            release[1].countDown();
            posting[0].join(5000);
            posting[1].join(5000);
        }
        assertFalse(posting[0].isAlive());
        assertFalse(posting[1].isAlive());
        assertNull(failure.get());
    }

    private Thread worker(IntConsumer post, int index) {
        Thread thread = new Thread(() -> {
            try {
                post.accept(index);
            } catch (Throwable error) {
                failure.compareAndSet(null, error);
            }
        }, "eventbus-rejection-" + index);
        thread.setDaemon(true);
        return thread;
    }
}
