package com.landawn.abacus.eventbus;

import static com.landawn.abacus.eventbus.AsyncSubscribers.asyncIdentifier;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.util.ThreadMode;

/** Shared filtering decisions and the lifetime of pending, committed and rejected reservations. */
@Tag("unit")
@Timeout(30)
public class EventBusReservationTest extends TestBase {

    @ParameterizedTest
    @ValueSource(strings = { "INTERVAL", "DUPLICATE", "SYNCHRONOUS" })
    void reservation_whenDecisionIsShared_commitAndReleasePreserveConstantState(String name) throws Exception {
        final EventBus.SubIdentifier identifier = asyncIdentifier(new AsyncSubscribers.Deduplicating());
        final Class<?> reservationClass = Class.forName(EventBus.class.getName() + "$Reservation");
        final Method commit = EventBus.SubIdentifier.class.getDeclaredMethod("commit", reservationClass);
        final Method release = EventBus.SubIdentifier.class.getDeclaredMethod("release", reservationClass);
        final Field committed = accessibleField(reservationClass, "committed");
        final Field rejected = accessibleField(reservationClass, "rejected");

        final Field field = accessibleField(reservationClass, name);
        final Object reservation = field.get(null);
        final boolean wasCommitted = committed.getBoolean(reservation);
        final boolean wasRejected = rejected.getBoolean(reservation);
        try {
            commit.invoke(identifier, reservation);
            assertEquals(wasCommitted, committed.getBoolean(reservation), name + " is shared by all subscribers");
            release.invoke(identifier, reservation);
            assertEquals(wasRejected, rejected.getBoolean(reservation), name + " is shared by all subscribers");
        } finally {
            // Even a failed assertion must leave the shared decisions intact for other tests.
            committed.setBoolean(reservation, wasCommitted);
            rejected.setBoolean(reservation, wasRejected);
        }
    }

    @Test
    void reservePost_whenEqualityMovesAcceptedTimeIntoInterval_suppressesEvent() throws Exception {
        IntervalDedupHandler subscriber = new IntervalDedupHandler();
        Method method = IntervalDedupHandler.class.getMethod("onEvent", Object.class);
        var prototype = new EventBus.SubIdentifier(method, method, Object.class, null, false);
        var identifier = new EventBus.SubIdentifier(prototype, subscriber, null, ThreadMode.DEFAULT);
        Method reserve = reservePostMethod();
        Class<?> reservationType = reserve.getReturnType();
        Field accepted = accessibleField(reservationType, "accepted");
        Field interval = accessibleField(reservationType, "INTERVAL");

        RetimingEvent first = new RetimingEvent(identifier);
        Object acceptedReservation = reserve.invoke(identifier, first);
        assertTrue(accepted.getBoolean(acceptedReservation));
        assertSame(first, identifier.filterState.previousEvent);

        // The first check must see an expired interval. equals() then moves the accepted timestamp to now,
        // which is what the recheck after equality is there to notice.
        recordPostTime(identifier, System.nanoTime() - TimeUnit.SECONDS.toNanos(120));
        Object suppressed = reserve.invoke(identifier, new RetimingEvent(identifier));

        assertSame(interval.get(null), suppressed);
        assertFalse(accepted.getBoolean(suppressed));
        assertSame(first, identifier.filterState.previousEvent, "A suppressed event must not replace the accepted one");
    }

    @Test
    void commit_whenOlderSubmissionsAreStillPending_detachesAllObsoleteHistory() throws Exception {
        EventBus.SubIdentifier identifier = asyncIdentifier(new AsyncSubscribers.Deduplicating());
        Method reserve = reservePostMethod();
        Class<?> type = reserve.getReturnType();
        Method commit = EventBus.SubIdentifier.class.getDeclaredMethod("commit", type);
        Method release = EventBus.SubIdentifier.class.getDeclaredMethod("release", type);
        Field previous = accessibleField(type, "previous");

        Object oldest = reserve.invoke(identifier, "oldest");
        Object pending = reserve.invoke(identifier, "pending");
        assertSame(oldest, previous.get(pending));
        Object latest = reserve.invoke(identifier, "latest");
        commit.invoke(identifier, latest);
        release.invoke(identifier, oldest);

        // The executor may keep the middle submission alive after the older one has failed.
        assertNull(previous.get(pending), "A pending task must not retain a rejected event behind a newer commit");
        assertTrue((boolean) commit.invoke(identifier, pending), "The pending task may still run");
        assertEquals("latest", identifier.filterState.previousEvent);
    }

    @Test
    void release_whenOlderSubmissionsFailWhileNewerArePending_doesNotRetainRejectedHistory() throws Exception {
        final EventBus.SubIdentifier identifier = asyncIdentifier(new AsyncSubscribers.Deduplicating());
        final Method reserve = reservePostMethod();
        final Method release = EventBus.SubIdentifier.class.getDeclaredMethod("release", reserve.getReturnType());
        final Field current = accessibleField(EventBus.FilterState.class, "currentReservation");
        final Field previous = accessibleField(reserve.getReturnType(), "previous");

        Object older = reserve.invoke(identifier, "event-0");
        for (int i = 1; i <= 64; i++) {
            final Object newer = reserve.invoke(identifier, "event-" + i);
            release.invoke(identifier, older);
            older = newer;
        }

        final Object pending = current.get(identifier.filterState);
        assertSame(older, pending);
        assertNull(previous.get(pending), "a rejected predecessor must not stay linked behind a pending submission");
        assertEquals("event-64", identifier.filterState.previousEvent);

        release.invoke(identifier, pending);
        assertNull(current.get(identifier.filterState));
        assertNull(identifier.filterState.previousEvent);
    }

    @Test
    void release_whenRepeatedForRejectedSubmission_preservesPreviousDeliveryAndRejectsLateCommit() throws Exception {
        EventBus.SubIdentifier identifier = asyncIdentifier(new AsyncSubscribers.Deduplicating());
        Method reserve = reservePostMethod();
        Class<?> reservationType = reserve.getReturnType();
        Method commit = EventBus.SubIdentifier.class.getDeclaredMethod("commit", reservationType);
        Method release = EventBus.SubIdentifier.class.getDeclaredMethod("release", reservationType);
        Field current = accessibleField(EventBus.FilterState.class, "currentReservation");
        Field committed = accessibleField(reservationType, "committed");
        Field rejected = accessibleField(reservationType, "rejected");
        Object accepted = reserve.invoke(identifier, "accepted");
        commit.invoke(identifier, accepted);
        Object failed = reserve.invoke(identifier, "rejected");

        release.invoke(identifier, failed);
        release.invoke(identifier, failed);
        commit.invoke(identifier, failed);

        assertSame(accepted, current.get(identifier.filterState));
        assertEquals("accepted", identifier.filterState.previousEvent);
        assertTrue(committed.getBoolean(accepted));
        assertTrue(rejected.getBoolean(failed));
        assertFalse(committed.getBoolean(failed), "A late commit must not revive a rejected reservation");

        Object retry = reserve.invoke(identifier, "rejected");
        commit.invoke(identifier, retry);
        assertSame(retry, current.get(identifier.filterState));
        assertEquals("rejected", identifier.filterState.previousEvent);
        assertTrue(committed.getBoolean(retry));
    }

    /**
     * Runs every interleaving of three overlapping submissions, where each one is reserved, may start its callback, and
     * has its {@code execute} call return or throw. After every step the filter state must be that of the newest
     * submission that was not rejected, and the retained history must end at the newest committed one.
     */
    @Test
    void reservation_whenSubmissionsInterleave_alwaysExposesNewestAcceptedAttempt() throws Exception {
        final ReservationModel model = new ReservationModel(3);
        model.explore(0, 0, 0, 0);
        assertEquals(5_440, model.interleavings);
    }

    public static class ThrottledDeduplicatedHandler {
        @Subscribe(threadMode = ThreadMode.THREAD_POOL_EXECUTOR, intervalMillis = 200, deduplicate = true)
        public void onEvent(String event) {
        }
    }

    public static class IntervalDedupHandler {
        @Subscribe(intervalMillis = 60_000, deduplicate = true)
        public void onEvent(Object event) {
        }
    }

    /** Moves the subscriber's accepted timestamp while equality is evaluated between the two interval checks. */
    static final class RetimingEvent {
        final EventBus.SubIdentifier identifier;

        RetimingEvent(EventBus.SubIdentifier identifier) {
            this.identifier = identifier;
        }

        @Override
        public boolean equals(Object other) {
            if (other instanceof RetimingEvent && other != this) {
                recordPostTime(identifier, System.nanoTime());
            }
            return false;
        }

        @Override
        public int hashCode() {
            return 0;
        }
    }

    /** Drives the real state machine and a trivial per-submission status array through the same steps. */
    private static final class ReservationModel {
        private final int submissions;
        private final int[] path;
        private final Method record;
        private final Method commit;
        private final Method release;
        private final Field current;
        private final Field previous;
        int interleavings;

        ReservationModel(final int submissions) throws Exception {
            this.submissions = submissions;
            path = new int[submissions * 3];
            record = EventBus.SubIdentifier.class.getDeclaredMethod("recordReservation", long.class, Object.class);
            record.setAccessible(true);
            commit = EventBus.SubIdentifier.class.getDeclaredMethod("commit", record.getReturnType());
            release = EventBus.SubIdentifier.class.getDeclaredMethod("release", record.getReturnType());
            current = accessibleField(EventBus.FilterState.class, "currentReservation");
            previous = accessibleField(record.getReturnType(), "previous");
        }

        /** Step 0 reserves the next submission. Steps 1 + 3i, 2 + 3i and 3 + 3i start callback i, return from and throw from execute i. */
        void explore(final int depth, final int reserved, final int started, final int finished) throws Exception {
            if (reserved == submissions && finished == (1 << submissions) - 1) {
                interleavings++;
                replay(depth);
                return;
            }
            if (reserved < submissions) {
                path[depth] = 0;
                explore(depth + 1, reserved + 1, started, finished);
            }
            for (int i = 0; i < reserved; i++) {
                final int bit = 1 << i;
                if ((finished & bit) == 0) {
                    if ((started & bit) == 0) {
                        path[depth] = 1 + 3 * i;
                        explore(depth + 1, reserved, started | bit, finished);
                    }
                    path[depth] = 2 + 3 * i;
                    explore(depth + 1, reserved, started, finished | bit);
                    path[depth] = 3 + 3 * i;
                    explore(depth + 1, reserved, started, finished | bit);
                }
            }
        }

        private void replay(final int steps) throws Exception {
            final EventBus.SubIdentifier identifier = asyncIdentifier(new ThrottledDeduplicatedHandler());
            final EventBus.FilterState state = identifier.filterState;
            final Object[] reservations = new Object[submissions];
            final char[] expected = new char[submissions]; // P(ending), C(ommitted) or R(ejected)
            final String description = java.util.Arrays.toString(java.util.Arrays.copyOf(path, steps));
            int count = 0;

            for (int step = 0; step < steps; step++) {
                if (path[step] == 0) {
                    reservations[count] = record.invoke(identifier, 1_000L + count, "event-" + count);
                    expected[count++] = 'P';
                } else {
                    final int index = (path[step] - 1) / 3;
                    if ((path[step] - 1) % 3 < 2) {
                        assertEquals(expected[index] != 'R', commit.invoke(identifier, reservations[index]), description);
                        expected[index] = expected[index] == 'P' ? 'C' : expected[index];
                    } else {
                        release.invoke(identifier, reservations[index]);
                        expected[index] = expected[index] == 'P' ? 'R' : expected[index];
                    }
                }

                final int newest = newestAccepted(expected, count - 1);
                assertEquals(newest >= 0, state.hasPosted, description);
                assertEquals(newest < 0 ? null : "event-" + newest, state.previousEvent, description);
                assertEquals(newest < 0 ? 0 : 1_000L + newest, state.lastPostTimeNanos, description);

                Object retained = current.get(state);
                for (int i = newest; i >= 0; i = newestAccepted(expected, i - 1)) {
                    assertSame(reservations[i], retained, description);
                    retained = previous.get(retained);
                    if (expected[i] == 'C') {
                        break;
                    }
                }
                assertNull(retained, "Obsolete history is retained after " + description);
            }
        }

        private static int newestAccepted(final char[] status, final int from) {
            int index = from;
            while (index >= 0 && status[index] == 'R') {
                index--;
            }
            return index;
        }
    }

    private static Method reservePostMethod() throws NoSuchMethodException {
        Method reserve = EventBus.SubIdentifier.class.getDeclaredMethod("reservePost", Object.class);
        reserve.setAccessible(true);
        return reserve;
    }

    private static void recordPostTime(final EventBus.SubIdentifier identifier, final long timeNanos) {
        identifier.filterState.lastPostTimeNanos = timeNanos;
        identifier.filterState.hasPosted = true;
    }
}
