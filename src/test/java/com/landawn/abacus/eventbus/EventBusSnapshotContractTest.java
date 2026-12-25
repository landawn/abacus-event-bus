package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.eventbus.StringSubscriberFixtures.StringSubscriber;

/** Snapshot contents and mutations are independent of later changes to the registry and sticky store. */
@Tag("unit")
public class EventBusSnapshotContractTest extends TestBase {

    private final EventBus eventBus = EventBus.create();

    @ParameterizedTest(name = "query={0}")
    @EnumSource(SubscriberQuery.class)
    void subscriberQueries_whenBusIsEmpty_returnEmptySnapshots(SubscriberQuery query) {
        List<Object> snapshot = query.read(eventBus);
        assertNotNull(snapshot);
        assertTrue(snapshot.isEmpty());
    }

    @ParameterizedTest(name = "query={0}")
    @EnumSource(SubscriberQuery.class)
    void subscriberQueries_whenSnapshotOrRegistryChanges_keepThemIndependent(SubscriberQuery query) {
        StringSubscriber first = new StringSubscriber();
        StringSubscriber second = new StringSubscriber();
        eventBus.register(first, query.eventId);
        List<Object> snapshot = query.read(eventBus);

        eventBus.register(second, query.eventId);
        assertEquals(List.of(first), snapshot, "Registration must not update an earlier snapshot");
        snapshot.clear();
        assertEquals(2, eventBus.countOfSubscribers(), "Changing a snapshot must not mutate the registry");
        List<Object> current = query.read(eventBus);
        assertHaveSameElements(List.of(first, second), current);
        eventBus.unregister(first).unregister(second);
        assertHaveSameElements(List.of(first, second), current);
        assertTrue(query.read(eventBus).isEmpty());
        assertTrue(eventBus.allSubscribers().isEmpty());
    }

    @ParameterizedTest(name = "explicitId={0}")
    @ValueSource(booleans = { false, true })
    void stickyEvents_whenBusIsEmpty_returnsEmptySnapshot(boolean explicitId) {
        List<String> events = explicitId ? eventBus.stickyEvents("named", String.class) : eventBus.stickyEvents(String.class);
        assertNotNull(events);
        assertTrue(events.isEmpty());
    }

    @ParameterizedTest(name = "explicitId={0}")
    @ValueSource(booleans = { false, true })
    void stickyEvents_whenSnapshotOrStoreChanges_keepsThemIndependent(boolean explicitId) {
        String eventId = explicitId ? "named" : null;
        String first = new String("first");
        String second = new String("second");
        eventBus.postSticky(eventId, first);
        List<String> snapshot = explicitId ? eventBus.stickyEvents(eventId, String.class) : eventBus.stickyEvents(String.class);

        eventBus.postSticky(eventId, second);

        assertEquals(1, snapshot.size());
        assertSame(first, snapshot.getFirst(), "Adding retained events must not update an earlier snapshot");
        snapshot.clear();
        List<String> current = explicitId ? eventBus.stickyEvents(eventId, String.class) : eventBus.stickyEvents(String.class);
        assertHaveSameElements(List.of(first, second), current);
        assertTrue(eventBus.removeStickyEvent(eventId, first));
        assertHaveSameElements(List.of(first, second), current);
        List<String> remaining = explicitId ? eventBus.stickyEvents(eventId, String.class) : eventBus.stickyEvents(String.class);
        assertEquals(1, remaining.size());
        assertSame(second, remaining.getFirst());
    }

    enum SubscriberQuery {
        UNQUALIFIED(null), NAMED("named"), ALL(null);

        final String eventId;

        SubscriberQuery(String eventId) {
            this.eventId = eventId;
        }

        List<Object> read(EventBus bus) {
            return switch (this) {
                case ALL -> bus.allSubscribers();
                case UNQUALIFIED -> bus.subscribers(String.class);
                case NAMED -> bus.subscribers(eventId, String.class);
            };
        }
    }
}
