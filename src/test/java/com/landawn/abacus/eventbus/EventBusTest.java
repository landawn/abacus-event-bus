package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.TestBase;

@Tag("unit")
public class EventBusTest extends TestBase {

    @Test
    void getDefault_whenCalledRepeatedly_returnsNamedSingleton() {
        EventBus defaultBus = EventBus.getDefault();
        assertNotNull(defaultBus);
        assertEquals("default", defaultBus.identifier());
        assertSame(defaultBus, EventBus.getDefault());
    }

    @Test
    void create_whenUnnamed_assignsNonEmptyDistinctIdentifiers() {
        EventBus first = EventBus.create();
        EventBus second = EventBus.create();
        assertNotNull(first);
        assertNotNull(second);

        assertNotNull(first.identifier());
        assertNotNull(second.identifier());
        assertFalse(first.identifier().isEmpty());
        assertFalse(second.identifier().isEmpty());
        assertNotEquals(first.identifier(), second.identifier());
    }

    @Test
    void create_whenNamed_preservesIdentifierInAccessorAndString() {
        EventBus bus = EventBus.create("myIdentifier");
        assertEquals("myIdentifier", bus.identifier());
        assertEquals("EventBus{identifier=myIdentifier}", bus.toString());
    }

    @Test
    void create_whenIdentifierIsNull_preservesNullInAccessorAndString() {
        // Deliberately uncast null to verify create(null) remains source-compatible and unambiguous.
        EventBus nullNamed = EventBus.create(null);
        assertNull(nullNamed.identifier());
        assertEquals("EventBus{identifier=null}", nullNamed.toString());
    }

    @Test
    void create_whenExecutorIsNull_rejectsArgument() {
        assertThrows(IllegalArgumentException.class, () -> EventBus.create("testBus", null));
    }
}
