package com.landawn.abacus.eventbus;

import static com.landawn.abacus.eventbus.BridgeFixtures.UNBOXING_SUBSCRIBER;
import static com.landawn.abacus.eventbus.BridgeFixtures.forwardingBridges;
import static com.landawn.abacus.eventbus.FixtureClassLoader.defineWithResource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.lang.reflect.Method;
import java.util.Base64;
import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.objectweb.asm.Type;

import com.landawn.abacus.TestBase;

/** Identifies a bridge target from its bytecode and rejects unrelated or ambiguous class resources. */
@Tag("unit")
public class BridgeTargetTest extends TestBase {

    @Test
    void resolve_whenBridgeCallsOneOverloadOnTwoPaths_ignoresUnrelatedCallsAndOtherBridges() throws Exception {
        Class<?> type = defineWithResource(Type.getInternalName(Forwarder.class), forwardingBridges(Forwarder.class), true);
        Method integer = type.getMethod("on", Integer.class);
        Method text = type.getMethod("on", String.class);
        Method bridge = type.getMethod("on", Number.class);
        assertEquals(integer, BridgeTarget.resolve(bridge, List.of(text, integer), Set.of(type)));
        IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> BridgeTarget.resolve(bridge, List.of(text), Set.of(type)));
        assertEquals("Cannot identify the overload invoked by " + bridge, failure.getMessage());
        assertNull(failure.getCause());
    }

    @Test
    void resolve_whenBridgeForwardsToDistinctOverloads_rejectsAmbiguousTarget() throws Exception {
        Class<?> type = defineWithResource(Type.getInternalName(Forwarder.class), forwardingBridges(Forwarder.class), true);
        Method bridge = type.getMethod("on", Object.class);
        List<Method> candidates = List.of(type.getMethod("on", Integer.class), type.getMethod("on", String.class));
        IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> BridgeTarget.resolve(bridge, candidates, Set.of(type)));
        assertEquals("Cannot identify the overload invoked by " + bridge, failure.getMessage());
        assertNull(failure.getCause());
    }

    @ParameterizedTest
    @EnumSource(InvalidResource.class)
    void resolve_whenClassResourceIsInvalid_rejectsResource(InvalidResource kind) throws Exception {
        Class<?> type = switch (kind) {
            case MISSING -> defineWithResource(Type.getInternalName(Forwarder.class), forwardingBridges(Forwarder.class), false);
            case DIFFERENT_CLASS -> defineWithResource(Type.getInternalName(Forwarder.class), forwardingBridges(Forwarder.class),
                    Base64.getMimeDecoder().decode(UNBOXING_SUBSCRIBER));
            case TRUNCATED -> defineWithResource(Type.getInternalName(Forwarder.class), forwardingBridges(Forwarder.class), new byte[2]);
        };
        Method bridge = type.getMethod("on", Number.class);
        Method target = type.getMethod("on", Integer.class);
        IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> BridgeTarget.resolve(bridge, List.of(target), Set.of(type)));
        assertEquals("Cannot identify the overload invoked by " + bridge, failure.getMessage());
        if (kind == InvalidResource.TRUNCATED) {
            assertNotNull(failure.getCause());
        } else {
            assertNull(failure.getCause());
        }
    }

    private enum InvalidResource {
        MISSING, DIFFERENT_CLASS, TRUNCATED
    }

    /** The same target may appear on multiple control-flow paths, alongside unrelated helper calls. */
    public static class Forwarder {
        // Exercises the non-matching method name check in BridgeTarget.visitMethod.
        public void forward(Object value) {
        }

        public void on(Object value) {
            if (value instanceof Integer number) {
                on(number);
            } else {
                on((String) value);
            }
        }

        public void on(Number value) {
            new UnrelatedListener().on("helper");
            if (value instanceof Integer number) {
                on(number);
            } else {
                on(Integer.valueOf(value.intValue()));
            }
        }

        public void on(Integer number) {
        }

        public void on(String text) {
        }
    }

    public static class UnrelatedListener {
        public void on(String value) {
        }
    }
}
