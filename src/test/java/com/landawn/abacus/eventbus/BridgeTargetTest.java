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
        assertEquals(new BridgeTarget.Call(integer, false), BridgeTarget.resolve(bridge, List.of(text, integer), Set.of(type)));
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

    @Test
    void resolve_whenBridgeCallsNonStaticZeroArgHelperWithSameName_ignoresNonMatchingArity() throws Exception {
        // Models Kotlin's Number.intValue()I unboxing inside a bridge for a handler named intValue on a Number subclass.
        Class<?> type = defineWithResource(Type.getInternalName(NumericHandler.class), forwardingBridges(NumericHandler.class), true);
        Method bridge = type.getMethod("intValue", Object.class);
        Method primitive = type.getMethod("intValue", int.class);
        Method boxed = type.getMethod("intValue", Integer.class);
        assertEquals(new BridgeTarget.Call(primitive, false), BridgeTarget.resolve(bridge, List.of(boxed, primitive), Set.of(type, Number.class)));
    }

    @Test
    void resolve_whenMultipleCandidatesShareDescriptor_selectsMostSpecificAndHonorsInvokeSpecial() throws Exception {
        Class<?> virtualType = defineWithResource(Type.getInternalName(HierarchyForwarder.class), forwardingBridges(HierarchyForwarder.class), true);
        Method virtualBridge = virtualType.getMethod("on", Object.class);
        Method baseDefault = BaseDefault.class.getMethod("on", StringBuilder.class);
        Method subDefault = SubDefault.class.getMethod("on", StringBuilder.class);
        Set<Class<?>> hierarchy = Set.of(virtualType, BaseDefault.class, SubDefault.class);

        // Even when BaseDefault precedes SubDefault in candidate order, SubDefault is more specific.
        assertEquals(new BridgeTarget.Call(subDefault, false), BridgeTarget.resolve(virtualBridge, List.of(baseDefault, subDefault), hierarchy));
        StringBuilder virtualResult = new StringBuilder();
        virtualBridge.invoke(virtualType.getConstructor().newInstance(), virtualResult);
        assertEquals("sub", virtualResult.toString());

        // invokespecial must bypass the class override as well as the competing default.
        Method siblingDefault = SiblingDefault.class.getMethod("on", StringBuilder.class);
        Class<?> specialType = defineWithResource(Type.getInternalName(SpecialForwarder.class), forwardingBridges(SpecialForwarder.class), true);
        Method specialBridge = specialType.getMethod("on", Object.class);
        Set<Class<?>> specialHierarchy = Set.of(specialType, BaseDefault.class, SubDefault.class, SiblingDefault.class);
        Method classOverride = specialType.getMethod("on", StringBuilder.class);
        assertEquals(new BridgeTarget.Call(siblingDefault, true),
                BridgeTarget.resolve(specialBridge, List.of(classOverride, subDefault, siblingDefault), specialHierarchy));
        StringBuilder specialResult = new StringBuilder();
        specialBridge.invoke(specialType.getConstructor().newInstance(), specialResult);
        assertEquals("sibling", specialResult.toString());

        // Mixing invokespecial to two unrelated interface owners must be rejected as ambiguous.
        Class<?> ambiguousType = defineWithResource(Type.getInternalName(AmbiguousSpecialForwarder.class), forwardingBridges(AmbiguousSpecialForwarder.class),
                true);
        Method ambiguousBridge = ambiguousType.getMethod("on", Object.class);
        assertThrows(IllegalArgumentException.class, () -> BridgeTarget.resolve(ambiguousBridge, List.of(subDefault, siblingDefault),
                Set.of(ambiguousType, BaseDefault.class, SubDefault.class, SiblingDefault.class)));
    }

    @Test
    void resolve_whenUnrelatedDefaultsShareDescriptor_narrowsByConsistentInterfaceOwner() throws Exception {
        Method subDefault = SubDefault.class.getMethod("on", StringBuilder.class);
        Method siblingDefault = SiblingDefault.class.getMethod("on", StringBuilder.class);
        List<Method> unrelatedDefaults = List.of(subDefault, siblingDefault);

        // A consistent invokeinterface owner identifies SubDefault among unrelated default methods.
        Class<?> narrowingType = defineWithResource(Type.getInternalName(NarrowingInterfaceForwarder.class),
                forwardingBridges(NarrowingInterfaceForwarder.class), true);
        Method narrowingBridge = narrowingType.getMethod("on", Object.class);
        assertEquals(new BridgeTarget.Call(subDefault, false),
                BridgeTarget.resolve(narrowingBridge, unrelatedDefaults, Set.of(narrowingType, BaseDefault.class, SubDefault.class, SiblingDefault.class)));

        // An invokevirtual owner assignable to both unrelated defaults cannot narrow them to a unique target.
        Class<?> ambiguousOwnerType = defineWithResource(Type.getInternalName(AmbiguousOwnerForwarder.class), forwardingBridges(AmbiguousOwnerForwarder.class),
                true);
        Method ambiguousOwnerBridge = ambiguousOwnerType.getMethod("on", Object.class);
        assertThrows(IllegalArgumentException.class, () -> BridgeTarget.resolve(ambiguousOwnerBridge, unrelatedDefaults,
                Set.of(ambiguousOwnerType, BaseDefault.class, SubDefault.class, SiblingDefault.class)));

        // Divergent interface owners clear observedOwner, leaving unrelated defaults ambiguous.
        Class<?> divergentType = defineWithResource(Type.getInternalName(DivergentInterfaceForwarder.class),
                forwardingBridges(DivergentInterfaceForwarder.class), true);
        Method divergentBridge = divergentType.getMethod("on", Object.class);
        assertThrows(IllegalArgumentException.class, () -> BridgeTarget.resolve(divergentBridge, unrelatedDefaults,
                Set.of(divergentType, BaseDefault.class, SubDefault.class, SiblingDefault.class)));
    }

    @Test
    void resolve_whenBridgeMixesInvokeSpecialAndVirtualDispatch_rejectsAmbiguousTarget() throws Exception {
        Method subDefault = SubDefault.class.getMethod("on", StringBuilder.class);
        Method siblingDefault = SiblingDefault.class.getMethod("on", StringBuilder.class);
        List<Method> unrelatedDefaults = List.of(subDefault, siblingDefault);

        // invokespecial followed by invokeinterface must be rejected as ambiguous.
        Class<?> specialThenInterface = defineWithResource(Type.getInternalName(SpecialThenInterfaceForwarder.class),
                forwardingBridges(SpecialThenInterfaceForwarder.class), true);
        Method specialThenInterfaceBridge = specialThenInterface.getMethod("on", Object.class);
        assertThrows(IllegalArgumentException.class, () -> BridgeTarget.resolve(specialThenInterfaceBridge, unrelatedDefaults,
                Set.of(specialThenInterface, BaseDefault.class, SubDefault.class, SiblingDefault.class)));

        // invokeinterface followed by invokespecial must be rejected as ambiguous.
        Class<?> interfaceThenSpecial = defineWithResource(Type.getInternalName(InterfaceThenSpecialForwarder.class),
                forwardingBridges(InterfaceThenSpecialForwarder.class), true);
        Method interfaceThenSpecialBridge = interfaceThenSpecial.getMethod("on", Object.class);
        assertThrows(IllegalArgumentException.class, () -> BridgeTarget.resolve(interfaceThenSpecialBridge, unrelatedDefaults,
                Set.of(interfaceThenSpecial, BaseDefault.class, SubDefault.class, SiblingDefault.class)));

        // Repeated invokespecial calls to the same interface owner remain unambiguous.
        Class<?> repeatedSpecial = defineWithResource(Type.getInternalName(RepeatedSpecialForwarder.class), forwardingBridges(RepeatedSpecialForwarder.class),
                true);
        Method repeatedSpecialBridge = repeatedSpecial.getMethod("on", Object.class);
        assertEquals(new BridgeTarget.Call(siblingDefault, true), BridgeTarget.resolve(repeatedSpecialBridge, unrelatedDefaults,
                Set.of(repeatedSpecial, BaseDefault.class, SubDefault.class, SiblingDefault.class)));
    }

    @Test
    void resolve_whenClassAndUnrelatedInterfaceShareDescriptor_prefersClassMethod() throws Exception {
        Class<?> virtualType = defineWithResource(Type.getInternalName(HierarchyForwarder.class), forwardingBridges(HierarchyForwarder.class), true);
        Method virtualBridge = virtualType.getMethod("on", Object.class);
        Method siblingDefault = SiblingDefault.class.getMethod("on", StringBuilder.class);
        Method unrelatedClassOn = UnrelatedClassOn.class.getMethod("on", StringBuilder.class);
        Set<Class<?>> hierarchy = Set.of(virtualType, BaseDefault.class, SubDefault.class);

        assertEquals(new BridgeTarget.Call(unrelatedClassOn, false), BridgeTarget.resolve(virtualBridge, List.of(siblingDefault, unrelatedClassOn), hierarchy));
        assertEquals(new BridgeTarget.Call(unrelatedClassOn, false), BridgeTarget.resolve(virtualBridge, List.of(unrelatedClassOn, siblingDefault), hierarchy));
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

    public static class NumericHandler extends Number {
        private static final long serialVersionUID = 1L;

        public void intValue(Object value) {
            intValue(((Number) value).intValue());
        }

        public void intValue(int value) {
        }

        public void intValue(Integer value) {
        }

        @Override
        public int intValue() {
            return 0;
        }

        @Override
        public long longValue() {
            return 0;
        }

        @Override
        public float floatValue() {
            return 0;
        }

        @Override
        public double doubleValue() {
            return 0;
        }
    }

    public interface BaseDefault {
        default void on(StringBuilder event) {
            event.append("base");
        }
    }

    public interface SubDefault extends BaseDefault {
        @Override
        default void on(StringBuilder event) {
            event.append("sub");
        }
    }

    public interface SiblingDefault {
        default void on(StringBuilder event) {
            event.append("sibling");
        }
    }

    public static class HierarchyForwarder implements SubDefault {
        public void on(Object event) {
            // Use a distinct descriptor so virtual dispatch reaches the default instead of recursing.
            BaseDefault self = this;
            self.on((StringBuilder) event);
        }
    }

    public static class SpecialForwarder implements SubDefault, SiblingDefault {
        @Override
        public void on(StringBuilder event) {
            event.append("class");
        }

        public void on(Object event) {
            SiblingDefault.super.on((StringBuilder) event);
        }
    }

    public static class AmbiguousSpecialForwarder implements SubDefault, SiblingDefault {
        @Override
        public void on(StringBuilder event) {
            event.append("class");
        }

        public void on(Object event) {
            StringBuilder result = (StringBuilder) event;
            if (result.isEmpty()) {
                SubDefault.super.on(result);
            } else {
                SiblingDefault.super.on(result);
            }
        }
    }

    public static class NarrowingInterfaceForwarder implements SubDefault, SiblingDefault {
        @Override
        public void on(StringBuilder event) {
            event.append("class");
        }

        public void on(Object event) {
            SubDefault target = this;
            target.on((StringBuilder) event);
        }
    }

    public static class AmbiguousOwnerForwarder implements SubDefault, SiblingDefault {
        @Override
        public void on(StringBuilder event) {
            event.append("class");
        }

        public void on(Object event) {
            on((StringBuilder) event);
        }
    }

    public static class DivergentInterfaceForwarder implements SubDefault, SiblingDefault {
        @Override
        public void on(StringBuilder event) {
            event.append("class");
        }

        public void on(Object event) {
            StringBuilder result = (StringBuilder) event;
            if (result.isEmpty()) {
                SubDefault first = this;
                first.on(result);
            } else {
                SiblingDefault second = this;
                second.on(result);
            }
        }
    }

    public static class SpecialThenInterfaceForwarder implements SubDefault, SiblingDefault {
        @Override
        public void on(StringBuilder event) {
            event.append("class");
        }

        public void on(Object event) {
            StringBuilder result = (StringBuilder) event;
            if (result.isEmpty()) {
                SiblingDefault.super.on(result);
            } else {
                SubDefault target = this;
                target.on(result);
            }
        }
    }

    public static class InterfaceThenSpecialForwarder implements SubDefault, SiblingDefault {
        @Override
        public void on(StringBuilder event) {
            event.append("class");
        }

        public void on(Object event) {
            StringBuilder result = (StringBuilder) event;
            if (result.isEmpty()) {
                SubDefault target = this;
                target.on(result);
            } else {
                SiblingDefault.super.on(result);
            }
        }
    }

    public static class RepeatedSpecialForwarder implements SubDefault, SiblingDefault {
        @Override
        public void on(StringBuilder event) {
            event.append("class");
        }

        public void on(Object event) {
            StringBuilder result = (StringBuilder) event;
            if (result.isEmpty()) {
                SiblingDefault.super.on(result);
            } else {
                SiblingDefault.super.on(result);
            }
        }
    }

    public static class UnrelatedClassOn {
        public void on(StringBuilder event) {
            event.append("unrelated");
        }
    }
}
