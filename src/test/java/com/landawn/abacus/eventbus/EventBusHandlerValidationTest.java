package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.TestBase;

/** Discovery validates annotated class methods and skips non-inherited interface helpers. */
@Tag("unit")
public class EventBusHandlerValidationTest extends TestBase {

    private final EventBus eventBus = EventBus.create();

    @Test
    void register_whenNoSubscriberMethodsExist_rejectsSubscriber() {
        Object noMethodSubscriber = new Object();

        IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> eventBus.register(noMethodSubscriber));

        assertTrue(failure.getMessage().contains("No subscriber method found in class:"), failure.getMessage());
        assertEquals(0, eventBus.countOfSubscribers());
    }

    @ParameterizedTest(name = "privateMethod={0}")
    @ValueSource(booleans = { false, true })
    void register_whenAnnotatedMethodIsStatic_rejectsRegardlessOfVisibility(boolean privateMethod) {
        Object subscriber = privateMethod ? new PrivateStaticAnnotatedSubscriber() : new StaticAnnotatedSubscriber();

        IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> eventBus.register(subscriber));

        assertTrue(failure.getMessage().contains("must not be static"), failure.getMessage());
        assertTrue(eventBus.allSubscribers().isEmpty());
    }

    @Test
    void register_whenSuperinterfaceDeclaresAnnotatedStaticMethod_ignoresIt() {
        final StaticHelperImplementor handler = new StaticHelperImplementor();
        eventBus.register(handler);
        eventBus.post("text");
        assertEquals(List.of("text"), handler.values);
    }

    @ParameterizedTest
    @MethodSource("nonPublicSubscribers")
    void register_whenAnnotatedMethodIsNonPublic_rejectsWithoutPartialRegistration(Object subscriber) {
        assertNonPublicHandlerRejected(subscriber);
    }

    @Test
    void register_whenInterfaceDeclaresPrivateAnnotatedHelper_ignoresPrivateInterfaceMethod() {
        List<String> received = new ArrayList<>();
        PrivateInterfaceHelperSubscriber subscriber = received::add;

        eventBus.register(subscriber).post("delivered");

        assertEquals(List.of("delivered"), received);
    }

    @ParameterizedTest(name = "parameterCount={0}")
    @ValueSource(ints = { 0, 2 })
    void register_whenAnnotatedArityIsInvalid_leavesRegistryEmpty(int parameterCount) {
        class NoParameters {
            @Subscribe
            public void onEvent() {
            }
        }
        class TwoParameters {
            @Subscribe
            public void onEvent(String first, String second) {
            }
        }
        Object subscriber = parameterCount == 0 ? new NoParameters() : new TwoParameters();

        IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> eventBus.register(subscriber));

        assertTrue(failure.getMessage().contains(parameterCount + " parameters"), failure.getMessage());
        assertTrue(eventBus.allSubscribers().isEmpty(), "Invalid methods must not leave partial registrations");
    }

    public static class StaticAnnotatedSubscriber {
        @Subscribe
        public static void onEvent(String event) {
        }
    }

    public static class PrivateStaticAnnotatedSubscriber {
        @Subscribe
        private static void onEvent(String event) {
        }
    }

    public static class PrivateOnlyAnnotatedSubscriber {
        @Subscribe
        private void onEvent(String event) {
        }
    }

    public interface StaticAnnotatedHelper {
        @Subscribe
        static void helper(String event) {
            throw new AssertionError("A static interface method is not a handler");
        }
    }

    public static class StaticHelperImplementor implements StaticAnnotatedHelper {
        final List<String> values = new ArrayList<>();

        @Subscribe
        public void onEvent(String event) {
            values.add(event);
        }
    }

    interface PrivateInterfaceHelperSubscriber extends Subscriber<String> {
        @Subscribe
        private void helper(String event) {
            throw new AssertionError("Private interface methods are never inherited");
        }
    }

    private static Stream<Arguments> nonPublicSubscribers() {
        class PackagePrivateHandler {
            @Subscribe
            public void valid(String event) {
            }

            @Subscribe
            void forgottenPublic(Integer event) {
            }
        }
        class ProtectedHandler {
            @Subscribe
            protected void onEvent(String event) {
            }
        }
        return Stream.of(Arguments.argumentSet("private", new PrivateOnlyAnnotatedSubscriber()),
                Arguments.argumentSet("package-private with valid sibling", new PackagePrivateHandler()),
                Arguments.argumentSet("protected", new ProtectedHandler()));
    }

    private void assertNonPublicHandlerRejected(Object subscriber) {
        IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> eventBus.register(subscriber));
        assertTrue(failure.getMessage().contains("must be public"), failure.getMessage());
        assertEquals(0, eventBus.countOfSubscribers());
    }
}
