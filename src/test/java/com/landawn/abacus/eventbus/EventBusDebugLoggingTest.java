package com.landawn.abacus.eventbus;

import static com.landawn.abacus.eventbus.EventBusLogCapture.withLogs;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Marker;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.filter.AbstractFilter;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.eventbus.DiagnosticFixtures.Collector;
import com.landawn.abacus.eventbus.DiagnosticFixtures.ThrowingText;

/** Debug level checks, formatting and appender failures during registration, filtering and delivery. */
@Tag("unit")
@ResourceLock("eventbus-logger")
public class EventBusDebugLoggingTest extends TestBase {

    /** An appender configured with ignoreExceptions=false throws out of the logging call. */
    @Test
    void lifecycle_whenDebugAppenderThrows_registersFiltersAndUnregisters() {
        withLogs(Level.DEBUG, Level.DEBUG, logs -> {
            EventBus bus = EventBus.create();
            List<Object> received = new ArrayList<>();
            Object subscriber = new Object() {
                @Subscribe(deduplicate = true)
                public void on(String event) {
                    received.add(event);
                }
            };

            assertDoesNotThrow(() -> bus.register(subscriber));
            assertDoesNotThrow(() -> bus.post("event").post("event"));
            assertDoesNotThrow(() -> bus.unregister(subscriber));
            bus.post("after removal");

            assertEquals(List.of("event"), received);
            assertEquals(0, bus.countOfSubscribers());
            assertTrue(logs.stream().noneMatch(log -> log.getLevel() == Level.ERROR), "A suppressed event is not a failure");
            assertTrue(logs.stream().anyMatch(log -> log.getMessage().getFormattedMessage().startsWith("Unregistering subscriber:")));
        });
    }

    @Test
    void lifecycle_whenDebugLevelCheckThrows_registersFiltersAndUnregisters() {
        withLogs(Level.DEBUG, logs -> {
            final var config = ((LoggerContext) LogManager.getContext(false)).getConfiguration();
            FailingDebugFilter filter = new FailingDebugFilter();
            config.addFilter(filter);
            try {
                List<String> received = new ArrayList<>();
                AtomicInteger descriptions = new AtomicInteger();
                Object listener = new Object() {
                    @Subscribe(deduplicate = true)
                    public void on(String event) {
                        received.add(event);
                    }

                    @Override
                    public String toString() {
                        descriptions.incrementAndGet();
                        return "listener";
                    }
                };
                EventBus bus = EventBus.create().register(listener).post("first").post("first").unregister(listener);
                assertEquals(List.of("first"), received);
                assertEquals(0, bus.countOfSubscribers());
                assertTrue(filter.failures >= 4);
                assertEquals(0, descriptions.get(), "A failed level check must skip diagnostic formatting");
                assertTrue(logs.stream().noneMatch(log -> log.getLevel() == Level.ERROR));
            } finally {
                config.removeFilter(filter);
            }
        });
    }

    @Test
    void lifecycle_whenDebugDescriptionsThrow_preservesDeliveryAndUnregistration() {
        withLogs(Level.DEBUG, logs -> {
            EventBus bus = EventBus.create();
            BrokenCollectorText handler = new BrokenCollectorText();
            assertDoesNotThrow(() -> bus.register(handler));
            ThrowingText event = new ThrowingText();
            assertDoesNotThrow(() -> bus.post((String) null, event).post("", "\ud83d\ude80").post(""));
            assertEquals(3, handler.events.size());
            assertSame(event, handler.events.get(0));
            assertEquals(List.of("\ud83d\ude80", ""), handler.events.subList(1, 3));
            assertDoesNotThrow(() -> bus.unregister(handler));
            assertEquals(0, bus.countOfSubscribers());
            assertTrue(logs.stream().anyMatch(log -> log.getMessage().getFormattedMessage().contains("Posting event: \ud83d\ude80")));
            assertTrue(logs.stream().anyMatch(log -> log.getMessage().getFormattedMessage().startsWith("Unregistering subscriber:")));
        });
    }

    @Test
    void post_whenIntervalSuppressesEvent_logsSafelyWithDeduplicationEnabled() {
        withLogs(Level.DEBUG, logs -> {
            EventBus bus = EventBus.create();
            List<Object> received = new ArrayList<>();
            Object subscriber = new Object() {
                @Subscribe(intervalMillis = Long.MAX_VALUE, deduplicate = true)
                public void onEvent(Object event) {
                    received.add(event);
                }

                @Override
                public String toString() {
                    throw new IllegalStateException("broken subscriber diagnostic");
                }
            };
            bus.register(subscriber);
            ThrowingText first = new ThrowingText();
            ThrowingText suppressed = new ThrowingText();

            assertDoesNotThrow(() -> bus.post(first).post(suppressed));

            assertEquals(1, received.size());
            assertSame(first, received.get(0));
            assertTrue(logs.stream()
                    .anyMatch(log -> log.getLevel() == Level.DEBUG && log.getMessage().getFormattedMessage().contains("because it is within the interval:")
                            && log.getMessage().getFormattedMessage().contains(ThrowingText.class.getName() + "@")));
        });
    }

    @Test
    void post_whenDebugEventDescriptionOverflows_stillDeliversEvent() {
        withLogs(Level.DEBUG, logs -> {
            EventBus bus = EventBus.create();
            Collector healthy = new Collector();
            bus.register(healthy);
            List<Object> cyclic = new ArrayList<>();
            cyclic.add(cyclic);

            assertDoesNotThrow(() -> bus.post(cyclic));

            assertEquals(1, healthy.events.size());
            assertSame(cyclic, healthy.events.get(0));
            assertTrue(logs.stream()
                    .anyMatch(log -> log.getLevel() == Level.DEBUG && log.getMessage().getFormattedMessage().contains(ArrayList.class.getName() + "@")));
        });
    }

    private static final class FailingDebugFilter extends AbstractFilter {
        int failures;

        // Log4j uses the Object/Throwable overload for isEnabled(level), before formatting any message.
        @Override
        public Result filter(Logger logger, Level level, Marker marker, Object message, Throwable thrown) {
            if (level == Level.DEBUG && EventBus.class.getName().equals(logger.getName())) {
                failures++;
                throw new IllegalStateException("debug level check");
            }
            return Result.NEUTRAL;
        }
    }

    public static class BrokenCollectorText extends Collector {
        @Override
        public String toString() {
            throw new IllegalStateException("broken subscriber diagnostic");
        }
    }
}
