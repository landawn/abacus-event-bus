package com.landawn.abacus.eventbus;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.appender.AppenderLoggingException;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;

/** Scoped Log4j configuration for tests holding the eventbus-logger resource lock. */
final class EventBusLogCapture {
    private EventBusLogCapture() {
    }

    static void withLogs(Level level, Consumer<List<LogEvent>> test) {
        withLogs(level, null, test);
    }

    /** Captures the log. If {@code failingLevel} is not null, logging at that level throws from the caller's logging statement. */
    static void withLogs(Level level, Level failingLevel, Consumer<List<LogEvent>> test) {
        List<LogEvent> events = new ArrayList<>();
        AbstractAppender appender = new AbstractAppender("eventbus-test-log-capture", null, null, false, Property.EMPTY_ARRAY) {
            @Override
            public void append(LogEvent event) {
                events.add(event.toImmutable());
                if (event.getLevel() == failingLevel) {
                    throw new AppenderLoggingException("expected appender failure");
                }
            }
        };
        appender.start();
        try {
            LoggerConfig config = new LoggerConfig(EventBus.class.getName(), level, false);
            config.addAppender(appender, null, null);
            withLogger(config, () -> test.accept(events));
        } finally {
            appender.stop();
        }
    }

    /** Enables diagnostic callbacks without appending messages during the monitor checks. */
    static void withLogLevel(Level level, Runnable test) {
        withLogger(new LoggerConfig(EventBus.class.getName(), level, false), test);
    }

    private static void withLogger(LoggerConfig config, Runnable test) {
        LoggerContext context = (LoggerContext) LogManager.getContext(false);
        var configuration = context.getConfiguration();
        String name = config.getName();
        LoggerConfig previous = configuration.getLoggers().get(name);
        configuration.removeLogger(name);
        try {
            configuration.addLogger(name, config);
            context.updateLoggers();
            test.run();
        } finally {
            configuration.removeLogger(name);
            if (previous != null) {
                configuration.addLogger(name, previous);
            }
            context.updateLoggers();
        }
    }
}
