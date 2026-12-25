package com.landawn.abacus.eventbus;

import java.util.ArrayList;
import java.util.List;

/** Payload and sticky handler shared by debug and error logging tests. */
final class DiagnosticFixtures {
    private DiagnosticFixtures() {
    }

    public static class ThrowingText {
        @Override
        public String toString() {
            throw new IllegalStateException("broken event diagnostic");
        }
    }

    public static class Collector {
        final List<Object> events = new ArrayList<>();

        @Subscribe(sticky = true)
        public void on(Object event) {
            events.add(event);
        }
    }
}
