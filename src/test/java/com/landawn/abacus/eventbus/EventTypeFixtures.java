package com.landawn.abacus.eventbus;

import java.util.ArrayList;
import java.util.List;

/** The same event hierarchy and handler signatures exercise querying, routing and sticky removal. */
public final class EventTypeFixtures {
    private EventTypeFixtures() {
    }

    public static class IntegerHandler {
        @Subscribe
        public void on(final Integer event) {
        }
    }

    public static class MultiMethodSubscriber {
        final List<String> strings = new ArrayList<>();
        final List<Integer> integers = new ArrayList<>();
        final List<Double> doubles = new ArrayList<>();

        @Subscribe
        public void onString(String event) {
            strings.add(event);
        }

        @Subscribe
        public void onInteger(Integer event) {
            integers.add(event);
        }

        @Subscribe
        public void onDouble(Double event) {
            doubles.add(event);
        }
    }

    public static class BaseEvent {
    }

    public static class SubEvent extends BaseEvent {
    }

    public static class SubSubEvent extends SubEvent {
    }

    public static class HierarchySubscriber {
        final List<BaseEvent> baseEvents = new ArrayList<>();
        final List<SubEvent> subEvents = new ArrayList<>();
        final List<SubSubEvent> subSubEvents = new ArrayList<>();

        @Subscribe
        public void onBaseEvent(BaseEvent event) {
            baseEvents.add(event);
        }

        @Subscribe
        public void onSubEvent(SubEvent event) {
            subEvents.add(event);
        }

        @Subscribe
        public void onSubSubEvent(SubSubEvent event) {
            subSubEvents.add(event);
        }
    }
}
