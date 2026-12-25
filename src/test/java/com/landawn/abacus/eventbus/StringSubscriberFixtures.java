package com.landawn.abacus.eventbus;

import java.util.ArrayList;
import java.util.List;

/** Callback forms and recording handlers shared by public API and discovery tests. */
public final class StringSubscriberFixtures {
    private StringSubscriberFixtures() {
    }

    enum CallbackStyle {
        LAMBDA, METHOD_REFERENCE, ANONYMOUS;

        Subscriber<String> create(List<String> received) {
            return switch (this) {
                case LAMBDA -> event -> received.add(event);
                case METHOD_REFERENCE -> received::add;
                case ANONYMOUS -> new Subscriber<>() {
                    @Override
                    public void on(String event) {
                        received.add(event);
                    }
                };
            };
        }
    }

    public static class StringSubscriber {
        final List<String> receivedEvents;

        StringSubscriber() {
            this(new ArrayList<>());
        }

        StringSubscriber(List<String> receivedEvents) {
            this.receivedEvents = receivedEvents;
        }

        @Subscribe
        public void onEvent(String event) {
            receivedEvents.add(event);
        }
    }

    public static class StickyStringSubscriber {
        final List<String> receivedEvents = new ArrayList<>();

        @Subscribe(sticky = true)
        public void onEvent(String event) {
            receivedEvents.add(event);
        }
    }

    public static class MixedIds {
        final List<String> events = new ArrayList<>();

        @Subscribe(eventId = "annotatedA")
        public void onA(String event) {
            events.add("A:" + event);
        }

        @Subscribe(eventId = "annotatedB")
        public void onB(String event) {
            events.add("B:" + event);
        }

        @Subscribe
        public void onAny(String event) {
            events.add("any:" + event);
        }
    }
}
