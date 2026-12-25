package com.landawn.abacus.eventbus;

import java.util.ArrayList;
import java.util.List;

/** Public types shared by subscriber classes loaded through separate class loaders. */
public final class SubscriberFixtures {
    private SubscriberFixtures() {
    }

    public static class DisposableEvent {
    }

    public static class OptionalElement {
    }

    public interface UnrelatedGeneric<X> {
    }

    public interface MidSubscriber<T> extends Subscriber<T> {
    }

    public interface MissingRoot {
    }

    public interface OptionalInterface extends MissingRoot {
    }

    /** A parent-loaded recorder also readable after reloading a subscriber in an isolated loader. */
    public static class EventRecorder {
        public final List<Object> received = new ArrayList<>();
    }

    public static class AnnotatedNumericBase<N extends Number> extends EventRecorder {
        @Subscribe
        public void on(N event) {
            received.add(event);
        }
    }

    public interface NumberCallback<T extends Number> {
        @Subscribe
        void on(T event);
    }
}
