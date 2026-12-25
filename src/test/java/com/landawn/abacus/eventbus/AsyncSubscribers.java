package com.landawn.abacus.eventbus;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import com.landawn.abacus.util.ThreadMode;

/** Shared handlers for public posting and package-level dispatch tests. */
final class AsyncSubscribers {

    private AsyncSubscribers() {
    }

    /** Bind a String handler directly so dispatch tests can inspect its own filter state. */
    static EventBus.SubIdentifier asyncIdentifier(Object subscriber) throws NoSuchMethodException {
        Method method = subscriber.getClass().getMethod("onEvent", String.class);
        var prototype = new EventBus.SubIdentifier(method, method, String.class, null, false);
        return new EventBus.SubIdentifier(prototype, subscriber, null, ThreadMode.THREAD_POOL_EXECUTOR);
    }

    public static class Throttled {
        final List<String> received = Collections.synchronizedList(new ArrayList<>());

        @Subscribe(threadMode = ThreadMode.THREAD_POOL_EXECUTOR, intervalMillis = 200)
        public void onEvent(String event) {
            received.add(event);
        }
    }

    public static class Deduplicating {
        final List<String> received = Collections.synchronizedList(new ArrayList<>());

        @Subscribe(threadMode = ThreadMode.THREAD_POOL_EXECUTOR, deduplicate = true)
        public void onEvent(String event) {
            received.add(event);
        }
    }
}
