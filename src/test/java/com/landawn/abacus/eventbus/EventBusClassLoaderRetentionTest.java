package com.landawn.abacus.eventbus;

import static com.landawn.abacus.eventbus.FixtureClassLoader.fixtureLoader;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.lang.ref.Reference;
import java.lang.ref.WeakReference;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.eventbus.SubscriberFixtures.DisposableEvent;

/** Checks that unregistering a subscriber and posting an unmatched event release their class loaders. */
@Tag("unit")
public class EventBusClassLoaderRetentionTest extends TestBase {

    @Test
    @Timeout(15)
    void unregister_whenSubscriberIsDiscarded_allowsClassLoaderCollection() throws Exception {
        EventBus bus = EventBus.create();
        WeakReference<ClassLoader> loader = registerThenUnregisterDisposableSubscriber(bus);
        awaitCollected(loader);
        Reference.reachabilityFence(bus);
    }

    @Test
    @Timeout(15)
    void post_whenEventTypeDoesNotMatch_allowsClassLoaderCollection() throws Exception {
        EventBus bus = EventBus.create();
        ParentSubscriber subscriber = new ParentSubscriber();
        bus.register(subscriber);
        WeakReference<ClassLoader> loader = postDisposableEvent(bus);
        awaitCollected(loader);
        bus.post("still registered");
        assertEquals(1, subscriber.events);
        bus.unregister(subscriber);
    }

    public static class ParentSubscriber {
        int events;

        @Subscribe
        public void on(String value) {
            events++;
        }
    }

    public static class DisposableSubscriber {
        @Subscribe
        public void on(String value) {
        }
    }

    private static WeakReference<ClassLoader> registerThenUnregisterDisposableSubscriber(EventBus bus) throws Exception {
        ClassLoader loader = fixtureLoader(null, DisposableSubscriber.class);
        Object subscriber = loader.loadClass(DisposableSubscriber.class.getName()).getConstructor().newInstance();
        bus.register(subscriber);
        bus.post("delivered");
        bus.unregister(subscriber);
        return new WeakReference<>(loader);
    }

    private static WeakReference<ClassLoader> postDisposableEvent(EventBus bus) throws Exception {
        ClassLoader loader = fixtureLoader(null, DisposableEvent.class);
        bus.post(loader.loadClass(DisposableEvent.class.getName()).getConstructor().newInstance());
        return new WeakReference<>(loader);
    }
}
