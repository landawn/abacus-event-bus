package com.landawn.abacus.eventbus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.TestBase;
import com.landawn.abacus.eventbus.StringSubscriberFixtures.MixedIds;

/** Verifies cached handler choices that successful event delivery alone cannot distinguish. */
@Tag("unit")
public class EventBusHandlerMetadataTest extends TestBase {

    @Test
    void register_whenClassMetadataIsCached_sharesAnUnmodifiableHandlerList() throws Exception {
        EventBus.create().register(new MixedIds());
        List<?> handlers = cachedHandlers(MixedIds.class);

        assertEquals(3, handlers.size());
        assertThrows(UnsupportedOperationException.class, handlers::clear, "the per-class cache is shared by every bus");
    }

    @Test
    void register_whenNonProxyAnnotatedSubscriberRegisters_usesDirectSubscriberDispatch() throws Exception {
        class AnnotatedInternalSubscriber implements Subscriber<String> {
            final List<String> events = new ArrayList<>();

            @Override
            @Subscribe(sticky = true)
            public void on(String event) {
                events.add(event);
            }
        }

        EventBus bus = EventBus.create();
        bus.postSticky("replayed");
        AnnotatedInternalSubscriber subscriber = new AnnotatedInternalSubscriber();
        bus.register(subscriber).post("live");

        assertEquals(List.of("replayed", "live"), subscriber.events);
        EventBus.SubIdentifier prototype = onlyHandler(AnnotatedInternalSubscriber.class);
        assertTrue(prototype.directSubscriber, "Non-proxy annotated Subscriber must dispatch directly without reflection");
    }

    @ParameterizedTest
    @ValueSource(classes = { NarrowFirstOrder.class, GenericFirstOrder.class })
    void discoverSubscriberMethods_whenAgreeingSiblingInterfacesHaveDifferentOrder_selectsNarrowerMethod(Class<?> listenerType) throws Exception {
        EventBus.SubIdentifier handler = onlyHandler(listenerType);
        assertEquals(String.class, handler.method.getParameterTypes()[0]);
        assertEquals(String.class, handler.parameterType);
        assertEquals("agree", handler.eventId);
    }

    interface AgreeingGeneric<T> {
        @Subscribe(eventId = "agree")
        void on(T event);
    }

    interface AgreeingString {
        @Subscribe(eventId = "agree")
        void on(String event);
    }

    static final class NarrowFirstOrder implements AgreeingString, AgreeingGeneric<String> {
        @Override
        public void on(final String event) {
        }
    }

    static final class GenericFirstOrder implements AgreeingGeneric<String>, AgreeingString {
        @Override
        public void on(final String event) {
        }
    }

    private static EventBus.SubIdentifier onlyHandler(Class<?> subscriberType) throws ReflectiveOperationException {
        List<?> handlers = cachedHandlers(subscriberType);
        assertEquals(1, handlers.size());
        return (EventBus.SubIdentifier) handlers.getFirst();
    }

    private static List<?> cachedHandlers(Class<?> subscriberType) throws ReflectiveOperationException {
        ClassValue<?> cache = (ClassValue<?>) accessibleField(EventBus.class, "classMetaSubMap").get(null);
        return (List<?>) cache.get(subscriberType);
    }
}
