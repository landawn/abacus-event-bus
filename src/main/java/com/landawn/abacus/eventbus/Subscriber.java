/*
 * Copyright (C) 2016 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License
 * is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
 * or implied. See the License for the specific language governing permissions and limitations under
 * the License.
 */

package com.landawn.abacus.eventbus;

/**
 * Receives matching events through {@link #on(Object)}. Keep the registered instance to pass to
 * {@link EventBus#unregister(Object)} when the subscriber is no longer needed. Evaluating the same
 * lambda or method reference again can produce a different instance.
 *
 * <p>The bus resolves {@code E} from the implementation's generic superclasses and interfaces.
 * A named or anonymous implementation of {@code Subscriber<String>} receives strings. A lambda
 * or method reference can preserve that type by targeting a subinterface that fixes {@code E}.
 * Such an interface can also annotate the callback to configure filtering and replay.
 * An inherited {@link Subscribe} on the callback supplies its settings without creating
 * a second subscription. Separately annotated overloads remain independent handlers.
 * Parameterized event types match their raw class, so a {@code Subscriber<List<String>>}
 * also matches lists whose elements have another type.</p>
 *
 * <pre>{@code
 * interface StatusListener extends Subscriber<String> {
 *     @Override
 *     @Subscribe(sticky = true)
 *     void on(String status);
 * }
 *
 * EventBus bus = EventBus.create();
 * StatusListener listener = System.out::println;
 * bus.postSticky("ready");
 * bus.register(listener);  // prints "ready"
 * bus.post("busy");        // prints "busy"
 * bus.unregister(listener);
 * }</pre>
 *
 * <p>A lambda or method reference targeting {@code Subscriber<String>} directly loses the type
 * argument at runtime. The bus treats it as an unannotated {@code Subscriber<Object>} and requires
 * a non-empty event ID. It attempts delivery of every event with that ID, so use one payload type
 * per ID to avoid cast failures inside the callback. For example, after registering a string lambda,
 * {@code bus.hasSubscribers("status", Integer.class)} can return {@code true} even though the
 * lambda expects strings.</p>
 *
 * <p>Registration without an ID throws {@link IllegalArgumentException} for any implementation
 * whose unannotated callback resolves to {@code Object} (including named, anonymous, raw or
 * unbounded generic implementations). Annotate that callback with {@link Subscribe} to receive
 * all event types without an ID.</p>
 *
 * <pre>{@code
 * EventBus bus = EventBus.create();
 * Subscriber<String> listener = System.out::println;
 * bus.register(listener, "status");
 * bus.post("status", "ready");
 * bus.unregister(listener);
 * }</pre>
 *
 * @param <E> the event type accepted by the callback
 * @see EventBus#register(Object)
 * @see EventBus#register(Subscriber, String)
 * @see Subscribe
 */
@FunctionalInterface
public interface Subscriber<E> {

    /**
     * Handles an event selected by the bus. By default, the callback runs synchronously on the
     * posting thread or, for sticky replay, the registering thread. A registration override takes
     * precedence over the annotated {@link Subscribe#threadMode() thread mode}. The same callback
     * can run concurrently on multiple threads. The bus passes the original event instance to
     * each matching callback, so mutations can be visible to other subscribers.
     *
     * <p>The bus catches and logs callback failures (including {@link Error}). After an
     * {@link InterruptedException} it also restores the thread's interrupt status. Calling this method
     * directly bypasses the bus's routing, filtering, thread selection and exception handling.</p>
     *
     * @param event the event, always non-{@code null} when delivered by the bus
     */
    void on(E event);
}
