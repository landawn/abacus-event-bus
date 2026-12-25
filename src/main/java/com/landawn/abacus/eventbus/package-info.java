/*
 * Copyright (C) 2015 HaiYang Li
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

/**
 * Provides a thread-safe {@link EventBus} for publishing Java objects to matching handlers.
 * Use {@link EventBus#create()} for an independent bus or {@link EventBus#getDefault()} for the
 * shared default instance. A bus's {@link EventBus#identifier() label} is independent of the
 * event IDs used for routing.
 *
 * <pre>{@code
 * EventBus bus = EventBus.create();
 * Subscriber<String> listener = System.out::println;
 * bus.register(listener, "status");
 * try {
 *     bus.post("status", "ready");
 * } finally {
 *     bus.unregister(listener);
 * }
 * }</pre>
 *
 * <p>Register a {@link Subscriber} or an object with public instance methods annotated with
 * {@link Subscribe}. The bus routes each event by its runtime class and an optional event ID.
 * Handlers without an ID receive only posts without an ID. A lambda or method reference targeting
 * {@code Subscriber<E>} directly loses its type argument at runtime, so give it a non-empty ID
 * and use that ID for one payload type. The bus tracks subscribers by identity.</p>
 *
 * <p>Use
 * {@link EventBus#hasSubscribers(Class)} to check unqualified handlers,
 * {@link EventBus#hasSubscribers(String, Class)} to check a specific ID (passing {@code null} or an
 * empty string for unqualified handlers), and {@link EventBus#hasAnySubscribers(Class)} to check across
 * all IDs. These queries check routing only. Delivery filters, concurrent registration changes
 * and executor rejection can still prevent a callback.</p>
 *
 * <p>Handlers run synchronously by default. {@link Subscribe#threadMode()} controls executor delivery,
 * and {@link Subscribe#sticky()} requests replay of retained events. {@link Subscribe#strictEventType()},
 * {@link Subscribe#intervalMillis()} and {@link Subscribe#deduplicate()} restrict delivery per handler.</p>
 *
 * <p>The bus passes the original event object to each handler. A sticky post retains that object
 * on its channel until removal, even if no subscribers are registered. Distinct event IDs retain
 * sticky events independently. Use immutable payloads when possible and keep the original instance
 * for {@link EventBus#removeStickyEvent(String, Object)}.</p>
 *
 * <p>Concurrent posts can invoke the same handler concurrently. An executor may also run callbacks
 * concurrently and out of posting order even with a single publisher. See
 * {@link EventBus#post(String, Object)} for failure handling and interrupt behavior.</p>
 */
package com.landawn.abacus.eventbus;
