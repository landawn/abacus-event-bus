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

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

import com.landawn.abacus.util.ThreadMode;

/**
 * Marks a public instance method as an {@link EventBus} handler. Its single parameter declares the
 * event type. By default the method receives matching events without an ID on the posting thread.
 * The bus ignores the return value and logs handler failures, including {@link Error}. If a handler
 * throws {@link InterruptedException}, the bus also restores the thread's interrupt status.
 *
 * <pre>{@code
 * class StatusListener {
 *     @Subscribe(eventId = "status", sticky = true, deduplicate = true)
 *     public void onStatus(String status) {
 *         System.out.println(status);
 *     }
 * }
 *
 * EventBus bus = EventBus.create();
 * bus.postSticky("status", "ready");
 * bus.register(new StatusListener());  // prints "ready" during registration
 * bus.post("status", "ready");         // duplicate
 * bus.post("status", "busy");          // prints "busy"
 * }</pre>
 *
 * <p>Registration scans the class, its superclasses and its interfaces. The most specific annotated
 * declaration of an overridden method supplies its settings, so overriding a handler without repeating the
 * annotation keeps the subscription. An annotated class method takes precedence
 * over interface declarations. If unrelated interfaces specify different settings or resolved event
 * types for one handler, annotate the override to resolve the conflict. An inherited compiler
 * bridge can call a superclass method directly, bypassing a subclass override. In that case,
 * a subscription through that bridge stays separate from an annotated subclass override.
 * A {@link Subscriber} implementation can annotate its {@link Subscriber#on(Object) on}
 * method to configure the same options.</p>
 *
 * <p>When a primitive callback such as Kotlin's {@code on(event: Int)} has competing overloads,
 * the bus reads the compiler-generated bridge in the declaring class's {@code .class} resource.
 * If it cannot identify a unique target, registration throws {@link IllegalArgumentException}.</p>
 *
 * <p>Registration throws {@link IllegalArgumentException} for annotated static or non-public class
 * methods, for annotated public instance methods with zero or multiple parameters, and for
 * unsupported {@link #threadMode()} values. It ignores static and private interface methods. Reflection
 * can throw {@link NoClassDefFoundError} if an erased parameter or return type cannot be loaded, even
 * for an unannotated private method. A missing generic argument such as the element type of a
 * {@code List} can still allow routing by the raw class. If a missing generic argument or bound
 * prevents the bus from determining the handler's event type, registration throws
 * {@link TypeNotPresentException}.</p>
 *
 * <p>Each matching method on the same subscriber receives a separate delivery, even when their event
 * types overlap. Each method has its own {@link #intervalMillis() interval} and
 * {@link #deduplicate() duplicate} history. The bus checks these filters on the posting thread
 * (the registering thread for sticky replay) before invoking the handler or submitting work to the
 * executor. Suppressed events leave the history unchanged. Registering the same instance again
 * resets its history. Accepted callbacks can overlap or run out of order.</p>
 *
 * <p>A callback that throws still counts as an attempt, and so does a task that the executor silently
 * discards. If submission throws before delivery begins, the bus rolls back the filter history for that
 * attempt. Until then, concurrent posts are filtered as though the submission had succeeded, and a post
 * suppressed this way is not retried. With {@link #deduplicate()}, two equal events can therefore be
 * delivered in a row if a different event accepted between them is later rejected. See
 * {@link EventBus#post(String, Object)} for tasks that run after a submission failure.</p>
 *
 * @see EventBus#register(Object, String, ThreadMode)
 * @see Subscriber
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.METHOD)
public @interface Subscribe {

    /**
     * Selects where the handler runs. {@link ThreadMode#DEFAULT} invokes it synchronously on the thread
     * calling {@code post}, {@code postSticky} or, for replay, {@code register}.
     * {@link ThreadMode#THREAD_POOL_EXECUTOR} submits it to the bus's executor. The default executor uses
     * background threads. A custom executor may run the handler inline.
     *
     * <p>A non-{@code null} thread mode supplied at registration overrides this setting for every handler
     * on that subscriber. An unsupported annotation value is still rejected even when overridden at registration.</p>
     *
     * @return the delivery mode
     * @see EventBus#create(String, java.util.concurrent.Executor)
     */
    ThreadMode threadMode() default ThreadMode.DEFAULT;

    /**
     * Requires the event's runtime class to equal the resolved parameter type. By default the handler
     * also accepts subtypes. Primitive value parameters match their wrappers, and parameterized types
     * match their raw class. For example, a strict {@code int} handler accepts {@link Integer} events,
     * while a strict {@link Number} handler can never receive a post because {@code Number} is abstract.
     * A query such as {@code bus.hasSubscribers(Number.class)} can still find that handler because
     * it checks the supplied class directly. With intersection type bounds, exact matching applies to
     * the primary bound while all additional bounds must still be satisfied; if the primary bound does
     * not itself satisfy every additional bound (for example {@code <T extends Number & Runnable>}),
     * the handler matches neither any event nor any type query.
     *
     * @return {@code true} for exact class matching
     */
    boolean strictEventType() default false;

    /**
     * Requests replay of retained events matching this handler's type and effective event ID when
     * the subscriber registers. Replay order is unspecified. Each replay uses the usual thread mode,
     * throttling and deduplication settings. An accepted replay can therefore suppress subsequent
     * replayed or live events. A live post can also reach the new handler before replay finishes.
     *
     * <p>{@link EventBus#postSticky(String, Object) postSticky} considers all matching handlers for
     * live delivery, including those with {@code sticky = false}. Each channel retains events by
     * identity until removed. Reposting the same instance on the same ID leaves an ongoing replay
     * intact. Removing it from that ID skips any replay still awaiting selection, even if the same
     * instance is reposted later. Callbacks already selected or queued can still run.</p>
     *
     * @return {@code true} to replay retained events on registration
     * @see EventBus#removeStickyEvent(String, Object)
     */
    boolean sticky() default false;

    /**
     * Selects events posted with this exact, case-sensitive ID. The empty string matches only posts
     * without an ID, including those with a {@code null} or empty ID. Whitespace is significant.
     * A non-empty ID supplied at registration overrides this setting for every handler on the
     * subscriber. A {@code null} or empty registration ID preserves the annotated ID.
     *
     * @return the event ID, or the empty string for unqualified posts
     * @see EventBus#hasSubscribers(String, Class)
     */
    String eventId() default "";

    /**
     * Sets the minimum elapsed time between accepted attempts for this handler. The bus drops events
     * arriving within the interval without checking for duplicates or extending the interval. Timing
     * starts when the bus accepts the event, regardless of when the callback starts or finishes.
     * An event arriving exactly at the interval boundary is eligible for delivery. With
     * {@link #deduplicate()} enabled, it must also differ from the last accepted event.
     *
     * @return the interval in milliseconds, with zero or a negative value disabling throttling
     */
    long intervalMillis() default 0;

    /**
     * Suppresses events equal to this handler's most recently accepted event. For example, given
     * {@code A, A, B, A}, the handler accepts {@code A, B, A} if throttling is disabled.
     * The bus holds a strong reference to the last accepted event. It checks identity first, so
     * reposting that instance after mutating it still counts as a duplicate.
     *
     * <p>For distinct instances the bus tests {@code incoming.equals(previous)}. The comparison
     * runs outside the handler lock and can repeat if a concurrent or reentrant post or a rolled-back
     * submission changes the handler's history. If the comparison throws an exception, the bus logs it
     * (and restores the thread's interrupt status if it is an {@link InterruptedException}; see
     * {@link EventBus#post(String, Object)}) and skips this handler without recording the incoming event.
     * An {@link Error} from the comparison propagates to the caller and stops the remaining deliveries.</p>
     *
     * @return {@code true} to suppress consecutive duplicates
     */
    boolean deduplicate() default false;
}
