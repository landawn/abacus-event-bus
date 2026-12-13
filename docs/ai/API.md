# abacus-event-bus API Index (v1.1.2)
- Build: 7b641e859ae0a74e8dfdcc1eae28a3ecae0077fd
- Java: 21
- Generated: 2026-12-12

## Packages
- com.landawn.abacus.eventbus — Publishes Java objects to matching handlers on a thread-safe EventBus.

## com.landawn.abacus.eventbus
### Class EventBus (com.landawn.abacus.eventbus.EventBus)
Routes events to Subscriber instances and public methods annotated with Subscribe.

**Thread-safety:** thread-safe
**Nullability:** unspecified

#### Public Constructors
- (none)

#### Public Static Methods
##### getDefault(...) -> EventBus
- **Signature:** `@SuppressFBWarnings("MS_EXPOSE_REP") public static EventBus getDefault()`
- **Summary:** Returns the default `EventBus` instance.
- **Contract:**
  - On a standard JVM its worker threads are daemon threads: they never keep the JVM alive, and deliveries still queued when the JVM exits may be abandoned.
  - No hook is installed if that happens while the JVM is already shutting down or while a security manager denies `RuntimePermission("shutdownHooks")`.
  - The pool and its shutdown hook avoid application-defined thread groups when a regular top-level group is accessible.
  - Callbacks should restore any thread state they change.
  - Applications requiring a particular thread context or lifecycle should supply their own executor through #create(String, Executor) and shut it down when the application stops.
  - When installed, a JVM shutdown hook keeps this library's class loader reachable until exit.
  - The bus attempts to install a hook on the first submission to the default executor and a separate hook when tracking a caller-supplied executor service.
  - An application that bundles this library and must be unloadable should deliver only synchronously or use a shared class loader for the library.
- **Parameters:**
  - (none)
- **Returns:** the default `EventBus` instance
- **Examples:**
  ```java
  EventBus eventBus = EventBus.getDefault();
   eventBus.post("Hello World");
  ```
##### create(...) -> EventBus
- **Signature:** `public static EventBus create()`
- **Summary:** Creates a new `EventBus` instance with a randomly generated identifier.
- **Parameters:**
  - (none)
- **Returns:** a new `EventBus` instance
- **Examples:**
  ```java
  EventBus eventBus = EventBus.create();
  ```
- **Signature:** `public static EventBus create(final String identifier)`
- **Summary:** Creates a new `EventBus` instance with the specified identifier.
- **Parameters:**
  - `identifier` (`String`) — a label for this `EventBus`, returned by #identifier(); it need not be unique and may be `null`
- **Returns:** a new `EventBus` instance with the given identifier
- **Examples:**
  ```java
  EventBus eventBus = EventBus.create("myEventBus");
  ```
- **Signature:** `public static EventBus create(final String identifier, final Executor executor) throws IllegalArgumentException`
- **Summary:** Creates a new `EventBus` instance with the specified identifier and executor.
- **Contract:**
  - The executor is used for asynchronous event delivery when ThreadMode#THREAD_POOL_EXECUTOR is specified.
  - If the supplied executor is an ExecutorService other than the shared default executor or ForkJoinPool#commonPool(), it is registered, by identity, with a single process-wide JVM shutdown hook.
  - That can happen to a decorator over a pool, such as `Executors.newSingleThreadExecutor()`, while the pool behind it is still running queued deliveries; keep a reference to such an executor service, or shut it down yourself, when those deliveries must complete at exit.
- **Parameters:**
  - `identifier` (`String`) — a label for this `EventBus`, returned by #identifier(); it need not be unique and may be `null`
  - `executor` (`Executor`) — the executor to use for asynchronous event delivery; must not be `null`
- **Returns:** a new `EventBus` instance with the given identifier and executor
- **Throws:**
  - `java.lang.IllegalArgumentException` — if `executor` is `null`.
- **Examples:**
  ```java
  ExecutorService executor = Executors.newFixedThreadPool(4);
   EventBus eventBus = EventBus.create("myEventBus", executor);
  ```

#### Public Instance Methods
##### identifier(...) -> String
- **Signature:** `public String identifier()`
- **Summary:** Returns the identifier this `EventBus` was created with.
- **Contract:**
  - Returns `null` if the bus was created with a `null` identifier.
- **Parameters:**
  - (none)
- **Returns:** the identifier of this `EventBus`, possibly `null`
- **Examples:**
  ```java
  EventBus eventBus = EventBus.create("myBus");
   String id = eventBus.identifier();   // returns "myBus"
  ```
##### subscribers(...) -> List<Object>
- **Signature:** `public List<Object> subscribers(final Class<?> eventType) throws IllegalArgumentException`
- **Summary:** Returns subscribers with at least one handler for the given type and no effective event ID.
- **Parameters:**
  - `eventType` (`Class<?>`) — the proposed runtime type of an event
- **Returns:** a snapshot in unspecified order, with each subscriber instance included at most once
- **Throws:**
  - `java.lang.IllegalArgumentException` — if `eventType` is null
- **Signature:** `public List<Object> subscribers(final String eventId, final Class<?> eventType) throws IllegalArgumentException`
- **Summary:** Returns subscribers whose handlers match the ID and accept the given type.
- **Parameters:**
  - `eventId` (`String`) — the ID to match, or null or empty for handlers without an ID
  - `eventType` (`Class<?>`) — the proposed runtime type of an event
- **Returns:** a snapshot in unspecified order, with each subscriber instance included at most once
- **Throws:**
  - `java.lang.IllegalArgumentException` — if `eventType` is null
##### allSubscribers(...) -> List<Object>
- **Signature:** `public List<Object> allSubscribers()`
- **Summary:** Returns a snapshot of all registered subscriber instances in unspecified order.
- **Parameters:**
  - (none)
- **Returns:** a list independent of subsequent registrations and removals
##### countOfSubscribers(...) -> int
- **Signature:** `public int countOfSubscribers()`
- **Summary:** Counts distinct registered instances.
- **Parameters:**
  - (none)
- **Returns:** the number of registered subscribers
- **See also:** #allSubscribers()
##### hasSubscribers(...) -> boolean
- **Signature:** `public boolean hasSubscribers(final Class<?> eventType) throws IllegalArgumentException`
- **Summary:** Checks whether a handler on any event ID accepts the given type.
- **Parameters:**
  - `eventType` (`Class<?>`) — the proposed runtime type of an event, with primitives treated as their wrappers
- **Returns:** true if at least one handler accepts the type, regardless of ID
- **Throws:**
  - `java.lang.IllegalArgumentException` — if `eventType` is null
- **See also:** #subscribers(String, Class)
- **Signature:** `public boolean hasSubscribers(final String eventId, final Class<?> eventType) throws IllegalArgumentException`
- **Summary:** Checks for a handler matching both the event ID and type.
- **Parameters:**
  - `eventId` (`String`) — the ID to match, or null or empty for handlers without an ID
  - `eventType` (`Class<?>`) — the proposed runtime type of an event, with primitives treated as their wrappers
- **Returns:** true if a handler on this ID accepts the type
- **Throws:**
  - `java.lang.IllegalArgumentException` — if `eventType` is null
- **Examples:**
  ```java
  if (bus.hasSubscribers("orders", OrderPlaced.class)) {
       bus.post("orders", new OrderPlaced(orderId));
   }
  ```
- **See also:** #hasSubscribers(Class), #subscribers(String, Class)
##### register(...) -> EventBus
- **Signature:** `public EventBus register(final Object subscriber)`
- **Summary:** Registers a Subscriber or an object with public, single-argument Subscribe instance methods.
- **Parameters:**
  - `subscriber` (`Object`) — the subscriber to register
- **Returns:** this bus
- **Throws:**
  - `java.lang.IllegalArgumentException` — if the subscriber is null, has no handlers, has an invalid Subscribe declaration or inherits conflicting handler settings or event types
  - `java.lang.IllegalStateException` — if an unannotated Subscriber#on(Object) resolves to `Object`, requiring a non-empty event ID
  - `java.lang.RuntimeException` — if a handler cannot be made accessible
- **See also:** #register(Object, String, ThreadMode)
- **Signature:** `public EventBus register(final Object subscriber, final String eventId)`
- **Summary:** Registers all handlers with an optional event ID override, preserving their thread modes.
- **Parameters:**
  - `subscriber` (`Object`) — the subscriber to register
  - `eventId` (`String`) — the override, or `null` or empty to keep each handler's ID
- **Returns:** this bus
- **Throws:**
  - `java.lang.IllegalArgumentException` — if the subscriber is null, has no handlers, has an invalid Subscribe declaration or inherits conflicting handler settings or event types
  - `java.lang.IllegalStateException` — if an unannotated Subscriber#on(Object) resolves to `Object` and the ID is null or empty
  - `java.lang.RuntimeException` — if a handler cannot be made accessible
- **See also:** #register(Object, String, ThreadMode)
- **Signature:** `public EventBus register(final Object subscriber, final ThreadMode threadMode)`
- **Summary:** Registers all handlers with an optional thread mode override, preserving their event IDs.
- **Parameters:**
  - `subscriber` (`Object`) — the subscriber to register
  - `threadMode` (`ThreadMode`) — the override, or `null` to keep each handler's mode
- **Returns:** this bus
- **Throws:**
  - `java.lang.IllegalArgumentException` — if the subscriber is null, has no handlers, has an invalid Subscribe declaration or inherits conflicting handler settings or event types, or the thread mode is unsupported
  - `java.lang.IllegalStateException` — if an unannotated Subscriber#on(Object) resolves to `Object`, requiring a non-empty event ID
  - `java.lang.RuntimeException` — if a handler cannot be made accessible
- **See also:** #register(Object, String, ThreadMode)
- **Signature:** `public EventBus register(final Object subscriber, final String eventId, final ThreadMode threadMode)`
- **Summary:** Registers an object by identity.
- **Contract:**
  - Removing an event or moving it to another ID before its turn skips that replay even if the same object is posted again.
- **Parameters:**
  - `subscriber` (`Object`) — the subscriber to register
  - `eventId` (`String`) — the override, or `null` or empty to keep each handler's ID
  - `threadMode` (`ThreadMode`) — the override, or `null` to keep each handler's mode
- **Returns:** this bus
- **Throws:**
  - `java.lang.IllegalArgumentException` — if the subscriber is null, has no handlers, has an invalid Subscribe declaration or inherits conflicting handler settings or event types, or the thread mode is unsupported
  - `java.lang.IllegalStateException` — if an unannotated Subscriber#on(Object) resolves to `Object` and the ID is null or empty
  - `java.lang.RuntimeException` — if a handler cannot be made accessible
- **Examples:**
  ```java
  eventBus.register(mySubscriber, "userEvents", ThreadMode.THREAD_POOL_EXECUTOR);
  ```
- **See also:** #register(Object)
- **Signature:** `public EventBus register(final Subscriber<?> subscriber, final String eventId)`
- **Summary:** Registers a functional subscriber with an optional event ID override.
- **Parameters:**
  - `subscriber` (`Subscriber<?>`) — the subscriber to register
  - `eventId` (`String`) — the override, or `null` or empty to keep each handler's ID
- **Returns:** this bus
- **Throws:**
  - `java.lang.IllegalArgumentException` — if the subscriber is null, has no handlers, has an invalid Subscribe declaration or inherits conflicting handler settings or event types
  - `java.lang.IllegalStateException` — if an unannotated Subscriber#on(Object) resolves to `Object` and the ID is null or empty
  - `java.lang.RuntimeException` — if a handler cannot be made accessible
- **Examples:**
  ```java
  Subscriber<String> listener = System.out::println;
   eventBus.register(listener, "messages");
  ```
- **See also:** #register(Object, String, ThreadMode)
- **Signature:** `public EventBus register(final Subscriber<?> subscriber, final String eventId, final ThreadMode threadMode)`
- **Summary:** Registers a functional subscriber with optional event ID and thread mode overrides.
- **Parameters:**
  - `subscriber` (`Subscriber<?>`) — the subscriber to register
  - `eventId` (`String`) — the override, or `null` or empty to keep each handler's ID
  - `threadMode` (`ThreadMode`) — the override, or `null` to keep each handler's mode
- **Returns:** this bus
- **Throws:**
  - `java.lang.IllegalArgumentException` — if the subscriber is null, has no handlers, has an invalid Subscribe declaration or inherits conflicting handler settings or event types, or the thread mode is unsupported
  - `java.lang.IllegalStateException` — if an unannotated Subscriber#on(Object) resolves to `Object` and the ID is null or empty
  - `java.lang.RuntimeException` — if a handler cannot be made accessible
- **See also:** #register(Object, String, ThreadMode)
##### unregister(...) -> EventBus
- **Signature:** `public EventBus unregister(final Object subscriber)`
- **Summary:** Removes every handler belonging to this exact subscriber instance.
- **Parameters:**
  - `subscriber` (`Object`) — the instance originally passed to `register`
- **Returns:** this bus
##### post(...) -> EventBus
- **Signature:** `public EventBus post(final Object event) throws IllegalArgumentException`
- **Summary:** Posts to handlers without an event ID.
- **Parameters:**
  - `event` (`Object`) — the event to post
- **Returns:** this bus
- **Throws:**
  - `java.lang.IllegalArgumentException` — if the event is null
- **Signature:** `public EventBus post(final String eventId, final Object event) throws IllegalArgumentException`
- **Summary:** Posts the same event object to matching handlers in unspecified order.
- **Contract:**
  - If an executor queues a task and then throws before delivery begins, a handler using throttling or deduplication releases its pending attempt and skips the late task.
  - A handler with neither filter can still run if the executor later executes the task.
- **Parameters:**
  - `eventId` (`String`) — the ID to match, or null or empty for handlers without an ID
  - `event` (`Object`) — the event to post
- **Returns:** this bus, regardless of the number of matches
- **Throws:**
  - `java.lang.IllegalArgumentException` — if the event is null
##### postSticky(...) -> EventBus
- **Signature:** `public EventBus postSticky(final Object event) throws IllegalArgumentException`
- **Summary:** Posts and retains an event without an ID.
- **Contract:**
  - If this instance was previously retained under an ID, future replays use the unqualified channel.
- **Parameters:**
  - `event` (`Object`) — the event to post and retain
- **Returns:** this bus
- **Throws:**
  - `java.lang.IllegalArgumentException` — if the event is null
- **Signature:** `public EventBus postSticky(final String eventId, final Object event) throws IllegalArgumentException`
- **Summary:** Retains the original event and posts it to all matching handlers, including handlers that do not request replay.
- **Parameters:**
  - `eventId` (`String`) — the ID to associate with this instance, or null or empty for no ID
  - `event` (`Object`) — the event to post and retain
- **Returns:** this bus
- **Throws:**
  - `java.lang.IllegalArgumentException` — if the event is null
- **Examples:**
  ```java
  Configuration config = new Configuration();
   bus.postSticky("config", config);
   bus.register(listener);
   bus.removeStickyEvent("config", config);
  ```
##### removeStickyEvent(...) -> boolean
- **Signature:** `public boolean removeStickyEvent(final Object event)`
- **Summary:** Removes this instance if retained without an ID.
- **Parameters:**
  - `event` (`Object`) — the original event instance
- **Returns:** true if the event was removed
- **Signature:** `public boolean removeStickyEvent(final String eventId, final Object event)`
- **Summary:** Removes an event only if the same instance is retained under the given ID.
- **Parameters:**
  - `eventId` (`String`) — the ID to match, or null or empty for no ID
  - `event` (`Object`) — the original event instance
- **Returns:** true if the event was removed, or false for null or an absent event
##### removeStickyEvents(...) -> boolean
- **Signature:** `public boolean removeStickyEvents(final Class<?> eventType) throws IllegalArgumentException`
- **Summary:** Removes all retained events without an ID that match #stickyEvents(Class).
- **Parameters:**
  - `eventType` (`Class<?>`) — the type or supertype to remove, with primitives treated as their wrappers
- **Returns:** true if any event was removed
- **Throws:**
  - `java.lang.IllegalArgumentException` — if the type is null
- **Signature:** `public boolean removeStickyEvents(final String eventId, final Class<?> eventType) throws IllegalArgumentException`
- **Summary:** Removes all retained events matching #stickyEvents(String, Class).
- **Parameters:**
  - `eventId` (`String`) — the ID to match, or null or empty for no ID
  - `eventType` (`Class<?>`) — the type or supertype to remove, with primitives treated as their wrappers
- **Returns:** true if any event was removed
- **Throws:**
  - `java.lang.IllegalArgumentException` — if the type is null
##### removeAllStickyEvents(...) -> boolean
- **Signature:** `public boolean removeAllStickyEvents()`
- **Summary:** Clears all retained events across every ID.
- **Parameters:**
  - (none)
- **Returns:** true if any event was removed
##### stickyEvents(...) -> List<T>
- **Signature:** `public <T> List<T> stickyEvents(final Class<T> eventType) throws IllegalArgumentException`
- **Summary:** Returns retained events of the given type or its subtypes without an ID.
- **Parameters:**
  - `eventType` (`Class<T>`) — the type to match, with primitives treated as their wrappers
- **Returns:** a snapshot of the original instances in unspecified order
- **Throws:**
  - `java.lang.IllegalArgumentException` — if the type is null
- **Signature:** `public <T> List<T> stickyEvents(final String eventId, final Class<T> eventType) throws IllegalArgumentException`
- **Summary:** Returns retained events matching the ID and assignable to the given type.
- **Parameters:**
  - `eventId` (`String`) — the ID to match, or null or empty for no ID
  - `eventType` (`Class<T>`) — the type to match, with primitives treated as their wrappers
- **Returns:** a snapshot of the original instances in unspecified order
- **Throws:**
  - `java.lang.IllegalArgumentException` — if the type is null

### Annotation Subscribe (com.landawn.abacus.eventbus.Subscribe)
Marks a public instance method as an EventBus handler.

**Thread-safety:** unspecified
**Nullability:** unspecified

#### Public Constructors
- (none)

#### Public Static Methods
- (none)

#### Public Instance Methods
##### threadMode(...) -> ThreadMode
- **Signature:** `ThreadMode threadMode() default ThreadMode.DEFAULT`
- **Summary:** Selects where the handler runs.
- **Parameters:**
  - (none)
- **Returns:** the delivery mode
- **See also:** EventBus#create(String, java.util.concurrent.Executor)
##### strictEventType(...) -> boolean
- **Signature:** `boolean strictEventType() default false`
- **Summary:** Requires the event's runtime class to equal the resolved parameter type.
- **Parameters:**
  - (none)
- **Returns:** `true` for exact class matching
##### sticky(...) -> boolean
- **Signature:** `boolean sticky() default false`
- **Summary:** Requests replay of retained events matching this handler's type and effective event ID when the subscriber registers.
- **Parameters:**
  - (none)
- **Returns:** `true` to replay retained events on registration
- **See also:** EventBus#removeStickyEvent(String, Object)
##### eventId(...) -> String
- **Signature:** `String eventId() default ""`
- **Summary:** Selects events posted with this exact, case-sensitive ID.
- **Parameters:**
  - (none)
- **Returns:** the event ID, or the empty string for unqualified posts
- **See also:** EventBus#hasSubscribers(String, Class)
##### intervalMillis(...) -> long
- **Signature:** `long intervalMillis() default 0`
- **Summary:** Sets the minimum elapsed time between accepted attempts for this handler.
- **Contract:**
  - Timing starts when the bus accepts the event, regardless of when the callback starts or finishes.
- **Parameters:**
  - (none)
- **Returns:** the interval in milliseconds, with zero or a negative value disabling throttling
##### deduplicate(...) -> boolean
- **Signature:** `boolean deduplicate() default false`
- **Summary:** Suppresses events equal to this handler's most recently accepted event.
- **Contract:**
  - For example, given `A, A, B, A`, the handler accepts `A, B, A` if throttling is disabled.
  - The comparison runs outside the handler lock and can repeat if a concurrent or reentrant post changes the previous event.
  - If the comparison throws an exception, the bus logs it and skips this handler without recording the incoming event.
- **Parameters:**
  - (none)
- **Returns:** `true` to suppress consecutive duplicates

### Interface Subscriber (com.landawn.abacus.eventbus.Subscriber)
Receives matching events through a single callback.

**Thread-safety:** unspecified
**Nullability:** unspecified

#### Public Constructors
- (none)

#### Public Static Methods
- (none)

#### Public Instance Methods
##### on(...) -> void
- **Signature:** `void on(E event)`
- **Summary:** Handles an event selected by the bus.
- **Parameters:**
  - `event` (`E`) — the event, always non-null when delivered by the bus

