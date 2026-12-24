## 1.1.2
* Fixed duplicate delivery to local and anonymous subscribers declared inside a generic class
* Fixed duplicate delivery and incorrect event types for overloaded Kotlin and Scala primitive callbacks. Ambiguous overloads require access to the declaring class's bytecode, which the bus reads with ASM
* Fixed missed events when an inner subscriber class extends a raw inner class of the same generic owner
* Fixed registration failures when a type argument or wildcard bound cannot be loaded at runtime, when a module exports but does not open a non-public subscriber's package, and when equivalent intersection bounds are declared in a different order
* If a generic bound cannot be loaded, registration respects the implementing method's parameter and any recoverable dependent bounds. Unrelated overloads keep their own event IDs. Registration fails with `TypeNotPresentException` if the event type cannot be determined
* A handler that throws `InterruptedException` no longer loses the interrupt status of the thread that ran it
* Subscriber, handler, event ID, sticky-event and sticky-channel tables shrink after a burst even if some entries remain. The shutdown registry also releases excess capacity after a burst and reuses its array during ordinary executor turnover
* An `InterruptedException` from an executor, a deduplication comparison or a JDK proxy subscriber also keeps the interrupt status. Cyclic exception wrappers no longer stall delivery
* Fixed duplicate delivery through chains of compiler bridges and raw superclass handlers, including generic methods. When Eclipse omits a required bridge to a specialized overload, the bus invokes that overload directly
* Fixed a registration failure for Eclipse-compiled classes that inherit both a primitive and a boxed callback as interface default methods
* Fixed handlers bound to the wrong method or event type when a generic overload has the same name as an inherited generic handler, and when a raw subclass overrides a handler with a wider parameter
* An annotated override now resolves conflicting event types inherited from raw interfaces, as documented
* Listeners can register when an enclosing method or constructor mentions an unrelated missing class. Registration fails if the handler depends on bounds that the enclosing declaration can no longer supply
* Fixed registration failures when a library type gained a type parameter and when a nested interface is loaded without its outer class
* Fixed missed type conflicts and duplicate delivery when JDK proxies combine generic interfaces in different orders. Lambdas also retain fixed callback types inherited through generic interfaces
* Failed route installation releases partially registered handlers and preserves the previous registration and its filter history
* An `Error` thrown while shutting down one executor no longer prevents the JVM shutdown hook from shutting down the others
* Runtime exceptions from debug logging and level checks no longer prevent registration, removal or delivery
* An annotated abstract handler whose bridge Eclipse omits now invokes the specialized overload. Annotated and unannotated subscribers can reach that overload through an exported public type without opening the package
* Fixed a registration failure when an Eclipse bridge names a subinterface that inherits a default callback
* If a wildcard argument of an enclosing class hides an unloadable bound, registration uses the handler's parameter or fails instead of accepting every event
* Bounds captured through nested local classes or other type variables are checked too. A missing type that the enclosing declaration merely shares with the handler, as in `List<Missing>`, no longer prevents registration
* After `unregister` or `removeAllStickyEvents`, a thread that sees one route or channel disappear no longer sees stale counts, subscribers or sticky events from the others
* An `InvocationTargetException` thrown by a `Subscriber` is logged as thrown. An exception whose `getCause()` fails no longer stops delivery to the remaining handlers
* Registering a nested class without handlers reports the invalid subscriber even if its enclosing class is missing
* Selecting a thread group for the default workers and shutdown hooks no longer calls methods of application-defined thread groups
* Simplified generic type resolution and delivery filtering

## 1.1.1
* Improvements and bug fixes

## 1.1
* Improvements and bug fixes
