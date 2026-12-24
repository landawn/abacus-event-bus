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
* Simplified generic type resolution and delivery filtering

## 1.1.1
* Improvements and bug fixes

## 1.1
* Improvements and bug fixes
