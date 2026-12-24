## 1.1.2
* Fixed duplicate delivery to local and anonymous subscribers declared inside a generic class
* Fixed duplicate delivery and incorrect event types for overloaded Kotlin and Scala primitive callbacks. Ambiguous overloads require access to the declaring class's bytecode, which the bus reads with ASM
* Fixed missed events when an inner subscriber class extends a raw inner class of the same generic owner
* Fixed registration failures when a type argument or wildcard bound cannot be loaded at runtime, when a module exports but does not open a non-public subscriber's package, and when equivalent intersection bounds are declared in a different order
* If a generic bound cannot be loaded, registration respects the implementing method's parameter and any recoverable dependent bounds. Unrelated overloads keep their own event IDs. Registration fails with `TypeNotPresentException` if the event type cannot be determined
* A handler that throws `InterruptedException` no longer loses the interrupt status of the thread that ran it
* Subscriber, handler, event ID, sticky-event and sticky-channel tables shrink after a burst even if some entries remain. The shutdown registry also releases excess capacity after a burst and reuses its array during ordinary executor turnover
* Simplified generic type resolution and delivery filtering

## 1.1.1
* Improvements and bug fixes

## 1.1
* Improvements and bug fixes
