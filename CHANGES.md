## 1.1.2
* Fixed duplicate delivery to local and anonymous subscribers declared inside a generic class
* Fixed duplicate delivery to Kotlin and Scala callbacks with a primitive parameter, such as `on(event: Int)`
* Fixed missed events when an inner subscriber class extends a raw inner class of the same generic owner
* Fixed registration failures when a type argument or wildcard bound cannot be loaded at runtime, when a module exports but does not open a non-public subscriber's package, and when equivalent intersection bounds are declared in a different order
* A handler whose type variable has a bound that cannot be loaded now receives only events of its erased parameter type. Registration fails with `TypeNotPresentException` if that type cannot be determined
* A handler that throws `InterruptedException` no longer loses the interrupt status of the thread that ran it
* Subscriber, handler, sticky-event and sticky-channel tables shrink after a burst even if some entries remain
* Simplified generic type resolution and delivery filtering

## 1.1.1
* Improvements and bug fixes

## 1.1
* Improvements and bug fixes
