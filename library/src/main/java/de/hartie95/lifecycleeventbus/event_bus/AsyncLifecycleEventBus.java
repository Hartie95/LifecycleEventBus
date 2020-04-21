package de.hartie95.lifecycleeventbus.event_bus;

import java.util.concurrent.Executor;

public class AsyncLifecycleEventBus extends EventBus {

    /**
     * Creates a new AsyncEventBus that will use {@code executor} to dispatch events. Assigns {@code
     * identifier} as the bus's name for logging purposes.
     *
     * @param identifier short name for the bus, for logging purposes.
     * @param executor Executor to use to dispatch events. It is the caller's responsibility to shut
     *     down the executor after the last event has been posted to this event bus.
     */
    public AsyncLifecycleEventBus(String identifier, Executor executor) {
        super(identifier, executor, Dispatcher.lifecycleAsync(), LoggingHandler.INSTANCE);
    }

    /**
     * Creates a new AsyncEventBus that will use {@code executor} to dispatch events.
     *
     * @param executor Executor to use to dispatch events. It is the caller's responsibility to shut
     *     down the executor after the last event has been posted to this event bus.
     * @param subscriberExceptionHandler Handler used to handle exceptions thrown from subscribers.
     *     See {@link SubscriberExceptionHandler} for more information.
     * @since 16.0
     */
    public AsyncLifecycleEventBus(Executor executor, SubscriberExceptionHandler subscriberExceptionHandler) {
        super("default", executor, Dispatcher.lifecycleAsync(), subscriberExceptionHandler);
    }

    /**
     * Creates a new AsyncEventBus that will use {@code executor} to dispatch events.
     *
     * @param executor Executor to use to dispatch events. It is the caller's responsibility to shut
     *     down the executor after the last event has been posted to this event bus.
     */
    public AsyncLifecycleEventBus(Executor executor) {
        super("default", executor, Dispatcher.lifecycleAsync(), LoggingHandler.INSTANCE);
    }
}