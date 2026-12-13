/* SPDX-License-Identifier: Apache-2.0 */
package io.github.paf91.nifi.opcua;

import java.util.concurrent.*;
import java.util.function.LongSupplier;

/** One connection generation; cancellation also fences late callbacks. */
final class ConnectionAttempt {
    final NotificationBuffer destination;
    private final LongSupplier clock;
    private boolean staged;
    private volatile boolean cancelled;
    private Thread blockingThread;
    private EngineeringUnitsRefresh unitsRefresh;

    ConnectionAttempt() {
        this(null);
    }

    ConnectionAttempt(NotificationBuffer destination) {
        this(destination, System::nanoTime);
    }

    ConnectionAttempt(NotificationBuffer destination, LongSupplier clock) {
        this.destination = destination;
        this.clock = clock;
        staged = destination != null;
    }

    synchronized void publish(Runnable publication) {
        check();
        publication.run();
        staged = false;
    }

    synchronized void registerUnitsRefresh(EngineeringUnitsRefresh refresh) {
        check();
        unitsRefresh = refresh;
    }

    synchronized void cancel() {
        cancelled = true;
        if (blockingThread != null) blockingThread.interrupt();
        if (unitsRefresh != null) {
            unitsRefresh.stop();
            unitsRefresh = null;
        }
        if (staged) {
            destination.discard();
            staged = false;
        }
    }

    boolean isCancelled() {
        return cancelled;
    }

    void check() {
        if (cancelled) throw new CancellationException("OPC UA connection attempt cancelled");
    }

    /** Fence short state changes only; never encode values or perform blocking I/O here. */
    synchronized void ifActive(Runnable action) {
        if (!cancelled) action.run();
    }

    /** Submit a nonblocking request atomically with respect to cancellation. */
    synchronized <T> T callIfActive(java.util.function.Supplier<T> action) {
        check();
        return action.get();
    }

    long nanoTime() {
        return clock.getAsLong();
    }

    <T> T await(CompletableFuture<T> future, long timeoutMillis) throws Exception {
        return awaitUntil(future, nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis));
    }

    <T> T awaitUntil(CompletableFuture<T> future, long deadline) throws Exception {
        try {
            while (true) {
                check();
                long remaining = deadline - nanoTime();
                if (remaining <= 0) throw new TimeoutException("OPC UA operation timed out");
                try {
                    return future.get(
                            Math.min(remaining, TimeUnit.MILLISECONDS.toNanos(50)),
                            TimeUnit.NANOSECONDS);
                } catch (TimeoutException e) {
                    if (nanoTime() >= deadline) throw e;
                }
            }
        } catch (Exception e) {
            future.cancel(false);
            if (e instanceof InterruptedException) Thread.currentThread().interrupt();
            throw e;
        }
    }

    void blocking(Runnable action) {
        synchronized (this) {
            check();
            blockingThread = Thread.currentThread();
        }
        try {
            action.run();
            check();
        } finally {
            synchronized (this) {
                blockingThread = null;
                // Do not leak our cancellation interrupt into NiFi's reusable worker.
                if (cancelled) Thread.interrupted();
            }
        }
    }
}
