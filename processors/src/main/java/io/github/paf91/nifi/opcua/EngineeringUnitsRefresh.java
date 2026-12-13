/* SPDX-License-Identifier: Apache-2.0 */
package io.github.paf91.nifi.opcua;

import org.eclipse.milo.opcua.stack.core.types.builtin.StatusCode;

import java.util.*;
import java.util.concurrent.*;

/** Refreshes units for monitored tags whose server signalled a change in semantics. */
final class EngineeringUnitsRefresh {
    private static final long SEMANTICS_CHANGED = 0x4000L;
    private static final long BATCH_INTERVAL = TimeUnit.SECONDS.toNanos(1);

    interface Lookup {
        List<TagMetadata> read(List<TagDefinition> tags) throws Exception;
    }

    private static final class State {
        final TagDefinition withoutUnits;
        TagDefinition current;
        long revision;
        Long retryAt;

        State(TagDefinition tag) {
            withoutUnits =
                    tag.metadata().hasUnits()
                            ? tag.withMetadata(
                                    new TagMetadata(tag.metadata().dataType, TagMetadata.EMPTY))
                            : tag;
        }
    }

    private final ConnectionAttempt attempt;
    private final Lookup lookup;
    private final long retryDelay;
    private final ScheduledExecutorService worker =
            Executors.newSingleThreadScheduledExecutor(
                    task -> {
                        Thread thread = new Thread(task, "nifi-opcua-engineering-units");
                        thread.setDaemon(true);
                        return thread;
                    });

    // The generation monitor fences queueing and publication. Only the worker calls the server.
    private final Map<TagDefinition, State> states = new IdentityHashMap<>();
    private final Set<TagDefinition> dirty = new LinkedHashSet<>();
    private boolean scheduled;
    private long nextBatchAt = System.nanoTime();

    EngineeringUnitsRefresh(ConnectionAttempt attempt, int requestTimeoutMillis, Lookup lookup) {
        this.attempt = attempt;
        this.lookup = lookup;
        retryDelay = Math.max(BATCH_INTERVAL, TimeUnit.MILLISECONDS.toNanos(requestTimeoutMillis));
        attempt.registerUnitsRefresh(this);
    }

    TagDefinition snapshot(TagDefinition tag, StatusCode status) {
        synchronized (attempt) {
            if (attempt.isCancelled()) return null;
            State state = states.get(tag);
            if (status != null && (status.getValue() & SEMANTICS_CHANGED) != 0) {
                if (state == null) {
                    state = new State(tag);
                    states.put(tag, state);
                }
                state.revision++;
                state.current = state.withoutUnits;
                state.retryAt = null;
                enqueue(tag);
            } else if (state != null
                    && state.retryAt != null
                    && System.nanoTime() - state.retryAt >= 0) {
                state.retryAt = null;
                enqueue(tag);
            }
            return state == null ? tag : state.current;
        }
    }

    private void enqueue(TagDefinition tag) {
        dirty.add(tag);
        if (!scheduled) scheduleBatch();
    }

    private void scheduleBatch() {
        scheduled = true;
        worker.schedule(this::refresh, nextBatchAt - System.nanoTime(), TimeUnit.NANOSECONDS);
    }

    private void refresh() {
        List<TagDefinition> tags;
        long[] revisions;
        synchronized (attempt) {
            if (attempt.isCancelled()) return;
            int size = Math.min(dirty.size(), TagMetadataReader.MAX_BATCH_SIZE);
            tags = new ArrayList<>(size);
            revisions = new long[size];
            Iterator<TagDefinition> next = dirty.iterator();
            for (int i = 0; i < size; i++) {
                TagDefinition tag = next.next();
                tags.add(tag);
                revisions[i] = states.get(tag).revision;
                next.remove();
            }
            nextBatchAt = System.nanoTime() + BATCH_INTERVAL;
        }

        List<TagMetadata> values = null;
        try {
            values = lookup.read(tags);
        } catch (Exception ignored) {
            // A later notification can retry a failed lookup after the cooldown.
        }
        synchronized (attempt) {
            if (attempt.isCancelled()) return;
            long retryAt = System.nanoTime() + retryDelay;
            for (int i = 0; i < tags.size(); i++) {
                TagDefinition tag = tags.get(i);
                State state = states.get(tag);
                if (state.revision != revisions[i]) continue;
                TagMetadata units =
                        values != null && values.size() == tags.size() ? values.get(i) : null;
                if (units != null && units.hasUnits())
                    state.current =
                            tag.withMetadata(new TagMetadata(tag.metadata().dataType, units));
                else state.retryAt = retryAt;
            }
            scheduled = false;
            if (!dirty.isEmpty()) scheduleBatch();
        }
    }

    // Called under the generation monitor. A late lookup cannot publish after cancellation.
    void stop() {
        dirty.clear();
        states.clear();
        worker.shutdownNow();
    }
}
