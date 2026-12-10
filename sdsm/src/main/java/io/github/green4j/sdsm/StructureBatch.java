package io.github.green4j.sdsm;

import java.util.ArrayList;
import java.util.List;

/**
 * One delivery to a view's subscribers: the records the view owes them, in order, over a
 * buffer the engine owns.
 * <p>
 * A batch is lent to {@link BatchSubscriber#onBatch(StructureBatch)} and taken back when the
 * call returns - the engine then clears it and reuses it for the next delivery. A subscriber
 * that needs anything after the call must copy it out.
 */
public final class StructureBatch {

    private final ChangeBuffer buffer = new ChangeBuffer();
    private final ChangeCursor cursor = new ChangeCursor(buffer);

    private long batchSequenceNumber;
    private long structureVersion;
    private long emittedAtNanos;
    private boolean initialSnapshot;
    private final List<View.Subscription> targets = new ArrayList<>(2);
    private boolean targetsOnly;
    private long ordinal;

    StructureBatch() {
    }

    ChangeBuffer buffer() {
        return buffer;
    }

    /**
     * @param newOrdinal             where it stands among every batch of its view, deltas and
     *                               snapshots alike: two snapshots share a sequence number
     * @param newBatchSequenceNumber see {@link #batchSequenceNumber()}
     * @param newStructureVersion    see {@link #structureVersion()}
     * @param newEmittedAtNanos      when it was built
     * @param newInitialSnapshot     whether it is a snapshot
     */
    void stamp(final long newOrdinal,
               final long newBatchSequenceNumber,
               final long newStructureVersion,
               final long newEmittedAtNanos,
               final boolean newInitialSnapshot) {
        this.ordinal = newOrdinal;
        this.batchSequenceNumber = newBatchSequenceNumber;
        this.structureVersion = newStructureVersion;
        this.emittedAtNanos = newEmittedAtNanos;
        this.initialSnapshot = newInitialSnapshot;
    }

    /**
     * Sends it to one more, a subscription and not a subscriber, as the same subscriber may have
     * left and come back while it is on its way; asked for twice, it goes once.
     *
     * @param subscription one owed it
     */
    void target(final View.Subscription subscription) {
        for (int i = 0; i < targets.size(); i++) {
            if (targets.get(i).subscriber() == subscription.subscriber()) {
                if (subscription.subscribed()) {
                    targets.set(i, subscription);   // the one it attached by, if it has since
                }
                return;
            }
        }
        targets.add(subscription);
    }

    List<View.Subscription> targets() {
        return targets;
    }

    /**
     * @param only whether it goes to its targets alone, rather than to every subscriber as well
     */
    void targetsOnly(final boolean only) {
        this.targetsOnly = only;
    }

    boolean targetsOnly() {
        return targetsOnly;
    }

    long ordinal() {
        return ordinal;
    }

    void reset() {
        buffer.clear();
        batchSequenceNumber = 0L;
        structureVersion = 0L;
        emittedAtNanos = 0L;
        initialSnapshot = false;
        targets.clear();
        targetsOnly = false;
        ordinal = 0L;
    }

    /**
     * @return for a delta, one more than the batch its subscriber was sent before it; for a
     *         snapshot, the number of the last delta it includes. A subscriber is sent a snapshot
     *         and then every delta after it, with no gap and nothing repeated.
     */
    public long batchSequenceNumber() {
        return batchSequenceNumber;
    }

    public long structureVersion() {
        return structureVersion;
    }

    public long emittedAtNanos() {
        return emittedAtNanos;
    }

    /**
     * @return true when this batch is a complete statement of what the view holds, built from
     *         current state, rather than what changed since the last one
     */
    public boolean isInitialSnapshot() {
        return initialSnapshot;
    }

    public int size() {
        return buffer.recordCount();
    }

    public boolean isEmpty() {
        return buffer.recordCount() == 0;
    }

    /**
     * @return this batch's cursor, positioned before the first record
     */
    public ChangeCursor cursor() {
        cursor.reset();
        return cursor;
    }
}
