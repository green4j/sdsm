package io.github.green4j.sdsm.example.basic;

import io.github.green4j.sdsm.DeliveryPolicy;
import io.github.green4j.sdsm.DetailLevel;
import io.github.green4j.sdsm.Emit;
import io.github.green4j.sdsm.EventLoop;
import io.github.green4j.sdsm.Feed;
import io.github.green4j.sdsm.Interest;
import io.github.green4j.sdsm.LoopGroup;
import io.github.green4j.sdsm.Materializer;
import io.github.green4j.sdsm.Observation;
import io.github.green4j.sdsm.PropertyKeys;
import io.github.green4j.sdsm.Source;
import io.github.green4j.sdsm.Structure;
import io.github.green4j.sdsm.StructureRuntime;
import io.github.green4j.sdsm.View;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

/**
 * A view says what the client is sent of what the structure holds; an interest says how much
 * of what is worth fetching into it, and the source that pays for what it fetches hears it.
 * A source names what is not worth having at every level; a value nobody wants at that level
 * is taken off the structure at once and not written again until someone does.
 * <p>
 * Demand is the highest level any client asks for, so what one client has put away stays
 * whole while another is showing it.
 */
public final class B14Demand {

    private static final int SOURCE = 1;
    private static final int SCOPE = 0;

    /**
     * One stream as the metrics service sees it: whether it is flowing is cheap to ask, how
     * much it holds is not.
     */
    static final class Stream implements Observation {
        private final String id;
        private final String version;
        private final String status;
        private final long backlog;

        Stream(final String id, final String version, final String status, final long backlog) {
            this.id = id;
            this.version = version;
            this.status = status;
            this.backlog = backlog;
        }

        @Override
        public CharSequence externalId() {
            return id;
        }

        @Override
        public CharSequence version() {
            return version;
        }

        @Override
        public int scope() {
            return SCOPE;
        }
    }

    /**
     * The metrics service. It says backlog is worth fetching only for what is looked at
     * closely, and writes down what it is told about each stream.
     */
    static final class Metrics implements Source<Stream> {
        private final List<String> told = Collections.synchronizedList(new ArrayList<>());
        private final Map<String, DetailLevel> levels = new ConcurrentHashMap<>();
        private Feed<Stream> feed;
        private volatile int offered;
        private volatile int released;

        @Override
        public void start(final Feed<Stream> started) {
            feed = started;
        }

        @Override
        public void stop() {
        }

        @Override
        public void rejected(final Stream observation, final Throwable reason) {
            Show.rejected(observation, reason);
        }

        @Override
        public Map<String, DetailLevel> suppliedProperties() {
            return Collections.singletonMap("backlog", DetailLevel.FINE);
        }

        @Override
        public void detailLevelChanged(final CharSequence externalId, final DetailLevel level) {
            levels.put(externalId.toString(), level);
            told.add(externalId + " " + level);
        }

        @Override
        public void release(final Stream observation) {
            released++;
        }

        /**
         * @param streams every stream there is
         */
        void sees(final Stream... streams) {
            for (final Stream stream : streams) {
                if (levels.get(stream.id) == DetailLevel.OFF) {
                    continue;           // nobody wants it: not looked at
                }
                offered++;
                feed.observed(stream);
            }
            feed.complete(SCOPE);
            Show.await(() -> released == offered);
        }

        /**
         * @param count how many answers are expected by now
         * @param out   where to say what the source was told
         */
        void told(final int count, final Consumer<String> out) {
            Show.await(() -> told.size() >= count);
            final List<String> sorted;
            synchronized (told) {
                sorted = new ArrayList<>(told);
                told.clear();
            }
            Collections.sort(sorted);
            for (final String line : sorted) {
                out.accept("  the source is told: " + line);
            }
        }
    }

    static final class Layout implements Materializer<Stream> {
        private final int status;
        private final int backlog;

        Layout(final PropertyKeys keys) {
            this.status = keys.idOf("status");
            this.backlog = keys.idOf("backlog");
        }

        @Override
        public void materialize(final Stream stream, final Emit emit) {
            final long node = emit.node(stream.id, stream.id, "stream");
            emit.setText(node, status, stream.status);
            emit.setLong(node, backlog, stream.backlog);
        }
    }

    public static void main(final String[] args) {
        run(System.out::println);
    }

    static void run(final Consumer<String> out) {
        try (StructureRuntime runtime = StructureRuntime.create(1, 1, "demand")) {
            final Structure structure = runtime.newStructure();
            try (LoopGroup loops = LoopGroup.create(structure, 1, "demand")) {
                script(structure, loops.newLoop(), out);
            }
        }
    }

    private static void script(final Structure structure,
                               final EventLoop loop,
                               final Consumer<String> out) {
        final Metrics metrics = new Metrics();
        loop.attach(SOURCE, metrics, new Layout(structure.propertyKeys()));

        // The screen's view of the streams: a value taken off the structure reaches it as a
        // change. It is held until the step prints, as a round may reach the structure in
        // several tasks.
        final View streams = structure.createView("streams", "node[$type=stream]",
                Collections.singleton("backlog"), DeliveryPolicy.minInterval(Duration.ofMinutes(1)))
                .join();
        structure.subscribe(streams.id(), batch -> Show.batch("screen", batch, out)).join();

        // Until a client speaks, everything is wanted whole.
        out.accept("-- nobody has said what they want");
        metrics.sees(new Stream("orders", "1", "FLOWING", 100L),
                new Stream("shipments", "1", "FLOWING", 20L));
        print(structure, out);

        out.accept("-- the screen folds everything away");
        structure.setInterest("screen", Interest.of(DetailLevel.COARSE)).join();
        metrics.told(2, out);
        print(structure, out);

        out.accept("-- the source answers again; the backlog is not written");
        metrics.sees(new Stream("orders", "2", "FLOWING", 110L),
                new Stream("shipments", "2", "STALLED", 25L));
        print(structure, out);

        final long orders = structure.matchedObjectIds("node[$name=orders]").join()[0];
        // Its version is the one already there, and what it brings is fetched all the same:
        // more is wanted of it than that version brought.
        out.accept("-- the screen opens orders");
        structure.setInterest("screen", Interest.of(DetailLevel.COARSE)
                .at(orders, DetailLevel.FINE)).join();
        metrics.told(1, out);
        metrics.sees(new Stream("orders", "2", "FLOWING", 110L),
                new Stream("shipments", "3", "STALLED", 30L));
        print(structure, out);

        out.accept("-- a wall screen wants everything");
        structure.setInterest("wall", Interest.of(DetailLevel.FINE)).join();
        metrics.told(1, out);
        metrics.sees(new Stream("orders", "4", "FLOWING", 125L),
                new Stream("shipments", "4", "STALLED", 35L));
        print(structure, out);

        out.accept("-- the wall screen is switched off");
        structure.clearInterest("wall").join();
        metrics.told(1, out);
        print(structure, out);

        // Not wanted at all, shipments is not looked at - it flows again, and still says it is
        // stalled - and a round that leaves it out does not sweep it.
        final long shipments = structure.matchedObjectIds("node[$name=shipments]").join()[0];
        out.accept("-- the screen turns shipments off");
        structure.setInterest("screen", Interest.of(DetailLevel.COARSE)
                .at(orders, DetailLevel.FINE).at(shipments, DetailLevel.OFF)).join();
        metrics.told(1, out);
        metrics.sees(new Stream("orders", "5", "FLOWING", 130L),
                new Stream("shipments", "5", "FLOWING", 40L));
        print(structure, out);

        out.accept("-- another round, and shipments is still there");
        metrics.sees(new Stream("orders", "5", "FLOWING", 130L),
                new Stream("shipments", "5", "FLOWING", 40L));
        print(structure, out);
    }

    private static void print(final Structure structure, final Consumer<String> out) {
        structure.flushAll().join();
        for (final Map<String, Object> stream : structure.query("node[$type=stream]").join()) {
            out.accept("  " + stream.get("$name") + " " + stream.get("status")
                    + " backlog=" + stream.getOrDefault("backlog", "-"));
        }
    }

    private B14Demand() {
    }
}
