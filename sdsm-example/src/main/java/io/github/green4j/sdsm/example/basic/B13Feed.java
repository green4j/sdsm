package io.github.green4j.sdsm.example.basic;

import io.github.green4j.sdsm.Emit;
import io.github.green4j.sdsm.EventLoop;
import io.github.green4j.sdsm.Feed;
import io.github.green4j.sdsm.FeedState;
import io.github.green4j.sdsm.LoopGroup;
import io.github.green4j.sdsm.Materializer;
import io.github.green4j.sdsm.Observation;
import io.github.green4j.sdsm.PropertyKeys;
import io.github.green4j.sdsm.Source;
import io.github.green4j.sdsm.Structure;
import io.github.green4j.sdsm.StructureRuntime;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

/**
 * How the world gets into a structure: a source says what it sees, a materializer says what
 * that is in the graph, and the feed between them decides what is new, what is gone and what
 * the source's silence means. The world here is three pods and a watch on them.
 * <p>
 * The feed runs on a loop thread of its own and writes on the structure's, so the caller
 * waits for each round to show before it looks.
 */
public final class B13Feed {

    private static final int SOURCE = 1;
    private static final int SHOP = 0;
    private static final int INFRA = 1;

    /**
     * One pod as the watch saw it. Its namespace is its scope. The version is what the world
     * calls this state of it: an observation repeating a version already written is not written
     * again.
     */
    static final class Pod implements Observation {
        private final int namespace;
        private final String id;
        private final String version;
        private final String status;

        Pod(final int namespace, final String id, final String version, final String status) {
            this.namespace = namespace;
            this.id = id;
            this.version = version;
            this.status = status;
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
            return namespace;
        }
    }

    /**
     * The watch. It owns no polling: the caller says when it sees and what.
     */
    static final class Watch implements Source<Pod> {
        private Feed<Pod> feed;

        @Override
        public void start(final Feed<Pod> started) {
            feed = started;
        }

        @Override
        public void stop() {
        }

        @Override
        public void rejected(final Pod observation, final Throwable reason) {
            Show.rejected(observation, reason);
        }

        /**
         * Says every pod there is in a namespace, and that this is all of them.
         *
         * @param namespace the namespace
         * @param pods      every pod there is in it
         */
        void sees(final int namespace, final Pod... pods) {
            for (final Pod pod : pods) {
                feed.observed(pod);
            }
            feed.complete(namespace);
        }

        void blind() {
            feed.unavailable(new IllegalStateException("the API server does not answer"));
        }

        void back() {
            feed.available();
        }

        /**
         * @param id a pod the watch has heard being deleted
         */
        void deleted(final String id) {
            feed.removed(id);
        }
    }

    /**
     * Lays a pod out as a node under the cluster, and writes where the watch stands on the
     * cluster: a watch that cannot see says nothing about the pods, so what its silence means
     * has to be written somewhere a client can read it.
     */
    static final class Layout implements Materializer<Pod> {
        private final int status;
        private final int watch;
        private final Consumer<String> out;

        Layout(final PropertyKeys keys, final Consumer<String> out) {
            this.status = keys.idOf("status");
            this.watch = keys.idOf("watch");
            this.out = out;
        }

        @Override
        public void materialize(final Pod pod, final Emit emit) {
            out.accept("  materialize " + pod.id + " " + pod.version + " " + pod.status);
            final long node = emit.node(pod.id, pod.id, "pod");
            emit.contain(cluster(emit), node, "placement");
            emit.setText(node, status, pod.status);
            if ("Running".equals(pod.status)) {
                emit.output(node, "metrics", "http");
            }
        }

        @Override
        public void stateChanged(final FeedState state, final Throwable reason, final Emit emit) {
            out.accept("  feed " + state + (reason != null ? ": " + reason.getMessage() : ""));
            emit.setText(cluster(emit), watch, state.name());
        }

        private static long cluster(final Emit emit) {
            return emit.node("cluster", "cluster", "cluster");
        }
    }

    public static void main(final String[] args) {
        run(System.out::println);
    }

    /**
     * @param out where each line goes: what the materializer was asked to do, and what the
     *            structure holds after each round
     */
    static void run(final Consumer<String> out) {
        try (StructureRuntime runtime = StructureRuntime.create(1, 1, "feed")) {
            final Structure structure = runtime.newStructure();
            try (LoopGroup loops = LoopGroup.create(structure, 1, "feed")) {
                script(structure, loops.newLoop(), out);
            }
        }
    }

    private static void script(final Structure structure,
                               final EventLoop loop,
                               final Consumer<String> out) {
        final Watch watch = new Watch();
        final Feed<Pod> feed = loop.attach(SOURCE, watch, new Layout(structure.propertyKeys(), out));

        out.accept("-- the watch sees three pods");
        watch.sees(SHOP, new Pod(SHOP, "pod-a", "1", "Running"),
                new Pod(SHOP, "pod-b", "1", "Pending"),
                new Pod(SHOP, "pod-c", "1", "Running"));
        Show.await(() -> feed.state() == FeedState.CONVERGED);
        print(structure, out);

        // pod-a has not changed and is not written again; pod-c is not in the round, and
        // the round is all of them, so it is gone.
        out.accept("-- pod-b starts, pod-c is deleted");
        watch.sees(SHOP, new Pod(SHOP, "pod-a", "1", "Running"),
                new Pod(SHOP, "pod-b", "2", "Running"));
        Show.await(() -> pods(structure).size() == 2);
        print(structure, out);

        // Not seeing is not seeing nothing: the pods stay, and the cluster says why they
        // may be out of date - even a round that names one pod alone sweeps nothing.
        out.accept("-- the watch goes blind, and makes out pod-b terminating");
        watch.blind();
        Show.await(() -> feed.state() == FeedState.STALE);
        watch.sees(SHOP, new Pod(SHOP, "pod-b", "3", "Terminating"));
        Show.await(() -> structure.query("node[status=Terminating]").join().size() == 1);
        print(structure, out);

        // Back, it says the whole world again; what it said before is not written twice.
        out.accept("-- the watch is back, and pod-d has been started meanwhile");
        watch.back();
        watch.sees(SHOP, new Pod(SHOP, "pod-a", "1", "Running"),
                new Pod(SHOP, "pod-b", "4", "Running"),
                new Pod(SHOP, "pod-d", "1", "Pending"));
        Show.await(() -> pods(structure).size() == 3);
        print(structure, out);

        // A round speaks for its scope only: what another scope holds is not gone for being left
        // out of this one.
        out.accept("-- the infra namespace is watched too");
        watch.sees(INFRA, new Pod(INFRA, "pod-x", "1", "Running"));
        Show.await(() -> pods(structure).size() == 4);
        print(structure, out);

        out.accept("-- a shop round without pod-b");
        watch.sees(SHOP, new Pod(SHOP, "pod-a", "1", "Running"),
                new Pod(SHOP, "pod-d", "1", "Pending"));
        Show.await(() -> pods(structure).size() == 3);
        print(structure, out);

        // What an observation reached last time and does not reach now goes with it.
        out.accept("-- pod-a stops, and has no metrics to offer");
        watch.sees(SHOP, new Pod(SHOP, "pod-a", "2", "Succeeded"),
                new Pod(SHOP, "pod-d", "1", "Pending"));
        Show.await(() -> !ports(structure).contains("pod-a>metrics"));
        print(structure, out);

        // A deletion heard between rounds goes at once, without waiting for a round to leave it out.
        out.accept("-- the watch hears pod-a deleted");
        watch.deleted("pod-a");
        Show.await(() -> pods(structure).size() == 2);
        print(structure, out);
    }

    private static void print(final Structure structure, final Consumer<String> out) {
        for (final Map<String, Object> pod : pods(structure)) {
            out.accept("  " + pod.get("$name") + " " + pod.get("status"));
        }
        out.accept("  ports " + ports(structure));
        final Map<String, Object> cluster = structure.query("node[$type=cluster]").join().get(0);
        out.accept("  cluster watch=" + cluster.get("watch"));
    }

    private static List<String> ports(final Structure structure) {
        final List<String> ports = new ArrayList<>();
        for (final Map<String, Object> port : structure.query("output").join()) {
            ports.add((String) port.get("$externalId"));
        }
        Collections.sort(ports);
        return ports;
    }

    private static List<Map<String, Object>> pods(final Structure structure) {
        final List<Map<String, Object>> pods = structure.query("node[$type=pod]").join();
        pods.sort(Comparator.comparing(pod -> (String) pod.get("$name")));
        return pods;
    }

    private B13Feed() {
    }
}
