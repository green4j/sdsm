package io.github.green4j.sdsm.example.basic;

import io.github.green4j.sdsm.BatchSubscriber;
import io.github.green4j.sdsm.DeliveryPolicy;
import io.github.green4j.sdsm.Input;
import io.github.green4j.sdsm.Node;
import io.github.green4j.sdsm.Output;
import io.github.green4j.sdsm.Structure;
import io.github.green4j.sdsm.StructureBatch;
import io.github.green4j.sdsm.StructureRuntime;
import io.github.green4j.sdsm.View;

import java.util.Collections;
import java.util.function.Consumer;

/**
 * How anyone outside learns what the structure holds: a view selects objects, and its
 * subscriber is told first everything the view holds, then every change to it. An object
 * that stops matching leaves the view the way a removed one does.
 */
public final class B11Views {

    public static void main(final String[] args) {
        run(System.out::println);
    }

    static void run(final Consumer<String> out) {
        try (StructureRuntime runtime = StructureRuntime.create(1, 1, "views")) {
            final Structure structure = runtime.newStructure();
            final int ready = structure.propertyKeys().idOf("ready");

            // The services, with the links between them and the ports those links join, delivered
            // as each task ends (B12 holds deliveries apart).
            final View services = structure.createView("services",
                    "node[$type=service], between(node[$type=service])",
                    null, DeliveryPolicy.onChange()).join();
            // Only what is ready, and of it only whether it is: what an object is - its $name,
            // its $type - comes whatever the view asks for.
            final View readyOnes = structure.createView("ready", "node[ready=true]",
                    Collections.singleton("ready"), DeliveryPolicy.onChange()).join();
            // One node, and every link touching it, wherever the other end is.
            final View aroundIngest = structure.createView("around ingest",
                    "node[$name=ingest], touching(node[$name=ingest])",
                    Collections.singleton("ready"), DeliveryPolicy.onChange()).join();

            out.accept("-- subscribed");
            structure.subscribe(services.id(), new BatchSubscriber() {
                @Override
                public void onBatch(final StructureBatch batch) {
                    Show.batch("services", batch, out);
                }

                @Override
                public void onError(final Throwable failure) {
                    out.accept("services: " + failure.getMessage());
                }
            }).join();
            final Runnable leaveReady = structure.subscribe(readyOnes.id(),
                    batch -> Show.batch("ready", batch, out)).join();
            structure.subscribe(aroundIngest.id(),
                    batch -> Show.batch("around ingest", batch, out)).join();

            out.accept("-- two services and a link");
            final long[] ingestId = new long[1];
            final long[] store = new long[1];
            structure.run(() -> {
                final Node ingest = structure.createNode("ingest", "service");
                final Node sink = structure.createNode("store", "service");
                final Output output = structure.addOutput(ingest.id(), "out", "tcp");
                final Input input = structure.addInput(sink.id(), "in", "tcp");
                structure.createLink("ingest-store", "tcp", output.id(), input.id());
                structure.setBoolean(ingest.id(), ready, true);
                structure.setBoolean(sink.id(), ready, true);
                ingestId[0] = ingest.id();
                store[0] = sink.id();
            }).join();

            out.accept("-- the store is not ready");
            structure.run(() -> structure.setBoolean(store[0], ready, false)).join();

            // A new selector is a new view: its subscribers are told the whole of it again.
            out.accept("-- the ready view asks for what is not ready");
            structure.setViewSelector(readyOnes.id(), "node[ready=false]").join();

            // So are new keys: the services view carries versions now, and nothing has one.
            out.accept("-- the services view carries versions only");
            structure.setViewPropertyKeys(services.id(), Collections.singleton("version")).join();

            // Membership follows placement as well, and being placed is a record of its own,
            // naming the child and the parent, so a subscriber can keep the tree.
            out.accept("-- a view of what is under eu-de-1");
            final View inCluster = structure.createView("under eu-de-1",
                    "node[$name=eu-de-1], under(placement, /eu-de-1)",
                    Collections.singleton("ready"), DeliveryPolicy.onChange()).join();
            structure.subscribe(inCluster.id(), batch -> Show.batch("under eu-de-1", batch, out))
                    .join();

            out.accept("-- the services go into eu-de-1");
            structure.run(() -> {
                final Node cluster = structure.createNode("eu-de-1", "cluster");
                structure.contain(cluster.id(), ingestId[0], "placement");
                structure.contain(cluster.id(), store[0], "placement");
            }).join();

            out.accept("-- the store is removed");
            structure.run(() -> structure.remove(store[0])).join();

            // Subscribing answers with the way out; a view removed tells whoever is still there.
            out.accept("-- the ready subscriber leaves, the services view is removed");
            leaveReady.run();
            structure.removeView(services.id()).join();

            out.accept("-- ingest is not ready");
            structure.run(() -> structure.setBoolean(ingestId[0], ready, false)).join();
        }
    }

    private B11Views() {
    }
}
