package io.github.green4j.sdsm.example.basic;

import io.github.green4j.sdsm.BatchSubscriber;
import io.github.green4j.sdsm.DeliveryPolicy;
import io.github.green4j.sdsm.Node;
import io.github.green4j.sdsm.Structure;
import io.github.green4j.sdsm.StructureRuntime;
import io.github.green4j.sdsm.View;

import java.time.Duration;
import java.util.concurrent.CompletionException;
import java.util.function.Consumer;

/**
 * Everything one task changes reaches a view as one batch: a subscriber never sees half of it.
 * A view can hold its deliveries apart, so a burst of changes arrives as one, and a subscriber
 * that has fallen behind can ask for the whole view again.
 */
public final class B12Delivery {

    public static void main(final String[] args) {
        run(System.out::println);
    }

    static void run(final Consumer<String> out) {
        try (StructureRuntime runtime = StructureRuntime.create(1, 1, "delivery")) {
            final Structure structure = runtime.newStructure();
            final int status = structure.propertyKeys().idOf("status");
            final int cpu = structure.propertyKeys().idOf("cpu");

            final View nodes = structure.createView("nodes", "node", null,
                    DeliveryPolicy.onChange()).join();
            final BatchSubscriber screen = batch -> Show.batch("nodes", batch, out);
            structure.subscribe(nodes.id(), screen).join();

            // Every task is a batch of its own.
            out.accept("-- three tasks");
            final Node a = structure.submit(() -> structure.createNode("a", "service")).join();
            final Node b = structure.submit(() -> structure.createNode("b", "service")).join();
            structure.run(() -> structure.setText(a.id(), status, "STARTING")).join();

            // Whatever one task changes, however much, is one batch.
            out.accept("-- one task");
            structure.run(() -> {
                final Node c = structure.createNode("c", "service");
                structure.setText(c.id(), status, "STARTING");
                structure.setText(a.id(), status, "READY");
            }).join();

            // Writing what is there already is no change, and nobody is told of it.
            out.accept("-- a task writes what is there");
            structure.run(() -> structure.setText(a.id(), status, "READY")).join();

            // A failed task is not rolled back: what it did before failing is delivered.
            out.accept("-- a task fails");
            try {
                structure.run(() -> {
                    structure.setText(b.id(), status, "FAILED");
                    throw new IllegalStateException("the task broke");
                }).join();
            } catch (final CompletionException e) {
                out.accept("the task failed: " + e.getCause().getMessage());
            }

            // Held a minute apart, three writes wait as one, carrying the value last written,
            // until they are asked for.
            out.accept("-- three writes, held apart, then asked for");
            structure.setViewDeliveryPolicy(nodes.id(),
                    DeliveryPolicy.minInterval(Duration.ofMinutes(1))).join();
            for (long load = 41L; load <= 43L; load++) {
                final long value = load;
                structure.run(() -> structure.setLong(b.id(), cpu, value)).join();
            }
            structure.flushAll().join();

            // A subscriber that has fallen behind asks for the whole view again, for itself
            // alone, and goes on from there.
            out.accept("-- the subscriber asks for the whole view");
            structure.snapshotView(nodes.id(), screen).join();
        }
    }

    private B12Delivery() {
    }
}
