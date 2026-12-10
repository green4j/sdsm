package io.github.green4j.sdsm.example.basic;

import io.github.green4j.sdsm.Fold;
import io.github.green4j.sdsm.Grouping;
import io.github.green4j.sdsm.Link;
import io.github.green4j.sdsm.Node;
import io.github.green4j.sdsm.Over;
import io.github.green4j.sdsm.Structure;
import io.github.green4j.sdsm.StructureRuntime;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

/**
 * Links between two services, one per topic, are one line on a screen with their rates
 * summed. A grouping cuts a set by a key and keeps a node per value the key takes - a bundle
 * per pair of services and topic - made when its first member comes, gone with its last, and
 * folding what its members say.
 */
public final class B10Groupings {

    public static void main(final String[] args) {
        run(System.out::println);
    }

    static void run(final Consumer<String> out) {
        try (StructureRuntime runtime = StructureRuntime.create(1, 1, "groupings")) {
            final Structure structure = runtime.newStructure();
            final int topic = structure.propertyKeys().idOf("topic");
            final int rate = structure.propertyKeys().idOf("rate");

            final Node billing = structure.submit(() -> structure.createNode("billing", "service")).join();
            final Node query = structure.submit(() -> structure.createNode("query", "service")).join();
            final Link minutes = flow(structure, billing, query, "invoices-1m");
            final Link hours = flow(structure, billing, query, "invoices-1h");
            final Link enriched = flow(structure, billing, query, "enriched");
            structure.run(() -> {
                structure.setText(minutes.id(), topic, "invoices");
                structure.setLong(minutes.id(), rate, 10L);
                structure.setText(hours.id(), topic, "invoices");
                structure.setLong(hours.id(), rate, 1L);
                structure.setText(enriched.id(), topic, "enriched");
                structure.setLong(enriched.id(), rate, 100L);
            }).join();

            out.accept("-- the flows bundled by their ends and topic");
            final Grouping bundles = structure.submit(() -> {
                final Grouping grouping = structure.groupBy("bundles", "bundle", "link[$type=flow]",
                        "$from.$node", "$to.$node", "topic");
                structure.deriveEach(grouping.id(), rate, Fold.SUM, Over.members("rate"));
                return grouping;
            }).join();
            print(structure, out);

            out.accept("-- the hourly flow carries enriched data now");
            structure.run(() -> structure.setText(hours.id(), topic, "enriched")).join();
            print(structure, out);

            out.accept("-- the minute flow is removed");
            structure.run(() -> structure.remove(minutes.id())).join();
            print(structure, out);

            // A grouping takes its groups with it and leaves their members.
            out.accept("-- the bundles are no longer kept");
            structure.run(() -> structure.removeGrouping(bundles.id())).join();
            print(structure, out);
            out.accept("  flows " + structure.matchedObjectIds("link[$type=flow]").join().length);
        }
    }

    private static Link flow(final Structure structure, final Node from, final Node to,
                             final String name) {
        return structure.submit(() -> structure.createLink(name, "flow",
                structure.addOutput(from.id(), name, "flow").id(),
                structure.addInput(to.id(), name, "flow").id())).join();
    }

    private static void print(final Structure structure, final Consumer<String> out) {
        final List<String> lines = new ArrayList<>();
        for (final Map<String, Object> bundle : structure.query("node[$type=bundle]").join()) {
            // rate.total: how many members the sum is over, as beside any fold (B08)
            lines.add("  " + bundle.get("$externalId") + " rate=" + bundle.get("rate")
                    + " over " + bundle.get("rate.total"));
        }
        Collections.sort(lines);
        lines.forEach(out);
    }

    private B10Groupings() {
    }
}
