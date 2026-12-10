package io.github.green4j.sdsm.example.basic;

import io.github.green4j.sdsm.Node;
import io.github.green4j.sdsm.Structure;
import io.github.green4j.sdsm.StructureRuntime;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

/**
 * Which objects, said in one line: a kind, what their properties hold, where they sit, what
 * their links join. A selector answers once here; the same text keeps a view or a grouping up
 * to date.
 */
public final class B04Selectors {

    public static void main(final String[] args) {
        run(System.out::println);
    }

    static void run(final Consumer<String> out) {
        try (StructureRuntime runtime = StructureRuntime.create(1, 1, "selectors")) {
            final Structure structure = runtime.newStructure();
            final int ready = structure.propertyKeys().idOf("ready");
            final int replicas = structure.propertyKeys().idOf("replicas");

            out.accept("-- ingest and store in eu-de-1, ingest feeding store and audit, billing apart");
            structure.run(() -> {
                final Node cluster = structure.createNode("eu-de-1", "cluster");
                final Node ingest = structure.createNode("ingest", "service");
                final Node store = structure.createNode("store", "service");
                final Node billing = structure.createNode("billing", "service");
                final Node audit = structure.createNode("audit", "job");
                structure.createLink("ingest-store", "tcp",
                        structure.addOutput(ingest.id(), "out", "tcp").id(),
                        structure.addInput(store.id(), "in", "tcp").id());
                structure.createLink("ingest-audit", "tcp",
                        structure.addOutput(ingest.id(), "audit", "tcp").id(),
                        structure.addInput(audit.id(), "in", "tcp").id());
                structure.addInput(billing.id(), "in", "tcp");
                structure.contain(cluster.id(), ingest.id(), "placement");
                structure.contain(cluster.id(), store.id(), "placement");
                structure.setBoolean(ingest.id(), ready, true);
                structure.setBoolean(store.id(), ready, false);
                structure.setBoolean(billing.id(), ready, true);
                structure.setLong(ingest.id(), replicas, 3L);
                structure.setLong(store.id(), replicas, 1L);
            }).join();

            // A kind and what a property holds.
            show(structure, "node[ready=true]", out);
            // Numbers are compared as numbers.
            show(structure, "node[replicas>=2]", out);
            // A value that is not there matches nothing, != included; ! holds what a term does not.
            show(structure, "node[ready!=true]", out);
            show(structure, "node & ![ready=true]", out);
            // That there is a value at all.
            show(structure, "node[ready]", out);
            // What lies below a node on an axis.
            show(structure, "under(placement, /eu-de-1)", out);
            // Links by the nodes at their ends: both ends, or either.
            show(structure, "between(node[$type=service])", out);
            show(structure, "touching(node[$name=ingest])", out);
            // Ports by their node, linked or not.
            show(structure, "on(node[$name=billing])", out);
            // , is either, & is both.
            show(structure, "node[$type=job], node[$type=cluster]", out);
            show(structure, "node[ready=true] & under(placement, /eu-de-1)", out);
        }
    }

    private static void show(final Structure structure, final String selector, final Consumer<String> out) {
        final List<String> names = new ArrayList<>();
        for (final Map<String, Object> object : structure.query(selector).join()) {
            names.add(object.get("$type") + " " + object.get("$name"));
        }
        Collections.sort(names);
        out.accept(selector + " " + names);
    }

    private B04Selectors() {
    }
}
