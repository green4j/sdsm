package io.github.green4j.sdsm.example.basic;

import io.github.green4j.sdsm.Node;
import io.github.green4j.sdsm.Path;
import io.github.green4j.sdsm.Structure;
import io.github.green4j.sdsm.StructureRuntime;

import java.util.concurrent.CompletionException;
import java.util.function.Consumer;

/**
 * Where a node is, said by names: its ancestors on an axis. Ids do not outlive a run and names
 * do, so a path is what a bookmark keeps. Where two nodes under one parent share a name, a
 * segment says the type too.
 */
public final class B03Paths {

    public static void main(final String[] args) {
        run(System.out::println);
    }

    static void run(final Consumer<String> out) {
        try (StructureRuntime runtime = StructureRuntime.create(1, 1, "paths")) {
            final Structure structure = runtime.newStructure();

            out.accept("-- a service and a queue, both called ingest, in eu-de-1");
            final Node service = structure.submit(() -> {
                final Node eu = structure.createNode("eu", "region");
                final Node euDe = structure.createNode("eu-de-1", "cluster");
                final Node ingest = structure.createNode("ingest", "service");
                final Node queue = structure.createNode("ingest", "queue");
                structure.contain(eu.id(), euDe.id(), "placement");
                structure.contain(euDe.id(), ingest.id(), "placement");
                structure.contain(euDe.id(), queue.id(), "placement");
                return ingest;
            }).join();

            // By typed names: what resolve takes back to the same node.
            final Path path = structure.pathOf(service.id(), "placement").join();
            out.accept("the service is at " + path);
            out.accept(path + " is " + resolve(structure, path.toString()));

            out.accept("-- other ways to say it");
            out.accept("/eu/eu-de-1/service:ingest is " + resolve(structure, "/eu/eu-de-1/service:ingest"));
            out.accept("/eu/*/queue:* is " + resolve(structure, "/eu/*/queue:*"));
            // A segment by id names one node, whatever its name; ids hold for the run only.
            final String byId = "/eu/#" + resolve(structure, "/eu/eu-de-1") + "/service:ingest";
            out.accept(byId + " is " + resolve(structure, byId));
            out.accept("/eu/eu-de-2/service:ingest is " + resolve(structure, "/eu/eu-de-2/service:ingest"));
            out.accept("on the stage axis it is at " + structure.pathOf(service.id(), "stage").join());

            out.accept("-- a name alone that two share");
            try {
                resolve(structure, "/eu/eu-de-1/ingest");
            } catch (final CompletionException e) {
                out.accept("refused: " + e.getCause().getMessage());
            }
        }
    }

    private static long resolve(final Structure structure, final String path) {
        return structure.resolve("placement", Path.parse(path)).join();
    }

    private B03Paths() {
    }
}
