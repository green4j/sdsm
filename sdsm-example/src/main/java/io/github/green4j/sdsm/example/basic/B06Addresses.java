package io.github.green4j.sdsm.example.basic;

import io.github.green4j.sdsm.Node;
import io.github.green4j.sdsm.Structure;
import io.github.green4j.sdsm.StructureRuntime;

import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.function.Consumer;

import static io.github.green4j.sdsm.example.basic.Wires.input;
import static io.github.green4j.sdsm.example.basic.Wires.links;
import static io.github.green4j.sdsm.example.basic.Wires.names;
import static io.github.green4j.sdsm.example.basic.Wires.output;

/**
 * Links nobody draws by hand. A port says it provides an address or requires one, and the
 * structure draws a link wherever the two meet, in whichever order they were said - which is
 * what lets two sources that see the two ends apart build one graph.
 */
public final class B06Addresses {

    public static void main(final String[] args) {
        run(System.out::println);
    }

    static void run(final Consumer<String> out) {
        try (StructureRuntime runtime = StructureRuntime.create(1, 1, "addresses")) {
            final Structure structure = runtime.newStructure();

            final long writer = output(structure, "writer");
            final long reader = input(structure, "reader", "in");

            out.accept("-- the reader looks for orders; nobody provides them yet");
            structure.run(() -> structure.require(reader, "orders")).join();
            links(structure, out);
            // A need nothing meets is a port that requires and has no link.
            out.accept("waiting: " + names(structure, "input[$role=require][$links=0]"));

            out.accept("-- the writer provides orders");
            structure.run(() -> structure.provide(writer, "orders")).join();
            links(structure, out);
            out.accept("waiting: " + names(structure, "input[$role=require][$links=0]"));

            // The link is the declarations': it goes when one of them does, and not by hand.
            out.accept("-- the link cannot be removed, only the declaration");
            final long drawn = structure.matchedObjectIds("link").join()[0];
            try {
                structure.run(() -> structure.remove(drawn)).join();
            } catch (final CompletionException e) {
                out.accept("refused: " + e.getCause().getMessage());
            }
            structure.run(() -> structure.clearAddress(writer)).join();
            links(structure, out);

            // A port may declare several addresses, each met on its own; a link is named by the
            // one it came from.
            out.accept("-- an archive reads news and prices through one input");
            final long news = output(structure, "news");
            final long market = output(structure, "market");
            final long archive = input(structure, "archive", "in");
            structure.run(() -> {
                structure.provide(news, "news");
                structure.provide(market, "prices");
                structure.require(archive, List.of("news", "prices"));
            }).join();
            links(structure, out);
            out.accept("who reads prices: " + names(structure, "input[$address=prices]"));

            // A set is restated whole: only the links of what came or went change.
            out.accept("-- the archive keeps prices only");
            structure.run(() -> structure.require(archive, List.of("prices"))).join();
            links(structure, out);

            // A link runs from an output to an input, whichever provides: a queue is a node both
            // of whose ports provide its address, written into and read from by those requiring it.
            out.accept("-- a payments queue between a checkout and a ledger");
            final long checkout = output(structure, "checkout");
            final long ledger = input(structure, "ledger", "in");
            structure.run(() -> {
                final Node queue = structure.createNode("payments", "queue");
                structure.provide(structure.addInput(queue.id(), "in", "tcp").id(), "queue:payments");
                structure.provide(structure.addOutput(queue.id(), "out", "tcp").id(), "queue:payments");
                structure.require(checkout, "queue:payments");
                structure.require(ledger, "queue:payments");
            }).join();
            links(structure, out);
        }
    }

    private B06Addresses() {
    }
}
