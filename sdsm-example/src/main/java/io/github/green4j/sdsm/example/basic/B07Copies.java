package io.github.green4j.sdsm.example.basic;

import io.github.green4j.sdsm.Structure;
import io.github.green4j.sdsm.StructureRuntime;

import java.util.List;
import java.util.function.Consumer;

import static io.github.green4j.sdsm.example.basic.Wires.input;
import static io.github.green4j.sdsm.example.basic.Wires.links;
import static io.github.green4j.sdsm.example.basic.Wires.output;

/**
 * Blue and green run the same pipeline, so the name of a queue alone cannot say which copy is
 * meant. The copy is part of the address: each colour meets its own, what both read carries no
 * colour, and one copy reads another's by naming it too.
 */
public final class B07Copies {

    public static void main(final String[] args) {
        run(System.out::println);
    }

    static void run(final Consumer<String> out) {
        try (StructureRuntime runtime = StructureRuntime.create(1, 1, "copies")) {
            final Structure structure = runtime.newStructure();

            out.accept("-- blue and green, each with a writer and a reader of orders,"
                    + " and one market both read prices from");
            final long blueWriter = output(structure, "blue-writer");
            final long greenWriter = output(structure, "green-writer");
            final long market = output(structure, "market");
            final long blueOrders = input(structure, "blue-reader", "orders");
            final long bluePrices = input(structure, "blue-reader", "prices");
            final long greenOrders = input(structure, "green-reader", "orders");
            final long greenPrices = input(structure, "green-reader", "prices");
            structure.run(() -> {
                structure.provide(blueWriter, "blue:orders");
                structure.provide(greenWriter, "green:orders");
                structure.provide(market, "prices");
                structure.require(blueOrders, "blue:orders");
                structure.require(bluePrices, "prices");
                structure.require(greenOrders, "green:orders");
                structure.require(greenPrices, "prices");
            }).join();
            links(structure, out);

            out.accept("-- green may read from blue");
            structure.run(() -> structure.require(greenOrders, List.of("green:orders", "blue:orders"))).join();
            links(structure, out);

            out.accept("-- and no longer");
            structure.run(() -> structure.require(greenOrders, List.of("green:orders"))).join();
            links(structure, out);
        }
    }

    private B07Copies() {
    }
}
