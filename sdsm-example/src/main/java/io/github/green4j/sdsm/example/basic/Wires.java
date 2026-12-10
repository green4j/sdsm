package io.github.green4j.sdsm.example.basic;

import io.github.green4j.sdsm.Structure;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

/**
 * What the steps on addresses share: a service with a port on it, and the links drawn, written
 * out by the names of the services they join.
 */
final class Wires {

    static long output(final Structure structure, final String service) {
        final long node = structure.submit(() -> structure.createNode(service, "service")).join().id();
        return structure.submit(() -> structure.addOutput(node, "out", "tcp")).join().id();
    }

    /**
     * @param structure the structure
     * @param service   the service, made if it is not there yet
     * @param name      the input's name
     * @return a new input of the service
     */
    static long input(final Structure structure, final String service, final String name) {
        final long[] found = structure.matchedObjectIds("node[$name=" + service + "]").join();
        final long node = found.length > 0
                ? found[0]
                : structure.submit(() -> structure.createNode(service, "service")).join().id();
        return structure.submit(() -> structure.addInput(node, name, "tcp")).join().id();
    }

    static void links(final Structure structure, final Consumer<String> out) {
        final List<String> links = new ArrayList<>();
        for (final Map<String, Object> link : structure.query("link").join()) {
            links.add(nodeName(structure, port(structure, link.get("$from"))) + " -> "
                    + nodeName(structure, port(structure, link.get("$to")))
                    + " (" + link.get("$name") + ")");
        }
        if (links.isEmpty()) {
            out.accept("  no links");
        }
        Collections.sort(links);
        for (final String link : links) {
            out.accept("  " + link);
        }
    }

    /**
     * @param structure    the structure
     * @param portSelector which ports
     * @return the names of the services they are on
     */
    static List<Object> names(final Structure structure, final String portSelector) {
        final List<Object> names = new ArrayList<>();
        for (final Map<String, Object> port : structure.query(portSelector).join()) {
            names.add(nodeName(structure, port));
        }
        names.sort(Comparator.comparing(Object::toString));
        return names;
    }

    private static Map<String, Object> port(final Structure structure, final Object id) {
        return structure.snapshotObject((Long) id).join();
    }

    private static Object nodeName(final Structure structure, final Map<String, Object> port) {
        return structure.snapshotObject((Long) port.get("$node")).join().get("$name");
    }

    private Wires() {
    }
}
