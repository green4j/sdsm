package io.github.green4j.sdsm;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionException;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Nobody observes a connection. A pod's configuration says which queue it reads and which it
 * writes, and the two ends of one queue are seen apart, often out of order and sometimes with
 * a long wait between them. So each side declares an address instead, and the structure draws
 * the link when both are there.
 */
class AddressTest {
    private static final long NO_LINK = -1L;

    private final StructureRuntime runtime = StructureRuntime.create(1, 1, "address");
    private final Structure structure = runtime.newStructure();

    @AfterEach
    void tearDown() {
        runtime.close();
    }

    private static Throwable causeOf(final Executable call) {
        return assertThrows(CompletionException.class, call).getCause();
    }

    private long node(final String name) {
        return structure.submit(() -> structure.createNode(name, "pod")).join().id();
    }

    private long output(final long nodeId) {
        return structure.submit(() -> structure.addOutput(nodeId, "out", "tcp")).join().id();
    }

    private long input(final long nodeId) {
        return structure.submit(() -> structure.addInput(nodeId, "in", "tcp")).join().id();
    }

    private void provide(final long portId, final String address) {
        structure.run(() -> structure.provide(portId, address)).join();
    }

    private void require(final long portId, final String address) {
        structure.run(() -> structure.require(portId, address)).join();
    }

    private long[] linkIds() {
        return structure.matchedObjectIds("link").join();
    }

    private long linkBetween(final long fromOutputId, final long toInputId) {
        final long[] ids = linkIds();
        for (int i = 0; i < ids.length; i++) {
            final long[] ends = structure.linkEndpoints(ids[i]).join();
            if (ends[0] == fromOutputId && ends[2] == toInputId) {
                return ids[i];
            }
        }
        return NO_LINK;
    }

    /**
     * What the structure keeps is named apart from what it is told: a port's {@code $role} links
     * it, and a {@code role} of its own is the caller's, the same word and not the same key.
     */
    @Test
    void shouldKeepItsOwnKeysApartFromTheCallers() {
        final long consumer = input(node("process"));
        require(consumer, "mq:orders");
        Props.setText(structure, consumer, "role", "cursor");
        provide(output(node("ingest")), "mq:orders");

        assertEquals(1, linkIds().length);
        assertArrayEquals(new long[] {consumer},
                structure.matchedObjectIds("input[$role=require][role=cursor]").join());
        assertThrows(IllegalArgumentException.class, () -> structure.propertyKeys().idOf("$cursor"));
    }

    @ParameterizedTest(name = "provider first: {0}")
    @ValueSource(booleans = {true, false})
    void shouldLinkTheTwoSidesInWhicheverOrderTheyCome(final boolean providerFirst) {
        final long producer = output(node("ingest"));
        final long consumer = input(node("process"));

        if (providerFirst) {
            provide(producer, "mq:orders.eu");
        } else {
            require(consumer, "mq:orders.eu");
        }
        assertEquals(0, linkIds().length);
        if (providerFirst) {
            require(consumer, "mq:orders.eu");
        } else {
            provide(producer, "mq:orders.eu");
        }

        assertEquals(1, linkIds().length);
        assertNotEquals(NO_LINK, linkBetween(producer, consumer));
    }

    /**
     * A queue is a node of its own, because what goes in and what comes out are two rates and
     * a link carries one. Its two ports provide the same address, and the ends of the pipeline
     * attach to whichever of them faces them.
     */
    @Test
    void shouldJoinProducerAndConsumerThroughAMedium() {
        final long medium = node("orders");
        final long into = input(medium);
        final long outOf = output(medium);
        provide(into, "mq:orders.eu");
        provide(outOf, "mq:orders.eu");

        final long producer = output(node("ingest"));
        final long consumer = input(node("process"));
        require(producer, "mq:orders.eu");
        require(consumer, "mq:orders.eu");

        assertEquals(2, linkIds().length);
        assertNotEquals(NO_LINK, linkBetween(producer, into));
        assertNotEquals(NO_LINK, linkBetween(outOf, consumer));
    }

    @Test
    void shouldNotLinkTwoSidesThatBothLookForTheAddress() {
        final long left = output(node("ingest"));
        final long right = input(node("process"));

        require(left, "mq:orders.eu");
        require(right, "mq:orders.eu");

        assertEquals(0, linkIds().length);
    }

    @Test
    void shouldTakeTheLinkAwayWithTheNodeThatDeclaredIt() {
        final long ingest = node("ingest");
        final long producer = output(ingest);
        final long consumer = input(node("process"));
        provide(producer, "mq:orders.eu");
        require(consumer, "mq:orders.eu");

        structure.run(() -> structure.remove(ingest)).join();

        assertEquals(0, linkIds().length);
    }

    @Test
    void shouldRedrawTheLinkWhenAPortIsGivenAnotherAddress() {
        final long producer = output(node("ingest"));
        final long consumer = input(node("process"));
        provide(producer, "mq:orders.eu");
        require(consumer, "mq:orders.eu");

        require(consumer, "mq:totals.eu");
        assertEquals(0, linkIds().length);

        provide(producer, "mq:totals.eu");
        assertNotEquals(NO_LINK, linkBetween(producer, consumer));
    }

    private void require(final long portId, final List<String> addresses) {
        structure.run(() -> structure.require(portId, addresses)).join();
    }

    private long linkNamed(final String address) {
        final long[] ids = structure.matchedObjectIds("link[$name=\"" + address + "\"]").join();
        return ids.length == 1 ? ids[0] : NO_LINK;
    }

    /**
     * A gateway reads whichever stream of a store it is asked for: one input, meeting the output
     * of each stream, each link named by its own.
     */
    @Test
    void shouldMeetTheOutputOfEachAddressOneInputRequires() {
        final long store = node("broker");
        final long orders = structure.submit(() -> structure.addOutput(store, "orders", "mq")).join().id();
        final long payments = structure.submit(() -> structure.addOutput(store, "payments", "mq")).join().id();
        provide(orders, "mq:orders");
        provide(payments, "mq:payments");
        final long gateway = input(node("gateway"));

        require(gateway, List.of("mq:orders", "mq:payments", "mq:refunds"));

        assertEquals(2, linkIds().length);
        assertEquals(linkBetween(orders, gateway), linkNamed("mq:orders"));
        assertEquals(linkBetween(payments, gateway), linkNamed("mq:payments"));
        assertEquals(1, structure.matchedObjectIds("input[$address=\"mq:payments\"][$links=2]").join().length);

        final long refunds = structure.submit(() -> structure.addOutput(store, "refunds", "mq")).join().id();
        provide(refunds, "mq:refunds");
        assertNotEquals(NO_LINK, linkBetween(refunds, gateway));
    }

    /**
     * A selector compares each address of a port on its own: {@code address="x"} finds the port
     * that declares x among others, {@code address!="x"} the one that does not.
     */
    @Test
    void shouldSelectAPortByAnyOfItsAddresses() {
        final long both = input(node("gateway"));
        final long one = input(node("reader"));
        require(both, List.of("mq:orders", "mq:payments"));
        require(one, "mq:payments");

        assertArrayEquals(new long[] {both}, structure.matchedObjectIds("input[$address=\"mq:orders\"]").join());
        assertEquals(2, structure.matchedObjectIds("input[$address=\"mq:payments\"]").join().length);
        assertArrayEquals(new long[] {one}, structure.matchedObjectIds("input[$address!=\"mq:orders\"]").join());
        assertArrayEquals(new long[] {both}, structure.matchedObjectIds("input[$address~\"orders\"]").join());
        assertEquals(0, structure.matchedObjectIds("input[$address=\"mq:payments mq:orders\"]").join().length);
    }

    /**
     * An observation restates the whole set; the links of the addresses it still names stay as
     * they were, so a view sees only what came and went.
     */
    @Test
    void shouldRedrawOnlyTheLinksOfTheAddressesThatCameOrWent() {
        final long gateway = input(node("gateway"));
        final long[] outputs = new long[3];
        final String[] streams = {"mq:a", "mq:b", "mq:c"};
        for (int i = 0; i < streams.length; i++) {
            outputs[i] = output(node("writer-" + i));
            provide(outputs[i], streams[i]);
        }
        require(gateway, List.of("mq:a", "mq:b"));
        final long kept = linkNamed("mq:b");

        require(gateway, List.of("mq:c", "mq:b", "mq:b"));

        assertEquals(NO_LINK, linkNamed("mq:a"));
        assertEquals(kept, linkNamed("mq:b"));
        assertNotEquals(NO_LINK, linkBetween(outputs[2], gateway));

        require(gateway, List.of());
        assertEquals(0, linkIds().length);
        assertEquals(0, structure.matchedObjectIds("input[$role=require]").join().length);
    }

    /**
     * One output answers for several addresses, and each requirer meets it through its own.
     */
    @Test
    void shouldFeedSeveralInputsFromOneOutputThatProvidesTheirAddresses() {
        final long store = output(node("broker"));
        structure.run(() -> structure.provide(store, List.of("mq:a", "mq:b"))).join();
        final long readsA = input(node("reader-a"));
        final long readsB = input(node("reader-b"));
        require(readsA, "mq:a");
        require(readsB, "mq:b");

        assertNotEquals(NO_LINK, linkBetween(store, readsA));
        assertNotEquals(NO_LINK, linkBetween(store, readsB));
    }

    @Test
    void shouldRefuseToRemoveOrRewireALinkItDrewItself() {
        final long producer = output(node("ingest"));
        final long consumer = input(node("process"));
        provide(producer, "mq:orders.eu");
        require(consumer, "mq:orders.eu");
        final long drawn = linkBetween(producer, consumer);
        final long elsewhere = input(node("cross"));

        final Throwable removed = causeOf(() -> structure.run(() -> structure.remove(drawn)).join());
        final Throwable rewired =
                causeOf(() -> structure.run(() -> structure.retargetLinkTo(drawn, elsewhere)).join());

        assertTrue(removed instanceof IllegalArgumentException, String.valueOf(removed));
        assertTrue(rewired instanceof IllegalArgumentException, String.valueOf(rewired));
        assertEquals(1, linkIds().length);
        assertNotEquals(NO_LINK, linkBetween(producer, consumer));
    }

    /**
     * A subscriber hears of a drawn link the way it hears of any other. The declaration is a
     * property of a port and a view on links never sees it, so the link appearing is the only
     * word a client gets that the two sides have found each other.
     */
    @Test
    void shouldDeliverTheLinkItDrewLikeAnyOther() {
        final Recorder recorder = new Recorder();
        final View links = structure.createView("links", "link", null,
                DeliveryPolicy.onChange()).join();
        structure.subscribe(links.id(), recorder).join();

        final long producer = output(node("ingest"));
        final long consumer = input(node("process"));
        provide(producer, "mq:orders.eu");
        require(consumer, "mq:orders.eu");
        structure.flushAll().join();
        final long drawn = linkBetween(producer, consumer);

        // a link comes with its two ports
        assertEquals(List.of(drawn, producer, consumer), recorder.idsAfterSnapshot(ChangeKind.ADDED));

        structure.run(() -> structure.clearAddress(producer)).join();
        structure.flushAll().join();

        assertEquals(List.of(drawn, producer, consumer), recorder.idsAfterSnapshot(ChangeKind.REMOVED));
    }

    @Test
    void shouldRefuseAnAddressOnAnythingButAPort() {
        final long ingest = node("ingest");

        final Throwable cause = causeOf(
                () -> structure.run(() -> structure.provide(ingest, "mq:orders.eu")).join());

        assertTrue(cause instanceof IllegalArgumentException, String.valueOf(cause));
    }

    /**
     * A declaration is properties of the port it is on, and a requirer nobody answers is what a
     * monitor looks for first: a selector finds it.
     */
    @Test
    void shouldSayWhoIsWaitingForAnAddressNobodyProvides() {
        final long consumer = input(node("process"));
        require(consumer, "mq:orders.eu");
        final String waiting = "input[$role=require] & *[$links=0]";

        final Map<String, Object> properties = structure.snapshotObject(consumer).join();
        assertEquals("mq:orders.eu", properties.get("$address"));
        assertEquals("require", properties.get("$role"));
        assertEquals(0L, properties.get("$links"));
        assertEquals(1, structure.matchedObjectIds(waiting).join().length);
        assertEquals(1, structure.matchedObjectIds("input[$address=\"mq:orders.eu\"]").join().length);

        final long producer = output(node("ingest"));
        provide(producer, "mq:orders.eu");
        assertEquals(1L, structure.snapshotObject(consumer).join().get("$links"));
        assertEquals(0, structure.matchedObjectIds(waiting).join().length);

        structure.run(() -> structure.clearAddress(producer)).join();
        assertEquals(1, structure.matchedObjectIds(waiting).join().length);
    }

    /**
     * One input broker belongs to no colour, so both releases read from it, while each writes
     * to the copy of the output that carries its own colour in the address.
     */
    @Test
    void shouldHandOneSharedInputToBothColoursAndKeepTheirOutputsApart() {
        final long orders = output(node("orders"));
        provide(orders, "mq:orders.eu");

        final long aggrBlue = input(node("aggr-blue"));
        final long aggrGreen = input(node("aggr-green"));
        provide(aggrBlue, "blue:mq:totals.eu");
        provide(aggrGreen, "green:mq:totals.eu");

        final long blueNode = node("process-blue");
        final long greenNode = node("process-green");
        final long blueIn = input(blueNode);
        final long blueOut = output(blueNode);
        final long greenIn = input(greenNode);
        final long greenOut = output(greenNode);
        require(blueIn, "mq:orders.eu");
        require(greenIn, "mq:orders.eu");
        require(blueOut, "blue:mq:totals.eu");
        require(greenOut, "green:mq:totals.eu");

        assertEquals(4, linkIds().length);
        assertNotEquals(NO_LINK, linkBetween(orders, blueIn));
        assertNotEquals(NO_LINK, linkBetween(orders, greenIn));
        assertNotEquals(NO_LINK, linkBetween(blueOut, aggrBlue));
        assertNotEquals(NO_LINK, linkBetween(greenOut, aggrGreen));
        assertEquals(NO_LINK, linkBetween(blueOut, aggrGreen));
        assertEquals(NO_LINK, linkBetween(greenOut, aggrBlue));
    }
}
