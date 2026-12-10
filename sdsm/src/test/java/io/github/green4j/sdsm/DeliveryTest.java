package io.github.green4j.sdsm;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * SDSM runs no delivery threads of its own. Without an executor the structure's own thread calls
 * the subscribers; given one, that is where they run, and the model stops waiting on them.
 */
class DeliveryTest {
    private static final long TIMEOUT_SECONDS = 5L;

    private final StructureRuntime runtime = StructureRuntime.create(1, 1, "delivery");
    private final Structure structure = runtime.newStructure();
    private final ExecutorService deliveryThread = Executors.newSingleThreadExecutor(
            r -> new Thread(r, "delivery-thread"));

    @AfterEach
    void tearDown() {
        runtime.close();
        deliveryThread.shutdownNow();
    }

    private View allNodes() {
        return structure.createView("nodes", "node", null,
                DeliveryPolicy.onChange()).join();
    }

    @Test
    void shouldCallSubscribersOnTheGivenExecutor() throws InterruptedException {
        structure.withDeliveryExecutor(deliveryThread);
        final CountDownLatch delivered = new CountDownLatch(1);
        final String[] calledOn = new String[1];

        structure.subscribe(allNodes().id(), batch -> {
            calledOn[0] = Thread.currentThread().getName();
            delivered.countDown();
        }).join();
        structure.submit(() -> structure.createNode("Alpha", "pod")).join();

        assertTrue(delivered.await(TIMEOUT_SECONDS, TimeUnit.SECONDS), "nothing was delivered");
        assertEquals("delivery-thread", calledOn[0]);
    }

    /**
     * A delivery executor that runs only when told, so a test can hold delivery back as long as
     * it likes.
     */
    private static final class HeldBack implements Executor {
        private final Queue<Runnable> queued = new ConcurrentLinkedQueue<>();

        @Override
        public void execute(final Runnable task) {
            queued.add(task);
        }

        void release() {
            for (Runnable task = queued.poll(); task != null; task = queued.poll()) {
                task.run();
            }
        }
    }

    private void write(final Node node, final int key, final int times) {
        for (int i = 0; i < times; i++) {
            final long value = i;
            structure.run(() -> structure.setLong(node.id(), key, value)).join();
        }
    }

    /**
     * Keeps releasing what has been handed to the executor until the subscriber has seen the
     * value: what is owed may reach the executor from the structure's thread at any moment.
     *
     * @param delivery the executor held back
     * @param recorder the subscriber
     * @param objectId the object written
     * @param value    the value last written to its key {@code k}
     * @throws InterruptedException if interrupted while waiting
     */
    private static void releaseUntil(final HeldBack delivery,
                                     final Recorder recorder,
                                     final long objectId,
                                     final String value) throws InterruptedException {
        while (!value.equals(recorder.latestValueOf(objectId, "k"))) {
            delivery.release();
            Thread.sleep(1L);
        }
    }

    @Test
    @Timeout(5)
    void shouldKeepWhatAnExecutorFallingBehindCannotTakeYet() throws InterruptedException {
        final HeldBack delivery = new HeldBack();
        structure.withDeliveryExecutor(delivery);
        final int key = structure.propertyKeys().idOf("k");
        final Node alpha = structure.submit(() -> structure.createNode("Alpha", "pod")).join();
        final View view = allNodes();
        final Recorder recorder = new Recorder();
        structure.subscribe(view.id(), recorder).join();

        write(alpha, key, 100);
        structure.flushAll().join();
        structure.snapshotView(view.id(), recorder).join();
        releaseUntil(delivery, recorder, alpha.id(), "99");

        assertEquals("99", recorder.latestValueOf(alpha.id(), "k"),
                "the last value arrives once there is room, with nothing written after it");
        assertNull(recorder.failure());
    }

    @Test
    void shouldSendNothingToASubscriberThatHasLeft() {
        final HeldBack delivery = new HeldBack();
        structure.withDeliveryExecutor(delivery);
        final View view = allNodes();
        final Recorder leaving = new Recorder();
        structure.subscribe(view.id(), leaving).join().run();
        structure.flushAll().join();

        delivery.release();

        assertEquals(0, leaving.batches(), "its snapshot was on the way when it left");
    }

    @Test
    void shouldSendNothingOnceItsViewHasGone() {
        final HeldBack delivery = new HeldBack();
        structure.withDeliveryExecutor(delivery);
        final View view = allNodes();
        final Recorder recorder = new Recorder();
        structure.subscribe(view.id(), recorder).join();
        structure.removeView(view.id()).join();

        delivery.release();

        assertEquals(0, recorder.batches(), "nothing after being told the view has gone");
        assertTrue(recorder.failure() instanceof IllegalStateException, String.valueOf(recorder.failure()));
    }

    @Test
    void shouldRefuseToRemoveAViewThatIsNotThere() {
        final View view = allNodes();
        structure.removeView(view.id()).join();

        assertThrows(CompletionException.class, () -> structure.removeView(view.id()).join());
    }

    /**
     * Two subscriptions of one subscriber would be one delivery and two ways to end it.
     */
    @Test
    void shouldRefuseASubscriberTwice() {
        final View view = allNodes();
        final Recorder recorder = new Recorder();
        structure.subscribe(view.id(), recorder).join();

        assertThrows(CompletionException.class,
                () -> structure.subscribe(view.id(), recorder).join());
    }

    /**
     * Inside a task, letting go is done there and then, as anything else asked there is.
     */
    @Test
    void shouldTakeBackASubscriberInTheTaskThatLetItGo() {
        final View view = allNodes();
        final Recorder recorder = new Recorder();
        final Runnable leave = structure.subscribe(view.id(), recorder).join();

        structure.run(() -> {
            leave.run();
            structure.subscribe(view.id(), recorder).join();
        }).join();
    }

    @Test
    void shouldRefuseToSnapshotForNobody() {
        final View view = allNodes();

        assertThrows(IllegalArgumentException.class, () -> structure.snapshotView(view.id(), null));
    }

    /**
     * A view that goes tells its subscribers where it would have delivered to them, so a subscriber
     * is never called on two threads.
     */
    @Test
    void shouldTellOfAViewThatGoesOnTheGivenExecutor() throws Exception {
        structure.withDeliveryExecutor(deliveryThread);
        final View view = allNodes();
        final CompletableFuture<String> toldOn = new CompletableFuture<>();
        structure.subscribe(view.id(), new BatchSubscriber() {
            @Override
            public void onBatch(final StructureBatch batch) {
            }

            @Override
            public void onError(final Throwable reason) {
                toldOn.complete(Thread.currentThread().getName());
            }
        }).join();

        structure.removeView(view.id()).join();

        assertEquals("delivery-thread", toldOn.get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
    }

    /**
     * A subscriber that ends the view from inside its call ends it for the others too: none is
     * handed the batch after it has been told the view is gone.
     */
    @Test
    void shouldDeliverNothingAfterTheViewIsGoneFromInsideACall() {
        final View view = allNodes();
        final List<String> heard = new CopyOnWriteArrayList<>();
        structure.subscribe(view.id(), new Logged("a", heard) {
            @Override
            public void onBatch(final StructureBatch batch) {
                super.onBatch(batch);
                if (!batch.isInitialSnapshot()) {
                    structure.removeView(view.id());
                }
            }
        }).join();
        structure.subscribe(view.id(), new Logged("b", heard)).join();
        heard.clear();

        structure.submit(() -> structure.createNode("Alpha", "pod")).join();

        assertEquals(List.of("a batch", "a gone", "b gone"), heard);
    }

    @Test
    void shouldDeliverNothingToASubscriberLetGoFromInsideACall() {
        final View view = allNodes();
        final List<String> heard = new CopyOnWriteArrayList<>();
        final Runnable[] leaveB = new Runnable[1];
        structure.subscribe(view.id(), new Logged("a", heard) {
            @Override
            public void onBatch(final StructureBatch batch) {
                super.onBatch(batch);
                if (!batch.isInitialSnapshot()) {
                    leaveB[0].run();
                }
            }
        }).join();
        leaveB[0] = structure.subscribe(view.id(), new Logged("b", heard)).join();
        heard.clear();

        structure.submit(() -> structure.createNode("Alpha", "pod")).join();

        assertEquals(List.of("a batch"), heard);
    }

    /**
     * An executor shut down before the structure delivers nothing more, and the view's end is
     * told all the same.
     */
    @Test
    void shouldTellOfTheEndThoughTheExecutorIsGone() {
        final ExecutorService gone = Executors.newSingleThreadExecutor();
        gone.shutdown();
        structure.withDeliveryExecutor(gone);
        final List<String> heard = new CopyOnWriteArrayList<>();
        structure.subscribe(allNodes().id(), new Logged("a", heard)).join();
        structure.submit(() -> structure.createNode("Alpha", "pod")).join();

        structure.close();

        Await.until(() -> heard.contains("a gone"));
    }

    /**
     * A subscriber let go for failing hears nothing more, though the view goes while its last
     * failing call is under way.
     */
    @Test
    void shouldNotTellAnEvictedSubscriberThatTheViewIsGone() throws Exception {
        structure.withDeliveryExecutor(deliveryThread);
        final View view = allNodes();
        final List<String> heard = new CopyOnWriteArrayList<>();
        final CountDownLatch lastCall = new CountDownLatch(1);
        final CountDownLatch removed = new CountDownLatch(1);
        structure.subscribe(view.id(), new Logged("a", heard) {
            private int calls;

            @Override
            public void onBatch(final StructureBatch batch) {
                if (++calls == 3) {
                    lastCall.countDown();
                    awaitQuietly(removed);
                }
                throw new IllegalStateException("broken");
            }
        }).join();
        for (int i = 0; i < 3; i++) {
            final String name = "pod-" + i;
            structure.submit(() -> structure.createNode(name, "pod")).join();
        }
        assertTrue(lastCall.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));

        structure.removeView(view.id()).join();
        removed.countDown();

        Await.until(() -> heard.stream().anyMatch(line -> line.contains("evicted")));
        deliveryThread.submit(() -> { }).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        assertEquals("a evicted", heard.get(heard.size() - 1), heard.toString());
    }

    /**
     * An executor that refused for a while is offered what it refused again once a drain comes
     * round, however much piled up meanwhile.
     */
    @Test
    void shouldDeliverWhatAnExecutorRefusedOnceItTakesWorkAgain() {
        final AtomicBoolean refusing = new AtomicBoolean(true);
        structure.withDeliveryExecutor(refusingWhile(refusing));
        final AtomicInteger added = new AtomicInteger();
        structure.subscribe(allNodes().id(), batch -> {
            final ChangeCursor cursor = batch.cursor();
            while (cursor.next()) {
                if (cursor.changeKind() == ChangeKind.ADDED) {
                    added.incrementAndGet();
                }
            }
        }).join();
        for (int i = 0; i < 100; i++) {
            final String name = "pod-" + i;
            structure.submit(() -> structure.createNode(name, "pod")).join();
        }

        refusing.set(false);
        structure.flushAll().join();

        Await.until(() -> added.get() == 100);
    }

    @Test
    void shouldOfferAgainWhatAnExecutorRefusedThoughNothingChangesSince() {
        final AtomicBoolean refusing = new AtomicBoolean(true);
        structure.withDeliveryExecutor(refusingWhile(refusing));
        final List<String> heard = new CopyOnWriteArrayList<>();
        structure.subscribe(allNodes().id(), new Logged("a", heard)).join();

        refusing.set(false);
        structure.flushAll().join();

        Await.until(() -> heard.contains("a batch"));
    }

    private Executor refusingWhile(final AtomicBoolean refusing) {
        return task -> {
            if (refusing.get()) {
                throw new RejectedExecutionException("saturated");
            }
            deliveryThread.execute(task);
        };
    }

    /**
     * A snapshot asked for once is owed whatever the one who asked does after.
     */
    @Test
    void shouldSendASnapshotAskedForBeforeSubscribingAndLeaving() {
        final View view = allNodes();
        final List<String> heard = new CopyOnWriteArrayList<>();
        final Logged once = new Logged("a", heard);

        structure.run(() -> {
            structure.snapshotView(view.id(), once);
            structure.subscribe(view.id(), once).join().run();
        }).join();

        assertEquals(List.of("a batch"), heard);
    }

    /**
     * A view redefined is one snapshot to everyone, a subscriber that has just come included.
     */
    @Test
    void shouldSnapshotOnceForASubscriberOfAViewRedefinedMeanwhile() {
        final View view = allNodes();
        final List<String> heard = new CopyOnWriteArrayList<>();

        structure.run(() -> {
            structure.subscribe(view.id(), new Logged("a", heard));
            structure.setViewSelector(view.id(), "node[$type=pod]");
        }).join();

        assertEquals(List.of("a batch"), heard);
    }

    /**
     * Whoever a snapshot to all brings in is owed a snapshot of its own.
     */
    @Test
    void shouldSnapshotForASubscriberAttachedFromInsideTheSnapshotToAll() {
        final View view = allNodes();
        final List<String> heard = new CopyOnWriteArrayList<>();
        final Logged late = new Logged("late", heard);
        structure.subscribe(view.id(), new Logged("first", heard) {
            private int snapshots;

            @Override
            public void onBatch(final StructureBatch batch) {
                super.onBatch(batch);
                if (batch.isInitialSnapshot() && ++snapshots == 2) {
                    structure.subscribe(view.id(), late).join();
                }
            }
        }).join();

        structure.setViewSelector(view.id(), "node[$type=pod]").join();
        structure.submit(() -> structure.createNode("pod-0", "pod")).join();

        assertEquals(2, heard.stream().filter("late batch"::equals).count(), heard.toString());
    }

    /**
     * A subscriber let go for failing is not sent the snapshot it was owed.
     */
    @Test
    void shouldNotSnapshotForASubscriberEvictedBeforeItsSnapshot() {
        final View view = allNodes();
        final List<String> heard = new CopyOnWriteArrayList<>();
        final BatchSubscriber failing = new Logged("a", heard) {
            @Override
            public void onBatch(final StructureBatch batch) {
                super.onBatch(batch);
                throw new IllegalStateException("broken");
            }
        };
        structure.subscribe(view.id(), failing).join();
        structure.submit(() -> structure.createNode("pod-0", "pod")).join();

        structure.run(() -> {
            structure.createNode("pod-2", "pod");
            structure.snapshotView(view.id(), failing);
        }).join();

        assertEquals("a evicted", heard.get(heard.size() - 1), heard.toString());
    }

    /**
     * A subscriber that leaves before it is told the view has gone is not told.
     */
    @Test
    void shouldNotTellOfTheEndASubscriberThatHasLeft() throws Exception {
        structure.withDeliveryExecutor(deliveryThread);
        final View view = allNodes();
        final List<String> heard = new CopyOnWriteArrayList<>();
        final Runnable leave = structure.subscribe(view.id(), new Logged("a", heard)).join();
        deliveryThread.submit(() -> { }).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        heard.clear();
        final CountDownLatch busy = new CountDownLatch(1);
        deliveryThread.execute(() -> awaitQuietly(busy));

        structure.removeView(view.id()).join();
        leave.run();
        busy.countDown();

        deliveryThread.submit(() -> { }).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        assertEquals(List.of(), heard);
    }

    /**
     * Leaving takes no lock a subscriber's call holds: a subscriber waiting, in being told the
     * view has gone, on whoever is leaving does not wait for ever.
     */
    @Test
    void shouldLeaveWhileTheEndIsBeingTold() throws Exception {
        final View view = allNodes();
        final ReentrantLock session = new ReentrantLock();
        final CountDownLatch told = new CountDownLatch(1);
        final Runnable leave = structure.subscribe(view.id(), new BatchSubscriber() {
            @Override
            public void onBatch(final StructureBatch batch) {
            }

            @Override
            public void onError(final Throwable reason) {
                told.countDown();
                session.lock();
                session.unlock();
            }
        }).join();

        session.lock();
        try {
            structure.removeView(view.id());
            assertTrue(told.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            CompletableFuture.runAsync(leave).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } finally {
            session.unlock();
        }
    }

    /**
     * One that leaves from inside its call and then fails is not told of its failure.
     */
    @Test
    void shouldNotTellASubscriberThatLeftFromInsideItsCallThatItFailed() {
        final View view = allNodes();
        final List<String> heard = new CopyOnWriteArrayList<>();
        final Runnable[] leave = new Runnable[1];
        leave[0] = structure.subscribe(view.id(), new Logged("a", heard) {
            @Override
            public void onBatch(final StructureBatch batch) {
                super.onBatch(batch);
                if (!batch.isInitialSnapshot()) {
                    leave[0].run();
                    throw new IllegalStateException("broken");
                }
            }
        }).join();

        structure.submit(() -> structure.createNode("Alpha", "pod")).join();

        assertEquals(List.of("a batch", "a batch"), heard);
    }

    /**
     * A view being removed is already gone for what its subscribers do on being told: removing it
     * again or subscribing to it is refused, and the removal that told them completes.
     */
    @Test
    void shouldFindNoViewFromInsideTheTellingThatItWasRemoved() {
        final View view = allNodes();
        final List<Class<?>> refused = new CopyOnWriteArrayList<>();
        structure.subscribe(view.id(), new BatchSubscriber() {
            @Override
            public void onBatch(final StructureBatch batch) {
            }

            @Override
            public void onError(final Throwable reason) {
                refused.add(refusal(structure.removeView(view.id())));
                refused.add(refusal(structure.subscribe(view.id(), new Logged("b", new CopyOnWriteArrayList<>()))));
            }
        }).join();

        structure.removeView(view.id()).join();

        assertEquals(List.of(NoSuchElementException.class, NoSuchElementException.class), refused);
    }

    /**
     * A snapshot on its way to a subscription that has left is not sent, though the same
     * subscriber has come back and is owed one of its own.
     */
    @Test
    void shouldNotSendASubscriptionThatLeftTheSnapshotOnItsWayToIt() {
        final HeldBack delivery = new HeldBack();
        structure.withDeliveryExecutor(delivery);
        final View view = allNodes();
        final List<String> heard = new CopyOnWriteArrayList<>();
        final Logged subscriber = new Logged("a", heard);
        structure.subscribe(view.id(), subscriber).join().run();
        structure.subscribe(view.id(), subscriber).join();

        delivery.release();

        assertEquals(List.of("a batch"), heard);
    }

    /**
     * A subscriber that attaches while a snapshot to every subscriber is on its way is sent its
     * own, and not that one as well.
     */
    @Test
    void shouldSnapshotOnceForASubscriberAttachedWhileOneToAllIsOnItsWay() {
        final HeldBack delivery = new HeldBack();
        structure.withDeliveryExecutor(delivery);
        final View view = allNodes();
        structure.subscribe(view.id(), new Logged("a", new CopyOnWriteArrayList<>())).join();
        delivery.release();
        final List<String> heard = new CopyOnWriteArrayList<>();
        structure.setViewSelector(view.id(), "node[$type=pod]").join();
        structure.subscribe(view.id(), new Logged("b", heard)).join();

        delivery.release();

        assertEquals(List.of("b batch"), heard);
    }

    /**
     * A snapshot sent to one subscriber is a call like any other: one that leaves from inside it
     * and fails is not told so, and one that keeps failing in it is let go.
     */
    @Test
    void shouldTreatACallWithASnapshotForOneLikeAnyOther() {
        final View view = allNodes();
        final List<String> heard = new CopyOnWriteArrayList<>();
        final Runnable[] leave = new Runnable[1];
        final AtomicBoolean leaving = new AtomicBoolean();
        final BatchSubscriber failing = new Logged("a", heard) {
            @Override
            public void onBatch(final StructureBatch batch) {
                super.onBatch(batch);
                if (leaving.get()) {
                    leave[0].run();
                }
                throw new IllegalStateException("broken");
            }
        };
        leave[0] = structure.subscribe(view.id(), failing).join();
        structure.snapshotView(view.id(), failing).join();
        structure.snapshotView(view.id(), failing).join();
        assertEquals(List.of("a batch", "a failed", "a batch", "a failed", "a batch", "a evicted"), heard);

        leave[0] = structure.subscribe(view.id(), failing).join();
        heard.clear();
        leaving.set(true);
        structure.snapshotView(view.id(), failing).join();

        assertEquals(List.of("a batch"), heard);
    }

    /**
     * Delivered on the structure's thread, a subscriber that changes the view from inside its
     * call does so after the snapshot behind it is built: the change comes once, as a delta.
     */
    @Test
    void shouldNotRepeatInADeltaWhatASnapshotAfterItHolds() {
        final View view = allNodes();
        final AtomicBoolean changed = new AtomicBoolean();
        structure.subscribe(view.id(), new BatchSubscriber() {
            @Override
            public void onBatch(final StructureBatch batch) {
                if (!batch.isInitialSnapshot() && changed.compareAndSet(false, true)) {
                    structure.run(() -> structure.createNode("Beta", "pod")).join();
                }
            }
        }).join();
        final List<String> heard = new CopyOnWriteArrayList<>();

        structure.run(() -> {
            structure.createNode("Alpha", "pod");
            structure.subscribe(view.id(), new Logged("b", heard) {
                @Override
                public void onBatch(final StructureBatch batch) {
                    heard.add(batch.isInitialSnapshot() ? "snapshot " + batch.size() : "delta " + batch.size());
                }
            });
        }).join();

        assertEquals(List.of("snapshot 4", "delta 4"), heard, "Alpha, then Beta");
    }

    /**
     * A subscriber that answers every delta with a change is held to the view's interval, and
     * one owed a snapshot meanwhile gets it rather than waiting on the answers for ever.
     */
    @Test
    void shouldSnapshotThoughASubscriberAnswersEveryDeltaWithAChange() throws Exception {
        final View view = structure.createView("nodes", "node", null,
                DeliveryPolicy.minInterval(Duration.ofMillis(50L))).join();
        final Node node = structure.submit(() -> structure.createNode("Alpha", "pod")).join();
        final int key = structure.propertyKeys().idOf("ticks");
        final AtomicBoolean ticking = new AtomicBoolean(true);
        structure.subscribe(view.id(), batch -> {
            if (!batch.isInitialSnapshot() && ticking.get()) {
                structure.run(() -> structure.setLong(node.id(), key, System.nanoTime())).join();
            }
        }).join();
        structure.run(() -> structure.setLong(node.id(), key, 0L)).join();
        try {
            structure.subscribe(view.id(), new Logged("b", new CopyOnWriteArrayList<>()))
                    .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } finally {
            ticking.set(false);
        }
    }

    /**
     * Snapshots owed in one pass are one statement, built once for all of them; one asked for
     * twice goes once.
     */
    @Test
    void shouldBuildOneSnapshotForEveryoneOwedOneInAPass() {
        final View view = allNodes();
        structure.submit(() -> structure.createNode("Alpha", "pod")).join();
        final List<StructureBatch> heard = new CopyOnWriteArrayList<>();
        final BatchSubscriber a = heard::add;
        final BatchSubscriber b = heard::add;
        structure.subscribe(view.id(), a).join();
        structure.subscribe(view.id(), b).join();
        heard.clear();

        structure.run(() -> {
            structure.snapshotView(view.id(), a);
            structure.snapshotView(view.id(), b);
            structure.snapshotView(view.id(), a);
            structure.snapshotView(view.id(), batch -> heard.add(batch));
        }).join();

        assertEquals(3, heard.size());
        assertTrue(heard.stream().allMatch(batch -> batch == heard.get(0)), "built once");
    }

    /**
     * One that asks for a snapshot and attaches in the pass every subscriber is owed one is sent
     * that one, once.
     */
    @Test
    void shouldSendTheSnapshotToAllOnceToOneThatAskedAndAttachedInThePass() {
        final View view = allNodes();
        final List<String> heard = new CopyOnWriteArrayList<>();
        final Logged late = new Logged("late", heard);

        structure.run(() -> {
            structure.snapshotView(view.id(), late);
            structure.subscribe(view.id(), late);
            structure.setViewSelector(view.id(), "node[$type=pod]");
        }).join();

        assertEquals(List.of("late batch"), heard);
    }

    private static Class<?> refusal(final CompletableFuture<?> call) {
        try {
            call.join();
            return null;
        } catch (final CompletionException refused) {
            return refused.getCause().getClass();
        }
    }

    /**
     * A way out takes away the subscription it was handed with, not one the same subscriber
     * took since.
     */
    @Test
    void shouldLeaveOnlyTheSubscriptionTheWayOutCameWith() {
        final View view = allNodes();
        final List<String> heard = new CopyOnWriteArrayList<>();
        final Logged subscriber = new Logged("a", heard);
        final Runnable first = structure.subscribe(view.id(), subscriber).join();
        first.run();
        structure.subscribe(view.id(), subscriber).join();
        heard.clear();

        first.run();
        structure.submit(() -> structure.createNode("Alpha", "pod")).join();

        assertEquals(List.of("a batch"), heard);
    }

    private static void awaitQuietly(final CountDownLatch latch) {
        try {
            latch.await(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static class Logged implements BatchSubscriber {
        private final String name;
        private final List<String> heard;

        Logged(final String name, final List<String> heard) {
            this.name = name;
            this.heard = heard;
        }

        @Override
        public void onBatch(final StructureBatch batch) {
            heard.add(name + " batch");
        }

        @Override
        public void onError(final Throwable reason) {
            final String message = reason.getMessage();
            heard.add(name + (message.contains("evicted") ? " evicted"
                    : message.equals("broken") ? " failed" : " gone"));
        }
    }

    @Test
    void shouldGiveALateSubscriberItsSnapshotBeforeAnyDelta() {
        final HeldBack delivery = new HeldBack();
        structure.withDeliveryExecutor(delivery);
        final View view = allNodes();
        final Recorder early = new Recorder();
        final Recorder late = new Recorder();
        structure.subscribe(view.id(), early).join();
        structure.submit(() -> structure.createNode("Alpha", "pod")).join();
        structure.subscribe(view.id(), late).join();
        structure.submit(() -> structure.createNode("Beta", "pod")).join();

        delivery.release();

        assertEquals(List.of("S0", "D1", "D2"), early.sequence());
        assertEquals(List.of("S1", "D2"), late.sequence(),
                "a snapshot states everything up to the delta it is numbered as");
    }

    @Test
    void shouldRestateAViewToOneSubscriberWithoutAGapForAnother() {
        final View view = allNodes();
        final Recorder asking = new Recorder();
        final Recorder other = new Recorder();
        structure.subscribe(view.id(), asking).join();
        structure.subscribe(view.id(), other).join();

        final Node alpha = structure.submit(() -> structure.createNode("Alpha", "pod")).join();
        structure.snapshotView(view.id(), asking).join();
        structure.submit(() -> structure.createNode("Beta", "pod")).join();

        assertEquals(List.of("S0", "D1", "S1", "D2"), asking.sequence());
        assertEquals(List.of(alpha.id()), asking.idsInSnapshot(ChangeKind.ADDED),
                "the view restated as it is now");
        assertEquals(List.of("S0", "D1", "D2"), other.sequence(),
                "a snapshot for one subscriber is no gap for another");
    }

    @Test
    void shouldFinishABatchBeforeTheOneASubscriberWrote() {
        final int key = structure.propertyKeys().idOf("k");
        final Node alpha = structure.submit(() -> structure.createNode("Alpha", "pod")).join();
        final View view = allNodes();
        final BatchSubscriber writing = batch -> {
            if (!batch.isInitialSnapshot() && batch.batchSequenceNumber() == 1L) {
                structure.run(() -> structure.setLong(alpha.id(), key, 2L));
            }
        };
        final Recorder other = new Recorder();
        structure.subscribe(view.id(), writing).join();
        structure.subscribe(view.id(), other).join();

        structure.run(() -> structure.setLong(alpha.id(), key, 1L)).join();

        assertEquals(List.of("S0", "D1", "D2"), other.sequence());
    }

    /**
     * A subscriber called on the structure's thread is not inside a task: a write it makes
     * straight away would reach nobody until some later task ended, so it is refused.
     */
    @Test
    void shouldRefuseAWriteOutsideATask() {
        final int key = structure.propertyKeys().idOf("k");
        final Node alpha = structure.submit(() -> structure.createNode("Alpha", "pod")).join();
        final View view = allNodes();
        final Queue<Throwable> refused = new ConcurrentLinkedQueue<>();
        final BatchSubscriber writing = new BatchSubscriber() {
            @Override
            public void onBatch(final StructureBatch batch) {
                if (!batch.isInitialSnapshot()) {
                    structure.setLong(alpha.id(), key, 2L);
                }
            }

            @Override
            public void onError(final Throwable failure) {
                refused.add(failure);
            }
        };
        structure.subscribe(view.id(), writing).join();

        structure.run(() -> structure.setLong(alpha.id(), key, 1L)).join();

        assertTrue(refused.peek() instanceof IllegalStateException, "the write was taken: " + refused);
        assertEquals(1L, structure.snapshotObject(alpha.id()).join().get("k"));
    }

    @Test
    void shouldHoldWhatIsOwedInTheRestatement() {
        final View view = structure.createView("nodes", "node", null,
                DeliveryPolicy.minInterval(Duration.ofMinutes(1L))).join();
        final Recorder recorder = new Recorder();
        structure.subscribe(view.id(), recorder).join();
        structure.submit(() -> structure.createNode("Alpha", "pod")).join();

        structure.snapshotView(view.id(), recorder).join();
        structure.flushAll().join();

        assertEquals(List.of("S0", "S1"), recorder.sequence(),
                "what it was owed is in the snapshot, whichever thread delivers");
    }

    @Test
    void shouldKeepWhatIsOwedWhenASelectorIsRefused() {
        final int key = structure.propertyKeys().idOf("k");
        final Node alpha = structure.submit(() -> structure.createNode("Alpha", "pod")).join();
        final View view = structure.createView("nodes", "node", null,
                DeliveryPolicy.minInterval(Duration.ofMinutes(1L))).join();
        final Recorder recorder = new Recorder();
        structure.subscribe(view.id(), recorder).join();
        structure.run(() -> structure.setLong(alpha.id(), key, 7L)).join();

        assertThrows(CompletionException.class,
                () -> structure.setViewSelector(view.id(), "node[").join());
        structure.flushAll().join();

        assertEquals("7", recorder.latestValueOf(alpha.id(), "k"));
    }

    /**
     * A runtime closing under a task takes no more timers: a change the task makes to a view
     * with an interval is not held for one, and the view is told it is gone like any other.
     */
    @Test
    void shouldTellAViewWithAnIntervalOfTheEndWhenTheRuntimeClosesUnderATask() throws Exception {
        final View view = structure.createView("nodes", "node", null,
                DeliveryPolicy.minInterval(Duration.ofMinutes(1L))).join();
        final CompletableFuture<Throwable> told = new CompletableFuture<>();
        structure.subscribe(view.id(), new BatchSubscriber() {
            @Override
            public void onBatch(final StructureBatch batch) {
            }

            @Override
            public void onError(final Throwable reason) {
                told.complete(reason);
            }
        }).join();
        final Thread closer = new Thread(runtime::close, "closer");

        structure.run(() -> {
            closer.start();
            // the runtime has shut every thread down once it waits for them to finish
            while (closer.getState() != Thread.State.TIMED_WAITING) {
                Thread.onSpinWait();
            }
            structure.createNode("Alpha", "pod");
        });

        assertTrue(told.get(TIMEOUT_SECONDS, TimeUnit.SECONDS) instanceof RejectedExecutionException);
        closer.join();
    }
}
