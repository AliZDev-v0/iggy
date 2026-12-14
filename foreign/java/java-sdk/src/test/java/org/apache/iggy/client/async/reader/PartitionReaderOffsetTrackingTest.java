/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iggy.client.async.reader;

import org.apache.iggy.client.async.reader.FakeTransport.Read;
import org.apache.iggy.client.async.reader.FakeTransport.Store;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyOperationException;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.exception.IggyValidationException;
import org.apache.iggy.message.AutoCommit;
import org.apache.iggy.message.CommitAfter;
import org.apache.iggy.message.CommitEvery;
import org.apache.iggy.message.CommitPolicy;
import org.apache.iggy.message.PolledMessages;
import org.apache.iggy.message.PollingKind;
import org.apache.iggy.message.PollingStrategy;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.AbstractList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.apache.iggy.client.async.reader.FakeTransport.TIMEOUT;
import static org.apache.iggy.client.async.reader.FakeTransport.section;
import static org.apache.iggy.client.async.reader.PartitionReaderStoredOffsetTest.await;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.MANUAL;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.ON_READ;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.next;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.offsets;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.standalone;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The raw store of an offset, and the last consumed and stored offset that the reader reports per partition. */
class PartitionReaderOffsetTrackingTest {

    @Test
    void shouldReportTheEndOfEachBatchHandedOverAsConsumedAndEachCommitAsStoredUnderManual() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, MANUAL, 1L);
        try {
            assertThat(reader.lastConsumedOffset(1L).join()).isEmpty();
            assertThat(reader.lastStoredOffset(1L)).isEmpty();
            transport.nextRead().answer(section(1, 3, 4));

            PolledMessages batch = next(reader);
            awaitConsumed(reader, 1L, 4);
            assertThat(reader.lastStoredOffset(1L))
                    .as("a read under Manual stores nothing")
                    .isEmpty();

            reader.commit(batch.checkpointAt(0).orElseThrow()).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.valueOf(3));
            assertThat(reader.lastConsumedOffset(1L).join()).contains(BigInteger.valueOf(4));
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    /** A raw store sends also below the last commit, and the commit after it sends again instead of skipping. */
    @Test
    void shouldStoreARawOffsetBelowTheLastCommitAndLetTheSameCommitStoreAgain() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, MANUAL, 1L);
        try {
            transport.nextRead().answer(section(1, 3, 4));
            PolledMessages batch = next(reader);
            reader.commit(batch.checkpointAt(1).orElseThrow()).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            reader.storeOffset(1L, BigInteger.ONE).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.ONE);
            assertThat(reader.lastConsumedOffset(1L).join()).contains(BigInteger.valueOf(4));
            assertThat(transport.written).last().isEqualTo(FakeTransport.CONTEXT);

            reader.commit(batch.checkpointAt(1).orElseThrow()).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(transport.stores).containsExactly(new Store(1, 4), new Store(1, 1), new Store(1, 4));
            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.valueOf(4));
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    /** A commit right after a raw store sends while the raw store waits for its reply. */
    @Test
    void shouldSendTheSameCommitAgainWhileARawStoreWaitsForItsReply() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, MANUAL, 1L);
        try {
            transport.nextRead().answer(section(1, 3, 4));
            PolledMessages batch = next(reader);
            reader.commit(batch.checkpointAt(1).orElseThrow()).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            CompletableFuture<Void> reply = new CompletableFuture<>();
            transport.storeReply = reply;

            CompletableFuture<Void> raw = reader.storeOffset(1L, BigInteger.ONE);
            CompletableFuture<Void> commit = reader.commit(batch.checkpointAt(1).orElseThrow());
            await(() -> transport.sent.size() == 3);
            reply.complete(null);
            raw.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            commit.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(transport.sent).containsExactly(new Store(1, 4), new Store(1, 1), new Store(1, 4));
        } finally {
            transport.storeReply = CompletableFuture.completedFuture(null);
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    /** A commit sent before a raw store, whose reply comes after it, does not make the next commit skip. */
    @Test
    void shouldSendACommitAfterARawStoreThatOvertookAnEarlierCommit() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, MANUAL, 1L);
        try {
            transport.nextRead().answer(section(1, 3, 4));
            PolledMessages batch = next(reader);
            CompletableFuture<Void> reply = new CompletableFuture<>();
            transport.storeReply = reply;
            CompletableFuture<Void> first = reader.commit(batch.checkpointAt(1).orElseThrow());
            CompletableFuture<Void> raw = reader.storeOffset(1L, BigInteger.ONE);
            await(() -> transport.sent.size() == 2);
            transport.storeReply = CompletableFuture.completedFuture(null);
            reply.complete(null);
            first.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            raw.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            reader.commit(batch.checkpointAt(1).orElseThrow()).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(transport.sent).containsExactly(new Store(1, 4), new Store(1, 1), new Store(1, 4));
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    /** The close of an Auto reader stores the counted position again while a raw store waits for its reply. */
    @Test
    void shouldStoreTheCountedPositionOnCloseWhileARawStoreWaitsForItsReplyUnderAuto() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        AutoCommit eachBatch = new AutoCommit(Optional.empty(), Optional.of(CommitEvery.batch()), CommitAfter.DELIVERY);
        PartitionReader reader = standalone(transport, MANUAL.withCommit(CommitPolicy.auto(eachBatch)), 1L);
        transport.nextRead().answer(section(1, 0, 1));
        next(reader);
        await(() -> !transport.stores.isEmpty());
        CompletableFuture<Void> reply = new CompletableFuture<>();
        transport.storeReply = reply;

        CompletableFuture<Void> raw = reader.storeOffset(1L, BigInteger.ZERO);
        await(() -> transport.sent.size() == 2);
        CompletableFuture<Void> closed = reader.closeAsync();
        await(() -> transport.sent.size() == 3);
        reply.complete(null);
        raw.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        closed.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(transport.sent).containsExactly(new Store(1, 1), new Store(1, 0), new Store(1, 1));
    }

    @Test
    void shouldStoreTheCountedPositionAgainOnCloseAfterARawStoreUnderAuto() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        AutoCommit eachBatch = new AutoCommit(Optional.empty(), Optional.of(CommitEvery.batch()), CommitAfter.DELIVERY);
        PartitionReader reader = standalone(transport, MANUAL.withCommit(CommitPolicy.auto(eachBatch)), 1L);
        transport.nextRead().answer(section(1, 0, 1));
        next(reader);
        await(() -> !transport.stores.isEmpty());

        reader.storeOffset(1L, BigInteger.ZERO).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.ZERO);

        reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(transport.stores).containsExactly(new Store(1, 1), new Store(1, 0), new Store(1, 1));
        assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.ONE);
    }

    @Test
    void shouldRefuseARawStoreOfAPartitionThatItDoesNotRead() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, MANUAL, 1L);
        try {
            assertThatThrownBy(
                            () -> reader.storeOffset(2L, BigInteger.ONE).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                    .hasCauseInstanceOf(IggyValidationException.class)
                    .satisfies(error -> assertThat(((IggyValidationException) error.getCause()).getErrorCode())
                            .isEqualTo(IggyErrorCode.INVALID_COMMAND));

            assertThat(transport.sent).isEmpty();
            assertThat(reader.lastStoredOffset(2L)).isEmpty();
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    @Test
    void shouldKeepTheLastStoredOffsetWhenTheServerRefusesARawStore() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        transport.ends.put(1L, 4L);
        PartitionReader reader = standalone(transport, MANUAL, 1L);
        try {
            reader.storeOffset(1L, BigInteger.TWO).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThatThrownBy(
                            () -> reader.storeOffset(1L, BigInteger.TEN).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                    .hasCauseInstanceOf(IggyServerException.class);

            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.TWO);
            assertThat(transport.offsets).isEqualTo(Map.of(1L, 2L));
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    /** A raw store whose outcome stays unknown fails, and the reader releases it, so a retry stores. */
    @Test
    void shouldReleaseARawStoreWithAnUnknownOutcomeSoARetryStores() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, MANUAL, 1L);
        try {
            transport.storeFailures.add(new IggyOperationException(IggyErrorCode.OPERATION_UNCERTAIN, 42));

            assertThatThrownBy(
                            () -> reader.storeOffset(1L, BigInteger.ONE).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                    .hasCauseInstanceOf(IggyOperationException.class);
            assertThat(transport.abandoned).containsExactly(42L);
            assertThat(reader.lastStoredOffset(1L)).isEmpty();

            reader.storeOffset(1L, BigInteger.ONE).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(transport.stores).containsExactly(new Store(1, 1));
            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.ONE);
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    /** Under OnRead the next read follows the stored offset, so it reads again after a raw store below the last read. */
    @Test
    void shouldReadAgainAfterARawStoreBelowTheLastReadUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, ON_READ, 1L);
        try {
            CompletableFuture<PolledMessages> first = reader.next();
            transport.nextRead().answer(section(1, 0, 1, 2));
            first.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            awaitConsumed(reader, 1L, 2);
            assertThat(reader.lastStoredOffset(1L))
                    .as("the read stored its end")
                    .contains(BigInteger.TWO);

            reader.storeOffset(1L, BigInteger.ZERO).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(transport.offsets).isEqualTo(Map.of(1L, 0L));
            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.ZERO);
            assertThat(reader.lastConsumedOffset(1L).join())
                    .as("a raw store under OnRead is a seek, so the stored offset counts as consumed")
                    .contains(BigInteger.ZERO);

            CompletableFuture<PolledMessages> second = reader.next();
            Read read = transport.nextRead();
            assertThat(read.targets().get(1L).kind()).isEqualTo(PollingKind.Next);
            read.answer(section(1, 1, 2));

            assertThat(offsets(second.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)))
                    .containsExactly(1L, 2L);
            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.TWO);
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    /**
     * Under OnRead a batch reaches the user only after the reader recorded the offset that its read stored, also when
     * the thread that completes the read is slow to record it.
     */
    @Test
    void shouldRecordTheEndOfAReadBeforeItHandsTheBatchOverUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, ON_READ, 1L);
        try {
            CountDownLatch handedOver = new CountDownLatch(1);
            CompletableFuture<Optional<BigInteger>> storedAtHandOver = reader.next()
                    .thenApply(batch -> {
                        Optional<BigInteger> stored = reader.lastStoredOffset(1L);
                        handedOver.countDown();
                        return stored;
                    });
            Read read = transport.nextRead();

            read.reply().complete(new SlowOnThread<>(List.of(section(1, 3, 4)), Thread.currentThread(), handedOver));

            assertThat(storedAtHandOver.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                    .contains(BigInteger.valueOf(4));
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    /** Under OnRead a seek stores the offset before its target, and a seek to offset 0 deletes the stored offset. */
    @Test
    void shouldTakeTheOffsetBeforeASeekTargetAsConsumedAndStoredAndForgetBothAtOffsetZeroUnderOnRead()
            throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, ON_READ, 1L);
        try {
            CompletableFuture<PolledMessages> polled = reader.next();
            transport.nextRead().answer(section(1, 0, 1, 2, 3, 4));
            polled.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            awaitConsumed(reader, 1L, 4);

            reader.seek(1L, PollingStrategy.offset(BigInteger.valueOf(3)))
                    .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(reader.lastConsumedOffset(1L).join()).contains(BigInteger.TWO);
            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.TWO);

            reader.seek(1L, PollingStrategy.offset(BigInteger.ZERO)).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(transport.offsets).isEmpty();
            assertThat(reader.lastConsumedOffset(1L).join()).isEmpty();
            assertThat(reader.lastStoredOffset(1L)).isEmpty();
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    @Test
    void shouldKeepBothOffsetsOnASeekUnderManual() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, MANUAL, 1L);
        try {
            transport.nextRead().answer(section(1, 3, 4));
            PolledMessages batch = next(reader);
            reader.commit(batch.checkpointAt(1).orElseThrow()).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            reader.seek(1L, PollingStrategy.offset(BigInteger.ZERO)).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(reader.lastConsumedOffset(1L).join()).contains(BigInteger.valueOf(4));
            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.valueOf(4));
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    /** Under OnRead the close moves the stored offset back to the last batch handed over, and reports that store. */
    @Test
    void shouldReportTheStoreOfTheCloseThatMovesTheOffsetBackUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false).groupedBy(partitions -> List.of(List.of(1L), List.of(2L)));
        transport.starts.put(2L, 4L);
        PartitionReader reader = standalone(transport, ON_READ, 1L, 2L);
        CompletableFuture<PolledMessages> polled = reader.next();
        Read first = transport.nextRead();
        Read second = transport.nextRead();
        Read partitionOne = first.targets().containsKey(1L) ? first : second;
        Read partitionTwo = partitionOne == first ? second : first;
        partitionOne.answer(section(1, 0, 1));
        polled.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        partitionTwo.answer(section(2, 4, 5));
        await(() -> reader.lastStoredOffset(2L).isPresent());
        assertThat(reader.lastStoredOffset(2L)).contains(BigInteger.valueOf(5));
        assertThat(reader.lastConsumedOffset(2L).join())
                .as("nothing of partition 2 was handed over")
                .isEmpty();

        reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(reader.lastStoredOffset(2L)).contains(BigInteger.valueOf(3));
        assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.ONE);
    }

    private static void awaitConsumed(PartitionReader reader, long partition, long offset) throws Exception {
        assertThat(reader.lastConsumedOffset(partition).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .contains(BigInteger.valueOf(offset));
    }

    /**
     * A list that, read on {@code slow}, first waits a moment for {@code released}. It lets the loop of the reader run
     * ahead of whatever the completing thread does with the list.
     */
    private static final class SlowOnThread<T> extends AbstractList<T> {
        private static final long WAIT_MILLIS = 200;

        private final List<T> items;
        private final Thread slow;
        private final CountDownLatch released;

        SlowOnThread(List<T> items, Thread slow, CountDownLatch released) {
            this.items = items;
            this.slow = slow;
            this.released = released;
        }

        @Override
        public T get(int index) {
            if (Thread.currentThread() == slow) {
                try {
                    released.await(WAIT_MILLIS, TimeUnit.MILLISECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
            return items.get(index);
        }

        @Override
        public int size() {
            return items.size();
        }
    }
}
