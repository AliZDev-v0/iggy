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
import org.apache.iggy.exception.IggyClientException;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyValidationException;
import org.apache.iggy.message.PolledMessages;
import org.apache.iggy.message.PollingKind;
import org.apache.iggy.message.PollingStrategy;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.apache.iggy.client.async.reader.FakeTransport.TIMEOUT;
import static org.apache.iggy.client.async.reader.FakeTransport.backlogged;
import static org.apache.iggy.client.async.reader.FakeTransport.empty;
import static org.apache.iggy.client.async.reader.FakeTransport.section;
import static org.apache.iggy.client.async.reader.PartitionReaderStoredOffsetTest.await;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.ON_READ;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.RETRY_INTERVAL;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.offsets;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.standalone;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code storeOffset} under {@code OnRead}, which the javadoc of {@link PartitionReader#storeOffset} and
 * {@link IggyConsumer#storeOffset} describes as a seek to the offset after the stored one.
 */
class PartitionReaderStoreOffsetOnReadTest {
    private static final long UNREAD_PARTITION = 999L;
    private static final long HEAD = 20L;

    /**
     * The close moves a partition with a read in flight back to its last delivered message. A store counts as the last
     * consumed message, so the close keeps it. The partition holds offsets 0 to 2, so the read waits for a new message.
     */
    @Test
    void shouldKeepAStoreOnCloseWhileAReadIsInFlightUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, ON_READ.withCount(3), 1L);
        CompletableFuture<PolledMessages> first = reader.next();
        transport.nextRead().answer(section(1, 0, 1, 2));
        first.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        reader.next();
        transport.nextRead(reader);

        CompletableFuture<Void> stored = reader.storeOffset(1L, BigInteger.ZERO);
        reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        stored.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(transport.offsets).as("stores %s", transport.stores).isEqualTo(Map.of(1L, 0L));
    }

    /**
     * The close moves a partition with a queued batch and no delivered message before that batch, and at offset 0 it
     * deletes the stored offset. A store after the batch drops it, so the close keeps the store.
     */
    @Test
    void shouldKeepAStoreAheadOfAQueuedBatchOnCloseUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        transport.ends.put(1L, HEAD);
        PartitionReader reader = standalone(transport, ON_READ.withCount(2), 1L);
        CompletableFuture<PolledMessages> cancelled = reader.next();
        Read queued = transport.nextRead(reader);
        assertThat(cancelled.cancel(false)).isTrue();
        queued.answer(backlogged(1, HEAD, 0, 1));

        reader.storeOffset(1L, BigInteger.TEN).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(transport.offsets).as("deletes of %s", transport.deleted).isEqualTo(Map.of(1L, 10L));
    }

    /**
     * A seek waits for the read in flight of its partition. A later store is a seek too, so it writes after the earlier
     * seek, and the server holds the store.
     */
    @Test
    void shouldKeepAStoreThatFollowsASeekWaitingForAReadUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, ON_READ.withCount(3), 1L);
        try {
            CompletableFuture<PolledMessages> first = reader.next();
            transport.nextRead().answer(section(1, 0, 1, 2));
            first.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            reader.next();
            Read inFlight = transport.nextRead(reader);

            CompletableFuture<Void> sought = reader.seek(1L, PollingStrategy.offset(BigInteger.ONE));
            CompletableFuture<Void> stored = reader.storeOffset(1L, BigInteger.TWO);
            awaitLoop(reader);
            inFlight.answer(empty(1, 3));
            sought.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            stored.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(transport.offsets).as("stores %s", transport.stores).isEqualTo(Map.of(1L, 2L));
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    /** A store drops the queued batches of its partition, and the partition reads on after the stored offset. */
    @Test
    void shouldHandOverNoQueuedBatchUpToTheStoredOffsetUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        transport.ends.put(1L, HEAD);
        PartitionReader reader = standalone(transport, ON_READ.withCount(3), 1L);
        try {
            CompletableFuture<PolledMessages> first = reader.next();
            transport.nextRead().answer(backlogged(1, HEAD, 0, 1, 2));
            first.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            CompletableFuture<PolledMessages> cancelled = reader.next();
            Read queued = transport.nextRead(reader);
            assertThat(cancelled.cancel(false)).isTrue();
            queued.answer(backlogged(1, HEAD, 3, 4, 5));

            reader.storeOffset(1L, BigInteger.TEN).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            CompletableFuture<PolledMessages> after = reader.next();
            awaitLoop(reader);

            assertThat(Optional.ofNullable(after.getNow(null)).map(PartitionReaderTest::offsets))
                    .as("the batch handed over after the store of offset 10")
                    .isEmpty();
            Read read = transport.nextRead();
            long start = start(read.targets().get(1L), transport, 1L);
            read.answer(backlogged(1, HEAD, start, start + 1, start + 2));
            assertThat(offsets(after.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)))
                    .containsExactly(11L, 12L, 13L);
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    /** The consumer holds the messages of a partition back until a store ends, and drops them once it succeeds. */
    @Test
    void shouldHandOverNoHeldMessageUpToTheStoredOffsetUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        transport.ends.put(1L, HEAD);
        IggyConsumer consumer = IggyConsumer.build(PartitionReader.builder(transport)
                        .partitions(List.of(1L))
                        .options(ON_READ.withCount(3))
                        .retryInterval(RETRY_INTERVAL))
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        List<Long> handled = new CopyOnWriteArrayList<>();
        try {
            consumer.consume(message -> {
                long offset = message.checkpoint().offset().longValue();
                handled.add(offset);
                return offset == 0 ? consumer.storeOffset(1L, BigInteger.TEN) : CompletableFuture.completedFuture(null);
            });
            transport.nextRead().answer(backlogged(1, HEAD, 0, 1, 2));
            Read read = transport.nextRead();
            long start = start(read.targets().get(1L), transport, 1L);
            read.answer(backlogged(1, HEAD, start, start + 1, start + 2));
            await(() -> handled.contains(start + 2));

            assertThat(handled).containsExactly(0L, 11L, 12L, 13L);
        } finally {
            consumer.shutdown().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    /** The close ends the reader, so a store that starts after it fails as a call of a closed reader and writes nothing. */
    @Test
    void shouldFailAStoreThatStartsAfterTheCloseAndWriteNothingUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, ON_READ, 1L);
        reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        CompletableFuture<Void> stored = reader.storeOffset(1L, BigInteger.valueOf(5));

        assertThatThrownBy(() -> stored.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .hasCauseInstanceOf(IggyClientException.class);
        assertThat(transport.sent).isEmpty();
        assertThat(transport.offsets).isEmpty();
    }

    /**
     * The close waits for a store on the wire, and refuses each store that starts once it began. So a store of another
     * partition that starts then fails and writes nothing beside the store that the close waited for.
     */
    @Test
    void shouldFailAStoreThatStartsWhileTheCloseWaitsForAStoreOnTheWireUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, ON_READ, 1L, 2L);
        CompletableFuture<Void> storeReply = new CompletableFuture<>();
        transport.storeReply = storeReply;
        CompletableFuture<Void> first = reader.storeOffset(1L, BigInteger.valueOf(5));
        await(() -> !transport.sent.isEmpty());

        CompletableFuture<Void> closed = reader.closeAsync();
        CompletableFuture<Void> second = reader.storeOffset(2L, BigInteger.valueOf(3));

        assertThatThrownBy(() -> second.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .hasCauseInstanceOf(IggyClientException.class);
        assertThat(closed).as("the close waits for the store on the wire").isNotDone();
        storeReply.complete(null);
        first.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        closed.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        assertThat(transport.sent).containsExactly(new FakeTransport.Store(1L, 5L));
        assertThat(transport.offsets).isEqualTo(Map.of(1L, 5L));
    }

    /**
     * A store that the caller cancels while it looks up the stored offset stops before its write. The close goes on
     * once the lookup ends, and the cancelled store writes nothing.
     */
    @Test
    void shouldWriteNothingForAStoreCancelledBeforeItsWriteWhenClosingUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, ON_READ, 1L);
        CompletableFuture<Void> lookupReply = new CompletableFuture<>();
        transport.lookupReply = lookupReply;
        int lookups = transport.lookups.size();
        CompletableFuture<Void> stored = reader.storeOffset(1L, BigInteger.valueOf(5));
        await(() -> transport.lookups.size() > lookups);

        assertThat(stored.cancel(false)).isTrue();
        CompletableFuture<Void> closed = reader.closeAsync();
        lookupReply.complete(null);
        closed.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(stored).isCancelled();
        assertThat(transport.sent).isEmpty();
        assertThat(transport.offsets).isEmpty();
    }

    /** A negative offset would seek to offset 0 or below, which deletes the stored offset. */
    @Test
    void shouldRefuseAnOffsetOutsideTheUnsigned64BitRangeAndWriteNothingUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, ON_READ, 1L);
        try {
            CompletableFuture<PolledMessages> first = reader.next();
            transport.nextRead().answer(section(1, 0, 1, 2));
            first.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            for (BigInteger offset :
                    List.of(BigInteger.valueOf(-1), BigInteger.valueOf(-2), BigInteger.ONE.shiftLeft(64))) {
                assertInvalidCommand(reader.storeOffset(1L, offset));
            }

            assertThat(transport.deleted).isEmpty();
            assertThat(transport.sent).isEmpty();
            assertThat(transport.offsets).isEqualTo(Map.of(1L, 2L));
            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.TWO);
            CompletableFuture<PolledMessages> second = reader.next();
            assertThat(transport.nextRead().targets().get(1L).kind()).isEqualTo(PollingKind.Next);
            second.cancel(false);
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    /** The consumer refuses a negative offset without a seek, so it keeps the held messages of the partition. */
    @Test
    void shouldRefuseANegativeOffsetAndKeepTheHeldMessagesOfAConsumerUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        IggyConsumer consumer = IggyConsumer.build(PartitionReader.builder(transport)
                        .partitions(List.of(1L))
                        .options(ON_READ.withCount(3))
                        .retryInterval(RETRY_INTERVAL))
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        try {
            CompletableFuture<ReceivedMessage> first = consumer.next();
            transport.nextRead().answer(section(1, 0, 1, 2));
            first.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertInvalidCommand(consumer.storeOffset(1L, BigInteger.valueOf(-1)));

            assertThat(transport.deleted).isEmpty();
            assertThat(transport.offsets).isEqualTo(Map.of(1L, 2L));
            assertThat(consumer.next()
                            .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)
                            .checkpoint()
                            .offset())
                    .isEqualTo(BigInteger.ONE);
        } finally {
            consumer.shutdown().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    private static void assertInvalidCommand(CompletableFuture<Void> stored) {
        assertThatThrownBy(() -> stored.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .hasCauseInstanceOf(IggyValidationException.class)
                .satisfies(error -> assertThat(((IggyValidationException) error.getCause()).getErrorCode())
                        .isEqualTo(IggyErrorCode.INVALID_COMMAND));
    }

    /** Where the server starts a read of {@code target}: at the offset that it names, else after the stored offset. */
    private static long start(PollingStrategy target, FakeTransport transport, long partition) {
        if (target.kind() == PollingKind.Offset) {
            return target.value().longValue();
        }
        Long stored = transport.offsets.get(partition);
        return stored == null ? 0 : stored + 1;
    }

    /** Waits for the loop tasks queued before. */
    private static void awaitLoop(PartitionReader reader) {
        assertThatThrownBy(() -> reader.seek(UNREAD_PARTITION, PollingStrategy.next())
                        .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .hasCauseInstanceOf(IggyValidationException.class);
    }
}
