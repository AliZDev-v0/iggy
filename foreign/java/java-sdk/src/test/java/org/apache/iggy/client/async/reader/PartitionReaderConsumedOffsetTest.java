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
import org.apache.iggy.exception.IggyValidationException;
import org.apache.iggy.message.PolledMessages;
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
import static org.apache.iggy.client.async.reader.FakeTransport.section;
import static org.apache.iggy.client.async.reader.PartitionReaderStoredOffsetTest.await;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.MANUAL;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.ON_READ;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.RETRY_INTERVAL;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.assignment;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.closeGroupReader;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.member;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.next;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.offsets;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.standalone;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The last consumed offset that the caller reads once the reader or the consumer hands a message over. */
class PartitionReaderConsumedOffsetTest {
    private static final long UNREAD_PARTITION = 999L;

    /** A callback on the future of {@code next()} reads the end of the batch that the future carries. */
    @Test
    void shouldReportTheBatchAsConsumedOnceTheFutureOfNextCompletes() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, MANUAL, 1L);
        try {
            CompletableFuture<Optional<BigInteger>> first =
                    reader.next().thenApply(batch -> reader.lastConsumedOffset(1L));
            transport.nextRead().answer(section(1, 3, 4));
            CompletableFuture<Optional<BigInteger>> second =
                    reader.next().thenApply(batch -> reader.lastConsumedOffset(1L));
            transport.nextRead().answer(section(1, 5, 6));

            assertThat(List.of(
                            first.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS),
                            second.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)))
                    .containsExactly(consumed(4), consumed(6));
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    /** The handler of {@code consume} reads the offset of the message that it runs on. */
    @Test
    void shouldReportEachMessageAsConsumedOnceTheConsumerHandsItOver() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        IggyConsumer consumer = IggyConsumer.build(PartitionReader.builder(transport)
                        .partitions(List.of(1L))
                        .options(MANUAL)
                        .retryInterval(RETRY_INTERVAL))
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        List<Optional<BigInteger>> seen = new CopyOnWriteArrayList<>();
        try {
            consumer.consume(message -> {
                seen.add(consumer.lastConsumedOffset(message.partitionId()));
                return CompletableFuture.completedFuture(null);
            });
            transport.nextRead().answer(section(1, 0, 1, 2));
            transport.nextRead().answer(section(1, 3, 4));
            await(() -> seen.size() == 5);
        } finally {
            consumer.shutdown().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }

        assertThat(seen).containsExactly(consumed(0), consumed(1), consumed(2), consumed(3), consumed(4));
    }

    /**
     * Under OnRead a raw store is a seek to the offset after it, as the javadoc of {@code storeOffset} says, so the
     * stored offset counts as the last consumed message.
     */
    @Test
    void shouldReportARawStoreAsTheLastConsumedOffsetUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, ON_READ, 1L);
        try {
            CompletableFuture<PolledMessages> first = reader.next();
            transport.nextRead().answer(section(1, 0, 1, 2));
            assertThat(offsets(first.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)))
                    .containsExactly(0L, 1L, 2L);

            reader.storeOffset(1L, BigInteger.ZERO).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(reader.lastStoredOffset(1L)).contains(BigInteger.ZERO);
            assertThat(reader.lastConsumedOffset(1L)).isEqualTo(consumed(0));
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    /** Under OnRead the close keeps a raw store below the last delivered message also while a batch is queued. */
    @Test
    void shouldKeepARawStoreAtCloseWhileABatchIsQueuedUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, ON_READ, 1L);
        CompletableFuture<PolledMessages> first = reader.next();
        transport.nextRead().answer(section(1, 0, 1, 2));
        first.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        CompletableFuture<PolledMessages> cancelled = reader.next();
        Read queued = transport.nextRead();
        assertThat(cancelled.cancel(false)).isTrue();
        queued.answer(section(1, 3, 4));

        reader.storeOffset(1L, BigInteger.ZERO).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(transport.offsets).isEqualTo(Map.of(1L, 0L));
    }

    /** Under OnRead a partition that left hands its queued batch over, so that batch is the last one it consumed. */
    @Test
    void shouldReportAQueuedBatchOfAPartitionThatLeftAsConsumedUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(true);
        transport.starts.put(2L, 4L);
        PartitionReader reader = member(transport, ON_READ);
        try {
            assignment(transport, 1L, 2L);
            CompletableFuture<PolledMessages> polled = reader.next();
            transport.nextRead().answer(section(1, 0, 1), section(2, 4, 5));
            assertThat(offsets(polled.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)))
                    .containsExactly(0L, 1L);
            assignment(transport, 1L);
            await(() -> reader.partitions().equals(List.of(1L)));

            PolledMessages batch = next(reader);
            awaitLoop(reader);

            assertThat(batch.partitionId()).isEqualTo(2L);
            assertThat(offsets(batch)).containsExactly(4L, 5L);
            assertThat(reader.lastConsumedOffset(2L)).isEqualTo(consumed(5));
        } finally {
            closeGroupReader(reader, transport);
        }
    }

    private static Optional<BigInteger> consumed(long offset) {
        return Optional.of(BigInteger.valueOf(offset));
    }

    /** Waits for the loop tasks queued before, so a record that one of them makes is visible. */
    private static void awaitLoop(PartitionReader reader) {
        assertThatThrownBy(() -> reader.seek(UNREAD_PARTITION, PollingStrategy.next())
                        .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .hasCauseInstanceOf(IggyValidationException.class);
    }
}
