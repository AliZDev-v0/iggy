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
import org.apache.iggy.exception.IggyValidationException;
import org.apache.iggy.message.PolledMessages;
import org.apache.iggy.message.PollingKind;
import org.apache.iggy.message.PollingStrategy;
import org.assertj.core.api.SoftAssertions;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.apache.iggy.client.async.reader.FakeTransport.TIMEOUT;
import static org.apache.iggy.client.async.reader.FakeTransport.backlogged;
import static org.apache.iggy.client.async.reader.FakeTransport.section;
import static org.apache.iggy.client.async.reader.PartitionReaderStoredOffsetTest.await;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.ON_READ;
import static org.apache.iggy.client.async.reader.PartitionReaderTest.standalone;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The last stored offset that the reader reports, against the offset that the server holds. */
class PartitionReaderLastStoredOffsetTest {
    private static final long UNREAD_PARTITION = 999L;

    /**
     * A committing read never moves the stored offset of the server back. After a seek to offset 0 and a store of 10,
     * the next read returns 3 messages, so the server keeps whichever of the store and the end of the read is higher.
     * The partition holds offsets 0 to 20, so the server accepts the store.
     */
    @Test
    void shouldReportTheOffsetThatTheServerKeepsAfterAReadThatFollowsAStoreUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        transport.ends.put(1L, 20L);
        PartitionReader reader = standalone(transport, ON_READ.withCount(3), 1L);
        SoftAssertions softly = new SoftAssertions();
        try {
            CompletableFuture<PolledMessages> first = reader.next();
            transport.nextRead().answer(backlogged(1, 20, 0, 1, 2));
            first.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            reader.seek(1L, PollingStrategy.offset(BigInteger.ZERO)).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            reader.storeOffset(1L, BigInteger.TEN).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            CompletableFuture<PolledMessages> second = reader.next();
            Read read = transport.nextRead();
            assertThat(read.commit()).isTrue();
            long start = start(read.targets().get(1L), transport, 1L);
            read.answer(backlogged(1, 20, start, start + 1, start + 2));
            second.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            softly.assertThat(reader.lastStoredOffset(1L))
                    .as("before the close")
                    .isEqualTo(serverOffset(transport, 1L));
        } finally {
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
        softly.assertThat(reader.lastStoredOffset(1L)).as("after the close").isEqualTo(serverOffset(transport, 1L));
        softly.assertAll();
    }

    /**
     * The server applies a store sent after the write of a seek last, so it holds that store, also when the reader
     * thread is busy until both replies arrived and only then moves the partition of the seek.
     */
    @Test
    void shouldReportAStoreSentAfterTheWriteOfASeekUnderOnRead() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        PartitionReader reader = standalone(transport, ON_READ, 1L);
        CompletableFuture<Void> seekWriteReply = new CompletableFuture<>();
        CompletableFuture<Void> rawStoreReply = new CompletableFuture<>();
        CompletableFuture<Void> loopReleased = new CompletableFuture<>();
        SoftAssertions softly = new SoftAssertions();
        try {
            CompletableFuture<PolledMessages> first = reader.next();
            transport.nextRead().answer(section(1, 0, 1, 2, 3, 4));
            first.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            // Each write waits on its own reply, so the server applies them in the order that they were sent.
            transport.storeReply = seekWriteReply;
            CompletableFuture<Void> sought = reader.seek(1L, PollingStrategy.offset(BigInteger.valueOf(3)));
            await(() -> seekWriteReply.getNumberOfDependents() > 0);
            transport.storeReply = rawStoreReply;
            CompletableFuture<Void> stored = reader.storeOffset(1L, BigInteger.valueOf(4));

            // The reader thread runs its tasks in order, so the store was handled before this task holds the thread.
            CountDownLatch loopHeld = new CountDownLatch(1);
            CompletableFuture<Void> stall = reader.seek(UNREAD_PARTITION, PollingStrategy.next(), moved -> {
                loopHeld.countDown();
                loopReleased.join();
            });
            assertThat(loopHeld.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                    .isTrue();
            seekWriteReply.complete(null);
            rawStoreReply.complete(null);
            loopReleased.complete(null);
            assertThatThrownBy(() -> stall.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                    .hasCauseInstanceOf(IggyValidationException.class);
            sought.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            stored.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(transport.sent).containsExactly(new Store(1L, 2L), new Store(1L, 4L));
            assertThat(transport.offsets).isEqualTo(Map.of(1L, 4L));
            softly.assertThat(reader.lastStoredOffset(1L))
                    .as("before the close")
                    .isEqualTo(serverOffset(transport, 1L));
        } finally {
            seekWriteReply.complete(null);
            rawStoreReply.complete(null);
            loopReleased.complete(null);
            reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
        softly.assertThat(reader.lastStoredOffset(1L)).as("after the close").isEqualTo(serverOffset(transport, 1L));
        softly.assertAll();
    }

    /** Where the server starts a read of {@code target}: at the offset that it names, else after the stored offset. */
    private static long start(PollingStrategy target, FakeTransport transport, long partition) {
        if (target.kind() == PollingKind.Offset) {
            return target.value().longValue();
        }
        Long stored = transport.offsets.get(partition);
        return stored == null ? 0 : stored + 1;
    }

    /** The offset that the server holds for {@code partition}. */
    private static Optional<BigInteger> serverOffset(FakeTransport transport, long partition) {
        return Optional.ofNullable(transport.offsets.get(partition)).map(BigInteger::valueOf);
    }
}
