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

import org.apache.iggy.consumergroup.ConsumerGroupAssignment;
import org.apache.iggy.consumeroffset.ConsumerOffsetInfo;
import org.apache.iggy.message.CommitPolicy;
import org.apache.iggy.message.DeferredPollOptions;
import org.apache.iggy.message.FetchedMessages;
import org.apache.iggy.message.PolledMessages;
import org.apache.iggy.message.PollingKind;
import org.apache.iggy.message.PollingStrategy;
import org.apache.iggy.partition.PartitionContext;

import java.math.BigInteger;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * A {@link ReaderTransport} that records the offset of each store that succeeds, and forgets it at each delete that
 * succeeds, before the future of the write completes. It also holds the offset of the last message that the reader
 * handed over from each partition. Any thread reads both, so each is set before the future that reveals it completes.
 */
final class ReaderTransportWithOffsetTracker implements ReaderTransport {
    private final ReaderTransport transport;
    private final ConcurrentMap<Long, BigInteger> storedOffsets = new ConcurrentHashMap<>();
    private final ConcurrentMap<Long, BigInteger> consumedOffsets = new ConcurrentHashMap<>();

    private final CommitPolicy commitPolicy;

    ReaderTransportWithOffsetTracker(ReaderTransport transport, CommitPolicy commitPolicy) {
        this.transport = transport;
        this.commitPolicy = commitPolicy;
    }

    /** The offset of the last store of {@code partitionId} that succeeded, or empty before one or after a delete. */
    Optional<BigInteger> getStoredOffset(long partitionId) {
        return Optional.ofNullable(storedOffsets.get(partitionId));
    }

    /**
     * Records a batch before its future completes: as consumed when the caller delivers it, and as stored under
     * {@code OnRead}, whose read stored it. The returned undo drops the consumed record again for a future that was
     * cancelled meanwhile, as the reader keeps that batch. The stored record stays, since the server holds it.
     */
    Runnable recordHandOver(PolledMessages batch, boolean delivers) {
        long partitionId = batch.partitionId();
        BigInteger last = batch.checkpoint().orElseThrow().offset();
        if (commitPolicy instanceof CommitPolicy.OnRead) {
            storedOffsets.put(partitionId, last);
        }
        return delivers ? recordConsumed(partitionId, last) : () -> {};
    }

    /**
     * Records a seek under {@code OnRead} that moved its partition to {@code target}. A seek above offset 0 stored the
     * offset before it, which the close keeps as the last consumed message. At offset 0 the server holds no offset
     * any more, and nothing of the new position is consumed.
     */
    void recordSeek(long partitionId, PollingStrategy target) {
        if (target.kind() != PollingKind.Offset) {
            return;
        }
        if (target.value().signum() > 0) {
            consumedOffsets.put(partitionId, target.value().subtract(BigInteger.ONE));
        } else {
            consumedOffsets.remove(partitionId);
            storedOffsets.remove(partitionId);
        }
    }

    /** The offset of the last message handed over from {@code partitionId}, or empty before the first. */
    Optional<BigInteger> getConsumedOffset(long partitionId) {
        return Optional.ofNullable(consumedOffsets.get(partitionId));
    }

    /**
     * Records {@code offset} as the last consumed of {@code partitionId}. The returned undo puts the record before it
     * back, unless a later record replaced this one meanwhile.
     */
    Runnable recordConsumed(long partitionId, BigInteger offset) {
        BigInteger before = consumedOffsets.put(partitionId, offset);
        return () -> {
            if (before == null) {
                consumedOffsets.remove(partitionId, offset);
            } else {
                consumedOffsets.replace(partitionId, offset, before);
            }
        };
    }

    @Override
    public CompletableFuture<Void> store(long partition, BigInteger offset, PartitionContext context) {
        return transport.store(partition, offset, context).thenRun(() -> storedOffsets.put(partition, offset));
    }

    @Override
    public CompletableFuture<Void> delete(long partition, PartitionContext context) {
        return transport.delete(partition, context).thenRun(() -> storedOffsets.remove(partition));
    }

    @Override
    public boolean group() {
        return transport.group();
    }

    @Override
    public CompletableFuture<List<List<Long>>> groups(List<Long> partitions) {
        return transport.groups(partitions);
    }

    @Override
    public CompletableFuture<List<FetchedMessages>> read(
            Map<Long, PollingStrategy> targets, long count, boolean commit, DeferredPollOptions options) {
        return transport.read(targets, count, commit, options);
    }

    @Override
    public CompletableFuture<PolledMessages> poll(
            long partition, PollingStrategy strategy, long count, DeferredPollOptions options) {
        return transport.poll(partition, strategy, count, options);
    }

    @Override
    public CompletableFuture<PartitionContext> pollContext(
            long partition, PollingStrategy strategy, long count, DeferredPollOptions options) {
        return transport.pollContext(partition, strategy, count, options);
    }

    @Override
    public BigInteger metadataWatermark() {
        return transport.metadataWatermark();
    }

    @Override
    public CompletableFuture<Optional<ConsumerOffsetInfo>> storedOffset(long partition) {
        return transport.storedOffset(partition);
    }

    @Override
    public CompletableFuture<Void> join() {
        return transport.join();
    }

    @Override
    public CompletableFuture<Optional<ConsumerGroupAssignment>> assignment() {
        return transport.assignment();
    }

    @Override
    public CompletableFuture<Void> leave() {
        return transport.leave();
    }

    @Override
    public CompletableFuture<Void> abandon(long operationId) {
        return transport.abandon(operationId);
    }

    @Override
    public CompletableFuture<Void> cancelledReadsSettled() {
        return transport.cancelledReadsSettled();
    }

    @Override
    public CompletableFuture<Void> abandonLost() {
        return transport.abandonLost();
    }
}
