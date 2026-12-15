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

package org.apache.iggy.examples.offset.managetest;

import org.apache.iggy.client.async.reader.IggyConsumer;
import org.apache.iggy.client.async.reader.PartitionReaderBuilder;
import org.apache.iggy.client.async.reader.ReceivedMessage;
import org.apache.iggy.client.async.tcp.AsyncIggyTcpClient;
import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.consumeroffset.ConsumerOffsetInfo;
import org.apache.iggy.identifier.ConsumerId;
import org.apache.iggy.message.CommitPolicy;
import org.apache.iggy.message.PollOptions;
import org.apache.iggy.message.PollingStrategy;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.LongStream;

/**
 * A consumer that does one step per command typed on the console, so each step of the offset methods shows on its own:
 * take messages, commit, store, seek, and compare what the consumer reports with what the server stores.
 */
final class ConsoleConsumer {
    private static final Duration WAIT = Duration.ofSeconds(3);
    private static final String HELP = """
              next [count]          take the next message, or count messages, waiting up to 3 s for each
              loop <count> <ms>     take count messages, pausing ms milliseconds after each, as a slow handler
              next_until_end        take messages until none arrives within 3 s
              commit                commit the last message taken (Manual, Auto)
              mark                  mark the last message taken as processed (Auto)
              store <p> <offset>    storeOffset: store a raw offset for partition p
              seek <p> <offset>     seek partition p to an offset, or to first, last or next
              consumed <p>          lastConsumedOffset of partition p
              stored <p>            lastStoredOffset of partition p
              server <p>            the offset that the server stores for this consumer
              status                consumed, stored and server offset of every partition
              partitions            the partitions that this consumer reads now
              help                  this list
              quit                  shut the consumer down, show the status, and exit
            """;

    private final AsyncIggyTcpClient client;
    private final Consumer consumer;
    private final IggyConsumer iggyConsumer;
    private ReceivedMessage last;

    private ConsoleConsumer(AsyncIggyTcpClient client, Consumer consumer, IggyConsumer iggyConsumer) {
        this.client = client;
        this.consumer = consumer;
        this.iggyConsumer = iggyConsumer;
    }

    public static void main(String[] args) throws Exception {
        String policyName = args.length > 0 ? args[0] : "manual";
        boolean group = args.length > 1 && args[1].equals("group");
        CommitPolicy policy = switch (policyName) {
            case "manual" -> CommitPolicy.manual();
            case "auto" -> CommitPolicy.auto();
            case "onread" -> CommitPolicy.onRead();
            default ->
                throw new IllegalArgumentException("The policy must be manual, auto or onread, not " + policyName);
        };
        run(policyName + (group ? "-group" : "-consumer"), policy, group);
    }

    /** Runs a consumer named {@code name}, a member of the group of that name when {@code group} holds. */
    static void run(String name, CommitPolicy policy, boolean group) throws Exception {
        AsyncIggyTcpClient client = ManageTest.connect();
        ManageTest.createStreamAndTopic(client);
        Consumer consumer;
        PartitionReaderBuilder builder;
        if (group) {
            ManageTest.createGroup(client, name);
            consumer = Consumer.group(ConsumerId.of(name));
            builder = client.reader(ManageTest.STREAM_ID, ManageTest.TOPIC_ID, consumer);
        } else {
            consumer = Consumer.of(ConsumerId.of(name));
            builder = client.reader(ManageTest.STREAM_ID, ManageTest.TOPIC_ID, consumer)
                    .partitions(allPartitions());
        }
        PollOptions options = PollOptions.waitFor(Duration.ofSeconds(1)).withCommit(policy);
        IggyConsumer iggyConsumer = IggyConsumer.build(builder.options(options)).join();
        System.out.println((group ? "Group member of " : "Standalone consumer ") + name + " with "
                + policy.getClass().getSimpleName() + ". Type 'help' for the commands.");
        new ConsoleConsumer(client, consumer, iggyConsumer).loop(name);
    }

    private void loop(String name) throws Exception {
        try {
            Optional<String[]> command;
            while ((command = ManageTest.readCommand(name)).isPresent()) {
                String[] words = command.get();
                if (words[0].equals("quit")) {
                    break;
                }
                try {
                    execute(words);
                } catch (NumberFormatException | ArrayIndexOutOfBoundsException wrongArguments) {
                    System.out.println("  wrong arguments, type 'help'");
                } catch (ExecutionException | RuntimeException failure) {
                    ManageTest.printFailure(failure);
                }
            }
        } finally {
            iggyConsumer.shutdown().get(30, TimeUnit.SECONDS);
            System.out.println("After shutdown:");
            status();
            client.close().join();
        }
    }

    private void execute(String[] words) throws Exception {
        switch (words[0]) {
            case "" -> {}
            case "next" -> next(words.length > 1 ? Integer.parseInt(words[1]) : 1);
            case "loop" -> loop(Integer.parseInt(words[1]), Long.parseLong(words[2]));
            case "next_until_end" -> nextUntilEnd();
            case "commit" -> {
                iggyConsumer.commit(lastTaken().checkpoint()).get(WAIT.toSeconds(), TimeUnit.SECONDS);
                System.out.println("  committed " + describe(lastTaken()));
            }
            case "mark" -> {
                iggyConsumer.mark(lastTaken().checkpoint()).get(WAIT.toSeconds(), TimeUnit.SECONDS);
                System.out.println("  marked " + describe(lastTaken()));
            }
            case "store" -> {
                long partition = Long.parseLong(words[1]);
                iggyConsumer.storeOffset(partition, new BigInteger(words[2])).get(WAIT.toSeconds(), TimeUnit.SECONDS);
                System.out.println("  stored offset " + words[2] + " of partition " + partition);
            }
            case "seek" -> {
                long partition = Long.parseLong(words[1]);
                iggyConsumer.seek(partition, target(words[2])).get(WAIT.toSeconds(), TimeUnit.SECONDS);
                System.out.println("  partition " + partition + " moved to " + words[2]);
            }
            case "consumed" -> System.out.println("  " + text(consumed(Long.parseLong(words[1]))));
            case "stored" -> System.out.println("  " + text(iggyConsumer.lastStoredOffset(Long.parseLong(words[1]))));
            case "server" -> System.out.println("  " + text(server(Long.parseLong(words[1]))));
            case "status" -> status();
            case "partitions" -> System.out.println("  " + iggyConsumer.partitions());
            case "help" -> System.out.print(HELP);
            default -> System.out.println("  unknown command, type 'help'");
        }
    }

    private void next(int count) throws Exception {
        for (int taken = 0; taken < count; taken++) {
            if (!takeOne()) {
                return;
            }
        }
    }

    private void loop(int count, long pauseMillis) throws Exception {
        for (int taken = 0; taken < count; taken++) {
            if (!takeOne()) {
                return;
            }
            if (taken < count - 1) {
                if (pauseMillis > 0) {
                    Thread.sleep(pauseMillis);
                }
            }
        }
    }

    private void nextUntilEnd() throws Exception {
        int taken = 0;
        while (takeOne()) {
            taken++;
        }
        System.out.println("  took " + taken + " message(s)");
    }

    /** Takes the next message and prints it, or says that none arrived within the wait. */
    private boolean takeOne() throws Exception {
        CompletableFuture<ReceivedMessage> message = iggyConsumer.next();
        try {
            last = message.get(WAIT.toSeconds(), TimeUnit.SECONDS);
        } catch (TimeoutException nothingNew) {
            // The consumer keeps a message that arrives after the cancel for the next call.
            message.cancel(false);
            System.out.println("  no message within " + WAIT.toSeconds() + " s");
            return false;
        }
        System.out.println(
                "  " + describe(last) + ": " + new String(last.message().payload(), StandardCharsets.UTF_8));
        return true;
    }

    private void status() throws Exception {
        List<Long> reading = iggyConsumer.partitions();
        for (long partition : allPartitions()) {
            System.out.println("  partition " + partition + (reading.contains(partition) ? " (reading)" : "")
                    + ": consumed " + text(consumed(partition))
                    + ", stored " + text(iggyConsumer.lastStoredOffset(partition))
                    + ", server " + text(server(partition)));
        }
    }

    private Optional<BigInteger> consumed(long partition) throws Exception {
        return iggyConsumer.lastConsumedOffset(partition).get(WAIT.toSeconds(), TimeUnit.SECONDS);
    }

    private Optional<BigInteger> server(long partition) throws Exception {
        return client.consumerOffsets()
                .getConsumerOffset(ManageTest.STREAM_ID, ManageTest.TOPIC_ID, Optional.of(partition), consumer)
                .get(WAIT.toSeconds(), TimeUnit.SECONDS)
                .map(ConsumerOffsetInfo::storedOffset);
    }

    private ReceivedMessage lastTaken() {
        if (last == null) {
            throw new IllegalStateException("no message taken yet, type 'next' first");
        }
        return last;
    }

    private static PollingStrategy target(String word) {
        return switch (word) {
            case "first" -> PollingStrategy.first();
            case "last" -> PollingStrategy.last();
            case "next" -> PollingStrategy.next();
            default -> PollingStrategy.offset(new BigInteger(word));
        };
    }

    private static List<Long> allPartitions() {
        return LongStream.range(0, ManageTest.PARTITIONS).boxed().toList();
    }

    private static String describe(ReceivedMessage message) {
        return "partition " + message.partitionId() + " offset "
                + message.checkpoint().offset();
    }

    private static String text(Optional<BigInteger> offset) {
        return offset.map(BigInteger::toString).orElse("none");
    }
}
