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

import org.apache.iggy.client.async.tcp.AsyncIggyTcpClient;
import org.apache.iggy.identifier.ConsumerId;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.Optional;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

/** What the producer and the consumers of this playground share: the server, the stream and the topic. */
final class ManageTest {
    static final String STREAM_NAME = "offset-manage-test";
    static final StreamId STREAM_ID = StreamId.of(STREAM_NAME);
    static final String TOPIC_NAME = "events";
    static final TopicId TOPIC_ID = TopicId.of(TOPIC_NAME);
    static final long PARTITIONS = 3;

    private static final BufferedReader CONSOLE =
            new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));

    private ManageTest() {}

    static AsyncIggyTcpClient connect() {
        AsyncIggyTcpClient client = AsyncIggyTcpClient.builder()
                .host("localhost")
                .port(8090)
                .credentials("iggy", "iggy")
                .build();
        client.connect().join();
        client.login().join();
        return client;
    }

    static void createStreamAndTopic(AsyncIggyTcpClient client) {
        if (client.streams().getStream(STREAM_ID).join().isEmpty()) {
            client.streams().createStream(STREAM_NAME).join();
            System.out.println("Created stream " + STREAM_NAME);
        }
        if (client.topics().getTopic(STREAM_ID, TOPIC_ID).join().isEmpty()) {
            client.topics().createTopic(STREAM_ID, TOPIC_NAME, PARTITIONS).join();
            System.out.println("Created topic " + TOPIC_NAME + " with " + PARTITIONS + " partitions");
        }
    }

    static void createGroup(AsyncIggyTcpClient client, String name) {
        if (client.consumerGroups()
                .getConsumerGroup(STREAM_ID, TOPIC_ID, ConsumerId.of(name))
                .join()
                .isEmpty()) {
            client.consumerGroups()
                    .createConsumerGroup(STREAM_ID, TOPIC_ID, name)
                    .join();
            System.out.println("Created consumer group " + name);
        }
    }

    /** The words of the next line typed, or empty once the console ends. */
    static Optional<String[]> readCommand(String prompt) throws IOException {
        System.out.print(prompt + "> ");
        System.out.flush();
        String line = CONSOLE.readLine();
        return line == null ? Optional.empty() : Optional.of(line.trim().split("\\s+"));
    }

    /** Prints a failure as the SDK reports it, without the wrappers of the future. */
    static void printFailure(Throwable failure) {
        Throwable cause = failure;
        while ((cause instanceof CompletionException || cause instanceof ExecutionException)
                && cause.getCause() != null) {
            cause = cause.getCause();
        }
        System.out.println("  failed: " + cause.getClass().getSimpleName() + ": " + cause.getMessage());
    }
}
