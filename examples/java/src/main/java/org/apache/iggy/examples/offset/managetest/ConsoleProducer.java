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
import org.apache.iggy.message.Message;
import org.apache.iggy.message.Partitioning;
import org.apache.iggy.message.SendConfirmation;

import java.util.List;
import java.util.Optional;

/**
 * Sends the number of messages typed on the console. {@code 5} sends five messages spread over the partitions, one send
 * each, and {@code 5 1} sends five to partition 1. {@code loop 100 1000} sends 100 messages, one every 1000 ms, and
 * {@code loop 100 1000 1} sends them to partition 1. Each message says its number, so a consumer shows which one it got.
 */
public final class ConsoleProducer {
    private static final String USAGE = "  type 'count [partition]', 'loop count ms [partition]' or 'quit'";

    private final AsyncIggyTcpClient client;
    private int sent;

    private ConsoleProducer(AsyncIggyTcpClient client) {
        this.client = client;
    }

    public static void main(String[] args) throws Exception {
        AsyncIggyTcpClient client = ManageTest.connect();
        ManageTest.createStreamAndTopic(client);
        System.out.println("Type 'count [partition]' to send messages, 'loop count ms [partition]' to send them one"
                + " every ms milliseconds, or 'quit'. Partitions are 0 to " + (ManageTest.PARTITIONS - 1) + ".");
        try {
            new ConsoleProducer(client).loop();
        } finally {
            client.close().join();
        }
    }

    private void loop() throws Exception {
        Optional<String[]> command;
        while ((command = ManageTest.readCommand("producer")).isPresent()) {
            String[] words = command.get();
            if (words[0].isEmpty()) {
                continue;
            }
            if (words[0].equals("quit")) {
                return;
            }
            try {
                if (words[0].equals("loop")) {
                    send(Integer.parseInt(words[1]), partitioning(words, 3), Long.parseLong(words[2]));
                } else {
                    send(Integer.parseInt(words[0]), partitioning(words, 1), 0);
                }
            } catch (NumberFormatException | ArrayIndexOutOfBoundsException wrongArguments) {
                System.out.println(USAGE);
            } catch (RuntimeException failure) {
                ManageTest.printFailure(failure);
            }
        }
    }

    /** Sends {@code count} messages one by one, pausing {@code pauseMillis} between two. */
    private void send(int count, Partitioning partitioning, long pauseMillis) throws InterruptedException {
        for (int index = 0; index < count; index++) {
            if (index > 0 && pauseMillis > 0) {
                Thread.sleep(pauseMillis);
            }
            sent++;
            String payload = "message-" + sent;
            List<SendConfirmation> confirmations = client.messages()
                    .sendMessages(ManageTest.STREAM_ID, ManageTest.TOPIC_ID, partitioning, List.of(Message.of(payload)))
                    .join()
                    .confirmations();
            for (SendConfirmation confirmation : confirmations) {
                System.out.println("  sent " + payload + " to partition " + confirmation.partitionId() + " at offset "
                        + confirmation.baseOffset());
            }
        }
    }

    /** The partition named by the word at {@code index}, or all partitions in turn without one. */
    private static Partitioning partitioning(String[] words, int index) {
        return words.length > index ? Partitioning.partitionId(Long.parseLong(words[index])) : Partitioning.balanced();
    }
}
