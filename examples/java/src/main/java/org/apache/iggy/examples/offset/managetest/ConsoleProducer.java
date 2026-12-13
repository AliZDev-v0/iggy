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
 * each, and {@code 5 1} sends five to partition 1. Each message says its number, so a consumer shows which one it got.
 */
public final class ConsoleProducer {
    private ConsoleProducer() {}

    public static void main(String[] args) throws Exception {
        AsyncIggyTcpClient client = ManageTest.connect();
        ManageTest.createStreamAndTopic(client);
        System.out.println("Type a count to send that many messages, 'count partition' to send them to one partition,"
                + " or 'quit'. Partitions are 0 to " + (ManageTest.PARTITIONS - 1) + ".");
        int sent = 0;
        try {
            Optional<String[]> command;
            while ((command = ManageTest.readCommand("producer")).isPresent()) {
                String[] words = command.get();
                if (words[0].isEmpty()) {
                    continue;
                }
                if (words[0].equals("quit")) {
                    break;
                }
                try {
                    int count = Integer.parseInt(words[0]);
                    Partitioning partitioning = words.length > 1
                            ? Partitioning.partitionId(Long.parseLong(words[1]))
                            : Partitioning.balanced();
                    for (int index = 0; index < count; index++) {
                        sent++;
                        String payload = "message-" + sent;
                        List<SendConfirmation> confirmations = client.messages()
                                .sendMessages(
                                        ManageTest.STREAM_ID,
                                        ManageTest.TOPIC_ID,
                                        partitioning,
                                        List.of(Message.of(payload)))
                                .join()
                                .confirmations();
                        for (SendConfirmation confirmation : confirmations) {
                            System.out.println("  sent " + payload + " to partition " + confirmation.partitionId()
                                    + " at offset " + confirmation.baseOffset());
                        }
                    }
                } catch (NumberFormatException notANumber) {
                    System.out.println("  type a count, 'count partition' or 'quit'");
                } catch (RuntimeException failure) {
                    ManageTest.printFailure(failure);
                }
            }
        } finally {
            client.close().join();
        }
    }
}
