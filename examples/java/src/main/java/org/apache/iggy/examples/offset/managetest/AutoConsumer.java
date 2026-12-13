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

import org.apache.iggy.message.CommitPolicy;

/**
 * A standalone consumer under {@code Auto}: a message counts once you ask for the next one, and the consumer stores
 * the counted position every 5 s and at {@code quit}.
 */
public final class AutoConsumer {
    private AutoConsumer() {}

    public static void main(String[] args) throws Exception {
        ConsoleConsumer.run("auto-consumer", CommitPolicy.auto(), false);
    }
}
