/*
 * Copyright (c) 2026, Choreo Labs LLC. (https://choreolabs.com).
 *
 * Choreo Labs licenses this file to you under the Apache License,
 * Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package io.ballerina.lib.workflow.engine.core;

import com.google.protobuf.ByteString;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;

// Identifies one attempt of a workflow or activity task; stale tokens are rejected with NOT_FOUND.
public record TaskToken(int kind, String namespaceId, String workflowId, String runId, long scheduledEventId,
                        long startedEventId, int attempt) {
    private static final int FORMAT = 1;

    public ByteString toByteString() {
        try {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream(128);
            DataOutputStream out = new DataOutputStream(bytes);
            out.writeByte(FORMAT);
            out.writeByte(kind);
            out.writeUTF(namespaceId);
            out.writeUTF(workflowId);
            out.writeUTF(runId);
            out.writeLong(scheduledEventId);
            out.writeLong(startedEventId);
            out.writeInt(attempt);
            return ByteString.copyFrom(bytes.toByteArray());
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    public static TaskToken parse(ByteString token) {
        try (DataInputStream in = new DataInputStream(token.newInput())) {
            if (in.readByte() != FORMAT) {
                throw Errors.invalidArgument("unknown task token format");
            }
            return new TaskToken(in.readByte(), in.readUTF(), in.readUTF(), in.readUTF(), in.readLong(),
                    in.readLong(), in.readInt());
        } catch (IOException e) {
            throw Errors.invalidArgument("malformed task token");
        }
    }
}
