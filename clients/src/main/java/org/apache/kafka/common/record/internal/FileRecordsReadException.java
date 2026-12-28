/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.kafka.common.record.internal;

import org.apache.kafka.common.KafkaException;

import java.io.EOFException;
import java.io.IOException;
import java.nio.channels.ClosedChannelException;

/**
 * Thrown when the backing file of a {@link FileRecords} cannot be read while iterating over its record batches or
 * while loading one of them. The batches of a file are read lazily, behind {@link java.util.Iterator} and
 * {@link org.apache.kafka.common.record.RecordBatch} methods that cannot throw an {@link IOException}, so the failure
 * of the read is carried as the cause of this unchecked exception. Having a type of its own lets the owner of the file
 * tell a storage failure from the other failures reported as a {@link KafkaException}, without inspecting causes.
 */
public class FileRecordsReadException extends KafkaException {
    private static final long serialVersionUID = 1L;

    public FileRecordsReadException(String message, IOException cause) {
        super(message, cause);
    }

    /**
     * @return The failure of the read
     */
    @Override
    public synchronized IOException getCause() {
        return (IOException) super.getCause();
    }

    /**
     * Returns the exception to throw when a read of the backing file of a {@link FileRecords} fails. Only a failed
     * read of an open channel counts as a storage failure and gives a FileRecordsReadException. The end of the file
     * may be reached because the batch is incomplete or because the log was truncated concurrently, and the channel
     * may have been closed concurrently, by a deletion or a shutdown; neither says anything about the medium, so an
     * {@link EOFException} and a {@link ClosedChannelException} give a plain {@link KafkaException} as before.
     *
     * @param message The description of the read that failed
     * @param failure The failure of the read
     */
    static KafkaException of(String message, IOException failure) {
        if (failure instanceof EOFException || failure instanceof ClosedChannelException)
            return new KafkaException(message, failure);
        return new FileRecordsReadException(message, failure);
    }
}
