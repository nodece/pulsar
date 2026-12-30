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
package org.apache.pulsar.client.impl.schema.writer;

import com.google.common.annotations.VisibleForTesting;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufOutputStream;
import io.netty.buffer.Unpooled;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.DatumWriter;
import org.apache.avro.io.EncoderFactory;
import org.apache.pulsar.client.api.SchemaSerializationException;
import org.apache.pulsar.common.classification.InterfaceAudience;

/**
 * Encodes Avro messages into the buffer that each thread keeps from one message to the next.
 *
 * <p>The writers of the client keep no buffer of their own, so the threads that share a schema encode
 * at the same time, each in the buffer of its thread. A message is encoded straight into that buffer,
 * with no buffer in between, and is copied once into the array that is returned.</p>
 *
 * <p>A thread keeps a buffer of {@link #KEPT_CAPACITY} bytes whatever it encodes next. A buffer that
 * grew larger than that for a message is dropped as soon as a message uses less than a quarter of it,
 * so that a thread does not keep the size of the largest message it ever encoded.</p>
 */
@InterfaceAudience.Private
public final class AvroEncodeBuffer {

    private static final int INITIAL_CAPACITY = 128;
    private static final int KEPT_CAPACITY = 8 * 1024;

    private static final ThreadLocal<Buffer> BUFFER = ThreadLocal.withInitial(Buffer::new);

    private AvroEncodeBuffer() {
    }

    /**
     * Encodes a datum with the writer of its schema, on the calling thread.
     *
     * @param writer the writer of the schema of the datum
     * @param datum the datum to encode
     * @return the encoded datum
     * @throws SchemaSerializationException when the datum does not conform to its schema
     */
    public static <T> byte[] encode(DatumWriter<T> writer, T datum) {
        return BUFFER.get().encode(writer, datum);
    }

    /** The capacity of the buffer of the calling thread, which is made when it has none. */
    @VisibleForTesting
    static int capacityOnThisThread() {
        return BUFFER.get().bytes.capacity();
    }

    private static final class Buffer {

        private final ByteBuf bytes = Unpooled.buffer(INITIAL_CAPACITY);
        private final ByteBufOutputStream stream = new ByteBufOutputStream(this.bytes);
        private final BinaryEncoder encoder = EncoderFactory.get().directBinaryEncoder(this.stream, null);

        <T> byte[] encode(DatumWriter<T> writer, T datum) {
            // What the encoding before left, complete or not, is dropped here.
            this.bytes.clear();
            try {
                writer.write(datum, this.encoder);
                this.encoder.flush();
            } catch (Exception e) {
                throw new SchemaSerializationException(e);
            }
            byte[] encoded = new byte[this.bytes.readableBytes()];
            this.bytes.readBytes(encoded);
            if (this.bytes.capacity() > KEPT_CAPACITY && encoded.length < this.bytes.capacity() / 4) {
                // The buffer grew for a message larger than the ones that follow it.
                BUFFER.remove();
                this.bytes.release();
            }
            return encoded;
        }
    }
}
