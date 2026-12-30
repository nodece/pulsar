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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.avro.Schema;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.DatumWriter;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.reflect.ReflectDatumWriter;
import org.apache.pulsar.client.api.SchemaSerializationException;
import org.apache.pulsar.client.api.schema.GenericRecord;
import org.apache.pulsar.client.api.schema.SchemaDefinition;
import org.apache.pulsar.client.impl.schema.AvroSchema;
import org.apache.pulsar.client.impl.schema.SchemaTestUtils.Bar;
import org.apache.pulsar.client.impl.schema.SchemaTestUtils.Color;
import org.apache.pulsar.client.impl.schema.SchemaTestUtils.Foo;
import org.apache.pulsar.client.impl.schema.generic.GenericAvroSchema;
import org.testng.annotations.Test;

public class AvroEncodeBufferTest {

    private static final int THREADS = 8;
    private static final int MESSAGES_PER_THREAD = 2_000;

    private static AvroSchema<Foo> fooSchema() {
        return AvroSchema.of(SchemaDefinition.<Foo>builder().withPojo(Foo.class).build());
    }

    private static Foo foo(int thread, int message) {
        Foo foo = new Foo();
        foo.setField1("thread-" + thread + "-message-" + message);
        // A string of every length: Avro encodes the short ones, the long ones and the ones that are not
        // ASCII in different ways.
        foo.setField2(("汉字-" + message + "-").repeat(message % 300));
        foo.setField3(thread * MESSAGES_PER_THREAD + message);
        Bar bar = new Bar();
        bar.setField1(message % 2 == 0);
        foo.setField4(bar);
        foo.setColor(Color.values()[message % 2]);
        foo.setFieldUnableNull("not null");
        return foo;
    }

    @Test
    public void testThreadsEncodeAtTheSameTimeWithOneSchema() throws Exception {
        // One schema has one writer, which every thread uses.
        AvroSchema<Foo> schema = fooSchema();
        Queue<Map.Entry<Foo, byte[]>> encoded = new ConcurrentLinkedQueue<>();

        inParallel((thread) -> {
            for (int message = 0; message < MESSAGES_PER_THREAD; message++) {
                Foo foo = foo(thread, message);
                // Keep what was encoded: a buffer shared with another thread would corrupt it.
                encoded.add(Map.entry(foo, schema.encode(foo)));
            }
        });

        assertThat(encoded).hasSize(THREADS * MESSAGES_PER_THREAD);
        for (Map.Entry<Foo, byte[]> entry : encoded) {
            assertThat(schema.decode(entry.getValue())).isEqualTo(entry.getKey());
        }
    }

    @Test
    public void testThreadsEncodeGenericRecordsAtTheSameTimeWithOneSchema() throws Exception {
        GenericAvroSchema schema = new GenericAvroSchema(fooSchema().getSchemaInfo());
        Queue<Map.Entry<String, byte[]>> encoded = new ConcurrentLinkedQueue<>();

        inParallel((thread) -> {
            for (int message = 0; message < MESSAGES_PER_THREAD; message++) {
                String field1 = "thread-" + thread + "-message-" + message;
                GenericRecord record = schema.newRecordBuilder()
                        .set("field1", field1)
                        .set("field2", "汉字-".repeat(message % 300))
                        .set("field3", thread * MESSAGES_PER_THREAD + message)
                        .build();
                encoded.add(Map.entry(field1, schema.encode(record)));
            }
        });

        assertThat(encoded).hasSize(THREADS * MESSAGES_PER_THREAD);
        for (Map.Entry<String, byte[]> entry : encoded) {
            GenericRecord record = (GenericRecord) schema.decode(entry.getValue());
            assertThat(String.valueOf(record.getField("field1"))).isEqualTo(entry.getKey());
        }
    }

    @Test
    public void testWritesWhatTheAvroEncoderWrites() throws Exception {
        AvroSchema<Foo> schema = fooSchema();
        DatumWriter<Foo> reference = new ReflectDatumWriter<>(schema.getAvroSchema());
        for (int message = 0; message < 600; message++) {
            Foo foo = foo(0, message);
            assertThat(schema.encode(foo)).isEqualTo(encodedByAvro(reference, foo));
        }
    }

    @Test
    public void testThreadDropsTheBufferThatGrewForALargerMessage() {
        AvroWriter<String> writer = new AvroWriter<>(Schema.create(Schema.Type.STRING));
        String small = "s".repeat(16);
        String large = "l".repeat(1024 * 1024);
        String medium = "m".repeat(700 * 1024);

        writer.write(small);
        int capacityOfASmallBuffer = AvroEncodeBuffer.capacityOnThisThread();

        writer.write(large);
        int capacityOfALargeBuffer = AvroEncodeBuffer.capacityOnThisThread();
        assertThat(capacityOfALargeBuffer).isGreaterThan(1024 * 1024);

        // A thread that keeps encoding large messages keeps the large buffer.
        writer.write(medium);
        assertThat(AvroEncodeBuffer.capacityOnThisThread()).isEqualTo(capacityOfALargeBuffer);

        // A small message after them makes the thread drop it.
        writer.write(small);
        assertThat(AvroEncodeBuffer.capacityOnThisThread()).isEqualTo(capacityOfASmallBuffer);
    }

    @Test
    public void testWhatAFailedEncodingLeftIsNotInFrontOfTheNextMessage() {
        // fieldUnableNull is not nullable in a schema that only allows null where it is declared.
        AvroSchema<Foo> schema = AvroSchema.of(SchemaDefinition.<Foo>builder().withAlwaysAllowNull(false)
                .withPojo(Foo.class).build());
        AvroWriter<Foo> writer = new AvroWriter<>(schema.getAvroSchema());
        Foo invalid = foo(0, 400);
        invalid.setFieldUnableNull(null);
        assertThatThrownBy(() -> writer.write(invalid)).isInstanceOf(SchemaSerializationException.class);

        Foo valid = foo(0, 1);
        assertThat(writer.write(valid)).isEqualTo(new AvroWriter<Foo>(schema.getAvroSchema()).write(valid));
    }

    /** What Avro's buffered encoder writes into a stream of its own. */
    private static byte[] encodedByAvro(DatumWriter<Foo> writer, Foo foo) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(out, null);
        writer.write(foo, encoder);
        encoder.flush();
        return out.toByteArray();
    }

    private interface Body {
        void run(int thread) throws Exception;
    }

    private static void inParallel(Body body) throws Exception {
        CyclicBarrier start = new CyclicBarrier(THREADS);
        CountDownLatch done = new CountDownLatch(THREADS);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        for (int thread = 0; thread < THREADS; thread++) {
            int threadId = thread;
            new Thread(() -> {
                try {
                    start.await(30, TimeUnit.SECONDS);
                    body.run(threadId);
                } catch (Throwable t) {
                    failure.compareAndSet(null, t);
                } finally {
                    done.countDown();
                }
            }).start();
        }
        assertThat(done.await(5, TimeUnit.MINUTES)).isTrue();
        if (failure.get() != null) {
            throw new AssertionError(failure.get());
        }
    }
}
