/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.clickhouse;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.TimeStampMilliTZVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.compression.CompressionUtil;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.ipc.message.IpcOption;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.junit.After;
import org.junit.Before;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.channels.Channels;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.NoSuchElementException;

import static org.hamcrest.Matchers.containsString;

public class ClickHouseResultCursorTests extends ESTestCase {

    private static final Schema SCHEMA = new Schema(
        List.of(
            new Field("n", FieldType.nullable(new ArrowType.Int(32, true)), null),
            new Field("s", FieldType.nullable(ArrowType.Utf8.INSTANCE), null),
            new Field("b", FieldType.nullable(ArrowType.Binary.INSTANCE), null),
            new Field("ts", FieldType.nullable(new ArrowType.Timestamp(TimeUnit.MILLISECOND, "UTC")), null)
        )
    );

    private BlockFactory blockFactory;

    @Before
    public void initBlockFactory() {
        blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
    }

    @After
    public void closeAllocator() {
        blockFactory.arrowAllocator().close();
    }

    private static Attribute attribute(String name, DataType type) {
        return new ReferenceAttribute(Source.EMPTY, null, name, type, Nullability.TRUE, null, false);
    }

    private byte[] arrowStream(int... batchSizes) throws IOException {
        return arrowStream(false, batchSizes);
    }

    private byte[] arrowStream(boolean lz4, int... batchSizes) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (
            BufferAllocator allocator = blockFactory.arrowAllocator().newChildAllocator("writer", 0, Long.MAX_VALUE);
            VectorSchemaRoot root = VectorSchemaRoot.create(SCHEMA, allocator);
            ArrowStreamWriter writer = lz4
                ? new ArrowStreamWriter(
                    root,
                    null,
                    Channels.newChannel(out),
                    IpcOption.DEFAULT,
                    ClickHouseArrowCompression.FACTORY,
                    CompressionUtil.CodecType.LZ4_FRAME
                )
                : new ArrowStreamWriter(root, null, out)
        ) {
            writer.start();
            int next = 0;
            for (int size : batchSizes) {
                root.allocateNew();
                IntVector n = (IntVector) root.getVector("n");
                VarCharVector s = (VarCharVector) root.getVector("s");
                VarBinaryVector b = (VarBinaryVector) root.getVector("b");
                TimeStampMilliTZVector ts = (TimeStampMilliTZVector) root.getVector("ts");
                for (int row = 0; row < size; row++, next++) {
                    if (next % 3 == 2) {
                        n.setNull(row);
                        s.setNull(row);
                        b.setNull(row);
                        ts.setNull(row);
                    } else {
                        n.setSafe(row, next);
                        s.setSafe(row, ("s" + next).getBytes(StandardCharsets.UTF_8));
                        b.setSafe(row, ("b" + next).getBytes(StandardCharsets.UTF_8));
                        ts.setSafe(row, 1_700_000_000_000L + next);
                    }
                }
                root.setRowCount(size);
                writer.writeBatch();
            }
            writer.end();
        }
        return out.toByteArray();
    }

    public void testReadsBatchesAndSkipsEmptyOnes() throws IOException {
        List<Attribute> attributes = List.of(
            attribute("ts", DataType.DATETIME),
            attribute("n", DataType.INTEGER),
            attribute("s", DataType.KEYWORD),
            attribute("b", DataType.KEYWORD)
        );
        byte[] stream = arrowStream(0, 3, 0, 2);
        try (ClickHouseResultCursor cursor = new ClickHouseResultCursor(new ByteArrayInputStream(stream), attributes, blockFactory)) {
            assertTrue(cursor.hasNext());
            Page first = cursor.next();
            try {
                assertEquals(3, first.getPositionCount());
                assertEquals(4, first.getBlockCount());
                LongBlock ts = first.getBlock(0);
                IntBlock n = first.getBlock(1);
                BytesRefBlock s = first.getBlock(2);
                BytesRefBlock b = first.getBlock(3);
                assertEquals(1_700_000_000_000L, ts.getLong(0));
                assertEquals(1, n.getInt(1));
                assertEquals(new BytesRef("s0"), s.getBytesRef(0, new BytesRef()));
                assertEquals(new BytesRef("b1"), b.getBytesRef(1, new BytesRef()));
                for (int i = 0; i < 4; i++) {
                    assertTrue(first.getBlock(i).isNull(2));
                }
            } finally {
                first.releaseBlocks();
            }

            assertTrue(cursor.hasNext());
            Page second = cursor.next();
            try {
                assertEquals(2, second.getPositionCount());
                IntBlock n = second.getBlock(1);
                assertEquals(3, n.getInt(0));
                assertEquals(4, n.getInt(1));
            } finally {
                second.releaseBlocks();
            }

            assertFalse(cursor.hasNext());
            expectThrows(NoSuchElementException.class, cursor::next);
        }
    }

    public void testReadsLz4FrameCompressedBuffers() throws IOException {
        List<Attribute> attributes = List.of(
            attribute("ts", DataType.DATETIME),
            attribute("n", DataType.INTEGER),
            attribute("b", DataType.KEYWORD)
        );
        byte[] stream = arrowStream(true, 5);
        try (ClickHouseResultCursor cursor = new ClickHouseResultCursor(new ByteArrayInputStream(stream), attributes, blockFactory)) {
            assertTrue(cursor.hasNext());
            Page page = cursor.next();
            try {
                assertEquals(5, page.getPositionCount());
                LongBlock ts = page.getBlock(0);
                IntBlock n = page.getBlock(1);
                BytesRefBlock b = page.getBlock(2);
                assertEquals(1_700_000_000_004L, ts.getLong(4));
                assertEquals(3, n.getInt(3));
                assertTrue(n.isNull(2));
                assertEquals(new BytesRef("b4"), b.getBytesRef(4, new BytesRef()));
            } finally {
                page.releaseBlocks();
            }
            assertFalse(cursor.hasNext());
        }
    }

    public void testReadsRowCountsWithoutColumns() throws IOException {
        byte[] stream = arrowStream(5);
        try (ClickHouseResultCursor cursor = new ClickHouseResultCursor(new ByteArrayInputStream(stream), List.of(), blockFactory)) {
            Page page = cursor.next();
            assertEquals(5, page.getPositionCount());
            assertEquals(0, page.getBlockCount());
            assertFalse(cursor.hasNext());
        }
    }

    public void testEmptyResult() throws IOException {
        byte[] stream = arrowStream();
        try (
            ClickHouseResultCursor cursor = new ClickHouseResultCursor(
                new ByteArrayInputStream(stream),
                List.of(attribute("n", DataType.INTEGER)),
                blockFactory
            )
        ) {
            assertFalse(cursor.hasNext());
        }
    }

    public void testMissingColumnFails() throws IOException {
        byte[] stream = arrowStream(1);
        try (
            ClickHouseResultCursor cursor = new ClickHouseResultCursor(
                new ByteArrayInputStream(stream),
                List.of(attribute("n", DataType.INTEGER), attribute("missing", DataType.KEYWORD)),
                blockFactory
            )
        ) {
            expectThrows(IllegalStateException.class, cursor::next);
        }
    }

    public void testTextResponseFailsWithTheText() {
        byte[] text = "Code: 60. DB::Exception: Unknown table expression identifier 'events'".getBytes(StandardCharsets.UTF_8);
        UncheckedIOException e = expectThrows(
            UncheckedIOException.class,
            () -> new ClickHouseResultCursor(new ByteArrayInputStream(text), List.of(attribute("n", DataType.INTEGER)), blockFactory)
        );
        assertThat(e.getCause().getMessage(), containsString("Code: 60. DB::Exception: Unknown table expression identifier 'events'"));
    }

    public void testErrorAppendedAfterBatchesFailsWithTheText() throws IOException {
        byte[] batches = arrowStream(2);
        byte[] stream = Arrays.copyOf(batches, batches.length - 8);
        byte[] text = "Code: 241. DB::Exception: Memory limit exceeded".getBytes(StandardCharsets.UTF_8);
        byte[] body = Arrays.copyOf(stream, stream.length + text.length);
        System.arraycopy(text, 0, body, stream.length, text.length);
        try (
            ClickHouseResultCursor cursor = new ClickHouseResultCursor(
                new ByteArrayInputStream(body),
                List.of(attribute("n", DataType.INTEGER)),
                blockFactory
            )
        ) {
            UncheckedIOException e = expectThrows(UncheckedIOException.class, cursor::next);
            assertThat(e.getCause().getMessage(), containsString("Memory limit exceeded"));
        }
    }
}
