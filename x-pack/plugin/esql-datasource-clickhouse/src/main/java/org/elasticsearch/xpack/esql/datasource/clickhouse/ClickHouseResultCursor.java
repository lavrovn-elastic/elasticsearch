/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.clickhouse;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.message.MessageChannelReader;
import org.apache.arrow.vector.types.Types;
import org.apache.arrow.vector.util.TransferPair;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.data.arrow.BytesRefArrowBlock;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.datasources.arrow.ArrowToEsql;
import org.elasticsearch.xpack.esql.datasources.spi.ResultCursor;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.channels.Channels;
import java.util.List;
import java.util.NoSuchElementException;

class ClickHouseResultCursor implements ResultCursor {

    private final InputStream body;
    private final List<Attribute> attributes;
    private final BlockFactory blockFactory;
    private final BufferAllocator allocator;
    private final ArrowStreamReader reader;
    private boolean hasNextBatch;

    ClickHouseResultCursor(InputStream body, List<Attribute> attributes, BlockFactory blockFactory) {
        this.body = body;
        this.attributes = attributes;
        this.blockFactory = blockFactory;
        this.allocator = blockFactory.arrowAllocator().newChildAllocator("clickhouse", 0, Long.MAX_VALUE);
        this.reader = new ArrowStreamReader(
            new MessageChannelReader(new ArrowFramingCheck(Channels.newChannel(body)), allocator),
            allocator,
            ClickHouseArrowCompression.FACTORY
        );
        try {
            this.hasNextBatch = advance();
        } catch (RuntimeException e) {
            try {
                close();
            } catch (IOException | RuntimeException suppressed) {
                e.addSuppressed(suppressed);
            }
            throw e;
        }
    }

    @Override
    public boolean hasNext() {
        return hasNextBatch;
    }

    @Override
    public Page next() {
        if (hasNextBatch == false) {
            throw new NoSuchElementException();
        }
        VectorSchemaRoot root = root();
        int rowCount = root.getRowCount();
        Block[] blocks = new Block[attributes.size()];
        try {
            for (int i = 0; i < blocks.length; i++) {
                String name = attributes.get(i).name();
                FieldVector vector = root.getVector(name);
                if (vector == null) {
                    throw new IllegalStateException("ClickHouse returned no column [" + name + "]");
                }
                blocks[i] = toBlock(vector, rowCount, blockFactory);
            }
            hasNextBatch = advance();
        } catch (RuntimeException e) {
            Releasables.closeExpectNoException(blocks);
            throw e;
        }
        return new Page(rowCount, blocks);
    }

    static Block toBlock(FieldVector vector, int rowCount, BlockFactory blockFactory) {
        if (vector.getValueCount() > rowCount) {
            vector.setValueCount(rowCount);
        }
        TransferPair transfer = vector.getTransferPair(blockFactory.arrowAllocator());
        transfer.transfer();
        try (FieldVector owned = (FieldVector) transfer.getTo()) {
            Types.MinorType type = owned.getMinorType();
            if (type == Types.MinorType.VARCHAR || type == Types.MinorType.VARBINARY) {
                return BytesRefArrowBlock.ofSanitizedUtf8(owned, blockFactory);
            }
            ArrowToEsql mapping = ArrowToEsql.forField(owned.getField());
            if (mapping == null) {
                throw new IllegalStateException("unsupported Arrow type [" + owned.getField().getType() + "] from ClickHouse");
            }
            return mapping.convert(owned, blockFactory);
        }
    }

    private VectorSchemaRoot root() {
        try {
            return reader.getVectorSchemaRoot();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private boolean advance() {
        try {
            while (reader.loadNextBatch()) {
                if (reader.getVectorSchemaRoot().getRowCount() > 0) {
                    return true;
                }
            }
            return false;
        } catch (IOException e) {
            throw new UncheckedIOException("failed to read the ClickHouse response", e);
        }
    }

    @Override
    public void cancel() {
        try {
            body.close();
        } catch (IOException e) {}
    }

    @Override
    public void close() throws IOException {
        try {
            reader.close();
        } finally {
            try {
                body.close();
            } finally {
                allocator.close();
            }
        }
    }
}
