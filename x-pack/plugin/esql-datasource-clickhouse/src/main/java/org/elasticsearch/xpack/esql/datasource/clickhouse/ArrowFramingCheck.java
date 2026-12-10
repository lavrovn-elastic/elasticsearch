/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.clickhouse;

import org.apache.arrow.vector.ipc.ReadChannel;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.ReadableByteChannel;
import java.nio.charset.StandardCharsets;

final class ArrowFramingCheck extends ReadChannel {

    static final int MAX_METADATA_BYTES = 16 * 1024 * 1024;
    private static final int CONTINUATION_TOKEN = -1;
    private static final int PREFIX_BYTES = Integer.BYTES;
    private static final int MAX_ERROR_CHARS = 1024;

    private boolean metadataNext;

    ArrowFramingCheck(ReadableByteChannel channel) {
        super(channel);
    }

    @Override
    public int readFully(ByteBuffer buffer) throws IOException {
        boolean prefix = metadataNext == false && buffer.remaining() == PREFIX_BYTES;
        metadataNext = false;
        int read = super.readFully(buffer);
        if (prefix == false || read != PREFIX_BYTES) {
            return read;
        }
        int value = ByteBuffer.wrap(buffer.array(), 0, PREFIX_BYTES).order(ByteOrder.LITTLE_ENDIAN).getInt();
        if (value == CONTINUATION_TOKEN) {
            return read;
        }
        if (value < 0 || value > MAX_METADATA_BYTES) {
            throw new IOException("ClickHouse did not send an Arrow stream: " + describe(buffer.array()));
        }
        metadataNext = value > 0;
        return read;
    }

    private String describe(byte[] start) {
        ByteBuffer rest = ByteBuffer.allocate(MAX_ERROR_CHARS - start.length);
        try {
            super.readFully(rest);
        } catch (IOException e) {}
        byte[] text = new byte[start.length + rest.position()];
        System.arraycopy(start, 0, text, 0, start.length);
        System.arraycopy(rest.array(), 0, text, start.length, rest.position());
        return new String(text, StandardCharsets.UTF_8).replaceAll("\\p{Cntrl}", " ").trim();
    }
}
