/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.clickhouse;

import net.jpountz.lz4.LZ4FrameOutputStream;

import org.elasticsearch.test.ESTestCase;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;

import static org.hamcrest.Matchers.containsString;

public class ClickHouseArrowCompressionTests extends ESTestCase {

    private static final byte[] HEADER = { 0x04, 0x22, 0x4D, 0x18, 0x40, 0x40, 0x00 };
    private static final byte[] END_MARK = { 0, 0, 0, 0 };

    private static byte[] concat(byte[]... parts) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (byte[] part : parts) {
            out.writeBytes(part);
        }
        return out.toByteArray();
    }

    private static byte[] ascii(String text) {
        return text.getBytes(StandardCharsets.US_ASCII);
    }

    public void testDecodesLinkedBlocks() {
        byte[] frame = concat(
            HEADER,
            new byte[] { 8, 0, 0, (byte) 0x80 },
            ascii("abcdefgh"),
            new byte[] { 3, 0, 0, 0, 0x04, 0x08, 0x00 },
            END_MARK
        );

        assertEquals("abcdefghabcdefgh", new String(ClickHouseArrowCompression.decodeLz4Frames(frame, 16), StandardCharsets.US_ASCII));
    }

    public void testDecodesOverlappingMatchesAndLongLengths() {
        byte[] frame = concat(HEADER, new byte[] { 5, 0, 0, 0, 0x1F, 'a', 0x01, 0x00, 0x06 }, END_MARK);

        assertEquals("a".repeat(26), new String(ClickHouseArrowCompression.decodeLz4Frames(frame, 26), StandardCharsets.US_ASCII));
    }

    public void testDecodesLz4JavaFrames() throws IOException {
        byte[] data = ascii(randomAlphaOfLength(between(0, 200_000)));
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (LZ4FrameOutputStream lz4 = new LZ4FrameOutputStream(out)) {
            lz4.write(data);
        }

        assertArrayEquals(data, ClickHouseArrowCompression.decodeLz4Frames(out.toByteArray(), data.length));
    }

    public void testRejectsMalformedFrames() {
        byte[] linked = concat(HEADER, new byte[] { 8, 0, 0, (byte) 0x80 }, ascii("abcdefgh"), END_MARK);
        assertThat(
            expectThrows(IllegalArgumentException.class, () -> ClickHouseArrowCompression.decodeLz4Frames(linked, 9)).getMessage(),
            containsString("expected 9")
        );
        expectThrows(IllegalArgumentException.class, () -> ClickHouseArrowCompression.decodeLz4Frames(linked, 4));
        expectThrows(IllegalArgumentException.class, () -> ClickHouseArrowCompression.decodeLz4Frames(ascii("not lz4 at all"), 4));
        byte[] truncated = concat(HEADER, new byte[] { 8, 0, 0, (byte) 0x80 }, ascii("abc"));
        expectThrows(IllegalArgumentException.class, () -> ClickHouseArrowCompression.decodeLz4Frames(truncated, 8));
        byte[] offsetBeforeStart = concat(HEADER, new byte[] { 3, 0, 0, 0, 0x00, 0x05, 0x00 }, END_MARK);
        assertThat(
            expectThrows(IllegalArgumentException.class, () -> ClickHouseArrowCompression.decodeLz4Frames(offsetBeforeStart, 4))
                .getMessage(),
            containsString("offset out of range")
        );
    }
}
