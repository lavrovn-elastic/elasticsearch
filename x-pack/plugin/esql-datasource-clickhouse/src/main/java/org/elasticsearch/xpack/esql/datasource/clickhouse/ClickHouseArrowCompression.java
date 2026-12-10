/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.clickhouse;

import net.jpountz.lz4.LZ4FrameOutputStream;

import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.compression.AbstractCompressionCodec;
import org.apache.arrow.vector.compression.CompressionCodec;
import org.apache.arrow.vector.compression.CompressionUtil;
import org.apache.arrow.vector.compression.NoCompressionCodec;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;

final class ClickHouseArrowCompression {

    static final long MAX_DECOMPRESSED_BUFFER_BYTES = Integer.MAX_VALUE - 8;

    static final CompressionCodec.Factory FACTORY = new CompressionCodec.Factory() {
        @Override
        public CompressionCodec createCodec(CompressionUtil.CodecType codecType) {
            return codecType == CompressionUtil.CodecType.LZ4_FRAME
                ? Lz4FrameCodec.INSTANCE
                : NoCompressionCodec.Factory.INSTANCE.createCodec(codecType);
        }

        @Override
        public CompressionCodec createCodec(CompressionUtil.CodecType codecType, int compressionLevel) {
            return createCodec(codecType);
        }
    };

    private ClickHouseArrowCompression() {}

    private static final int FRAME_MAGIC = 0x184D2204;
    private static final int SKIPPABLE_MAGIC_MASK = 0xFFFFFFF0;
    private static final int SKIPPABLE_MAGIC = 0x184D2A50;
    private static final int FLG_VERSION_MASK = 0xC0;
    private static final int FLG_VERSION_01 = 0x40;
    private static final int FLG_BLOCK_CHECKSUM = 0x10;
    private static final int FLG_CONTENT_SIZE = 0x08;
    private static final int FLG_CONTENT_CHECKSUM = 0x04;
    private static final int FLG_DICTIONARY_ID = 0x01;
    private static final int BLOCK_UNCOMPRESSED = 0x80000000;
    private static final int MIN_MATCH = 4;

    static byte[] decodeLz4Frames(byte[] in, int expectedLength) {
        byte[] out = new byte[expectedLength];
        int[] cursor = { 0, 0 };
        while (cursor[0] < in.length) {
            int magic = readIntLE(in, cursor[0]);
            cursor[0] += 4;
            if ((magic & SKIPPABLE_MAGIC_MASK) == SKIPPABLE_MAGIC) {
                cursor[0] = checkedAdd(cursor[0], Integer.toUnsignedLong(readIntLE(in, cursor[0])) + 4L, in.length);
                continue;
            }
            if (magic != FRAME_MAGIC) {
                throw malformed("not an LZ4 frame");
            }
            decodeFrame(in, out, cursor);
        }
        if (cursor[1] != expectedLength) {
            throw malformed("decoded " + cursor[1] + " bytes, expected " + expectedLength);
        }
        return out;
    }

    private static void decodeFrame(byte[] in, byte[] out, int[] cursor) {
        int flg = readByte(in, cursor[0]);
        if ((flg & FLG_VERSION_MASK) != FLG_VERSION_01) {
            throw malformed("unsupported LZ4 frame version");
        }
        if ((flg & FLG_DICTIONARY_ID) != 0) {
            throw malformed("LZ4 frames with a dictionary are not supported");
        }
        int headerLength = 2 + ((flg & FLG_CONTENT_SIZE) != 0 ? 8 : 0) + 1;
        cursor[0] = checkedAdd(cursor[0], headerLength, in.length);
        int blockChecksumLength = (flg & FLG_BLOCK_CHECKSUM) != 0 ? 4 : 0;
        while (true) {
            int blockSize = readIntLE(in, cursor[0]);
            cursor[0] += 4;
            if (blockSize == 0) {
                break;
            }
            boolean uncompressed = (blockSize & BLOCK_UNCOMPRESSED) != 0;
            int length = blockSize & ~BLOCK_UNCOMPRESSED;
            int blockEnd = checkedAdd(cursor[0], length, in.length);
            if (uncompressed) {
                copyLiterals(in, cursor[0], out, cursor[1], length);
                cursor[1] += length;
            } else {
                cursor[1] = decodeBlock(in, cursor[0], blockEnd, out, cursor[1]);
            }
            cursor[0] = checkedAdd(blockEnd, blockChecksumLength, in.length);
        }
        if ((flg & FLG_CONTENT_CHECKSUM) != 0) {
            cursor[0] = checkedAdd(cursor[0], 4, in.length);
        }
    }

    private static int decodeBlock(byte[] in, int pos, int end, byte[] out, int outPos) {
        while (pos < end) {
            int token = in[pos++] & 0xFF;
            int literals = token >>> 4;
            if (literals == 15) {
                int[] extended = readLength(in, pos, end, literals);
                literals = extended[0];
                pos = extended[1];
            }
            if (literals > end - pos) {
                throw malformed("literals run past the block");
            }
            copyLiterals(in, pos, out, outPos, literals);
            pos += literals;
            outPos += literals;
            if (pos == end) {
                break;
            }
            if (end - pos < 2) {
                throw malformed("truncated match offset");
            }
            int offset = (in[pos] & 0xFF) | ((in[pos + 1] & 0xFF) << 8);
            pos += 2;
            if (offset == 0 || offset > outPos) {
                throw malformed("match offset out of range");
            }
            int matchLength = token & 0x0F;
            if (matchLength == 15) {
                int[] extended = readLength(in, pos, end, matchLength);
                matchLength = extended[0];
                pos = extended[1];
            }
            matchLength += MIN_MATCH;
            if (matchLength > out.length - outPos) {
                throw malformed("decoded data is longer than declared");
            }
            for (int from = outPos - offset, i = 0; i < matchLength; i++) {
                out[outPos++] = out[from + i];
            }
        }
        return outPos;
    }

    private static int[] readLength(byte[] in, int pos, int end, int base) {
        long length = base;
        int next;
        do {
            if (pos >= end) {
                throw malformed("truncated length");
            }
            next = in[pos++] & 0xFF;
            length += next;
            if (length > MAX_DECOMPRESSED_BUFFER_BYTES) {
                throw malformed("length out of range");
            }
        } while (next == 255);
        return new int[] { (int) length, pos };
    }

    private static void copyLiterals(byte[] in, int pos, byte[] out, int outPos, int length) {
        if (length > out.length - outPos) {
            throw malformed("decoded data is longer than declared");
        }
        System.arraycopy(in, pos, out, outPos, length);
    }

    private static int readByte(byte[] in, int pos) {
        if (pos >= in.length) {
            throw malformed("truncated frame");
        }
        return in[pos] & 0xFF;
    }

    private static int readIntLE(byte[] in, int pos) {
        if (in.length - pos < 4) {
            throw malformed("truncated frame");
        }
        return (in[pos] & 0xFF) | ((in[pos + 1] & 0xFF) << 8) | ((in[pos + 2] & 0xFF) << 16) | ((in[pos + 3] & 0xFF) << 24);
    }

    private static int checkedAdd(int pos, long length, int limit) {
        long next = pos + length;
        if (length < 0 || next > limit) {
            throw malformed("truncated frame");
        }
        return (int) next;
    }

    private static IllegalArgumentException malformed(String reason) {
        return new IllegalArgumentException("ClickHouse sent a malformed LZ4 Arrow buffer: " + reason);
    }

    static final class Lz4FrameCodec extends AbstractCompressionCodec {

        static final Lz4FrameCodec INSTANCE = new Lz4FrameCodec();

        private Lz4FrameCodec() {}

        @Override
        protected ArrowBuf doCompress(BufferAllocator allocator, ArrowBuf uncompressedBuffer) {
            byte[] uncompressed = new byte[Math.toIntExact(uncompressedBuffer.writerIndex())];
            uncompressedBuffer.getBytes(0, uncompressed);
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            try (LZ4FrameOutputStream lz4 = new LZ4FrameOutputStream(out)) {
                lz4.write(uncompressed);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            byte[] compressed = out.toByteArray();
            ArrowBuf buffer = allocator.buffer(CompressionUtil.SIZE_OF_UNCOMPRESSED_LENGTH + compressed.length);
            buffer.setBytes(CompressionUtil.SIZE_OF_UNCOMPRESSED_LENGTH, compressed);
            buffer.writerIndex(CompressionUtil.SIZE_OF_UNCOMPRESSED_LENGTH + compressed.length);
            return buffer;
        }

        @Override
        protected ArrowBuf doDecompress(BufferAllocator allocator, ArrowBuf compressedBuffer) {
            long decompressedLength = readUncompressedLength(compressedBuffer);
            if (decompressedLength < 0 || decompressedLength > MAX_DECOMPRESSED_BUFFER_BYTES) {
                throw new IllegalArgumentException("ClickHouse sent an LZ4 Arrow buffer of invalid length [" + decompressedLength + "]");
            }
            long compressedLength = compressedBuffer.writerIndex() - CompressionUtil.SIZE_OF_UNCOMPRESSED_LENGTH;
            byte[] compressed = new byte[Math.toIntExact(compressedLength)];
            compressedBuffer.getBytes(CompressionUtil.SIZE_OF_UNCOMPRESSED_LENGTH, compressed);

            byte[] decompressed = decodeLz4Frames(compressed, (int) decompressedLength);

            ArrowBuf buffer = allocator.buffer(decompressedLength);
            buffer.setBytes(0, decompressed);
            buffer.writerIndex(decompressedLength);
            return buffer;
        }

        @Override
        public CompressionUtil.CodecType getCodecType() {
            return CompressionUtil.CodecType.LZ4_FRAME;
        }
    }
}
