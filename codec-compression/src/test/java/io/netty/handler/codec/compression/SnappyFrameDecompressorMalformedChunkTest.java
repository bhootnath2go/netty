/*
 * Copyright 2026 The Netty Project
 *
 * The Netty Project licenses this file to you under the Apache License,
 * version 2.0 (the "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations
 * under the License.
 */
package io.netty.handler.codec.compression;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.Unpooled;
import io.netty.util.CharsetUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Malformed compressed chunks must be rejected by {@link SnappyFrameDecompressor} whether checksum validation is
 * enabled or not, while valid (and fragmented) streams keep decoding to the same bytes.
 */
public class SnappyFrameDecompressorMalformedChunkTest {

    private static final byte[] EMPTY = new byte[0];
    private static final boolean[] CHECKSUM_MODES = { false, true };

    // Each malformed-chunk case runs once per checksum mode so that both outcomes are reported separately:
    // [1] validateChecksums=false, [2] validateChecksums=true.

    // TD1
    @ParameterizedTest(name = "[{index}] validateChecksums={0}")
    @ValueSource(booleans = { false, true })
    public void decodedLengthDifferentFromPreambleIsRejected(final boolean validateChecksums) {
        final byte[] abc = ascii("abc");
        assertAll(
                // Preamble says 5 bytes, content decodes to 3 bytes.
                () -> assertRejected(validateChecksums, "preamble 5 > decoded 3",
                        compressedChunk(checksum(abc), 0x05, 0x08, 'a', 'b', 'c')),
                // Preamble says 2 bytes, content decodes to 3 bytes.
                () -> assertRejected(validateChecksums, "preamble 2 < decoded 3",
                        compressedChunk(checksum(abc), 0x02, 0x08, 'a', 'b', 'c')));
    }

    // TD2
    @ParameterizedTest(name = "[{index}] validateChecksums={0}")
    @ValueSource(booleans = { false, true })
    public void incompletePreambleIsRejected(boolean validateChecksums) throws Exception {
        // Continuation bit set on the last byte of the chunk.
        assertRejected(validateChecksums, "incomplete preamble", compressedChunk(checksum(EMPTY), 0x80));
    }

    // TD3
    @ParameterizedTest(name = "[{index}] validateChecksums={0}")
    @ValueSource(booleans = { false, true })
    public void truncatedLiteralIsRejected(boolean validateChecksums) throws Exception {
        // Preamble 5, literal of 5 bytes, but only 2 bytes present.
        assertRejected(validateChecksums, "truncated literal",
                compressedChunk(checksum(EMPTY), 0x05, 0x10, 'a', 'b'));
    }

    // TD4
    @ParameterizedTest(name = "[{index}] validateChecksums={0}")
    @ValueSource(booleans = { false, true })
    public void truncatedCopyIsRejected(boolean validateChecksums) throws Exception {
        // Preamble 6, literal "ab", then a 1-byte-offset copy whose offset byte is missing.
        assertRejected(validateChecksums, "truncated copy",
                compressedChunk(checksum(ascii("ab")), 0x06, 0x04, 'a', 'b', 0x01));
    }

    // TD5
    @ParameterizedTest(name = "[{index}] validateChecksums={0}")
    @ValueSource(booleans = { false, true })
    public void headerShapedLeftoverIsRejected(boolean validateChecksums) throws Exception {
        byte[] netty = ascii("netty");
        int innerChecksum = checksum(netty);
        // Preamble 0, followed by bytes that form a complete, valid UNCOMPRESSED_DATA chunk. The checksum covers the
        // empty decoded output, so with validation enabled it matches and only the leftover tail is malformed.
        assertRejected(validateChecksums, "header-shaped leftover", compressedChunk(checksum(EMPTY),
                0x00,
                0x01, 0x09, 0x00, 0x00,
                innerChecksum & 0xff, innerChecksum >>> 8 & 0xff,
                innerChecksum >>> 16 & 0xff, innerChecksum >>> 24 & 0xff,
                'n', 'e', 't', 't', 'y'));
    }

    // TD6
    @Test
    public void validCompressedStreamDecodes() throws Exception {
        byte[] text = repetitiveText();
        byte[] tail = ascii("netty");
        byte[] expected = concat(text, tail);
        byte[] stream = stream(snappyCompressedChunk(text), uncompressedChunk(tail));
        for (boolean validateChecksums : CHECKSUM_MODES) {
            assertArrayEquals(expected, decode(stream, validateChecksums, stream.length),
                    "validateChecksums=" + validateChecksums);
        }
    }

    // TD7
    @Test
    public void selfOverlappingCopyDecodes() throws Exception {
        byte[] expected = ascii("ababababab");
        // Preamble 10, literal "ab", 1-byte-offset copy of length 8 at offset 2.
        byte[] stream = stream(compressedChunk(checksum(expected), 0x0a, 0x04, 'a', 'b', 0x11, 0x02));
        assertArrayEquals(expected, decode(stream, true, stream.length));
    }

    // TD8
    @Test
    public void fragmentedValidStreamDecodes() throws Exception {
        byte[] text = repetitiveText();
        byte[] tail = ascii("netty");
        byte[] overlap = ascii("ababababab");
        byte[] expected = concat(concat(text, tail), overlap);
        byte[] stream = stream(snappyCompressedChunk(text), uncompressedChunk(tail),
                compressedChunk(checksum(overlap), 0x0a, 0x04, 'a', 'b', 0x11, 0x02));
        assertArrayEquals(expected, decode(stream, true, 1));
    }

    private static void assertRejected(boolean validateChecksums, String scenario, byte[] chunk) throws Exception {
        try (Decompressor decompressor = SnappyFrameDecompressor.builder()
                .validateChecksums(validateChecksums).build(ByteBufAllocator.DEFAULT)) {
            ByteBuf in = Unpooled.wrappedBuffer(stream(chunk));
            assertEquals(Decompressor.Status.NEED_INPUT, decompressor.status());
            assertThrows(DecompressionException.class, () -> decompressor.addInput(in),
                    scenario + ", validateChecksums=" + validateChecksums);
        }
    }

    private static byte[] decode(byte[] stream, boolean validateChecksums, int fragmentSize) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (Decompressor decompressor = SnappyFrameDecompressor.builder()
                .validateChecksums(validateChecksums).build(ByteBufAllocator.DEFAULT)) {
            for (int i = 0; i < stream.length; i += fragmentSize) {
                drain(decompressor, out);
                int length = Math.min(fragmentSize, stream.length - i);
                decompressor.addInput(Unpooled.copiedBuffer(stream, i, length));
            }
            drain(decompressor, out);
            decompressor.endOfInput();
            assertEquals(Decompressor.Status.COMPLETE, decompressor.status());
        }
        return out.toByteArray();
    }

    private static void drain(Decompressor decompressor, ByteArrayOutputStream out) throws Exception {
        while (decompressor.status() == Decompressor.Status.NEED_OUTPUT) {
            ByteBuf buf = decompressor.takeOutput();
            try {
                byte[] bytes = new byte[buf.readableBytes()];
                buf.readBytes(bytes);
                out.write(bytes);
            } finally {
                buf.release();
            }
        }
    }

    private static byte[] stream(byte[]... chunks) {
        ByteBuf buf = Unpooled.buffer();
        try {
            // Stream identifier chunk: type 0xff, length 6, "sNaPpY".
            buf.writeByte(0xff);
            buf.writeMediumLE(6);
            buf.writeBytes(ascii("sNaPpY"));
            for (byte[] chunk : chunks) {
                buf.writeBytes(chunk);
            }
            byte[] bytes = new byte[buf.readableBytes()];
            buf.readBytes(bytes);
            return bytes;
        } finally {
            buf.release();
        }
    }

    private static byte[] compressedChunk(int checksum, int... content) {
        byte[] bytes = new byte[content.length];
        for (int i = 0; i < content.length; i++) {
            bytes[i] = (byte) content[i];
        }
        return chunk(0x00, checksum, bytes);
    }

    private static byte[] snappyCompressedChunk(byte[] data) {
        ByteBuf in = Unpooled.wrappedBuffer(data);
        ByteBuf out = Unpooled.buffer();
        try {
            new Snappy().encode(in, out, data.length);
            byte[] content = new byte[out.readableBytes()];
            out.readBytes(content);
            return chunk(0x00, checksum(data), content);
        } finally {
            in.release();
            out.release();
        }
    }

    private static byte[] uncompressedChunk(byte[] data) {
        return chunk(0x01, checksum(data), data);
    }

    private static byte[] chunk(int type, int checksum, byte[] content) {
        ByteBuf buf = Unpooled.buffer(8 + content.length);
        try {
            buf.writeByte(type);
            buf.writeMediumLE(4 + content.length);
            buf.writeIntLE(checksum);
            buf.writeBytes(content);
            byte[] bytes = new byte[buf.readableBytes()];
            buf.readBytes(bytes);
            return bytes;
        } finally {
            buf.release();
        }
    }

    private static int checksum(byte[] data) {
        return Snappy.calculateChecksum(Unpooled.wrappedBuffer(data));
    }

    private static byte[] repetitiveText() {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; sb.length() < 10 * 1024; i++) {
            sb.append("Netty is an asynchronous event-driven network application framework ").append(i % 7);
        }
        return ascii(sb.toString());
    }

    private static byte[] concat(byte[] a, byte[] b) {
        byte[] result = new byte[a.length + b.length];
        System.arraycopy(a, 0, result, 0, a.length);
        System.arraycopy(b, 0, result, a.length, b.length);
        return result;
    }

    private static byte[] ascii(String s) {
        return s.getBytes(CharsetUtil.US_ASCII);
    }
}
