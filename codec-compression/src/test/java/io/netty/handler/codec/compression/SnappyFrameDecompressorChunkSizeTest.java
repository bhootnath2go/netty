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
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Checks the ceiling on the declared length of a compressed-data chunk in {@link SnappyFrameDecompressor}: a
 * declaration above 393225 bytes (checksum included) is rejected from the chunk header, while valid chunks up to the
 * ceiling keep decoding to their original content, whole or fragmented.
 */
public class SnappyFrameDecompressorChunkSizeTest {

    private static final int CEILING = 393225;
    private static final int BLOCK_SIZE = 65536;
    private static final boolean[] VALIDATE_CHECKSUMS = { false, true };

    @Test
    public void testOversizedDeclarationIsRejectedFromHeader() throws Exception {
        for (boolean validateChecksums : VALIDATE_CHECKSUMS) {
            for (int declaredLength : new int[] { CEILING + 1, 16777215 }) {
                // Whole header, no body.
                try (Decompressor decompressor = newDecompressor(validateChecksums)) {
                    assertThat(decompressor.status()).isEqualTo(Decompressor.Status.NEED_INPUT);
                    ByteBuf in = streamIdentifier();
                    writeCompressedHeader(in, declaredLength);
                    assertThatThrownBy(() -> decompressor.addInput(in))
                            .as("declared %d, validateChecksums %s", declaredLength, validateChecksums)
                            .isInstanceOf(DecompressionException.class);
                }
                // Header split across two reads, no body.
                try (Decompressor decompressor = newDecompressor(validateChecksums)) {
                    ByteBuf header = Unpooled.buffer(4);
                    writeCompressedHeader(header, declaredLength);
                    ByteBuf first = streamIdentifier();
                    first.writeBytes(header, 2);
                    ByteBuf rest = header.readRetainedSlice(2);
                    header.release();

                    assertThat(decompressor.status()).isEqualTo(Decompressor.Status.NEED_INPUT);
                    decompressor.addInput(first);
                    assertThat(decompressor.status()).isEqualTo(Decompressor.Status.NEED_INPUT);
                    assertThatThrownBy(() -> decompressor.addInput(rest))
                            .as("split header declaring %d, validateChecksums %s", declaredLength, validateChecksums)
                            .isInstanceOf(DecompressionException.class);
                }
            }
        }
    }

    @Test
    public void testDeclarationAtCeilingWaitsForBody() throws Exception {
        for (boolean validateChecksums : VALIDATE_CHECKSUMS) {
            try (Decompressor decompressor = newDecompressor(validateChecksums)) {
                assertThat(decompressor.status()).isEqualTo(Decompressor.Status.NEED_INPUT);
                ByteBuf in = streamIdentifier();
                writeCompressedHeader(in, CEILING);
                decompressor.addInput(in);
                assertThat(decompressor.status()).isEqualTo(Decompressor.Status.NEED_INPUT);
            }
        }
    }

    @Test
    public void testValidHighRangeChunksDecodeToOriginalWholeAndFragmented() throws Exception {
        ByteBuf copyOriginal = repeatedBlock();
        ByteBuf literalOriginal = patternBlock();
        try {
            ByteBuf[] originals = { copyOriginal, literalOriginal };
            for (ByteBuf original : originals) {
                ByteBuf stream = streamIdentifier();
                try {
                    if (original == copyOriginal) {
                        writeCopyEncodedChunk(stream, original);
                    } else {
                        writeLiteralEncodedChunk(stream, original);
                    }
                    for (boolean validateChecksums : VALIDATE_CHECKSUMS) {
                        ByteBuf whole = decodeWhole(stream.duplicate(), validateChecksums);
                        ByteBuf fragmented = decodeFragmented(stream.duplicate(), validateChecksums);
                        try {
                            assertThat(whole).as("whole delivery, validateChecksums %s", validateChecksums)
                                    .isEqualTo(original);
                            assertThat(fragmented).as("fragmented delivery, validateChecksums %s", validateChecksums)
                                    .isEqualTo(original);
                            assertThat(fragmented).isEqualTo(whole);
                        } finally {
                            whole.release();
                            fragmented.release();
                        }
                    }
                } finally {
                    stream.release();
                }
            }
        } finally {
            copyOriginal.release();
            literalOriginal.release();
        }
    }

    @Test
    public void testTruncatedHighRangeChunkEmitsNothing() throws Exception {
        ByteBuf original = patternBlock();
        ByteBuf stream = streamIdentifier();
        try {
            int bodyStart = stream.writerIndex() + 4;
            writeLiteralEncodedChunk(stream, original);
            int truncatedLength = bodyStart + (stream.writerIndex() - bodyStart) / 2;
            for (boolean validateChecksums : VALIDATE_CHECKSUMS) {
                try (Decompressor decompressor = newDecompressor(validateChecksums)) {
                    assertThat(decompressor.status()).isEqualTo(Decompressor.Status.NEED_INPUT);
                    decompressor.addInput(stream.retainedSlice(0, truncatedLength));
                    assertThat(decompressor.status()).isEqualTo(Decompressor.Status.NEED_INPUT);
                    assertThatThrownBy(decompressor::endOfInput).isInstanceOf(DecompressionException.class);
                }
            }
        } finally {
            stream.release();
            original.release();
        }
    }

    private static Decompressor newDecompressor(boolean validateChecksums) throws DecompressionException {
        return SnappyFrameDecompressor.builder()
                .validateChecksums(validateChecksums)
                .build(ByteBufAllocator.DEFAULT);
    }

    private static ByteBuf streamIdentifier() {
        ByteBuf in = Unpooled.buffer();
        in.writeByte(0xff);
        in.writeMediumLE(6);
        in.writeByte('s');
        in.writeByte('N');
        in.writeByte('a');
        in.writeByte('P');
        in.writeByte('p');
        in.writeByte('Y');
        return in;
    }

    private static void writeCompressedHeader(ByteBuf out, int declaredLength) {
        out.writeByte(0x00);
        out.writeMediumLE(declaredLength);
    }

    private static void writePreamble(ByteBuf out) {
        // 65536 as a 4-byte varint.
        out.writeByte(0x80);
        out.writeByte(0x80);
        out.writeByte(0x84);
        out.writeByte(0x00);
    }

    /**
     * 327686 bytes: checksum, 4-byte preamble, a one-byte literal with a 1-byte length field, then 65535 one-byte
     * copies with a 4-byte offset of 1.
     */
    private static void writeCopyEncodedChunk(ByteBuf out, ByteBuf original) {
        int length = 4 + 4 + 3 + (BLOCK_SIZE - 1) * 5;
        assertThat(length).isEqualTo(327686);
        writeCompressedHeader(out, length);
        int start = out.writerIndex();
        out.writeIntLE(Snappy.calculateChecksum(original.duplicate()));
        writePreamble(out);
        out.writeByte(60 << 2);
        out.writeByte(0);
        out.writeByte(original.getByte(0));
        for (int i = 1; i < BLOCK_SIZE; i++) {
            out.writeByte(0x03);
            out.writeIntLE(1);
        }
        assertThat(out.writerIndex() - start).isEqualTo(length);
    }

    /**
     * 393224 bytes: checksum, 4-byte preamble, then 65536 one-byte literals each with a 4-byte length field.
     */
    private static void writeLiteralEncodedChunk(ByteBuf out, ByteBuf original) {
        int length = 4 + 4 + BLOCK_SIZE * 6;
        assertThat(length).isEqualTo(393224).isLessThanOrEqualTo(CEILING);
        writeCompressedHeader(out, length);
        int start = out.writerIndex();
        out.writeIntLE(Snappy.calculateChecksum(original.duplicate()));
        writePreamble(out);
        for (int i = 0; i < BLOCK_SIZE; i++) {
            out.writeByte(63 << 2);
            out.writeIntLE(0);
            out.writeByte(original.getByte(i));
        }
        assertThat(out.writerIndex() - start).isEqualTo(length);
    }

    private static ByteBuf repeatedBlock() {
        ByteBuf block = Unpooled.buffer(BLOCK_SIZE);
        for (int i = 0; i < BLOCK_SIZE; i++) {
            block.writeByte('a');
        }
        return block;
    }

    private static ByteBuf patternBlock() {
        ByteBuf block = Unpooled.buffer(BLOCK_SIZE);
        for (int i = 0; i < BLOCK_SIZE; i++) {
            block.writeByte(i * 31 + 7);
        }
        return block;
    }

    private static ByteBuf decodeWhole(ByteBuf stream, boolean validateChecksums) throws Exception {
        List<ByteBuf> pieces = new ArrayList<ByteBuf>();
        pieces.add(stream.retainedSlice());
        return decode(pieces, validateChecksums);
    }

    private static ByteBuf decodeFragmented(ByteBuf stream, boolean validateChecksums) throws Exception {
        List<ByteBuf> pieces = new ArrayList<ByteBuf>();
        // Stream identifier, then the chunk header split as 1 and 3 bytes, then the body in 4093-byte pieces.
        for (int size : new int[] { 10, 1, 3 }) {
            pieces.add(stream.readRetainedSlice(size));
        }
        while (stream.isReadable()) {
            pieces.add(stream.readRetainedSlice(Math.min(4093, stream.readableBytes())));
        }
        return decode(pieces, validateChecksums);
    }

    private static ByteBuf decode(List<ByteBuf> pieces, boolean validateChecksums) throws Exception {
        try (Decompressor decompressor = newDecompressor(validateChecksums)) {
            for (int i = 0; i < pieces.size(); i++) {
                assertThat(decompressor.status()).isEqualTo(Decompressor.Status.NEED_INPUT);
                decompressor.addInput(pieces.get(i));
                pieces.set(i, null);
            }
            assertThat(decompressor.status()).isEqualTo(Decompressor.Status.NEED_OUTPUT);
            ByteBuf output = decompressor.takeOutput();
            assertThat(decompressor.status()).isEqualTo(Decompressor.Status.NEED_INPUT);
            decompressor.endOfInput();
            assertThat(decompressor.status()).isEqualTo(Decompressor.Status.COMPLETE);
            return output;
        } finally {
            for (ByteBuf piece : pieces) {
                if (piece != null) {
                    piece.release();
                }
            }
        }
    }
}
