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

import com.ning.compress.lzf.LZFEncoder;
import io.netty.buffer.AbstractByteBufAllocator;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.buffer.UnpooledHeapByteBuf;
import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static com.ning.compress.lzf.LZFChunk.BLOCK_TYPE_COMPRESSED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * {@link LzfDecompressor} stages input without a backing array in a heap buffer. That buffer must be released when
 * copying into it or accessing its array fails.
 */
public class LzfDecompressorStagingBufferTest {

    // TD9
    @Test
    public void stagingBufferReleasedWhenCopyFails() throws Exception {
        assertStagingBufferReleased(new StagingFailingAllocator(true, false));
    }

    // TD10
    @Test
    public void stagingBufferReleasedWhenArrayAccessFails() throws Exception {
        assertStagingBufferReleased(new StagingFailingAllocator(false, true));
    }

    private static void assertStagingBufferReleased(StagingFailingAllocator allocator) throws Exception {
        byte[] data = new byte[1024];
        Arrays.fill(data, (byte) 'a');
        byte[] encoded = LZFEncoder.safeEncode(data);
        assertEquals(BLOCK_TYPE_COMPRESSED, encoded[2], "test input must be a compressed LZF chunk");

        ByteBuf in = Unpooled.directBuffer(encoded.length).writeBytes(encoded);
        assertFalse(in.hasArray(), "test input must not have a backing array");

        Throwable failure = null;
        try (Decompressor decompressor = LzfDecompressor.builder().build(allocator)) {
            assertEquals(Decompressor.Status.NEED_INPUT, decompressor.status());
            decompressor.addInput(in);
            assertEquals(Decompressor.Status.NEED_OUTPUT, decompressor.status());
            assertThrows(StagingFailure.class, decompressor::takeOutput);
        } catch (Throwable t) {
            failure = t;
        }
        ByteBuf staging = allocator.staging;
        int refCnt = staging == null ? 0 : staging.refCnt();
        if (refCnt > 0) {
            // Avoid leaking from the test itself when the decompressor did not release it.
            staging.release(refCnt);
        }
        if (failure != null) {
            // Report the original problem rather than masking it with the staging-buffer checks below.
            if (failure instanceof Error) {
                throw (Error) failure;
            }
            throw (Exception) failure;
        }
        assertNotNull(staging, "the decompressor must have allocated a heap staging buffer");
        assertEquals(0, refCnt, "heap staging buffer must be released");
    }

    private static final class StagingFailure extends RuntimeException {
        private static final long serialVersionUID = 1L;

        StagingFailure(String message) {
            super(message);
        }
    }

    /**
     * Allocator whose first heap buffer (the staging buffer) fails on copy or on array access.
     */
    private static final class StagingFailingAllocator extends AbstractByteBufAllocator {
        private final boolean failCopy;
        private final boolean failArray;
        ByteBuf staging;

        StagingFailingAllocator(boolean failCopy, boolean failArray) {
            super(false);
            this.failCopy = failCopy;
            this.failArray = failArray;
        }

        @Override
        protected ByteBuf newHeapBuffer(int initialCapacity, int maxCapacity) {
            if (staging != null) {
                return new UnpooledHeapByteBuf(this, initialCapacity, maxCapacity);
            }
            staging = new UnpooledHeapByteBuf(this, initialCapacity, maxCapacity) {
                @Override
                public ByteBuf setBytes(int index, ByteBuf src, int srcIndex, int length) {
                    if (failCopy) {
                        throw new StagingFailure("copy into staging buffer failed");
                    }
                    return super.setBytes(index, src, srcIndex, length);
                }

                @Override
                public byte[] array() {
                    if (failArray) {
                        throw new StagingFailure("staging buffer array access failed");
                    }
                    return super.array();
                }
            };
            return staging;
        }

        @Override
        protected ByteBuf newDirectBuffer(int initialCapacity, int maxCapacity) {
            return Unpooled.directBuffer(initialCapacity, maxCapacity);
        }

        @Override
        public boolean isDirectBufferPooled() {
            return false;
        }
    }
}
