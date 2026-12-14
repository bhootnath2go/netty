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
package io.netty.handler.codec.http2;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.compression.SnappyFrameEncoder;
import io.netty.handler.codec.compression.ZlibCodecFactory;
import io.netty.handler.codec.compression.ZlibWrapper;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.util.CharsetUtil;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

/**
 * Flow-control tests for {@link DelegatingDecompressorFrameListener} when a single compressed unit is larger than
 * the default 65,535-byte flow-control window and produces no output until it is complete.
 */
public class DelegatingDecompressorFlowControlTest {

    private static final int STREAM_ID = 3;
    private static final int OTHER_STREAM_ID = 5;
    private static final int PLAIN_SIZE = 65536;

    @Test
    public void largeSnappyUnitWithoutEndStreamIsDeliveredInOrder() throws Exception {
        byte[] plain = randomBytes(PLAIN_SIZE);
        byte[] encoded = encode(SnappyFrameEncoder.snappyEncoderWithJumboFrames(), plain);
        assertThat(encoded.length).isGreaterThan(Http2CodecUtil.DEFAULT_WINDOW_SIZE);

        Peers peers = new Peers();
        try {
            peers.sendHeaders(STREAM_ID, "snappy");
            peers.sendData(STREAM_ID, encoded, false);

            assertThat(peers.clientHasPending(STREAM_ID))
                    .as("client still has DATA it cannot send for the stream")
                    .isFalse();
            assertThat(peers.received(STREAM_ID)).isEqualTo(plain);
            peers.assertNoErrors();
        } finally {
            peers.close();
        }
    }

    @Test
    public void framesWithoutOutputReturnStreamAndConnectionCredit() throws Exception {
        byte[] encoded = encode(SnappyFrameEncoder.snappyEncoderWithJumboFrames(), randomBytes(PLAIN_SIZE));
        byte[] firstPart = Arrays.copyOf(encoded, 3 * Http2CodecUtil.DEFAULT_MAX_FRAME_SIZE);

        Peers peers = new Peers();
        try {
            peers.sendHeaders(STREAM_ID, "snappy");
            peers.sendData(STREAM_ID, firstPart, false);

            assertThat(peers.received(STREAM_ID)).isEmpty();
            Http2Stream stream = peers.serverConnection.stream(STREAM_ID);
            assertThat(peers.serverFlow.unconsumedBytes(stream))
                    .as("unconsumed bytes on the stream")
                    .isZero();
            assertThat(peers.serverFlow.unconsumedBytes(peers.serverConnection.connectionStream()))
                    .as("unconsumed bytes on the connection")
                    .isZero();
        } finally {
            peers.close();
        }
    }

    @Test
    public void creditReturnedEqualsBytesReceivedForLargeUnit() throws Exception {
        byte[] plain = randomBytes(PLAIN_SIZE);
        byte[] encoded = encode(SnappyFrameEncoder.snappyEncoderWithJumboFrames(), plain);

        Peers peers = new Peers();
        try {
            peers.sendHeaders(STREAM_ID, "snappy");
            peers.sendData(STREAM_ID, encoded, false);
            peers.sendData(STREAM_ID, new byte[0], true);

            assertThat(peers.serverFlow.received)
                    .as("bytes received on the wire")
                    .isEqualTo(encoded.length);
            assertThat(peers.serverFlow.consumed)
                    .as("bytes returned to flow control")
                    .isEqualTo(peers.serverFlow.received);
            peers.assertNoErrors();
        } finally {
            peers.close();
        }
    }

    @Test
    public void ordinaryCompressedTransferBelowWindowIsDelivered() throws Exception {
        StringBuilder text = new StringBuilder();
        for (int i = 0; i < 200; i++) {
            text.append("Ordinary compressed HTTP/2 content, line ").append(i).append('\n');
        }
        byte[] plain = text.toString().getBytes(CharsetUtil.UTF_8);

        String[] encodings = {"gzip", "deflate", "snappy"};
        for (String encoding : encodings) {
            byte[] encoded = encode(encoderFor(encoding), plain);
            assertThat(encoded.length).isLessThan(Http2CodecUtil.DEFAULT_WINDOW_SIZE);

            Peers peers = new Peers();
            try {
                peers.sendHeaders(STREAM_ID, encoding);
                peers.sendData(STREAM_ID, encoded, true);

                assertThat(peers.received(STREAM_ID)).as(encoding).isEqualTo(plain);
                assertThat(peers.endedStreams).as(encoding).contains(STREAM_ID);
                Http2Stream stream = peers.serverConnection.stream(STREAM_ID);
                if (stream != null) {
                    assertThat(peers.serverFlow.unconsumedBytes(stream)).as(encoding).isZero();
                }
                assertThat(peers.serverFlow.unconsumedBytes(peers.serverConnection.connectionStream()))
                        .as(encoding)
                        .isZero();
            } finally {
                peers.close();
            }
        }
    }

    @Test
    public void resetMidLargeUnitKeepsConnectionCarryingOtherStreams() throws Exception {
        byte[] encoded = encode(SnappyFrameEncoder.snappyEncoderWithJumboFrames(), randomBytes(PLAIN_SIZE));
        byte[] small = "a small body on another stream".getBytes(CharsetUtil.UTF_8);
        byte[] smallEncoded = encode(new SnappyFrameEncoder(), small);

        Peers peers = new Peers();
        try {
            peers.sendHeaders(STREAM_ID, "snappy");
            peers.sendData(STREAM_ID, encoded, false);
            peers.resetStream(STREAM_ID);

            peers.sendHeaders(OTHER_STREAM_ID, "snappy");
            peers.sendData(OTHER_STREAM_ID, smallEncoded, true);

            assertThat(peers.received(OTHER_STREAM_ID)).isEqualTo(small);
            assertThat(peers.endedStreams).contains(OTHER_STREAM_ID);
            assertThat(peers.clientHasPending(OTHER_STREAM_ID)).isFalse();
            assertThat(peers.serverFlow.unconsumedBytes(peers.serverConnection.connectionStream()))
                    .as("unconsumed bytes on the connection")
                    .isZero();
        } finally {
            peers.close();
        }
    }

    private static ChannelHandler encoderFor(String encoding) {
        if ("gzip".equals(encoding)) {
            return ZlibCodecFactory.newZlibEncoder(ZlibWrapper.GZIP);
        }
        if ("deflate".equals(encoding)) {
            return ZlibCodecFactory.newZlibEncoder(ZlibWrapper.ZLIB);
        }
        return new SnappyFrameEncoder();
    }

    private static byte[] randomBytes(int size) {
        byte[] bytes = new byte[size];
        new Random(42).nextBytes(bytes);
        return bytes;
    }

    private static byte[] encode(ChannelHandler encoder, byte[] plain) {
        EmbeddedChannel channel = new EmbeddedChannel(encoder);
        channel.writeOutbound(Unpooled.wrappedBuffer(plain));
        channel.finish();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (;;) {
            ByteBuf buf = channel.readOutbound();
            if (buf == null) {
                break;
            }
            byte[] bytes = ByteBufUtil.getBytes(buf);
            out.write(bytes, 0, bytes.length);
            buf.release();
        }
        return out.toByteArray();
    }

    /**
     * Counts the bytes the server receives in DATA frames and the bytes it returns to flow control.
     */
    private static final class CountingLocalFlowController extends DefaultHttp2LocalFlowController {
        long received;
        long consumed;

        CountingLocalFlowController(Http2Connection connection) {
            super(connection);
        }

        @Override
        public void receiveFlowControlledFrame(Http2Stream stream, ByteBuf data, int padding, boolean endOfStream)
                throws Http2Exception {
            super.receiveFlowControlledFrame(stream, data, padding, endOfStream);
            received += data.readableBytes() + padding;
        }

        @Override
        public boolean consumeBytes(Http2Stream stream, int numBytes) throws Http2Exception {
            boolean result = super.consumeBytes(stream, numBytes);
            consumed += numBytes;
            return result;
        }
    }

    /**
     * Records what the application on the server and the client see.
     */
    private static final class RecordingListener extends Http2FrameAdapter {
        int resets;
        int goAways;

        @Override
        public int onDataRead(ChannelHandlerContext ctx, int streamId, ByteBuf data, int padding,
                              boolean endOfStream) {
            int processed = data.readableBytes() + padding;
            byte[] bytes = ByteBufUtil.getBytes(data);
            ByteArrayOutputStream out = receivedByStream.get(streamId);
            if (out == null) {
                out = new ByteArrayOutputStream();
                receivedByStream.put(streamId, out);
            }
            out.write(bytes, 0, bytes.length);
            if (endOfStream) {
                endedStreams.add(streamId);
            }
            return processed;
        }

        @Override
        public void onRstStreamRead(ChannelHandlerContext ctx, int streamId, long errorCode) {
            resets++;
        }

        @Override
        public void onGoAwayRead(ChannelHandlerContext ctx, int lastStreamId, long errorCode, ByteBuf debugData) {
            goAways++;
        }

        private final Map<Integer, ByteArrayOutputStream> receivedByStream =
                new HashMap<Integer, ByteArrayOutputStream>();
        private final Set<Integer> endedStreams = new HashSet<Integer>();
    }

    /**
     * A client and a server HTTP/2 connection handler connected through two {@link EmbeddedChannel}s. The client's
     * remote flow controller enforces the peer's window and splits DATA into frames of the default maximum size.
     */
    private static final class Peers {
        final DefaultHttp2Connection serverConnection = new DefaultHttp2Connection(true);
        final CountingLocalFlowController serverFlow = new CountingLocalFlowController(serverConnection);
        final RecordingListener serverApp = new RecordingListener();
        final Set<Integer> endedStreams = serverApp.endedStreams;
        final EmbeddedChannel serverChannel;

        final DefaultHttp2Connection clientConnection = new DefaultHttp2Connection(false);
        final RecordingListener clientApp = new RecordingListener();
        final Http2ConnectionHandler clientHandler;
        final EmbeddedChannel clientChannel;

        Peers() throws Exception {
            serverConnection.local().flowController(serverFlow);
            Http2ConnectionHandler serverHandler = new Http2ConnectionHandlerBuilder()
                    .connection(serverConnection)
                    .frameListener(new DelegatingDecompressorFrameListener(serverConnection, serverApp, 0))
                    .build();
            serverChannel = new EmbeddedChannel(serverHandler);

            clientHandler = new Http2ConnectionHandlerBuilder()
                    .connection(clientConnection)
                    .frameListener(clientApp)
                    .build();
            clientChannel = new EmbeddedChannel(clientHandler);
            pump();
        }

        ChannelHandlerContext clientCtx() {
            return clientChannel.pipeline().context(clientHandler);
        }

        void sendHeaders(int streamId, String contentEncoding) throws Exception {
            Http2Headers headers = new DefaultHttp2Headers()
                    .method("POST")
                    .scheme("http")
                    .authority("localhost")
                    .path("/")
                    .set(HttpHeaderNames.CONTENT_ENCODING, contentEncoding);
            ChannelHandlerContext ctx = clientCtx();
            clientHandler.encoder().writeHeaders(ctx, streamId, headers, 0, false, ctx.newPromise());
            pump();
        }

        void sendData(int streamId, byte[] bytes, boolean endOfStream) throws Exception {
            ChannelHandlerContext ctx = clientCtx();
            clientHandler.encoder().writeData(ctx, streamId, Unpooled.wrappedBuffer(bytes), 0, endOfStream,
                    ctx.newPromise());
            pump();
        }

        void resetStream(int streamId) throws Exception {
            ChannelHandlerContext ctx = clientCtx();
            clientHandler.resetStream(ctx, streamId, Http2Error.CANCEL.code(), ctx.newPromise());
            pump();
        }

        boolean clientHasPending(int streamId) {
            Http2Stream stream = clientConnection.stream(streamId);
            return stream != null && clientConnection.remote().flowController().hasFlowControlled(stream);
        }

        byte[] received(int streamId) {
            ByteArrayOutputStream out = serverApp.receivedByStream.get(streamId);
            return out == null ? new byte[0] : out.toByteArray();
        }

        void assertNoErrors() {
            assertThat(clientApp.resets).as("RST_STREAM frames sent by the server").isZero();
            assertThat(clientApp.goAways).as("GOAWAY frames sent by the server").isZero();
            assertThat(serverApp.resets).as("RST_STREAM frames sent by the client").isZero();
            assertThat(serverApp.goAways).as("GOAWAY frames sent by the client").isZero();
        }

        /**
         * Moves bytes between the two channels until neither side has anything left to write.
         */
        void pump() throws Exception {
            for (int i = 0; i < 1000; i++) {
                clientChannel.flush();
                serverChannel.flush();
                boolean moved = false;
                for (;;) {
                    Object msg = clientChannel.readOutbound();
                    if (msg == null) {
                        break;
                    }
                    serverChannel.writeInbound(msg);
                    moved = true;
                }
                for (;;) {
                    Object msg = serverChannel.readOutbound();
                    if (msg == null) {
                        break;
                    }
                    clientChannel.writeInbound(msg);
                    moved = true;
                }
                if (!moved) {
                    return;
                }
            }
            fail("the peers kept exchanging bytes without settling");
        }

        /**
         * Closes every stream that is still active first, so the handlers release queued and buffered data and their
         * graceful shutdown does not wait for those streams, then closes both channels.
         */
        void close() throws Http2Exception {
            closeActiveStreams(serverConnection);
            closeActiveStreams(clientConnection);
            clientChannel.finishAndReleaseAll();
            serverChannel.finishAndReleaseAll();
        }

        private static void closeActiveStreams(Http2Connection connection) throws Http2Exception {
            connection.forEachActiveStream(new Http2StreamVisitor() {
                @Override
                public boolean visit(Http2Stream stream) {
                    stream.close();
                    return true;
                }
            });
        }
    }
}
