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
package io.netty.handler.codec.quic;

import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.util.concurrent.ImmediateEventExecutor;
import io.netty.util.concurrent.Promise;
import org.jetbrains.annotations.Nullable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.concurrent.Executor;
import javax.net.ssl.SSLEngine;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Checks that a QUIC handshake with the standard test configuration negotiates the same protocol, cipher suite,
 * ALPN and transport parameters on the client and the server. Values expected to vary between connections, such as
 * session ids and connection ids, are not compared.
 */
public class QuicHandshakeNegotiationTest extends AbstractQuicTest {

    private static final String EXPECTED_PROTOCOL = "TLSv1.3";
    // The TLS 1.3 suite BoringSSL selects for this configuration on hosts with AES hardware.
    private static final String EXPECTED_CIPHER_SUITE = "TLS_AES_128_GCM_SHA256";

    @ParameterizedTest
    @MethodSource("newSslTaskExecutors")
    public void testNegotiatedHandshake(Executor executor) throws Throwable {
        Channel server = null;
        Channel channel = null;
        Promise<Negotiated> serverNegotiated = ImmediateEventExecutor.INSTANCE.newPromise();
        QuicChannelValidationHandler serverHandler = new QuicChannelValidationHandler() {
            @Override
            public void channelActive(ChannelHandlerContext ctx) {
                super.channelActive(ctx);
                serverNegotiated.trySuccess(Negotiated.of((QuicChannel) ctx.channel()));
            }
        };
        QuicChannelValidationHandler clientHandler = new QuicChannelValidationHandler();
        try {
            server = QuicTestUtils.newServer(executor, serverHandler, new ChannelInboundHandlerAdapter() {
                @Override
                public boolean isSharable() {
                    return true;
                }
            });
            channel = QuicTestUtils.newClient(executor);

            QuicChannel quicChannel = QuicTestUtils.newQuicChannelBootstrap(channel)
                    .handler(clientHandler)
                    .streamHandler(new ChannelInboundHandlerAdapter())
                    .remoteAddress(server.localAddress())
                    .connect().get();

            Negotiated client = Negotiated.of(quicChannel);
            Negotiated serverSide = serverNegotiated.sync().getNow();

            assertNegotiated(client);
            assertNegotiated(serverSide);
            assertThat(client.cipherSuite).isEqualTo(serverSide.cipherSuite);

            quicChannel.close().sync();
            serverHandler.assertState();
            clientHandler.assertState();
        } finally {
            QuicTestUtils.closeIfNotNull(channel);
            QuicTestUtils.closeIfNotNull(server);

            shutdown(executor);
        }
    }

    private static void assertNegotiated(Negotiated negotiated) {
        assertThat(negotiated.protocol).isEqualTo(EXPECTED_PROTOCOL);
        assertThat(negotiated.cipherSuite).isEqualTo(EXPECTED_CIPHER_SUITE);
        assertThat(negotiated.applicationProtocol).isEqualTo(QuicTestUtils.PROTOS[0]);

        // Both peers are configured the same way in QuicTestUtils, so each side sees the values it configured.
        QuicTransportParameters peer = negotiated.peerTransportParameters;
        assertThat(peer).isNotNull();
        assertThat(peer.maxIdleTimeout()).isEqualTo(5000L);
        assertThat(peer.initialMaxData()).isEqualTo(10000000L);
        assertThat(peer.initialMaxStreamDataBidiLocal()).isEqualTo(1000000L);
        assertThat(peer.initialMaxStreamDataBidiRemote()).isEqualTo(1000000L);
        assertThat(peer.initialMaxStreamDataUni()).isEqualTo(1000000L);
        assertThat(peer.initialMaxStreamsBidi()).isEqualTo(100L);
        assertThat(peer.initialMaxStreamsUni()).isEqualTo(100L);
    }

    private static final class Negotiated {
        final @Nullable String protocol;
        final @Nullable String cipherSuite;
        final @Nullable String applicationProtocol;
        final @Nullable QuicTransportParameters peerTransportParameters;

        private Negotiated(@Nullable String protocol, @Nullable String cipherSuite,
                           @Nullable String applicationProtocol,
                           @Nullable QuicTransportParameters peerTransportParameters) {
            this.protocol = protocol;
            this.cipherSuite = cipherSuite;
            this.applicationProtocol = applicationProtocol;
            this.peerTransportParameters = peerTransportParameters;
        }

        static Negotiated of(QuicChannel channel) {
            SSLEngine engine = channel.sslEngine();
            assertThat(engine).isInstanceOf(QuicheQuicSslEngine.class);
            // getApplicationProtocol() only exists on SSLEngine since Java 9, so use the Quiche engine directly.
            QuicheQuicSslEngine quicheEngine = (QuicheQuicSslEngine) engine;
            return new Negotiated(quicheEngine.getSession().getProtocol(),
                    quicheEngine.getSession().getCipherSuite(),
                    quicheEngine.getApplicationProtocol(),
                    channel.peerTransportParameters());
        }
    }
}
