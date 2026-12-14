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
package io.netty.handler.ssl;

import io.netty.bootstrap.Bootstrap;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.local.LocalAddress;
import io.netty.channel.local.LocalChannel;
import io.netty.channel.local.LocalIoHandler;
import io.netty.channel.local.LocalServerChannel;
import io.netty.pkitesting.CertificateBuilder;
import io.netty.pkitesting.CertificateBuilder.Algorithm;
import io.netty.pkitesting.X509Bundle;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.concurrent.Future;
import io.netty.util.concurrent.Promise;
import io.netty.util.internal.PlatformDependent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.ByteArrayInputStream;
import java.net.Socket;
import java.security.PrivateKey;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLSession;
import javax.net.ssl.X509ExtendedTrustManager;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Certificate chains signed by EdDSA and ML-DSA authorities, verified by the {@link SslProvider#OPENSSL} provider with
 * the JDK trust manager. All certificates are generated in memory for each test and trusted only by the client
 * context under test.
 */
public class OpenSslCertificateChainSignatureTest {

    private static final String ALGORITHM_CONSTRAINTS_FAILURE = "Algorithm constraints check failed";

    @BeforeEach
    public void assumeOpenSsl() {
        assumeTrue(OpenSsl.isAvailable(), "OpenSSL is not available");
    }

    @Test
    public void acceptsEd25519SignedChain() throws Exception {
        assertChainSignedByAuthorityAccepted(Algorithm.ed25519);
    }

    @Test
    public void acceptsEd448SignedChain() throws Exception {
        assertChainSignedByAuthorityAccepted(Algorithm.ed448);
    }

    @ParameterizedTest
    @EnumSource(value = Algorithm.class, names = {"mlDsa44", "mlDsa65", "mlDsa87"})
    public void acceptsMlDsaSignedChain(Algorithm algorithm) throws Exception {
        // The JDK verifies ML-DSA signatures since Java 24.
        assumeTrue(PlatformDependent.javaVersion() >= 24, "This JDK can't verify ML-DSA signatures");
        assertChainSignedByAuthorityAccepted(algorithm);
    }

    @Test
    public void acceptsEd448SignedLeafUnderEd25519SignedIntermediate() throws Exception {
        X509Bundle root = newAuthority(Algorithm.ed25519, "CN=Test Root");
        X509Bundle intermediate = new CertificateBuilder()
                .algorithm(Algorithm.ed448)
                .setIsCertificateAuthority(true)
                .subject("CN=Test Intermediate")
                .buildIssuedBy(root);
        X509Bundle leaf = newLeaf(intermediate);
        assertThat(intermediate.getCertificate().getSigAlgName()).isEqualTo("Ed25519");
        assertThat(leaf.getCertificate().getSigAlgName()).isEqualTo("Ed448");

        HandshakeResult result = handshake(root, leaf.getKeyPair().getPrivate(),
                leaf.getCertificate(), intermediate.getCertificate());

        assertAccepted(result, leaf);
    }

    @Test
    public void rejectsEd25519ChainWithAlteredEndEntity() throws Exception {
        X509Bundle ca = newAuthority(Algorithm.ed25519, "CN=Test CA");
        X509Bundle leaf = newLeaf(ca);

        HandshakeResult result = handshake(ca, leaf.getKeyPair().getPrivate(),
                alterSerialNumber(leaf.getCertificate()));

        assertRejectedBySignatureVerification(result);
    }

    @Test
    public void rejectsEd25519ChainWithAlteredIntermediate() throws Exception {
        X509Bundle root = newAuthority(Algorithm.ed25519, "CN=Test Root");
        X509Bundle intermediate = new CertificateBuilder()
                .algorithm(Algorithm.ed25519)
                .setIsCertificateAuthority(true)
                .subject("CN=Test Intermediate")
                .buildIssuedBy(root);
        X509Bundle leaf = newLeaf(intermediate);

        HandshakeResult result = handshake(root, leaf.getKeyPair().getPrivate(),
                leaf.getCertificate(), alterSerialNumber(intermediate.getCertificate()));

        assertRejectedBySignatureVerification(result);
    }

    @Test
    public void rejectsEcdsaChainWithAlteredEndEntity() throws Exception {
        X509Bundle ca = newAuthority(Algorithm.ecp256, "CN=Test CA");
        X509Bundle leaf = newLeaf(ca);

        HandshakeResult result = handshake(ca, leaf.getKeyPair().getPrivate(),
                alterSerialNumber(leaf.getCertificate()));

        assertRejectedBySignatureVerification(result);
    }

    /**
     * Converts the names the native libraries use for ML-DSA signature algorithms. This checks name conversion only,
     * not certificate verification.
     */
    @Test
    public void convertsMlDsaSignatureAlgorithmNames() {
        assertThat(SignatureAlgorithmConverter.toJavaName("mldsa44")).isEqualTo("ML-DSA-44");
        assertThat(SignatureAlgorithmConverter.toJavaName("mldsa65")).isEqualTo("ML-DSA-65");
        assertThat(SignatureAlgorithmConverter.toJavaName("mldsa87")).isEqualTo("ML-DSA-87");
        assertThat(SignatureAlgorithmConverter.toJavaName("ML-DSA-44")).isEqualTo("ML-DSA-44");
        assertThat(SignatureAlgorithmConverter.toJavaName("ML-DSA-65")).isEqualTo("ML-DSA-65");
        assertThat(SignatureAlgorithmConverter.toJavaName("ML-DSA-87")).isEqualTo("ML-DSA-87");
        assertThat(SignatureAlgorithmConverter.toJavaNames(new String[] {"mldsa65", "ecdsa_sha256", "mldsa44"}))
                .containsExactly("ML-DSA-65", "SHA256withECDSA", "ML-DSA-44");
    }

    private static void assertChainSignedByAuthorityAccepted(Algorithm algorithm) throws Exception {
        assumeTrue(algorithm.isSupported(), algorithm + " is not supported by this JDK");
        X509Bundle ca = newAuthority(algorithm, "CN=Test CA");
        X509Bundle leaf = newLeaf(ca);

        HandshakeResult result = handshake(ca, leaf.getKeyPair().getPrivate(), leaf.getCertificate());

        assertAccepted(result, leaf);
    }

    private static void assertAccepted(HandshakeResult result, X509Bundle leaf) throws Exception {
        assertThat(result.trustManagerFailure).as("trust manager rejection").isNull();
        assertThat(result.handshake.cause()).as("handshake failure").isNull();
        assertThat(result.handshake.getNow().getPeerCertificates()[0]).isEqualTo(leaf.getCertificate());
    }

    private static void assertRejectedBySignatureVerification(HandshakeResult result) {
        assertThat(result.handshake.cause()).as("handshake failure").isNotNull();
        assertThat(result.trustManagerFailure).as("trust manager rejection").isNotNull();
        assertThat(result.trustManagerFailure).as("trust manager rejection")
                .doesNotContain(ALGORITHM_CONSTRAINTS_FAILURE);
    }

    private static X509Bundle newAuthority(Algorithm algorithm, String subject) throws Exception {
        return new CertificateBuilder()
                .algorithm(algorithm)
                .setIsCertificateAuthority(true)
                .subject(subject)
                .buildSelfSigned();
    }

    private static X509Bundle newLeaf(X509Bundle issuer) throws Exception {
        return new CertificateBuilder()
                .algorithm(Algorithm.ecp256)
                .subject("CN=localhost")
                .addSanDnsName("localhost")
                .buildIssuedBy(issuer);
    }

    /**
     * Flips the lowest bit of the certificate's serial number in its DER encoding, so the issuer's signature no longer
     * matches the contents while names and keys still link the chain.
     */
    private static X509Certificate alterSerialNumber(X509Certificate certificate) throws Exception {
        byte[] encoded = certificate.getEncoded();
        byte[] serial = certificate.getSerialNumber().toByteArray();
        byte[] serialField = new byte[serial.length + 2];
        serialField[0] = 0x02; // INTEGER
        serialField[1] = (byte) serial.length;
        System.arraycopy(serial, 0, serialField, 2, serial.length);
        int index = indexOf(encoded, serialField);
        assertThat(index).as("serial number in the encoding").isPositive();
        encoded[index + serialField.length - 1] ^= 1;

        X509Certificate altered = (X509Certificate) CertificateFactory.getInstance("X.509")
                .generateCertificate(new ByteArrayInputStream(encoded));
        assertThat(altered.getSerialNumber()).isNotEqualTo(certificate.getSerialNumber());
        assertThat(altered.getSubjectX500Principal()).isEqualTo(certificate.getSubjectX500Principal());
        return altered;
    }

    private static int indexOf(byte[] array, byte[] target) {
        outer:
        for (int i = 0; i <= array.length - target.length; i++) {
            for (int j = 0; j < target.length; j++) {
                if (array[i + j] != target[j]) {
                    continue outer;
                }
            }
            return i;
        }
        return -1;
    }

    private static HandshakeResult handshake(X509Bundle trusted, PrivateKey key, X509Certificate... chain)
            throws Exception {
        RecordingTrustManager trustManager = new RecordingTrustManager(
                (X509ExtendedTrustManager) trusted.toTrustManagerFactory().getTrustManagers()[0]);
        SslContext serverContext = SslContextBuilder.forServer(key, chain)
                .sslProvider(SslProvider.JDK)
                .protocols("TLSv1.3")
                .build();
        SslContext clientContext = SslContextBuilder.forClient()
                .trustManager(trustManager)
                .sslProvider(SslProvider.OPENSSL)
                .protocols("TLSv1.3")
                .build();
        Future<SSLSession> handshake = connect(serverContext, clientContext);
        return new HandshakeResult(handshake, trustManager.failure);
    }

    private static Future<SSLSession> connect(SslContext serverContext, SslContext clientContext) throws Exception {
        MultiThreadIoEventLoopGroup group = new MultiThreadIoEventLoopGroup(1, LocalIoHandler.newFactory());
        LocalAddress serverAddress = new LocalAddress(OpenSslCertificateChainSignatureTest.class);
        Channel serverChannel = null;
        Channel clientChannel = null;
        try {
            serverChannel = new ServerBootstrap()
                    .channel(LocalServerChannel.class)
                    .group(group)
                    .childHandler(new ChannelInitializer<Channel>() {
                        @Override
                        protected void initChannel(Channel ch) {
                            ch.pipeline().addLast(serverContext.newHandler(ch.alloc()));
                        }
                    })
                    .bind(serverAddress).sync().channel();

            final Promise<SSLSession> promise = group.next().newPromise();
            clientChannel = new Bootstrap()
                    .channel(LocalChannel.class)
                    .group(group)
                    .handler(new ChannelInitializer<Channel>() {
                        @Override
                        protected void initChannel(Channel ch) {
                            final SslHandler handler = clientContext.newHandler(ch.alloc(), "localhost", 0);
                            ch.pipeline().addLast(handler).addLast(new ChannelInboundHandlerAdapter() {
                                @Override
                                public void userEventTriggered(ChannelHandlerContext ctx, Object evt) {
                                    if (evt instanceof SslHandshakeCompletionEvent) {
                                        SslHandshakeCompletionEvent event = (SslHandshakeCompletionEvent) evt;
                                        if (event.isSuccess()) {
                                            promise.trySuccess(handler.engine().getSession());
                                        } else {
                                            promise.tryFailure(event.cause());
                                        }
                                        return;
                                    }
                                    ctx.fireUserEventTriggered(evt);
                                }

                                @Override
                                public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
                                    promise.tryFailure(cause);
                                }
                            });
                        }
                    })
                    .connect(serverAddress).sync().channel();

            assertThat(promise.await(30, TimeUnit.SECONDS)).as("handshake completed").isTrue();
            return promise;
        } finally {
            if (clientChannel != null) {
                clientChannel.close().sync();
            }
            if (serverChannel != null) {
                serverChannel.close().sync();
            }
            group.shutdownGracefully(10, 1000, TimeUnit.MILLISECONDS).syncUninterruptibly();
            ReferenceCountUtil.release(clientContext);
            ReferenceCountUtil.release(serverContext);
        }
    }

    private static final class HandshakeResult {
        final Future<SSLSession> handshake;
        final String trustManagerFailure;

        HandshakeResult(Future<SSLSession> handshake, String trustManagerFailure) {
            this.handshake = handshake;
            this.trustManagerFailure = trustManagerFailure;
        }
    }

    /**
     * Delegates every check to the JDK trust manager unchanged and keeps the reason it rejected a server chain, which
     * the OpenSSL engine otherwise reports only as a general handshake failure.
     */
    private static final class RecordingTrustManager extends X509ExtendedTrustManager {
        private final X509ExtendedTrustManager delegate;
        volatile String failure;

        RecordingTrustManager(X509ExtendedTrustManager delegate) {
            this.delegate = delegate;
        }

        private CertificateException record(CertificateException e) {
            failure = e.toString();
            return e;
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String authType, SSLEngine engine)
                throws CertificateException {
            try {
                delegate.checkServerTrusted(chain, authType, engine);
            } catch (CertificateException e) {
                throw record(e);
            }
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String authType, Socket socket)
                throws CertificateException {
            try {
                delegate.checkServerTrusted(chain, authType, socket);
            } catch (CertificateException e) {
                throw record(e);
            }
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String authType) throws CertificateException {
            try {
                delegate.checkServerTrusted(chain, authType);
            } catch (CertificateException e) {
                throw record(e);
            }
        }

        @Override
        public void checkClientTrusted(X509Certificate[] chain, String authType, SSLEngine engine)
                throws CertificateException {
            delegate.checkClientTrusted(chain, authType, engine);
        }

        @Override
        public void checkClientTrusted(X509Certificate[] chain, String authType, Socket socket)
                throws CertificateException {
            delegate.checkClientTrusted(chain, authType, socket);
        }

        @Override
        public void checkClientTrusted(X509Certificate[] chain, String authType) throws CertificateException {
            delegate.checkClientTrusted(chain, authType);
        }

        @Override
        public X509Certificate[] getAcceptedIssuers() {
            return delegate.getAcceptedIssuers();
        }
    }
}
