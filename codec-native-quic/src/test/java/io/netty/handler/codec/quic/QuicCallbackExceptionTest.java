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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.IThrowableProxy;
import ch.qos.logback.classic.spi.StackTraceElementProxy;
import ch.qos.logback.core.read.ListAppender;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.handler.ssl.util.InsecureTrustManagerFactory;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.concurrent.Future;
import io.netty.util.concurrent.ImmediateExecutor;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Field;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

/**
 * Exceptions thrown by Java callbacks invoked from the native TLS layer must stay inside the callback: they must not
 * break an otherwise successful handshake and must not escape into a later, unrelated native call.
 *
 * <p>Failures are injected from test code only, by replacing private collections through reflection. Every injected
 * exception carries a synthetic message. The key logger used here never reads, stores or throws the key line it
 * receives, and failure messages name classes, loggers and counts only, so no key material can reach diagnostics.
 *
 * <p>Each test first checks that its fault fired, then that no injected exception escaped (into a channel pipeline,
 * or into a log event such as the DEBUG event {@link QuicheQuicCodec} writes when packet processing is aborted), and
 * only then checks the connection outcome. A connection that does not complete is reported as a timeout separately
 * from an escaped exception.
 */
public class QuicCallbackExceptionTest extends AbstractQuicTest {

    private static final String DISCLOSURE_MARKER = "SYNTHETIC-DISCLOSURE-MARKER-7f3c9a";
    private static final String[] KEY_LOG_LABELS = {
            "CLIENT_RANDOM", "CLIENT_EARLY_TRAFFIC_SECRET", "CLIENT_HANDSHAKE_TRAFFIC_SECRET",
            "SERVER_HANDSHAKE_TRAFFIC_SECRET", "CLIENT_TRAFFIC_SECRET_0", "SERVER_TRAFFIC_SECRET_0", "EXPORTER_SECRET"
    };
    private static final Set<String> CALLBACK_CLASSES = new HashSet<>(Arrays.asList(
            BoringSSLKeylogCallback.class.getName(),
            BoringSSLHandshakeCompleteCallback.class.getName(),
            BoringSSLSessionCallback.class.getName(),
            BoringSSLSessionTicketCallback.class.getName()));
    private static final String HOST = "localhost";
    private static final int PORT = 9999;
    private static final int NUM_BYTES = 10;
    private static final long WAIT_SECONDS = 3;
    private static final Executor EXECUTOR = ImmediateExecutor.INSTANCE;

    @Test
    public void testThrowingKeylogDoesNotBreakHandshake() throws Throwable {
        AtomicInteger faults = new AtomicInteger();
        QuicSslContext clientCtx = clientContextBuilder()
                .keylog((engine, ignoredKeyLine) -> {
                    faults.incrementAndGet();
                    throw new InjectedFailure("key logger");
                }).build();
        try (Harness harness = new Harness(serverContext(), clientCtx)) {
            Outcome first = harness.connect("first connection");
            assertThat(faults.get()).as("key logger fault fired").isPositive();
            harness.assertNoEscape(first);
            first.assertSucceeded();
            assertThat(first.channel.sslEngine().getSession().getCipherSuite())
                    .as("cipher suite recorded after the key logger threw")
                    .isNotNull();

            Outcome second = harness.connect("second connection");
            harness.assertNoEscape(second);
            second.assertSucceeded();
        }
    }

    @Test
    public void testThrowingKeylogIsLoggedWithoutKeyMaterial() throws Throwable {
        AtomicInteger faults = new AtomicInteger();
        QuicSslContext clientCtx = clientContextBuilder()
                .keylog((engine, ignoredKeyLine) -> {
                    faults.incrementAndGet();
                    throw new InjectedFailure("key logger " + DISCLOSURE_MARKER);
                }).build();
        List<ILoggingEvent> events;
        try (Harness harness = new Harness(serverContext(), clientCtx)) {
            harness.connect("connection with a throwing key logger");
            harness.settle();
            events = harness.logs.events();
        }
        assertThat(faults.get()).as("key logger fault fired").isPositive();

        int warnings = 0;
        for (ILoggingEvent event : events) {
            if (event.getLevel() == Level.WARN
                    && BoringSSLKeylogCallback.class.getName().equals(event.getLoggerName())) {
                warnings++;
            }
        }
        assertThat(warnings).as("WARN events from " + BoringSSLKeylogCallback.class.getName()).isPositive();

        for (ILoggingEvent event : events) {
            String text = eventText(event);
            if (text.contains(DISCLOSURE_MARKER)) {
                fail("log event from logger " + event.getLoggerName()
                        + " disclosed the synthetic marker from the key logger's exception message");
            }
            for (String label : KEY_LOG_LABELS) {
                if (text.contains(label)) {
                    fail("log event from logger " + event.getLoggerName() + " contains the key log label " + label);
                }
            }
        }
    }

    @Test
    public void testThrowingHandshakeCompleteCallbackKeepsConnection() throws Throwable {
        QuicSslContext clientCtx = clientContextBuilder().build();
        ThrowingOnHandshakeCompleteMap engines = new ThrowingOnHandshakeCompleteMap();
        setField(getField(clientCtx, "engineMap"), "engines", engines);
        try (Harness harness = new Harness(serverContext(), clientCtx)) {
            Outcome first = harness.connect("connection whose handshake completion callback threw");
            assertThat(engines.faults.get()).as("handshake completion fault fired").isPositive();
            harness.assertNoEscape(first);
            first.assertSucceeded();

            Outcome second = harness.connect("later connection");
            harness.assertNoEscape(second);
            second.assertSucceeded();
        }
    }

    @Test
    public void testThrowingSessionCallbackSavesNoSession() throws Throwable {
        QuicheQuicSslContext clientCtx = (QuicheQuicSslContext) clientContextBuilder().build();
        QuicClientSessionCache cache = clientCtx.getSessionCache();
        ThrowingPutMap sessions = ThrowingPutMap.replace(cache);
        sessions.throwOnPut = true;
        try (Harness harness = new Harness(serverContext(), clientCtx)) {
            Outcome first = harness.connect("connection whose session callback threw");
            assertThat(sessions.faults.get()).as("session save fault fired").isPositive();
            harness.assertNoEscape(first);
            first.assertSucceeded();
            assertThat(cache.hasSession(HOST, PORT)).as("session saved").isFalse();

            Outcome second = harness.connect("later connection");
            harness.assertNoEscape(second);
            second.assertSucceeded();
        }
    }

    @Test
    public void testThrowingTicketLookupFallsBackToFullHandshake() throws Throwable {
        QuicSslContext serverCtx = serverContextWithTicketKeys();
        QuicheQuicSslContext clientCtx = (QuicheQuicSslContext) clientContextBuilder().build();
        try (Harness harness = new Harness(serverCtx, clientCtx)) {
            Outcome first = harness.connect("connection that receives a ticket");
            harness.assertNoEscape(first);
            first.assertSucceeded();
            assertThat(clientCtx.getSessionCache().hasSession(HOST, PORT)).as("client holds a session").isTrue();

            Outcome control = harness.connect("control connection with working ticket keys");
            harness.assertNoEscape(control);
            control.assertSucceeded();
            assertThat(isSessionReused(control)).as("control connection resumed").isTrue();

            breakTicketLookup(serverCtx);

            Outcome resumed = harness.connect("resuming connection whose ticket lookup threw");
            harness.assertNoEscape(resumed);
            resumed.assertSucceeded();
            assertThat(isSessionReused(resumed)).as("session reused after the ticket lookup threw").isFalse();

            Outcome later = harness.connect("later connection");
            harness.assertNoEscape(later);
            later.assertSucceeded();
        }
    }

    @Test
    public void testSessionAndTicketCallbacksBothThrowing() throws Throwable {
        QuicSslContext serverCtx = serverContextWithTicketKeys();
        QuicheQuicSslContext clientCtx = (QuicheQuicSslContext) clientContextBuilder().build();
        try (Harness harness = new Harness(serverCtx, clientCtx)) {
            Outcome first = harness.connect("connection that receives a ticket");
            harness.assertNoEscape(first);
            first.assertSucceeded();

            Outcome control = harness.connect("control connection with working ticket keys");
            harness.assertNoEscape(control);
            control.assertSucceeded();
            assertThat(isSessionReused(control)).as("control connection resumed").isTrue();

            // The client keeps its ticket, so the next connection presents it to the failing server lookup. The server
            // still issues a new ticket with its other key, which the failing client session save then receives.
            ThrowingPutMap sessions = ThrowingPutMap.replace(clientCtx.getSessionCache());
            sessions.throwOnPut = true;
            breakTicketLookup(serverCtx);

            Outcome resumed = harness.connect("resuming connection whose session and ticket callbacks threw");
            assertThat(sessions.faults.get()).as("session save fault fired").isPositive();
            harness.assertNoEscape(resumed);
            resumed.assertSucceeded();

            Outcome later = harness.connect("later connection");
            harness.assertNoEscape(later);
            later.assertSucceeded();
        }
    }

    @Test
    public void testConcurrentHandshakesWithThrowingSessionCallback() throws Throwable {
        QuicheQuicSslContext clientCtx = (QuicheQuicSslContext) clientContextBuilder().build();
        ThrowingPutMap sessions = ThrowingPutMap.replace(clientCtx.getSessionCache());
        sessions.throwOnPut = true;
        try (Harness harness = new Harness(serverContext(), clientCtx)) {
            Pending first = harness.start("first concurrent connection");
            Pending second = harness.start("second concurrent connection");
            Outcome firstOutcome = first.await();
            Outcome secondOutcome = second.await();
            assertThat(sessions.faults.get()).as("session save faults fired").isGreaterThanOrEqualTo(2);
            harness.assertNoEscape(firstOutcome);
            harness.assertNoEscape(secondOutcome);
            firstOutcome.assertSucceeded();
            secondOutcome.assertSucceeded();
        }
    }

    private static QuicSslContextBuilder clientContextBuilder() {
        return QuicSslContextBuilder.forClient()
                .trustManager(InsecureTrustManagerFactory.INSTANCE)
                .applicationProtocols(QuicTestUtils.PROTOS);
    }

    private static QuicSslContext serverContext() {
        return QuicSslContextBuilder.forServer(
                        QuicTestUtils.SELF_SIGNED_CERTIFICATE.privateKey(), null,
                        QuicTestUtils.SELF_SIGNED_CERTIFICATE.certificate())
                .applicationProtocols(QuicTestUtils.PROTOS)
                .build();
    }

    private static QuicSslContext serverContextWithTicketKeys() {
        QuicSslContext serverCtx = serverContext();
        serverCtx.sessionContext().setTicketKeys(ticketKey((byte) 1));
        return serverCtx;
    }

    private static SslSessionTicketKey ticketKey(byte value) {
        byte[] name = new byte[SslSessionTicketKey.NAME_SIZE];
        byte[] hmacKey = new byte[SslSessionTicketKey.HMAC_KEY_SIZE];
        byte[] aesKey = new byte[SslSessionTicketKey.AES_KEY_SIZE];
        Arrays.fill(name, value);
        Arrays.fill(hmacKey, value);
        Arrays.fill(aesKey, value);
        return new SslSessionTicketKey(name, hmacKey, aesKey);
    }

    /**
     * Replaces the server's ticket keys with a new preferred key followed by a {@code null} entry. Tickets issued
     * with the previous key are no longer found among the valid keys, so their Java lookup reaches the {@code null}
     * entry and throws. New tickets are still issued with the new preferred key.
     */
    private static void breakTicketLookup(QuicSslContext serverCtx) throws Exception {
        BoringSSLSessionTicketCallback converter = new BoringSSLSessionTicketCallback();
        converter.setSessionTicketKeys(new SslSessionTicketKey[] { ticketKey((byte) 2) });
        byte[][] converted = (byte[][]) getField(converter, "sessionKeys");
        setField(getField(serverCtx, "sessionTicketCallback"), "sessionKeys", new byte[][] { converted[0], null });
    }

    private static boolean isSessionReused(Outcome outcome) {
        return ((QuicheQuicSslEngine) outcome.channel.sslEngine()).isSessionReused();
    }

    /**
     * Whether a throwable came from one of the TLS callbacks: an injected failure, or any exception thrown from a
     * callback class (such as the ticket lookup's {@link NullPointerException}).
     */
    static boolean isCallbackFailure(Throwable cause) {
        for (Throwable t = cause; t != null; t = t.getCause()) {
            if (t instanceof InjectedFailure) {
                return true;
            }
            for (StackTraceElement element : t.getStackTrace()) {
                if (CALLBACK_CLASSES.contains(element.getClassName())) {
                    return true;
                }
            }
        }
        return false;
    }

    static boolean isCallbackFailure(IThrowableProxy proxy) {
        for (IThrowableProxy p = proxy; p != null; p = p.getCause()) {
            if (InjectedFailure.class.getName().equals(p.getClassName())) {
                return true;
            }
            StackTraceElementProxy[] frames = p.getStackTraceElementProxyArray();
            if (frames != null) {
                for (StackTraceElementProxy frame : frames) {
                    if (CALLBACK_CLASSES.contains(frame.getStackTraceElement().getClassName())) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    private static String eventText(ILoggingEvent event) {
        StringBuilder sb = new StringBuilder();
        sb.append(event.getMessage()).append(' ').append(event.getFormattedMessage());
        if (event.getArgumentArray() != null) {
            sb.append(' ').append(Arrays.deepToString(event.getArgumentArray()));
        }
        for (IThrowableProxy proxy = event.getThrowableProxy(); proxy != null; proxy = proxy.getCause()) {
            sb.append(' ').append(proxy.getClassName()).append(' ').append(proxy.getMessage());
        }
        return sb.toString();
    }

    private static Object getField(Object target, String name) throws Exception {
        return findField(target.getClass(), name).get(target);
    }

    private static void setField(Object target, String name, Object value) throws Exception {
        findField(target.getClass(), name).set(target, value);
    }

    private static Field findField(Class<?> clazz, String name) throws NoSuchFieldException {
        for (Class<?> c = clazz; c != null; c = c.getSuperclass()) {
            try {
                Field field = c.getDeclaredField(name);
                field.setAccessible(true);
                return field;
            } catch (NoSuchFieldException ignore) {
                // Try the super class.
            }
        }
        throw new NoSuchFieldException(name);
    }

    /**
     * The failure injected into a callback. Its message is always synthetic.
     */
    static final class InjectedFailure extends RuntimeException {
        private static final long serialVersionUID = 1L;

        InjectedFailure(String what) {
            super("injected " + what + " failure");
        }
    }

    /**
     * Throws when the handshake completion callback looks up its engine, and behaves normally otherwise.
     */
    private static final class ThrowingOnHandshakeCompleteMap extends ConcurrentHashMap<Long, QuicheQuicSslEngine> {
        private static final long serialVersionUID = 1L;

        final AtomicInteger faults = new AtomicInteger();

        @Override
        public QuicheQuicSslEngine get(Object key) {
            for (StackTraceElement element : new Throwable().getStackTrace()) {
                if (BoringSSLHandshakeCompleteCallback.class.getName().equals(element.getClassName())) {
                    faults.incrementAndGet();
                    throw new InjectedFailure("handshake completion");
                }
            }
            return super.get(key);
        }
    }

    /**
     * Replaces the session map of a {@link QuicClientSessionCache}, keeping its entries, and throws on put once
     * enabled.
     */
    private static final class ThrowingPutMap extends LinkedHashMap<Object, Object> {
        private static final long serialVersionUID = 1L;

        final AtomicInteger faults = new AtomicInteger();
        volatile boolean throwOnPut;

        @SuppressWarnings("unchecked")
        static ThrowingPutMap replace(QuicClientSessionCache cache) throws Exception {
            ThrowingPutMap map = new ThrowingPutMap();
            Map<Object, Object> existing = (Map<Object, Object>) getField(cache, "sessions");
            synchronized (existing) {
                map.putAll(existing);
            }
            setField(cache, "sessions", map);
            return map;
        }

        @Override
        public Object put(Object key, Object value) {
            if (throwOnPut) {
                faults.incrementAndGet();
                throw new InjectedFailure("session callback");
            }
            return super.put(key, value);
        }
    }

    /**
     * Captures log events from every logger by adding an appender to the root logger, without removing or muting any
     * other appender. The {@link QuicheQuicCodec} logger is raised to DEBUG while capturing, because the codec logs an
     * exception that aborts packet processing at that level.
     */
    private static final class LogCapture implements AutoCloseable {
        private final Logger root = (Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
        private final Logger codec = (Logger) LoggerFactory.getLogger(QuicheQuicCodec.class);
        private final Level codecLevel;
        private final ListAppender<ILoggingEvent> appender = new ListAppender<>();

        LogCapture() {
            codecLevel = codec.getLevel();
            codec.setLevel(Level.DEBUG);
            appender.start();
            root.addAppender(appender);
        }

        List<ILoggingEvent> events() {
            synchronized (appender) {
                return new ArrayList<>(appender.list);
            }
        }

        @Override
        public void close() {
            root.detachAppender(appender);
            appender.stop();
            codec.setLevel(codecLevel);
        }
    }

    /**
     * Records callback failures that reach a channel pipeline, by location and class only, and passes on any other
     * exception.
     */
    @ChannelHandler.Sharable
    private static class EscapeRecorder extends ChannelInboundHandlerAdapter {
        private final String location;
        private final Queue<String> escapes;

        EscapeRecorder(String location, Queue<String> escapes) {
            this.location = location;
            this.escapes = escapes;
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            if (isCallbackFailure(cause)) {
                escapes.add(location + " pipeline: " + cause.getClass().getName());
            } else {
                ctx.fireExceptionCaught(cause);
            }
        }
    }

    /**
     * A server that opens a stream and writes {@link #NUM_BYTES} bytes to every connection, a client channel that
     * creates connections to it, and the escape recording around both.
     */
    private static final class Harness implements AutoCloseable {
        final LogCapture logs = new LogCapture();
        private final Queue<String> escapes = new ConcurrentLinkedQueue<>();
        private final Channel server;
        private final Channel client;
        private final InetSocketAddress address;

        Harness(QuicSslContext serverCtx, QuicSslContext clientCtx) throws Exception {
            Channel server = null;
            try {
                server = QuicTestUtils.newServer(QuicTestUtils.newQuicServerBuilder(EXECUTOR, serverCtx),
                        TestQuicTokenHandler.INSTANCE, new ServerHandler(escapes), new ChannelInboundHandlerAdapter());
                server.pipeline().addLast(new EscapeRecorder("server parent channel", escapes));
                address = (InetSocketAddress) server.localAddress();
                client = QuicTestUtils.newClient(QuicTestUtils.newQuicClientBuilder(EXECUTOR, clientCtx)
                        .sslEngineProvider(c -> clientCtx.newEngine(c.alloc(), HOST, PORT)));
                client.pipeline().addLast(new EscapeRecorder("client parent channel", escapes));
            } catch (Throwable cause) {
                if (server != null) {
                    server.close().sync();
                }
                logs.close();
                throw cause;
            }
            this.server = server;
        }

        Pending start(String description) {
            CountDownLatch received = new CountDownLatch(1);
            Future<QuicChannel> future = QuicTestUtils.newQuicChannelBootstrap(client)
                    .handler(new EscapeRecorder("client QUIC channel", escapes))
                    .streamHandler(new BytesCountingHandler(received))
                    .remoteAddress(address)
                    .connect();
            return new Pending(description, future, received);
        }

        Outcome connect(String description) throws InterruptedException {
            return start(description).await();
        }

        /**
         * Waits until both event loops have run everything queued so far, so escapes are recorded.
         */
        void settle() throws InterruptedException {
            client.eventLoop().submit(() -> { }).await(WAIT_SECONDS, TimeUnit.SECONDS);
            server.eventLoop().submit(() -> { }).await(WAIT_SECONDS, TimeUnit.SECONDS);
        }

        /**
         * Fails if a callback failure reached a channel pipeline or a log event from a logger other than the callback
         * classes' own loggers, naming the connection outcome so an escape is not mistaken for a timeout.
         */
        void assertNoEscape(Outcome outcome) throws InterruptedException {
            settle();
            List<String> found = new ArrayList<>(escapes);
            for (ILoggingEvent event : logs.events()) {
                if (!CALLBACK_CLASSES.contains(event.getLoggerName()) && event.getThrowableProxy() != null
                        && isCallbackFailure(event.getThrowableProxy())) {
                    found.add(event.getLevel() + " log event from " + event.getLoggerName() + ": "
                            + event.getThrowableProxy().getClassName());
                }
            }
            if (!found.isEmpty()) {
                fail(outcome.description + ": a callback exception escaped its callback " + found.size()
                        + " time(s) " + found + "; connection " + outcome.summary());
            }
        }

        @Override
        public void close() throws Exception {
            try {
                server.close().sync();
                client.close().sync();
            } finally {
                logs.close();
            }
        }
    }

    private static final class Pending {
        private final String description;
        private final Future<QuicChannel> future;
        private final CountDownLatch received;

        Pending(String description, Future<QuicChannel> future, CountDownLatch received) {
            this.description = description;
            this.future = future;
            this.received = received;
        }

        Outcome await() throws InterruptedException {
            Outcome outcome = new Outcome(description);
            try {
                outcome.channel = future.get(WAIT_SECONDS, TimeUnit.SECONDS);
                outcome.received = received.await(WAIT_SECONDS, TimeUnit.SECONDS);
            } catch (TimeoutException e) {
                outcome.timedOut = true;
            } catch (ExecutionException e) {
                outcome.failure = e.getCause() == null ? e : e.getCause();
            }
            return outcome;
        }
    }

    /**
     * The result of one connection attempt. Its messages name the failure class only, never a message.
     */
    private static final class Outcome {
        final String description;
        QuicChannel channel;
        boolean received;
        boolean timedOut;
        Throwable failure;

        Outcome(String description) {
            this.description = description;
        }

        String summary() {
            if (timedOut) {
                return "did not connect within " + WAIT_SECONDS + " seconds";
            }
            if (failure != null) {
                return "failed with " + failure.getClass().getName();
            }
            if (!received) {
                return "connected but did not receive " + NUM_BYTES + " bytes within " + WAIT_SECONDS + " seconds";
            }
            return "connected and received " + NUM_BYTES + " bytes";
        }

        void assertSucceeded() {
            if (timedOut || failure != null || !received) {
                fail(description + " " + summary() + ", with no escaped callback exception observed");
            }
            assertThat(channel.isActive()).as(description + " active").isTrue();
        }
    }

    @ChannelHandler.Sharable
    private static final class ServerHandler extends EscapeRecorder {
        ServerHandler(Queue<String> escapes) {
            super("server QUIC channel", escapes);
        }

        @Override
        public void channelActive(ChannelHandlerContext ctx) {
            ((QuicChannel) ctx.channel()).createStream(QuicStreamType.BIDIRECTIONAL,
                    new ChannelInboundHandlerAdapter() {
                        @Override
                        public void channelActive(ChannelHandlerContext ctx) {
                            ctx.writeAndFlush(ctx.alloc().directBuffer(NUM_BYTES).writeZero(NUM_BYTES))
                                    .addListener(f -> ctx.close());
                        }
                    });
            ctx.fireChannelActive();
        }
    }

    private static final class BytesCountingHandler extends ChannelInboundHandlerAdapter {
        private final CountDownLatch latch;
        private int bytes;

        BytesCountingHandler(CountDownLatch latch) {
            this.latch = latch;
        }

        @Override
        public void channelRead(ChannelHandlerContext ctx, Object msg) {
            bytes += ((ByteBuf) msg).readableBytes();
            ReferenceCountUtil.release(msg);
            if (bytes >= NUM_BYTES) {
                latch.countDown();
            }
        }
    }
}
