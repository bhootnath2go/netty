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

import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.util.concurrent.ImmediateExecutor;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Supplementary Unicode characters (for example emoji) in the qlog path, title or description must be preserved and
 * must not terminate the JVM. Each test runs the qlog setup in a separate child JVM so that a native abort shows up
 * as a failed assertion on the child's exit status instead of taking down the shared test JVM.
 */
public class QLogUnicodeTest extends AbstractQuicTest {

    // U+1F600 GRINNING FACE, a supplementary character encoded as a surrogate pair in Java.
    static final String EMOJI = "😀";

    static final int EXIT_OK = 0;
    static final int EXIT_UNEXPECTED = 1;
    static final int EXIT_NO_QLOG_FILE = 3;
    static final int EXIT_CONTENT_NOT_PRESERVED = 4;
    static final int EXIT_ENVIRONMENT = 10;

    enum Field {
        NONE,
        PATH,
        TITLE,
        DESCRIPTION
    }

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS)
    public void testOrdinaryQLogConfiguration(@TempDir Path dir) throws Exception {
        assertChildSucceeds(Field.NONE, dir);
    }

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS)
    public void testSupplementaryCharacterInPath(@TempDir Path dir) throws Exception {
        assertChildSucceeds(Field.PATH, dir);
    }

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS)
    public void testSupplementaryCharacterInTitle(@TempDir Path dir) throws Exception {
        assertChildSucceeds(Field.TITLE, dir);
    }

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS)
    public void testSupplementaryCharacterInDescription(@TempDir Path dir) throws Exception {
        assertChildSucceeds(Field.DESCRIPTION, dir);
    }

    private static void assertChildSucceeds(Field field, Path dir) throws Exception {
        String javaBin = System.getProperty("java.home") + File.separator + "bin" + File.separator + "java";
        List<String> command = new ArrayList<>();
        command.add(javaBin);
        // Keep a crashing child from leaving hs_err or replay files in the working directory.
        command.add("-XX:ErrorFile=" + dir.toAbsolutePath() + File.separator + "hs_err_pid%p.log");
        command.add("-XX:ReplayDataFile=" + dir.toAbsolutePath() + File.separator + "replay_pid%p.log");
        command.add("-cp");
        command.add(System.getProperty("java.class.path"));
        command.add(Child.class.getName());
        command.add(dir.toAbsolutePath().toString());
        command.add(field.name());

        ProcessBuilder builder = new ProcessBuilder(command).redirectErrorStream(true).directory(dir.toFile());
        // The path case needs the child to map file names to bytes as UTF-8.
        builder.environment().put("LC_ALL", "C.UTF-8");
        Process process = builder.start();
        String output;
        try (InputStream in = process.getInputStream()) {
            output = readAll(in);
        }
        boolean finished = process.waitFor(90, TimeUnit.SECONDS);
        if (!finished) {
            process.destroyForcibly();
        }
        assertThat(finished).as("child JVM finished, output:%n%s", output).isTrue();
        int exit = process.exitValue();
        if (exit == EXIT_ENVIRONMENT) {
            Assumptions.abort("child JVM cannot use UTF-8 file names: " + output);
        }
        assertThat(exit).as("child JVM exit status for emoji in %s, output:%n%s", field, output)
                .isEqualTo(EXIT_OK);
    }

    private static String readAll(InputStream in) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buffer = new byte[8192];
        int n;
        while ((n = in.read(buffer)) != -1) {
            out.write(buffer, 0, n);
        }
        return new String(out.toByteArray(), StandardCharsets.UTF_8);
    }

    /**
     * Runs in the child JVM: configures qlog with a supplementary character in the selected field, opens and closes
     * a QUIC connection, then checks that the trace was written at the exact path and keeps the title and description.
     */
    public static final class Child {

        private Child() {
        }

        public static void main(String[] args) {
            int exit;
            try {
                exit = run(new File(args[0]).toPath(), Field.valueOf(args[1]));
            } catch (Throwable cause) {
                cause.printStackTrace(System.out);
                exit = EXIT_UNEXPECTED;
            }
            System.out.flush();
            System.exit(exit);
        }

        private static int run(Path dir, Field field) throws Exception {
            String jnuEncoding = System.getProperty("sun.jnu.encoding", "");
            if (!"UTF-8".equalsIgnoreCase(jnuEncoding)) {
                System.out.println("sun.jnu.encoding=" + jnuEncoding);
                return EXIT_ENVIRONMENT;
            }
            Quic.ensureAvailability();

            Path path = dir.resolve("qlog-" + (field == Field.PATH ? EMOJI : "plain") + ".qlog");
            String title = "title-" + (field == Field.TITLE ? EMOJI : "plain");
            String description = "description-" + (field == Field.DESCRIPTION ? EMOJI : "plain");

            Channel server = QuicTestUtils.newServer(ImmediateExecutor.INSTANCE, new ChannelInboundHandlerAdapter(),
                    new ChannelInboundHandlerAdapter());
            Channel channel = QuicTestUtils.newClient(ImmediateExecutor.INSTANCE);
            try {
                QuicChannel quicChannel = QuicTestUtils.newQuicChannelBootstrap(channel)
                        .handler(new ChannelInboundHandlerAdapter())
                        .option(QuicChannelOption.QLOG, new QLogConfiguration(path.toString(), title, description))
                        .streamHandler(new ChannelInboundHandlerAdapter())
                        .remoteAddress((InetSocketAddress) server.localAddress())
                        .connect()
                        .get();
                QuicStreamChannel stream = quicChannel.createStream(QuicStreamType.BIDIRECTIONAL,
                        new ChannelInboundHandlerAdapter()).get();
                stream.writeAndFlush(Unpooled.directBuffer().writeZero(10)).sync();
                stream.close().sync();
                quicChannel.close().sync();
                quicChannel.closeFuture().sync();
            } finally {
                server.close().sync();
                channel.close().sync();
            }

            // The trace is written by the native side; wait a bounded time for it to appear at the exact path.
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (!Files.isRegularFile(path) || Files.size(path) == 0) {
                if (System.nanoTime() - deadline > 0) {
                    System.out.println("no qlog file at " + path + ", directory has " + listing(dir));
                    return EXIT_NO_QLOG_FILE;
                }
                Thread.sleep(50);
            }
            String content = new String(Files.readAllBytes(path), StandardCharsets.UTF_8);
            if (!containsJsonString(content, title) || !containsJsonString(content, description)) {
                System.out.println("qlog content does not contain title " + title + " and description " +
                        description + ": " + content);
                return EXIT_CONTENT_NOT_PRESERVED;
            }
            return EXIT_OK;
        }

        private static String listing(Path dir) {
            String[] names = dir.toFile().list();
            List<String> result = new ArrayList<>();
            if (names != null) {
                for (String name : names) {
                    result.add(name);
                }
            }
            return result.toString();
        }

        // The value may be written either as raw UTF-8 or with JSON \\uXXXX escapes; both preserve it.
        private static boolean containsJsonString(String content, String value) {
            if (content.contains(value)) {
                return true;
            }
            StringBuilder escaped = new StringBuilder();
            for (int i = 0; i < value.length(); i++) {
                char c = value.charAt(i);
                if (c < 0x80) {
                    escaped.append(c);
                } else {
                    escaped.append(String.format("\\u%04x", (int) c));
                }
            }
            return content.toLowerCase(Locale.ROOT).contains(escaped.toString());
        }
    }
}
