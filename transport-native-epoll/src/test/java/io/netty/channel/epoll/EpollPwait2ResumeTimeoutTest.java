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
package io.netty.channel.epoll;

import io.netty.channel.unix.FileDescriptor;
import io.netty.util.CharsetUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Checks the timeout that {@code netty_epoll_pwait2} passes to {@code epoll_pwait2} when a wait is resumed after
 * {@code EINTR}.
 * <p>
 * An interruption that lands on an exact monotonic second cannot be produced on demand, so the scripted tests read the
 * live {@code src/main/c/netty_epoll_native.c}, extract the real {@code timespec_add}, {@code timespec_sub},
 * {@code timespec_after} and {@code netty_epoll_pwait2}, and compile them with the system C compiler next to scripted
 * stand-ins for {@code clock_gettime} and {@code epoll_pwait2}. The stand-in records every timeout it receives and
 * rejects one whose nanosecond field is outside {@code [0, 1000000000)} with {@code EINVAL}; that rejection is
 * simulated and says nothing about how a particular kernel behaves. No live signal interrupts a real event loop here.
 * <p>
 * The remaining tests wait on the real kernel through {@link Native} and only check that an uninterrupted timed wait
 * does not return early.
 */
public class EpollPwait2ResumeTimeoutTest {

    private static final String[] EXTRACTED_FUNCTIONS = {
            "static inline void timespec_add(",
            "static inline void timespec_sub(",
            "static inline int timespec_after(",
            "static inline jint netty_epoll_pwait2("
    };

    private static final String HARNESS_PREFIX =
            "#define _GNU_SOURCE\n" +
            "#include <errno.h>\n" +
            "#include <stdio.h>\n" +
            "#include <stdlib.h>\n" +
            "#include <time.h>\n" +
            "typedef int jint;\n" +
            "typedef struct netty_test_env JNIEnv;\n" +
            "struct epoll_event;\n" +
            "static struct timespec script_times[16];\n" +
            "static int script_count;\n" +
            "static int clock_calls;\n" +
            "static int pwait_calls;\n" +
            "static int eintr_count;\n" +
            "static void netty_unix_errors_throwRuntimeExceptionErrorNo(JNIEnv* env, const char* msg, int err) {\n" +
            "    printf(\"THROW %d\\n\", err);\n" +
            "}\n" +
            "static int test_clock_gettime(clockid_t id, struct timespec* ts) {\n" +
            "    if (id != CLOCK_MONOTONIC || clock_calls >= script_count) { errno = EINVAL; return -1; }\n" +
            "    *ts = script_times[clock_calls++];\n" +
            "    return 0;\n" +
            "}\n" +
            "static int test_epoll_pwait2(int efd, struct epoll_event* ev, int len,\n" +
            "                             const struct timespec* t, const void* mask) {\n" +
            "    printf(\"CALL %ld %ld\\n\", (long) t->tv_sec, (long) t->tv_nsec);\n" +
            "    pwait_calls++;\n" +
            "    if (t->tv_sec < 0 || t->tv_nsec < 0 || t->tv_nsec >= 1000000000L) { errno = EINVAL; return -1; }\n" +
            "    if (pwait_calls <= eintr_count) { errno = EINTR; return -1; }\n" +
            "    return 0;\n" +
            "}\n" +
            "#define clock_gettime test_clock_gettime\n" +
            "#define epoll_pwait2 test_epoll_pwait2\n";

    private static final String HARNESS_MAIN =
            "int main(int argc, char** argv) {\n" +
            "    /* argv: timeout_sec timeout_nsec start_sec start_nsec [resume_sec resume_nsec]... */\n" +
            "    struct timespec timeout;\n" +
            "    int i;\n" +
            "    jint rc;\n" +
            "    if (argc < 5 || (argc - 5) % 2 != 0) { return 2; }\n" +
            "    timeout.tv_sec = atol(argv[1]);\n" +
            "    timeout.tv_nsec = atol(argv[2]);\n" +
            "    for (i = 3; i < argc; i += 2) {\n" +
            "        script_times[script_count].tv_sec = atol(argv[i]);\n" +
            "        script_times[script_count].tv_nsec = atol(argv[i + 1]);\n" +
            "        script_count++;\n" +
            "    }\n" +
            "    eintr_count = script_count - 1;\n" +
            "    rc = netty_epoll_pwait2(NULL, 0, NULL, 1, &timeout);\n" +
            "    printf(\"RC %d\\n\", rc);\n" +
            "    return 0;\n" +
            "}\n";

    @TempDir
    static File tempDir;

    private static File harness;

    // Scripted interruptions around the real production retry loop.

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    public void resumeExactlyOneSecondBeforeDeadlineUsesValidOneSecondTimeout() throws Exception {
        // Deadline 100.5 + 1.5 = 102.0; interrupted, then resumed at 101.0, exactly one second before it.
        ScriptedWait wait = runScriptedWait(1, 500000000, 100, 500000000, 101, 0);
        assertThat(wait.calls).containsExactly("1 500000000", "1 0");
        assertAllValid(wait);
        assertThat(wait.rc).isEqualTo(0);
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    public void resumeWithDeadlineJustBeforeSecondBoundary() throws Exception {
        ScriptedWait wait = runScriptedWait(1, 499999999, 100, 500000000, 101, 0);
        assertThat(wait.calls).containsExactly("1 499999999", "0 999999999");
        assertAllValid(wait);
        assertThat(wait.rc).isEqualTo(0);
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    public void resumeWithDeadlineJustAfterSecondBoundary() throws Exception {
        ScriptedWait wait = runScriptedWait(1, 500000001, 100, 500000000, 101, 0);
        assertThat(wait.calls).containsExactly("1 500000001", "1 1");
        assertAllValid(wait);
        assertThat(wait.rc).isEqualTo(0);
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    public void severalResumesWithDeadlineJustBeforeSecondBoundary() throws Exception {
        // Deadline 100.5 + 2.499999999 = 102.999999999; three interruptions.
        ScriptedWait wait = runScriptedWait(2, 499999999, 100, 500000000,
                100, 700000000, 101, 0, 101, 999999999);
        assertThat(wait.calls).containsExactly(
                "2 499999999", "2 299999999", "1 999999999", "1 0");
        assertAllValid(wait);
        assertThat(wait.rc).isEqualTo(0);
    }

    // Uninterrupted waits on the real kernel.

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    public void uninterruptedNonZeroTimedWaitDoesNotReturnEarly() throws Exception {
        assertRealWaitNotEarly(0, 300000000);
    }

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    public void uninterruptedShortTimedWaitDoesNotReturnEarly() throws Exception {
        assertRealWaitNotEarly(0, 20000000);
    }

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    public void uninterruptedWaitLongerThanOneSecondDoesNotReturnEarly() throws Exception {
        assertRealWaitNotEarly(1, 100000000);
    }

    private static void assertRealWaitNotEarly(int timeoutSec, int timeoutNs) throws IOException {
        assumeTrue(Epoll.isAvailable());
        long requestedMs = TimeUnit.SECONDS.toMillis(timeoutSec) + TimeUnit.NANOSECONDS.toMillis(timeoutNs);
        FileDescriptor epoll = Native.newEpollCreate();
        FileDescriptor timerFd = Native.newTimerFd();
        EpollEventArray array = new EpollEventArray(8);
        try {
            long startNs = System.nanoTime();
            long result = Native.epollWait(epoll, array, timerFd, timeoutSec, timeoutNs, 10);
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
            assertThat(Native.epollReady(result)).isEqualTo(0);
            assertThat(elapsedMs).isGreaterThanOrEqualTo(requestedMs - 1);
        } finally {
            array.free();
            timerFd.close();
            epoll.close();
        }
    }

    private static void assertAllValid(ScriptedWait wait) {
        for (String call : wait.calls) {
            String[] parts = call.split(" ");
            assertThat(Long.parseLong(parts[0])).as("tv_sec of %s", call).isGreaterThanOrEqualTo(0);
            assertThat(Long.parseLong(parts[1])).as("tv_nsec of %s", call).isBetween(0L, 999999999L);
        }
    }

    private static ScriptedWait runScriptedWait(long... args) throws Exception {
        File binary = harness();
        List<String> command = new ArrayList<String>();
        command.add(binary.getAbsolutePath());
        for (long arg : args) {
            command.add(Long.toString(arg));
        }
        String output = run(command);
        ScriptedWait wait = new ScriptedWait();
        for (String line : output.split("\n")) {
            if (line.startsWith("CALL ")) {
                wait.calls.add(line.substring(5).trim());
            } else if (line.startsWith("RC ")) {
                wait.rc = Integer.parseInt(line.substring(3).trim());
            } else if (line.startsWith("THROW ")) {
                throw new AssertionError("netty_epoll_pwait2 raised an exception: " + line);
            }
        }
        assertThat(wait.rc).as("harness output: %s", output).isNotNull();
        return wait;
    }

    private static synchronized File harness() throws Exception {
        if (harness != null) {
            return harness;
        }
        assumeTrue(System.getProperty("os.name", "").toLowerCase(Locale.ROOT).contains("linux"),
                "scripted epoll_pwait2 harness needs Linux");
        String compiler = findCompiler();
        assumeTrue(compiler != null, "scripted epoll_pwait2 harness needs a C compiler (cc or gcc) on PATH");

        String source = new String(Files.readAllBytes(nativeSource().toPath()), CharsetUtil.UTF_8);
        StringBuilder c = new StringBuilder(HARNESS_PREFIX);
        for (String signature : EXTRACTED_FUNCTIONS) {
            c.append(extractFunction(source, signature)).append('\n');
        }
        c.append(HARNESS_MAIN);

        File cFile = new File(tempDir, "pwait2_harness.c");
        Files.write(cFile.toPath(), c.toString().getBytes(CharsetUtil.UTF_8));
        File binary = new File(tempDir, "pwait2_harness");
        run(Arrays.asList(compiler, "-std=gnu99", "-o", binary.getAbsolutePath(), cFile.getAbsolutePath()));
        harness = binary;
        return binary;
    }

    private static File nativeSource() {
        String[] candidates = {
                "src/main/c/netty_epoll_native.c",
                "transport-native-epoll/src/main/c/netty_epoll_native.c"
        };
        for (String candidate : candidates) {
            File file = new File(candidate);
            if (file.isFile()) {
                return file;
            }
        }
        throw new AssertionError("netty_epoll_native.c not found from " + new File(".").getAbsolutePath());
    }

    private static String extractFunction(String source, String signature) {
        int start = source.indexOf(signature);
        assertThat(start).as("%s in netty_epoll_native.c", signature).isGreaterThanOrEqualTo(0);
        int open = source.indexOf('{', start);
        int depth = 0;
        for (int i = open; i < source.length(); i++) {
            char ch = source.charAt(i);
            if (ch == '{') {
                depth++;
            } else if (ch == '}') {
                depth--;
                if (depth == 0) {
                    return source.substring(start, i + 1);
                }
            }
        }
        throw new AssertionError("Unbalanced braces after " + signature);
    }

    private static String findCompiler() {
        String path = System.getenv("PATH");
        if (path == null) {
            return null;
        }
        for (String name : new String[] {"cc", "gcc"}) {
            for (String dir : path.split(File.pathSeparator)) {
                File candidate = new File(dir, name);
                if (candidate.isFile() && candidate.canExecute()) {
                    return candidate.getAbsolutePath();
                }
            }
        }
        return null;
    }

    private static String run(List<String> command) throws Exception {
        Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
        String output = readFully(process.getInputStream());
        assertThat(process.waitFor(30, TimeUnit.SECONDS)).as("%s finished", command).isTrue();
        assertThat(process.exitValue()).as("%s exit code, output:%n%s", command, output).isEqualTo(0);
        return output;
    }

    private static String readFully(InputStream in) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buffer = new byte[4096];
        int read;
        while ((read = in.read(buffer)) != -1) {
            out.write(buffer, 0, read);
        }
        return new String(out.toByteArray(), CharsetUtil.UTF_8);
    }

    private static final class ScriptedWait {
        final List<String> calls = new ArrayList<String>();
        Integer rc;
    }
}
