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

import io.netty.util.CharsetUtil;
import io.netty.util.internal.PlatformDependent;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Verifies that the BoringSSL archives linked into the release native library were compiled with {@code NDEBUG},
 * so BoringSSL's debug {@code assert()} checks are compiled out. When {@code NDEBUG} is not defined every
 * {@code assert()} compiles into a call to glibc's {@code __assert_fail}, so the archives reference that symbol.
 */
public class BoringSSLReleaseAssertionsTest {

    private static final byte[] ASSERT_FAIL_SYMBOL = "__assert_fail".getBytes(CharsetUtil.US_ASCII);
    // Matches boringsslHomeBuildDir in codec-native-quic/pom.xml, relative to the module directory.
    private static final File BORINGSSL_BUILD_DIR = new File("target" + File.separator + "boringssl" +
            File.separator + "build");

    @BeforeAll
    public static void assumeLinux() {
        // The archive names and the assertion failure symbol are specific to Linux (glibc) builds.
        assumeTrue("linux".equals(PlatformDependent.normalizedOs()), "Only checked for Linux builds");
    }

    @Test
    public void testLibSslHasNoAssertions() throws IOException {
        assertNoAssertFailReference(new File(BORINGSSL_BUILD_DIR, "libssl.a"));
    }

    @Test
    public void testLibCryptoHasNoAssertions() throws IOException {
        assertNoAssertFailReference(new File(BORINGSSL_BUILD_DIR, "libcrypto.a"));
    }

    private static void assertNoAssertFailReference(File archive) throws IOException {
        assertThat(archive).as("BoringSSL archive built by the release build").isFile();
        byte[] content = Files.readAllBytes(archive.toPath());
        assertThat(indexOf(content, ASSERT_FAIL_SYMBOL))
                .as("%s references __assert_fail, so BoringSSL assert() checks are active", archive)
                .isEqualTo(-1);
    }

    private static int indexOf(byte[] content, byte[] needle) {
        outer:
        for (int i = 0; i <= content.length - needle.length; i++) {
            for (int j = 0; j < needle.length; j++) {
                if (content[i + j] != needle[j]) {
                    continue outer;
                }
            }
            return i;
        }
        return -1;
    }
}
