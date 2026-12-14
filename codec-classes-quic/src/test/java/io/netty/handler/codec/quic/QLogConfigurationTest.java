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

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class QLogConfigurationTest {

    @Test
    public void testNulInAnyFieldIsRejected() {
        assertThatThrownBy(() -> new QLogConfiguration("qlog\u0000.qlog", "title", "description"))
                .as("NUL in path")
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new QLogConfiguration("qlog.qlog", "ti\u0000tle", "description"))
                .as("NUL in title")
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new QLogConfiguration("qlog.qlog", "title", "descr\u0000iption"))
                .as("NUL in description")
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void testPathOfOnlyNulIsRejected() {
        assertThatThrownBy(() -> new QLogConfiguration("\u0000", "title", "description"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void testTrailingNulInDescriptionIsRejected() {
        assertThatThrownBy(() -> new QLogConfiguration("qlog.qlog", "title", "ordinary text\u0000"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void testOrdinaryValuesAreAccepted() {
        QLogConfiguration configuration = new QLogConfiguration("/tmp/qlog/trace.qlog", "testTitle", "test");
        assertThat(configuration.path()).isEqualTo("/tmp/qlog/trace.qlog");
        assertThat(configuration.logTitle()).isEqualTo("testTitle");
        assertThat(configuration.logDescription()).isEqualTo("test");
    }
}
