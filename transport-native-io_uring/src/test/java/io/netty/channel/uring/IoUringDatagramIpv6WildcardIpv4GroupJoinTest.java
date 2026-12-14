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
package io.netty.channel.uring;

import io.netty.bootstrap.Bootstrap;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.socket.DatagramChannel;
import io.netty.channel.socket.SocketProtocolFamily;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.NetworkInterface;
import java.util.Enumeration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * An io_uring socket bound to the IPv6 wildcard address must be able to join and leave an IPv4 multicast group
 * when a network interface is supplied for the join or configured via {@link ChannelOption#IP_MULTICAST_IF}.
 */
public class IoUringDatagramIpv6WildcardIpv4GroupJoinTest {

    private static final String IPV4_GROUP = "230.0.0.1";

    @BeforeAll
    public static void loadJNI() {
        assumeTrue(IoUring.isAvailable());
    }

    @Test
    public void ipv6WildcardSocketJoinsIpv4GroupWithInterface() throws Exception {
        NetworkInterface iface = ipv4MulticastInterface();
        assumeTrue(iface != null, "No NetworkInterface found that supports IPv4 multicast");

        EventLoopGroup group = new MultiThreadIoEventLoopGroup(1, IoUringIoHandler.newFactory());
        DatagramChannel channel = null;
        try {
            channel = bindIpv6Wildcard(group, iface);
            final DatagramChannel ch = channel;
            final InetSocketAddress groupAddress = new InetSocketAddress(
                    InetAddress.getByName(IPV4_GROUP), channel.localAddress().getPort());

            Throwable joinError = catchThrowable(() -> {
                ChannelFuture join = ch.joinGroup(groupAddress, iface).await();
                if (!join.isSuccess()) {
                    throw join.cause();
                }
            });
            assertThat(joinError)
                    .as("join IPv4 group from IPv6 wildcard socket")
                    .isNull();

            Throwable leaveError = catchThrowable(() -> {
                ChannelFuture leave = ch.leaveGroup(groupAddress, iface).await();
                if (!leave.isSuccess()) {
                    throw leave.cause();
                }
            });
            assertThat(leaveError)
                    .as("leave IPv4 group from IPv6 wildcard socket")
                    .isNull();
        } finally {
            close(channel, group);
        }
    }

    @Test
    public void ipv6WildcardSocketJoinsIpv4GroupWithConfiguredInterface() throws Exception {
        NetworkInterface iface = ipv4MulticastInterface();
        assumeTrue(iface != null, "No NetworkInterface found that supports IPv4 multicast");

        EventLoopGroup group = new MultiThreadIoEventLoopGroup(1, IoUringIoHandler.newFactory());
        DatagramChannel channel = null;
        try {
            channel = bindIpv6Wildcard(group, iface);
            final DatagramChannel ch = channel;
            final InetAddress groupAddress = InetAddress.getByName(IPV4_GROUP);

            Throwable joinError = catchThrowable(() -> {
                ChannelFuture join = ch.joinGroup(groupAddress).await();
                if (!join.isSuccess()) {
                    throw join.cause();
                }
            });
            assertThat(joinError)
                    .as("join IPv4 group from IPv6 wildcard socket using IP_MULTICAST_IF")
                    .isNull();

            Throwable leaveError = catchThrowable(() -> {
                ChannelFuture leave = ch.leaveGroup(groupAddress).await();
                if (!leave.isSuccess()) {
                    throw leave.cause();
                }
            });
            assertThat(leaveError)
                    .as("leave IPv4 group from IPv6 wildcard socket using IP_MULTICAST_IF")
                    .isNull();
        } finally {
            close(channel, group);
        }
    }

    private static DatagramChannel bindIpv6Wildcard(EventLoopGroup group, NetworkInterface iface)
            throws Exception {
        Bootstrap bootstrap = new Bootstrap()
                .group(group)
                .channelFactory(() -> new IoUringDatagramChannel(SocketProtocolFamily.INET6))
                .option(ChannelOption.IP_MULTICAST_IF, iface)
                .option(ChannelOption.SO_REUSEADDR, true)
                .handler(new ChannelInboundHandlerAdapter());
        return (DatagramChannel) bootstrap.bind(
                new InetSocketAddress(InetAddress.getByName("::"), 0)).sync().channel();
    }

    private static void close(DatagramChannel channel, EventLoopGroup group) {
        if (channel != null) {
            channel.close().awaitUninterruptibly();
        }
        group.shutdownGracefully().syncUninterruptibly();
    }

    private static NetworkInterface ipv4MulticastInterface() throws Exception {
        Enumeration<NetworkInterface> ifaces = NetworkInterface.getNetworkInterfaces();
        while (ifaces.hasMoreElements()) {
            NetworkInterface iface = ifaces.nextElement();
            if (!iface.isUp() || !iface.supportsMulticast()) {
                continue;
            }
            Enumeration<InetAddress> addresses = iface.getInetAddresses();
            while (addresses.hasMoreElements()) {
                if (addresses.nextElement() instanceof Inet4Address) {
                    return iface;
                }
            }
        }
        return null;
    }
}
