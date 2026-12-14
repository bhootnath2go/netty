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
package io.netty.util;

import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies that {@link HashedWheelTimer#newTimeout(TimerTask, long, TimeUnit)} preserves the caller's interrupt
 * status while it waits for a freshly started worker thread, and that the timeout is still scheduled.
 */
public class HashedWheelTimerInterruptTest {

    private static final TimerTask NOOP_TASK = new TimerTask() {
        @Override
        public void run(Timeout timeout) {
            // NOOP
        }
    };

    @Test
    @org.junit.jupiter.api.Timeout(value = 10, unit = TimeUnit.SECONDS)
    public void testUninterruptedCallerStaysClear() throws Exception {
        GatedThreadFactory factory = new GatedThreadFactory();
        HashedWheelTimer timer = new HashedWheelTimer(factory);
        try {
            Caller caller = new Caller(timer, false, NOOP_TASK, 1, TimeUnit.HOURS);
            caller.start();
            awaitWaitingWithClearFlag(caller);

            factory.release();
            caller.join();

            assertThat(caller.error).isNull();
            assertThat(caller.interruptedAfterReturn).isFalse();
        } finally {
            factory.release();
            timer.stop();
        }
    }

    @Test
    @org.junit.jupiter.api.Timeout(value = 10, unit = TimeUnit.SECONDS)
    public void testInterruptSetBeforeStartIsPreserved() throws Exception {
        GatedThreadFactory factory = new GatedThreadFactory();
        HashedWheelTimer timer = new HashedWheelTimer(factory);
        try {
            Caller caller = new Caller(timer, true, NOOP_TASK, 1, TimeUnit.HOURS);
            caller.start();
            awaitWaitingWithClearFlag(caller);

            factory.release();
            caller.join();

            assertThat(caller.error).isNull();
            assertThat(caller.interruptedAfterReturn).isTrue();
        } finally {
            factory.release();
            timer.stop();
        }
    }

    @Test
    @org.junit.jupiter.api.Timeout(value = 10, unit = TimeUnit.SECONDS)
    public void testInterruptDuringStartupWaitIsPreserved() throws Exception {
        GatedThreadFactory factory = new GatedThreadFactory();
        HashedWheelTimer timer = new HashedWheelTimer(factory);
        try {
            Caller caller = new Caller(timer, false, NOOP_TASK, 1, TimeUnit.HOURS);
            caller.start();
            awaitWaitingWithClearFlag(caller);
            interruptAndAwaitConsumed(caller);

            factory.release();
            caller.join();

            assertThat(caller.error).isNull();
            assertThat(caller.interruptedAfterReturn).isTrue();
        } finally {
            factory.release();
            timer.stop();
        }
    }

    @Test
    @org.junit.jupiter.api.Timeout(value = 10, unit = TimeUnit.SECONDS)
    public void testAllConcurrentInterruptedCallersKeepInterrupt() throws Exception {
        GatedThreadFactory factory = new GatedThreadFactory();
        HashedWheelTimer timer = new HashedWheelTimer(factory);
        try {
            Caller[] callers = new Caller[3];
            for (int i = 0; i < callers.length; i++) {
                callers[i] = new Caller(timer, false, NOOP_TASK, 1, TimeUnit.HOURS);
                callers[i].start();
            }
            for (Caller caller : callers) {
                awaitWaitingWithClearFlag(caller);
            }
            for (Caller caller : callers) {
                interruptAndAwaitConsumed(caller);
            }

            factory.release();
            for (Caller caller : callers) {
                caller.join();
            }

            for (Caller caller : callers) {
                assertThat(caller.error).isNull();
                assertThat(caller.interruptedAfterReturn).isTrue();
            }
            assertThat(factory.started.get()).isEqualTo(1);
        } finally {
            factory.release();
            timer.stop();
        }
    }

    @Test
    @org.junit.jupiter.api.Timeout(value = 10, unit = TimeUnit.SECONDS)
    public void testOnlyInterruptedConcurrentCallerIsInterrupted() throws Exception {
        GatedThreadFactory factory = new GatedThreadFactory();
        HashedWheelTimer timer = new HashedWheelTimer(factory);
        try {
            Caller[] callers = new Caller[3];
            for (int i = 0; i < callers.length; i++) {
                callers[i] = new Caller(timer, false, NOOP_TASK, 1, TimeUnit.HOURS);
                callers[i].start();
            }
            for (Caller caller : callers) {
                awaitWaitingWithClearFlag(caller);
            }
            interruptAndAwaitConsumed(callers[0]);

            factory.release();
            for (Caller caller : callers) {
                caller.join();
            }

            for (Caller caller : callers) {
                assertThat(caller.error).isNull();
            }
            assertThat(callers[0].interruptedAfterReturn).isTrue();
            assertThat(callers[1].interruptedAfterReturn).isFalse();
            assertThat(callers[2].interruptedAfterReturn).isFalse();
        } finally {
            factory.release();
            timer.stop();
        }
    }

    @Test
    @org.junit.jupiter.api.Timeout(value = 10, unit = TimeUnit.SECONDS)
    public void testSuccessiveTimeoutsKeepInterrupt() throws Exception {
        GatedThreadFactory factory = new GatedThreadFactory();
        final HashedWheelTimer timer = new HashedWheelTimer(factory);
        try {
            final Timeout[] timeouts = new Timeout[2];
            final boolean[] interruptedAfter = new boolean[2];
            final Throwable[] error = new Throwable[1];
            Thread caller = new Thread(new Runnable() {
                @Override
                public void run() {
                    Thread.currentThread().interrupt();
                    try {
                        timeouts[0] = timer.newTimeout(NOOP_TASK, 1, TimeUnit.HOURS);
                        interruptedAfter[0] = Thread.currentThread().isInterrupted();
                        timeouts[1] = timer.newTimeout(NOOP_TASK, 1, TimeUnit.HOURS);
                        interruptedAfter[1] = Thread.currentThread().isInterrupted();
                    } catch (Throwable t) {
                        error[0] = t;
                    }
                }
            });
            caller.start();
            awaitWaitingWithClearFlag(caller);

            factory.release();
            caller.join();

            assertThat(error[0]).isNull();
            assertThat(interruptedAfter[0]).isTrue();
            assertThat(interruptedAfter[1]).isTrue();
            assertThat(timeouts[0]).isNotNull();
            assertThat(timeouts[1]).isNotNull();
            assertThat(timeouts[0].isCancelled()).isFalse();
            assertThat(timeouts[1].isCancelled()).isFalse();
            assertThat(timer.pendingTimeouts()).isEqualTo(2);
        } finally {
            factory.release();
            timer.stop();
        }
    }

    @Test
    @org.junit.jupiter.api.Timeout(value = 10, unit = TimeUnit.SECONDS)
    public void testInterruptedCallerTimeoutRunsExactlyOnce() throws Exception {
        GatedThreadFactory factory = new GatedThreadFactory();
        HashedWheelTimer timer = new HashedWheelTimer(factory, 10, TimeUnit.MILLISECONDS);
        try {
            final CountDownLatch done = new CountDownLatch(2);
            CountingTask beforeTask = new CountingTask(done);
            CountingTask duringTask = new CountingTask(done);

            Caller interruptedBefore = new Caller(timer, true, beforeTask, 10, TimeUnit.MILLISECONDS);
            Caller interruptedDuring = new Caller(timer, false, duringTask, 10, TimeUnit.MILLISECONDS);
            interruptedBefore.start();
            interruptedDuring.start();
            awaitWaitingWithClearFlag(interruptedBefore);
            awaitWaitingWithClearFlag(interruptedDuring);
            interruptAndAwaitConsumed(interruptedDuring);

            factory.release();
            interruptedBefore.join();
            interruptedDuring.join();

            for (Caller caller : new Caller[] { interruptedBefore, interruptedDuring }) {
                assertThat(caller.error).isNull();
                assertThat(caller.timeout).isNotNull();
                assertThat(caller.timeout.isCancelled()).isFalse();
            }

            assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
            timer.stop();
            assertThat(beforeTask.runs.get()).isEqualTo(1);
            assertThat(duringTask.runs.get()).isEqualTo(1);
        } finally {
            factory.release();
            timer.stop();
        }
    }

    /**
     * Waits until {@code thread} is parked (in the startup wait) and its interrupt flag is clear, which means any
     * interrupt delivered so far has already been consumed by the wait.
     */
    private static void awaitWaitingWithClearFlag(Thread thread) {
        while (thread.isInterrupted() || thread.getState() != Thread.State.WAITING) {
            assertThat(thread.isAlive() || thread.getState() == Thread.State.NEW).isTrue();
            Thread.yield();
        }
    }

    private static void interruptAndAwaitConsumed(Thread thread) {
        thread.interrupt();
        awaitWaitingWithClearFlag(thread);
    }

    private static final class Caller extends Thread {
        private final HashedWheelTimer timer;
        private final boolean interruptFirst;
        private final TimerTask task;
        private final long delay;
        private final TimeUnit unit;

        volatile Timeout timeout;
        volatile Throwable error;
        volatile boolean interruptedAfterReturn;

        Caller(HashedWheelTimer timer, boolean interruptFirst, TimerTask task, long delay, TimeUnit unit) {
            this.timer = timer;
            this.interruptFirst = interruptFirst;
            this.task = task;
            this.delay = delay;
            this.unit = unit;
            setDaemon(true);
        }

        @Override
        public void run() {
            if (interruptFirst) {
                Thread.currentThread().interrupt();
            }
            try {
                timeout = timer.newTimeout(task, delay, unit);
                interruptedAfterReturn = Thread.currentThread().isInterrupted();
            } catch (Throwable t) {
                error = t;
            }
        }
    }

    private static final class CountingTask implements TimerTask {
        final AtomicInteger runs = new AtomicInteger();
        private final CountDownLatch done;

        CountingTask(CountDownLatch done) {
            this.done = done;
        }

        @Override
        public void run(Timeout timeout) {
            runs.incrementAndGet();
            done.countDown();
        }
    }

    /**
     * Creates the timer's worker thread so that it does not run the worker until {@link #release()} is called,
     * keeping callers of {@code newTimeout} in the startup wait for as long as the test needs.
     */
    private static final class GatedThreadFactory implements ThreadFactory {
        final AtomicInteger started = new AtomicInteger();
        private final CountDownLatch gate = new CountDownLatch(1);

        void release() {
            gate.countDown();
        }

        @Override
        public Thread newThread(final Runnable worker) {
            Thread thread = new Thread(new Runnable() {
                @Override
                public void run() {
                    started.incrementAndGet();
                    boolean interrupted = false;
                    for (;;) {
                        try {
                            gate.await();
                            break;
                        } catch (InterruptedException e) {
                            interrupted = true;
                        }
                    }
                    if (interrupted) {
                        Thread.currentThread().interrupt();
                    }
                    worker.run();
                }
            }, "gated-hashed-wheel-timer-worker");
            thread.setDaemon(true);
            return thread;
        }
    }
}
