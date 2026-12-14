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
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class HashedWheelTimerInterruptTest {

    @Test
    void testPreservesExistingInterruptAcrossFirstTwoTimeouts() throws Exception {
        CountDownLatch startWorker = new CountDownLatch(1);
        HashedWheelTimer timer = newTimerWithGatedWorker(startWorker);
        RecordingTask first = new RecordingTask();
        RecordingTask second = new RecordingTask();
        FutureTask<boolean[]> callerResult = new FutureTask<>(() -> {
            Thread.currentThread().interrupt();
            boolean firstInterrupted = scheduleAndReadInterruptFlag(timer, first);
            boolean secondInterrupted = scheduleAndReadInterruptFlag(timer, second);
            return new boolean[] { firstInterrupted, secondInterrupted };
        });

        boolean[] interrupted;
        try {
            Thread caller = startCaller(callerResult);
            awaitStartupWait(caller);
            startWorker.countDown();
            interrupted = callerResult.get(10, TimeUnit.SECONDS);
            first.awaitExecution();
            second.awaitExecution();
        } finally {
            startWorker.countDown();
            timer.stop();
        }

        first.assertExecutedOnce();
        second.assertExecutedOnce();
        assertThat(interrupted).as("caller interrupt flags after both scheduling calls").containsExactly(true, true);
    }

    @Test
    void testPreservesInterruptForOnlyInterruptedConcurrentCaller() throws Exception {
        CountDownLatch startWorker = new CountDownLatch(1);
        HashedWheelTimer timer = newTimerWithGatedWorker(startWorker);
        RecordingTask interruptedTask = new RecordingTask();
        RecordingTask uninterruptedTask = new RecordingTask();
        FutureTask<Boolean> interruptedResult = new FutureTask<>(
                () -> scheduleAndReadInterruptFlag(timer, interruptedTask));
        FutureTask<Boolean> uninterruptedResult = new FutureTask<>(
                () -> scheduleAndReadInterruptFlag(timer, uninterruptedTask));

        boolean interrupted;
        boolean uninterrupted;
        try {
            Thread interruptedCaller = startCaller(interruptedResult);
            Thread uninterruptedCaller = startCaller(uninterruptedResult);
            awaitStartupWait(interruptedCaller);
            awaitStartupWait(uninterruptedCaller);
            interruptedCaller.interrupt();
            // Let the interrupted caller consume the interrupt before the worker can initialize.
            awaitStartupWait(interruptedCaller);
            startWorker.countDown();
            interrupted = interruptedResult.get(10, TimeUnit.SECONDS);
            uninterrupted = uninterruptedResult.get(10, TimeUnit.SECONDS);
            interruptedTask.awaitExecution();
            uninterruptedTask.awaitExecution();
        } finally {
            startWorker.countDown();
            timer.stop();
        }

        interruptedTask.assertExecutedOnce();
        uninterruptedTask.assertExecutedOnce();
        assertThat(uninterrupted).as("uninterrupted caller interrupt flag").isFalse();
        assertThat(interrupted).as("interrupted caller interrupt flag").isTrue();
    }

    @Test
    void testUninterruptedCallerRemainsClearAfterFreshStartup() throws Exception {
        HashedWheelTimer timer = new HashedWheelTimer(10, TimeUnit.MILLISECONDS);
        RecordingTask task = new RecordingTask();
        FutureTask<Boolean> callerResult = new FutureTask<>(() -> scheduleAndReadInterruptFlag(timer, task));

        boolean interrupted;
        try {
            startCaller(callerResult);
            interrupted = callerResult.get(10, TimeUnit.SECONDS);
            task.awaitExecution();
        } finally {
            timer.stop();
        }

        task.assertExecutedOnce();
        assertThat(interrupted).as("uninterrupted caller interrupt flag").isFalse();
    }

    private static HashedWheelTimer newTimerWithGatedWorker(CountDownLatch startWorker) {
        return new HashedWheelTimer(worker -> newDaemonThread(() -> {
            try {
                startWorker.await();
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            worker.run();
        }, "gated-wheel-worker"), 10, TimeUnit.MILLISECONDS, 8);
    }

    private static Thread startCaller(Runnable task) {
        Thread caller = newDaemonThread(task, "wheel-timer-caller");
        caller.start();
        return caller;
    }

    private static Thread newDaemonThread(Runnable task, String name) {
        Thread thread = new Thread(task, name);
        thread.setDaemon(true);
        return thread;
    }

    private static boolean scheduleAndReadInterruptFlag(HashedWheelTimer timer, RecordingTask task) {
        Timeout timeout = timer.newTimeout(task, 0, TimeUnit.MILLISECONDS);
        boolean interrupted = Thread.currentThread().isInterrupted();
        assertThat(timeout.task()).isSameAs(task);
        return interrupted;
    }

    private static void awaitStartupWait(Thread caller) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (caller.getState() != Thread.State.WAITING || caller.isInterrupted()) {
            assertThat(System.nanoTime() - deadline).as("caller entered the timer startup wait").isNegative();
            Thread.yield();
        }
    }

    private static final class RecordingTask implements TimerTask {
        private final AtomicInteger executions = new AtomicInteger();
        private final CountDownLatch executed = new CountDownLatch(1);

        @Override
        public void run(Timeout timeout) {
            executions.incrementAndGet();
            executed.countDown();
        }

        void awaitExecution() throws InterruptedException {
            assertThat(executed.await(10, TimeUnit.SECONDS)).as("timeout task executed").isTrue();
        }

        void assertExecutedOnce() {
            assertThat(executions.get()).as("timeout task execution count").isEqualTo(1);
        }
    }
}
