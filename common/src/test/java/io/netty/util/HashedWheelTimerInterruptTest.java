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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies that {@link HashedWheelTimer#start()} preserves the interrupt status of a caller that waits for a fresh
 * worker thread to initialize.
 * <p>
 * Every case holds the worker thread behind a gate, so the start time cannot be set until the test opens the gate.
 * The tests observe the caller parked at the startup latch before they act, which keeps the outcome independent of
 * thread scheduling. The race in {@link #timeoutRunsWhenInterruptArrivesAsStartupCompletes()} is only sampled and
 * asserts nothing about the interrupt status, because the possible interleavings are not enumerated here.
 */
@org.junit.jupiter.api.Timeout(value = 60, unit = TimeUnit.SECONDS)
public class HashedWheelTimerInterruptTest {

    // Upper bound for every wait. Waits that exceed it fail with diagnostics instead of hanging.
    private static final long BOUND_MILLIS = TimeUnit.SECONDS.toMillis(10);
    private static final int CONCURRENT_CALLERS = 4;

    private final List<Caller> callers = new CopyOnWriteArrayList<Caller>();
    private final AtomicInteger callerCounter = new AtomicInteger();
    private GatedThreadFactory threadFactory;
    private HashedWheelTimer timer;

    @BeforeEach
    public void setUp() {
        threadFactory = new GatedThreadFactory();
        timer = new HashedWheelTimer(threadFactory, 10, TimeUnit.MILLISECONDS);
    }

    @AfterEach
    public void tearDown() throws InterruptedException {
        // Open the gate first: the worker thread is blocked on it and stop() would otherwise wait for it.
        threadFactory.release();
        for (Caller caller : callers) {
            caller.join(BOUND_MILLIS);
        }
        timer.stop();
    }

    @Test
    public void preservesPreexistingInterrupt() throws Exception {
        Caller caller = startCaller(true, 10, null);
        awaitParkedAtStartupLatch(caller);

        threadFactory.release();
        joinCaller(caller);

        assertThat(caller.interruptedAtReturn)
                .as("interrupt status of the caller after newTimeout returned" + describe())
                .isTrue();
        assertThat(caller.timeout).as("timeout returned by newTimeout").isNotNull();
    }

    @Test
    public void preservesInterruptReceivedDuringWorkerStartup() throws Exception {
        Caller caller = startCaller(false, 10, null);
        awaitParkedAtStartupLatch(caller);

        caller.interrupt();
        // The wait consumes the interrupt. Only open the gate once the caller is parked again with the worker held.
        awaitCondition("the caller to consume the interrupt and park at the startup latch again",
                () -> !caller.isInterrupted() && isParkedAtStartupLatch(caller));

        threadFactory.release();
        joinCaller(caller);

        assertThat(caller.interruptedAtReturn)
                .as("interrupt status of the caller after newTimeout returned" + describe())
                .isTrue();
        assertTaskRan(caller);
    }

    @Test
    public void uninterruptedCallerStaysUninterrupted() throws Exception {
        Caller caller = startCaller(false, 10, null);
        awaitParkedAtStartupLatch(caller);

        threadFactory.release();
        joinCaller(caller);

        assertThat(caller.interruptedAtReturn)
                .as("interrupt status of the caller after newTimeout returned" + describe())
                .isFalse();
    }

    @Test
    public void interruptedCallerStillRunsZeroDelayTimeout() throws Exception {
        Caller caller = startCaller(true, 0, null);
        awaitParkedAtStartupLatch(caller);

        threadFactory.release();
        joinCaller(caller);

        assertTaskRan(caller);
        assertThat(caller.timeout).as("timeout returned by newTimeout").isNotNull();
    }

    @Test
    public void timeoutRunsWhenInterruptArrivesAsStartupCompletes() throws Exception {
        Caller caller = startCaller(false, 10, null);
        // The caller is parked at the startup latch and the worker is still held before the race starts.
        awaitParkedAtStartupLatch(caller);

        // Sample one race between the interrupt and the worker finishing initialization. The outcome of this race is
        // not asserted, only that the call returns and the accepted timeout still runs.
        caller.interrupt();
        threadFactory.release();
        joinCaller(caller);

        assertThat(caller.timeout).as("timeout returned by newTimeout").isNotNull();
        assertTaskRan(caller);
    }

    @Test
    public void concurrentFirstCallersStartOneWorker() throws Exception {
        CountDownLatch startSignal = new CountDownLatch(1);
        Caller[] concurrent = new Caller[CONCURRENT_CALLERS];
        for (int i = 0; i < concurrent.length; i++) {
            concurrent[i] = startCaller(false, 10, startSignal);
        }
        startSignal.countDown();

        // Every caller must be inside start() and parked at the startup latch while the worker is still held.
        // That shows all of them contended for the INIT to STARTED transition before the worker could progress.
        for (Caller caller : concurrent) {
            awaitParkedAtStartupLatch(caller);
        }
        awaitCondition("the worker body to start", () -> threadFactory.workersStarted() >= 1);
        assertThat(threadFactory.workersStarted())
                .as("worker bodies started while all callers are parked" + describe())
                .isEqualTo(1);

        threadFactory.release();
        for (Caller caller : concurrent) {
            joinCaller(caller);
        }

        assertThat(threadFactory.workersStarted()).as("worker bodies started after release").isEqualTo(1);
        for (Caller caller : concurrent) {
            assertThat(caller.timeout).as("timeout returned to " + caller.getName()).isNotNull();
        }
    }

    private Caller startCaller(boolean interruptSelf, long delayMillis, CountDownLatch startSignal) {
        Caller caller = new Caller(interruptSelf, delayMillis, startSignal);
        callers.add(caller);
        caller.start();
        return caller;
    }

    private void awaitParkedAtStartupLatch(Caller caller) {
        awaitCondition(caller.getName() + " to park at the startup latch with the worker held",
                () -> isParkedAtStartupLatch(caller));
    }

    private static boolean isParkedAtStartupLatch(Thread thread) {
        if (thread.getState() != Thread.State.WAITING) {
            return false;
        }
        for (StackTraceElement frame : thread.getStackTrace()) {
            if (HashedWheelTimer.class.getName().equals(frame.getClassName()) &&
                    "start".equals(frame.getMethodName())) {
                return true;
            }
        }
        return false;
    }

    private void awaitCondition(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(BOUND_MILLIS);
        while (!condition.getAsBoolean()) {
            failOnCallerError();
            if (System.nanoTime() - deadline >= 0) {
                throw new AssertionError("Timed out waiting for " + what + describe());
            }
            Thread.yield();
        }
    }

    private void joinCaller(Caller caller) throws InterruptedException {
        caller.join(BOUND_MILLIS);
        failOnCallerError();
        if (caller.isAlive()) {
            throw new AssertionError(caller.getName() + " did not return from newTimeout in time" + describe());
        }
    }

    private void assertTaskRan(Caller caller) throws InterruptedException {
        if (!caller.taskRan.await(BOUND_MILLIS, TimeUnit.MILLISECONDS)) {
            throw new AssertionError("The timeout scheduled by " + caller.getName() + " did not run" + describe());
        }
    }

    private void failOnCallerError() {
        for (Caller caller : callers) {
            Throwable error = caller.error.get();
            if (error != null) {
                throw new AssertionError(caller.getName() + " failed: " + error + describe(), error);
            }
        }
    }

    private String describe() {
        String newLine = System.getProperty("line.separator");
        StringBuilder sb = new StringBuilder();
        sb.append(newLine).append("workersStarted=").append(threadFactory.workersStarted())
          .append(" gateOpen=").append(threadFactory.isReleased());
        for (Caller caller : callers) {
            sb.append(newLine).append(caller.getName())
              .append(" state=").append(caller.getState())
              .append(" alive=").append(caller.isAlive())
              .append(" interrupted=").append(caller.isInterrupted())
              .append(" interruptedAtReturn=").append(caller.interruptedAtReturn);
            for (StackTraceElement frame : caller.getStackTrace()) {
                sb.append(newLine).append("    at ").append(frame);
            }
        }
        return sb.toString();
    }

    /**
     * Calls {@link HashedWheelTimer#newTimeout(TimerTask, long, TimeUnit)} on its own thread and records the outcome.
     */
    private final class Caller extends Thread {
        private final boolean interruptSelf;
        private final long delayMillis;
        private final CountDownLatch startSignal;
        final CountDownLatch taskRan = new CountDownLatch(1);
        final AtomicReference<Throwable> error = new AtomicReference<Throwable>();
        volatile Timeout timeout;
        volatile boolean interruptedAtReturn;

        Caller(boolean interruptSelf, long delayMillis, CountDownLatch startSignal) {
            super("HashedWheelTimerInterruptTest-caller-" + callerCounter.incrementAndGet());
            this.interruptSelf = interruptSelf;
            this.delayMillis = delayMillis;
            this.startSignal = startSignal;
            setDaemon(true);
        }

        @Override
        public void run() {
            try {
                if (startSignal != null) {
                    startSignal.await();
                }
                if (interruptSelf) {
                    Thread.currentThread().interrupt();
                }
                timeout = timer.newTimeout(new TimerTask() {
                    @Override
                    public void run(Timeout timeout) {
                        taskRan.countDown();
                    }
                }, delayMillis, TimeUnit.MILLISECONDS);
                interruptedAtReturn = Thread.currentThread().isInterrupted();
            } catch (Throwable cause) {
                error.set(cause);
            }
        }
    }

    /**
     * Creates the timer worker thread but holds it behind a gate until {@link #release()} is called, so the worker
     * cannot set the start time that the callers wait for.
     */
    private static final class GatedThreadFactory implements ThreadFactory {
        private final CountDownLatch gate = new CountDownLatch(1);
        private final AtomicInteger workersStarted = new AtomicInteger();

        @Override
        public Thread newThread(final Runnable worker) {
            Thread thread = new Thread(new Runnable() {
                @Override
                public void run() {
                    workersStarted.incrementAndGet();
                    boolean interrupted = false;
                    for (;;) {
                        try {
                            gate.await();
                            break;
                        } catch (InterruptedException ignore) {
                            interrupted = true;
                        }
                    }
                    if (interrupted) {
                        Thread.currentThread().interrupt();
                    }
                    worker.run();
                }
            }, "HashedWheelTimerInterruptTest-worker");
            thread.setDaemon(true);
            return thread;
        }

        void release() {
            gate.countDown();
        }

        boolean isReleased() {
            return gate.getCount() == 0;
        }

        int workersStarted() {
            return workersStarted.get();
        }
    }
}
