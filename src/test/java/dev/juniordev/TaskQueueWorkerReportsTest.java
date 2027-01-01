package dev.juniordev;

import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class TaskQueueWorkerReportsTest {
    private ReliableTaskQueue queue(int attempts) {
        return new ReliableTaskQueue(new ReliableTaskQueue.Config(
                50, attempts, Duration.ofSeconds(5), Duration.ZERO,
                Duration.ZERO, 500, 100), Clock.systemUTC());
    }

    @Test
    void interruptedHandlerStopsDrainAndPreservesRemainingJob() {
        var q = new ReliableTaskQueue(new ReliableTaskQueue.Config(
                50, 2, Duration.ofSeconds(5), Duration.ofSeconds(1),
                Duration.ofSeconds(1), 500, 100), Clock.fixed(Instant.EPOCH, ZoneOffset.UTC));
        q.submit(ReliableTaskQueue.Request.immediate("first", "first"));
        q.submit(ReliableTaskQueue.Request.immediate("next", "next"));
        var calls = new ArrayList<String>();
        try {
            var batch = TaskQueueWorker.drain(q, payload -> {
                calls.add(payload);
                if (payload.equals("first")) throw new InterruptedException("stop");
            }, 2);
            assertEquals(List.of("first"), calls);
            assertTrue(Thread.currentThread().isInterrupted());
            assertEquals(1, batch.size());
            assertEquals(TaskQueueWorker.Outcome.RETRY_SCHEDULED, batch.attempts().get(0).outcome());
            assertEquals(1, q.inspect("first").orElseThrow().attempts());
            assertEquals(0, q.inspect("next").orElseThrow().attempts());
        } finally {
            Thread.interrupted();
        }
        assertEquals("next", TaskQueueWorker.processOne(q, calls::add).id());
        assertEquals(List.of("first", "next"), calls);
    }

    @Test
    void processOneDoesNotReserveJobsWhenAlreadyInterrupted() {
        var q = queue(2);
        q.submit(ReliableTaskQueue.Request.immediate("waiting", "fixture"));
        try {
            Thread.currentThread().interrupt();
            var attempt = TaskQueueWorker.processOne(q, payload -> fail("unexpected handler"));
            assertEquals(TaskQueueWorker.Outcome.NO_JOB, attempt.outcome());
            assertTrue(Thread.currentThread().isInterrupted());
            assertEquals(0, q.inspect("waiting").orElseThrow().attempts());
            assertEquals(0, q.stats().deliveries());
            assertEquals(ReliableTaskQueue.State.READY, q.inspect("waiting").orElseThrow().state());
        } finally {
            Thread.interrupted();
        }
        assertEquals(TaskQueueWorker.Outcome.SUCCEEDED,
                TaskQueueWorker.processOne(q, payload -> {}).outcome());
    }

    @Test
    void drainDoesNotReserveJobsWhenAlreadyInterrupted() {
        var q = queue(2);
        q.submit(ReliableTaskQueue.Request.immediate("waiting", "waiting"));
        try {
            Thread.currentThread().interrupt();
            assertEquals(0, TaskQueueWorker.drain(q, payload -> fail("unexpected handler"), 1).size());
            assertTrue(Thread.currentThread().isInterrupted());
            assertEquals(0, q.inspect("waiting").orElseThrow().attempts());
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void parallelDoesNotReserveJobsWhenCallerAlreadyInterrupted() {
        var q = queue(2);
        q.submit(ReliableTaskQueue.Request.immediate("waiting", "waiting"));
        var executor = Executors.newSingleThreadExecutor();
        try {
            Thread.currentThread().interrupt();
            assertThrows(InterruptedException.class,
                    () -> TaskQueueWorker.parallel(q, payload -> fail("unexpected handler"), executor, 1));
            assertTrue(Thread.currentThread().isInterrupted());
            assertEquals(0, q.inspect("waiting").orElseThrow().attempts());
            assertEquals(0, q.stats().deliveries());
            assertEquals(ReliableTaskQueue.State.READY, q.inspect("waiting").orElseThrow().state());
        } finally {
            Thread.interrupted();
            executor.shutdownNow();
        }
    }

    @Test
    void emptyQueueReturnsNoJobWithoutCallingHandler() {
        ReliableTaskQueue q = queue(2);
        AtomicInteger invoked = new AtomicInteger();
        var attempt = TaskQueueWorker.processOne(q, payload -> invoked.incrementAndGet());
        assertEquals(TaskQueueWorker.Outcome.NO_JOB, attempt.outcome());
        assertEquals("", attempt.id());
        assertEquals(0, invoked.get());
    }

    @Test
    void successfulHandlerAcknowledgesAndUpdatesStats() {
        ReliableTaskQueue q = queue(2);
        q.submit(ReliableTaskQueue.Request.immediate("success", "hello"));
        AtomicInteger calls = new AtomicInteger();
        var attempt = TaskQueueWorker.processOne(q, payload -> {
            assertEquals("hello", payload);
            calls.incrementAndGet();
        });
        assertTrue(attempt.succeeded());
        assertFalse(attempt.failed());
        assertEquals(1, calls.get());
        assertEquals(1, q.stats().succeeded());
        assertEquals(0, q.stats().active());
    }

    @Test
    void acknowledgementFailureIsNotRecordedAsHandlerFailure() {
        var failNextRead = new java.util.concurrent.atomic.AtomicBoolean();
        var unavailable = new IllegalStateException("clock unavailable");
        Clock clock = new Clock() {
            @Override public java.time.ZoneId getZone() { return ZoneOffset.UTC; }
            @Override public Clock withZone(java.time.ZoneId zone) { return this; }
            @Override public Instant instant() {
                if (failNextRead.getAndSet(false)) throw unavailable;
                return Instant.EPOCH;
            }
        };
        var q = new ReliableTaskQueue(new ReliableTaskQueue.Config(
                50, 2, Duration.ofSeconds(5), Duration.ZERO,
                Duration.ZERO, 500, 100), clock);
        q.submit(ReliableTaskQueue.Request.immediate("confirmation", "fixture"));
        var lease = q.claim().orElseThrow();
        var calls = new AtomicInteger();

        assertSame(unavailable, assertThrows(IllegalStateException.class,
                () -> TaskQueueWorker.execute(q, payload -> {
                    calls.incrementAndGet();
                    failNextRead.set(true);
                }, lease)));

        var view = q.inspect(lease.id()).orElseThrow();
        assertEquals(1, calls.get());
        assertEquals(ReliableTaskQueue.State.LEASED, view.state());
        assertEquals(1, view.attempts());
        assertNull(view.lastError());
        assertEquals(0, q.stats().retries());
        assertEquals(TaskQueueWorker.Outcome.STALE,
                TaskQueueWorker.execute(q, payload -> fail("duplicate handler"), lease).outcome());
        assertTrue(q.acknowledge(lease.id(), lease.token()));
        assertEquals(1, q.stats().succeeded());
    }

    @Test
    void checkedExceptionSchedulesRetryThenDeadLetter() {
        ReliableTaskQueue q = queue(2);
        q.submit(ReliableTaskQueue.Request.immediate("fail", "payload"));
        TaskQueueWorker.Handler broken = payload -> {
            throw new java.io.IOException("temporarily unavailable");
        };
        var first = TaskQueueWorker.processOne(q, broken);
        assertEquals(TaskQueueWorker.Outcome.RETRY_SCHEDULED, first.outcome());
        assertTrue(first.failed());
        assertTrue(first.error().contains("IOException"));
        var second = TaskQueueWorker.processOne(q, broken);
        assertEquals(TaskQueueWorker.Outcome.DEAD_LETTER, second.outcome());
        assertEquals(1, q.stats().dead());
        assertEquals(2, q.stats().deliveries());
    }

    @Test
    void workerDiagnosticMatchesBoundedStoredDiagnostic() {
        ReliableTaskQueue q = queue(1);
        q.submit(ReliableTaskQueue.Request.immediate("error", "fixture"));
        var attempt = TaskQueueWorker.processOne(q, payload -> {
            throw new java.io.IOException("first\nsecond\u2028third\u202E" + "x".repeat(300));
        });
        assertEquals(TaskQueueWorker.Outcome.DEAD_LETTER, attempt.outcome());
        assertEquals(160, attempt.error().length());
        assertEquals(q.inspect("error").orElseThrow().lastError(), attempt.error());
        assertFalse(attempt.error().contains("\n"));
        assertFalse(attempt.error().contains("\u2028"));
        assertFalse(attempt.error().contains("\u202E"));
    }

    @Test
    void workerDoesNotSwallowAssertionErrors() {
        ReliableTaskQueue q = queue(2);
        q.submit(ReliableTaskQueue.Request.immediate("assertion", "payload"));
        assertThrows(AssertionError.class,
                () -> TaskQueueWorker.processOne(q, payload -> {
                    throw new AssertionError("programming bug");
                }));
        assertEquals(1, q.stats().leased());
    }

    @Test
    void drainHonorsMaximumAndStopsWhenQueueIsEmpty() {
        ReliableTaskQueue q = queue(2);
        for (int i = 0; i < 4; i++) {
            q.submit(ReliableTaskQueue.Request.immediate("job" + i, "payload" + i));
        }
        var first = TaskQueueWorker.drain(q, payload -> {}, 2);
        assertEquals(2, first.size());
        assertEquals(2, first.successes());
        assertEquals(0, first.failures());
        var second = TaskQueueWorker.drain(q, payload -> {}, 10);
        assertEquals(2, second.size());
        assertEquals(4, q.stats().succeeded());
        assertThrows(IllegalArgumentException.class,
                () -> TaskQueueWorker.drain(q, payload -> {}, 0));
    }

    @Test
    void parallelRunnerProcessesEachJobOnce() throws Exception {
        ReliableTaskQueue q = queue(2);
        for (int i = 0; i < 12; i++) {
            q.submit(ReliableTaskQueue.Request.immediate("p" + i, "payload" + i));
        }
        AtomicInteger processed = new AtomicInteger();
        var executor = Executors.newFixedThreadPool(4);
        try {
            var batch = TaskQueueWorker.parallel(q,
                    payload -> processed.incrementAndGet(), executor, 8);
            assertEquals(8, batch.size());
            assertEquals(8, batch.successes());
            assertEquals(8, processed.get());
            assertEquals(4, q.stats().ready());
            assertEquals(8, q.stats().succeeded());
            assertThrows(IllegalArgumentException.class,
                    () -> TaskQueueWorker.parallel(q, payload -> {}, executor, 0));
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void executorShutdownLeavesUnstartedJobsReadyWithoutAnAttempt() throws Exception {
        var q = queue(1);
        q.submit(ReliableTaskQueue.Request.immediate("first", "first payload"));
        q.submit(ReliableTaskQueue.Request.immediate("second", "second payload"));
        var executor = Executors.newSingleThreadExecutor();
        executor.shutdown();
        assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        assertThrows(RejectedExecutionException.class,
                () -> TaskQueueWorker.parallel(q, payload -> fail("handler ran"), executor, 2));

        assertEquals(2, q.stats().ready());
        assertEquals(0, q.stats().leased());
        assertEquals(0, q.stats().retries());
        assertEquals(0, q.stats().leaseTimeouts());
        assertEquals(0, q.inspect("first").orElseThrow().attempts());
        var results = TaskQueueWorker.drain(q, payload -> {}, 2).attempts();
        assertEquals(List.of("first", "second"), results.stream().map(TaskQueueWorker.Attempt::id).toList());
        assertTrue(results.stream().allMatch(a -> a.succeeded() && a.attempt() == 1));
    }

    @Test
    void partialRejectionLeavesAcceptedWorkAloneAndReturnsTheRest() throws Exception {
        var q = queue(1);
        for (var id : List.of("first", "second", "third")) {
            q.submit(ReliableTaskQueue.Request.immediate(id, "payload"));
        }
        var executor = new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS,
                new SynchronousQueue<>(), new ThreadPoolExecutor.AbortPolicy());
        var release = new CountDownLatch(1);
        var calls = new AtomicInteger();
        try {
            assertThrows(RejectedExecutionException.class,
                    () -> TaskQueueWorker.parallel(q, payload -> {
                        calls.incrementAndGet();
                        release.await();
                    }, executor, 3));
            assertEquals(ReliableTaskQueue.State.LEASED, q.inspect("first").orElseThrow().state());
            assertEquals(2, q.stats().ready());
            for (var id : List.of("second", "third")) {
                assertEquals(0, q.inspect(id).orElseThrow().attempts());
            }
        } finally {
            release.countDown();
            executor.shutdown();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
        assertEquals(1, calls.get());
        assertEquals(ReliableTaskQueue.State.SUCCEEDED, q.inspect("first").orElseThrow().state());
        assertEquals(2, TaskQueueWorker.drain(q, payload -> {}, 2).successes());
    }

    @Test
    void handlerCanSubmitWhileAnotherHandlerIsRunning() throws Exception {
        ReliableTaskQueue q = queue(2);
        q.submit(ReliableTaskQueue.Request.immediate("slow", "payload"));
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        var executor = Executors.newFixedThreadPool(2);
        try {
            var processing = executor.submit(() -> TaskQueueWorker.processOne(q, payload -> {
                started.countDown();
                assertTrue(release.await(5, TimeUnit.SECONDS));
            }));
            assertTrue(started.await(5, TimeUnit.SECONDS));
            var submission = executor.submit(() ->
                    q.submit(ReliableTaskQueue.Request.immediate("other", "payload")));
            assertTrue(submission.get(5, TimeUnit.SECONDS));
            release.countDown();
            assertEquals(TaskQueueWorker.Outcome.SUCCEEDED,
                    processing.get(5, TimeUnit.SECONDS).outcome());
            assertEquals(1, q.stats().ready());
        } finally {
            release.countDown();
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void workerDoesNotStartExpiredOrCancelledClaims() {
        var clock = new ReliableTaskQueueTest.MutableClock();
        var q = queueWithShortLease(clock);
        q.submit(new ReliableTaskQueue.Request("expires", "fictício", 0,
                Duration.ZERO, Duration.ofMillis(50)));
        var expires = q.claim().orElseThrow();
        clock.advance(50);
        var calls = new AtomicInteger();
        assertEquals(TaskQueueWorker.Outcome.STALE,
                TaskQueueWorker.execute(q, payload -> calls.incrementAndGet(), expires).outcome());
        assertEquals(0, calls.get());
        assertEquals(ReliableTaskQueue.State.EXPIRED, q.inspect("expires").orElseThrow().state());

        q.submit(ReliableTaskQueue.Request.immediate("cancelled", "fictício"));
        var cancelled = q.claim().orElseThrow();
        assertTrue(q.cancel(cancelled.id()));
        assertEquals(TaskQueueWorker.Outcome.STALE, TaskQueueWorker.execute(
                q, payload -> calls.incrementAndGet(), cancelled).outcome());
        assertEquals(0, calls.get());
    }

    @Test
    void alteredLeaseCannotExecuteAnotherPayloadOrAttempt() {
        var q = queue(2);
        q.submit(ReliableTaskQueue.Request.immediate("job", "original"));
        var lease = q.claim().orElseThrow();
        var calls = new ArrayList<String>();

        var alteredPayload = new ReliableTaskQueue.Lease(lease.id(), "changed",
                lease.token(), lease.attempt(), lease.deadlineMillis());
        var alteredAttempt = new ReliableTaskQueue.Lease(lease.id(), lease.payload(),
                lease.token(), 999, lease.deadlineMillis());
        assertEquals(TaskQueueWorker.Outcome.STALE,
                TaskQueueWorker.execute(q, calls::add, alteredPayload).outcome());
        assertEquals(TaskQueueWorker.Outcome.STALE,
                TaskQueueWorker.execute(q, calls::add, alteredAttempt).outcome());
        assertTrue(calls.isEmpty());
        assertEquals(ReliableTaskQueue.State.LEASED, q.inspect("job").orElseThrow().state());
        assertEquals(TaskQueueWorker.Outcome.SUCCEEDED,
                TaskQueueWorker.execute(q, calls::add, lease).outcome());
        assertEquals(List.of("original"), calls);
    }

    @Test
    void concurrentExecutionOfSameClaimStartsOnlyOneHandler() throws Exception {
        var q = queueWithShortLease(new ReliableTaskQueueTest.MutableClock());
        q.submit(ReliableTaskQueue.Request.immediate("shared", "fictitious"));
        var lease = q.claim().orElseThrow();
        var started = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var calls = new AtomicInteger();
        var worker = Executors.newSingleThreadExecutor();
        try {
            var first = worker.submit(() -> TaskQueueWorker.execute(q, payload -> {
                calls.incrementAndGet();
                started.countDown();
                assertTrue(release.await(5, TimeUnit.SECONDS));
            }, lease));
            assertTrue(started.await(5, TimeUnit.SECONDS));
            assertEquals(TaskQueueWorker.Outcome.STALE,
                    TaskQueueWorker.execute(q, payload -> calls.incrementAndGet(), lease).outcome());
            assertEquals(ReliableTaskQueue.State.LEASED, q.inspect(lease.id()).orElseThrow().state());
            release.countDown();
            assertEquals(TaskQueueWorker.Outcome.SUCCEEDED, first.get(5, TimeUnit.SECONDS).outcome());
            assertEquals(1, calls.get());
            assertEquals(1, q.stats().deliveries());
        } finally {
            release.countDown();
            worker.shutdownNow();
        }
    }

    @Test
    void freshLeaseCanExecuteAfterPreviousHandlerFailing() {
        var q = queueWithShortLease(new ReliableTaskQueueTest.MutableClock());
        q.submit(ReliableTaskQueue.Request.immediate("retried", "fictitious"));
        var first = q.claim().orElseThrow();
        assertEquals(TaskQueueWorker.Outcome.RETRY_SCHEDULED,
                TaskQueueWorker.execute(q, payload -> { throw new java.io.IOException(); }, first).outcome());
        var second = q.claim().orElseThrow();
        assertNotEquals(first.token(), second.token());
        assertEquals(TaskQueueWorker.Outcome.STALE,
                TaskQueueWorker.execute(q, payload -> fail("old lease started"), first).outcome());
        assertEquals(TaskQueueWorker.Outcome.SUCCEEDED,
                TaskQueueWorker.execute(q, payload -> assertEquals("fictitious", payload), second).outcome());
        assertEquals(2, q.stats().deliveries());
    }

    @Test
    void leaseRemainsExecutableAfterExtension() {
        var clock = new ReliableTaskQueueTest.MutableClock();
        var q = queueWithShortLease(clock);
        q.submit(ReliableTaskQueue.Request.immediate("extended", "original"));
        var lease = q.claim().orElseThrow();
        clock.advance(50);
        assertTrue(q.extendLease(lease.id(), lease.token(), Duration.ofMillis(100)));
        clock.advance(60);
        assertEquals(TaskQueueWorker.Outcome.SUCCEEDED,
                TaskQueueWorker.execute(q, payload -> assertEquals("original", payload), lease).outcome());
    }

    @Test
    void workerRejectsTimedOutClaimBeforeAndAfterReassignment() {
        var clock = new ReliableTaskQueueTest.MutableClock();
        var q = queueWithShortLease(clock);
        q.submit(ReliableTaskQueue.Request.immediate("preparo", "fictício"));
        var original = q.claim().orElseThrow();
        clock.advance(100);
        var calls = new AtomicInteger();
        assertEquals(TaskQueueWorker.Outcome.STALE, TaskQueueWorker.execute(
                q, payload -> calls.incrementAndGet(), original).outcome());
        assertEquals(0, calls.get());

        var reassigned = q.claim().orElseThrow();
        assertEquals(original.id(), reassigned.id());
        assertEquals(2, reassigned.attempt());
        assertNotEquals(original.token(), reassigned.token());
        assertEquals(TaskQueueWorker.Outcome.STALE, TaskQueueWorker.execute(
                q, payload -> calls.incrementAndGet(), original).outcome());
        assertEquals(TaskQueueWorker.Outcome.SUCCEEDED,
                TaskQueueWorker.execute(q, payload -> {
                    assertFalse(Thread.holdsLock(q));
                    calls.incrementAndGet();
                }, reassigned).outcome());
        assertEquals(1, calls.get());
        assertEquals(1, q.stats().succeeded());
    }

    @Test
    void parallelSkipsAClaimThatExpiredWaitingForExecutor() throws Exception {
        var clock = new ReliableTaskQueueTest.MutableClock();
        var q = queueWithShortLease(clock);
        q.submit(new ReliableTaskQueue.Request("na-fila", "fictício", 0,
                Duration.ZERO, Duration.ofMillis(50)));
        var dispatch = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var calls = new AtomicInteger();
        var submissions = new AtomicInteger();
        var worker = new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>()) {
            @Override public void execute(Runnable task) {
                super.execute(task);
                if (submissions.incrementAndGet() == 2) dispatch.countDown();
            }
        };
        var coordinator = Executors.newSingleThreadExecutor();
        try {
            var blocker = worker.submit(() -> {
                assertTrue(release.await(5, TimeUnit.SECONDS));
                return null;
            });
            var result = coordinator.submit(() ->
                    TaskQueueWorker.parallel(q, payload -> calls.incrementAndGet(), worker, 1));
            assertTrue(dispatch.await(5, TimeUnit.SECONDS));
            clock.advance(50);
            release.countDown();
            blocker.get(5, TimeUnit.SECONDS);
            var batch = result.get(5, TimeUnit.SECONDS);
            assertEquals(1, batch.stale());
            assertEquals(0, calls.get());
            assertEquals(ReliableTaskQueue.State.EXPIRED,
                    q.inspect("na-fila").orElseThrow().state());
        } finally {
            release.countDown();
            coordinator.shutdownNow();
            worker.shutdownNow();
        }
    }

    private static ReliableTaskQueue queueWithShortLease(Clock clock) {
        return new ReliableTaskQueue(new ReliableTaskQueue.Config(
                50, 3, Duration.ofMillis(100), Duration.ZERO,
                Duration.ZERO, 500, 100), clock);
    }

    @Test
    void cancelledJobProducesStaleAcknowledgement() {
        ReliableTaskQueue q = queue(2);
        q.submit(ReliableTaskQueue.Request.immediate("cancelled", "payload"));
        var attempt = TaskQueueWorker.processOne(q, payload ->
                assertTrue(q.cancel("cancelled")));
        assertEquals(TaskQueueWorker.Outcome.STALE, attempt.outcome());
        assertEquals(1, q.stats().cancelled());
    }

    @Test
    void csvEscapesFormulasQuotesAndNewlines() {
        ReliableTaskQueue q = queue(2);
        q.submit(ReliableTaskQueue.Request.immediate("formula", "=SUM(1,2)"));
        q.submit(ReliableTaskQueue.Request.immediate("quoted", "a\"b\nc"));
        String csv = TaskQueueReports.jobsCsv(q);
        assertTrue(csv.startsWith("id,payload,priority,state"));
        assertTrue(csv.contains("\"'=SUM(1,2)\""));
        assertTrue(csv.contains("\"a\"\"b\nc\""));
        assertEquals(2, q.list().size());
    }

    @Test
    void csvProtectsFormulaMarkersAfterWhitespaceOrBom() {
        var q = queue(1);
        q.submit(ReliableTaskQueue.Request.immediate("space", "  =1+1"));
        q.submit(ReliableTaskQueue.Request.immediate("plus", " +1"));
        q.submit(ReliableTaskQueue.Request.immediate("bom", "\uFEFF@SUM(A1)"));
        q.submit(ReliableTaskQueue.Request.immediate("fullwidth", "＝1+1"));
        q.submit(ReliableTaskQueue.Request.immediate("ordinary", "  texto"));
        var csv = TaskQueueReports.jobsCsv(q);
        assertTrue(csv.contains("space,'  =1+1,"));
        assertTrue(csv.contains("plus,' +1,"));
        assertTrue(csv.contains("bom,'\uFEFF@SUM(A1),"));
        assertTrue(csv.contains("fullwidth,'＝1+1,"));
        assertTrue(csv.contains("ordinary,  texto,"));
        // Audit records also accept user-provided details.
        var event = new ReliableTaskQueue.Event(1, "job", "FAILED", 0, "  -1+1");
        assertTrue(TaskQueueReports.auditCsv(List.of(event)).contains(",'  -1+1\n"));
    }

    @Test
    void jsonEscapesSpecialCharactersAndNulls() {
        ReliableTaskQueue q = queue(2);
        q.submit(ReliableTaskQueue.Request.immediate("escape", "hello\n\"world\"\\test"));
        String json = TaskQueueReports.jobsJson(q);
        assertTrue(json.startsWith("[{"));
        assertTrue(json.contains("hello\\n\\\"world\\\"\\\\test"));
        assertTrue(json.contains("\"expiresAt\":null"));
        assertTrue(json.contains("\"state\":\"READY\""));
        assertTrue(json.endsWith("}]"));
    }

    @Test
    void reportsSupportEmptyInputs() {
        assertEquals("[]", TaskQueueReports.jobsJson(List.of()));
        assertEquals("[]", TaskQueueReports.auditJson(List.of()));
        assertEquals("sequence,id,action,at,detail\n",
                TaskQueueReports.auditCsv(List.of()));
        assertTrue(TaskQueueReports.jobsCsv(List.of()).contains("last_error"));
    }

    @Test
    void auditReportsIncludeStateTransitions() {
        ReliableTaskQueue q = queue(1);
        q.submit(ReliableTaskQueue.Request.immediate("audit", "payload"));
        var lease = q.claim().orElseThrow();
        q.fail("audit", lease.token(), "problem");
        String csv = TaskQueueReports.auditCsv(q);
        String json = TaskQueueReports.auditJson(q.history());
        assertTrue(csv.contains("SUBMITTED"));
        assertTrue(csv.contains("CLAIMED"));
        assertTrue(csv.contains("DEAD_LETTER"));
        assertTrue(json.contains("\"action\":\"DEAD_LETTER\""));
        assertTrue(json.contains("\"detail\":\"problem\""));
    }

    @Test
    void prometheusAndStatsJsonExposeConsistentCounters() {
        ReliableTaskQueue q = queue(2);
        q.submit(ReliableTaskQueue.Request.immediate("metrics", "payload"));
        TaskQueueWorker.processOne(q, payload -> {});
        String metrics = TaskQueueReports.prometheus(q.stats());
        String json = TaskQueueReports.statsJson(q.stats());
        assertTrue(metrics.contains("task_queue_succeeded 1\n"));
        assertTrue(metrics.contains("task_queue_submissions_total 1\n"));
        assertTrue(metrics.contains("# TYPE task_queue_deliveries_total counter"));
        assertTrue(json.contains("\"succeeded\":1"));
        assertTrue(json.contains("\"ready\":0"));
        assertTrue(json.contains("\"deliveries\":1"));
    }

    @Test
    void reportingRejectsNullSources() {
        assertThrows(NullPointerException.class,
                () -> TaskQueueReports.jobsCsv((ReliableTaskQueue) null));
        assertThrows(NullPointerException.class,
                () -> TaskQueueReports.jobsJson((List<ReliableTaskQueue.View>) null));
        assertThrows(NullPointerException.class,
                () -> TaskQueueReports.auditCsv((List<ReliableTaskQueue.Event>) null));
        assertThrows(NullPointerException.class,
                () -> TaskQueueReports.statsJson(null));
        assertThrows(NullPointerException.class,
                () -> TaskQueueWorker.processOne(null, payload -> {}));
    }
}
