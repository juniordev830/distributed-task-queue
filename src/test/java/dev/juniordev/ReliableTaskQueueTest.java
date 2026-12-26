package dev.juniordev;

import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

class ReliableTaskQueueTest {
    static final class MutableClock extends Clock {
        final AtomicLong time = new AtomicLong(1_000_000L);
        @Override public ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(ZoneId zone) { return this; }
        @Override public Instant instant() { return Instant.ofEpochMilli(time.get()); }
        @Override public long millis() { return time.get(); }
        void advance(long millis) { time.addAndGet(millis); }
    }

    static final class SingleReadClock extends Clock {
        long now = 5_000L;
        int remaining = Integer.MAX_VALUE;
        @Override public ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(ZoneId zone) { return this; }
        @Override public Instant instant() { return Instant.ofEpochMilli(millis()); }
        @Override public long millis() {
            if (remaining-- <= 0) throw new IllegalStateException("clock unavailable");
            return now;
        }
        void arm() { remaining = 1; }
    }

    @Test
    void eachMutationUsesOneTimestampIncludingAudit() {
        var clock = new SingleReadClock();
        var q = new ReliableTaskQueue(config(), clock);
        clock.arm();
        assertTrue(q.submit(ReliableTaskQueue.Request.immediate("one", "a")));
        clock.arm();
        assertTrue(q.submit(ReliableTaskQueue.Request.immediate("two", "b")));
        clock.arm();
        var leases = q.claimBatch(2);
        assertEquals(2, leases.size());
        assertEquals(5200L, leases.get(0).deadlineMillis());
        assertEquals(5200L, leases.get(1).deadlineMillis());
        clock.arm();
        assertTrue(q.acknowledge("one", leases.get(0).token()));
        clock.arm();
        assertTrue(q.cancel("two"));
        assertTrue(q.history().stream().allMatch(e -> e.atMillis() == clock.now));
        clock.arm();
        assertEquals(2, q.purgeTerminal(Duration.ZERO));
        clock.arm();
        assertEquals(0, q.stats().active());
    }

    @Test
    void expiredTasksAndRetriesShareSweepTimeWithoutPartialMutation() {
        var clock = new SingleReadClock();
        var q = new ReliableTaskQueue(config(), clock);
        q.submit(new ReliableTaskQueue.Request("expires", "a", 0,
                Duration.ZERO, Duration.ofMillis(100)));
        q.submit(ReliableTaskQueue.Request.immediate("retry", "b"));
        q.claimBatch(2);
        clock.now += 200;
        clock.arm();
        assertEquals(2, q.sweep());
        clock.arm();
        assertEquals(ReliableTaskQueue.State.EXPIRED, q.inspect("expires").orElseThrow().state());
        clock.arm();
        var retry = q.inspect("retry").orElseThrow();
        assertEquals(ReliableTaskQueue.State.READY, retry.state());
        assertEquals(5300L, retry.availableAtMillis());
        assertEquals(5200L, q.history("expires").get(2).atMillis());
        assertEquals(5200L, q.history("retry").get(2).atMillis());
    }

    @Test
    void clockFailureBeforeMutationDoesNotChangeHistory() {
        var clock = new SingleReadClock();
        var q = new ReliableTaskQueue(config(), clock);
        q.submit(ReliableTaskQueue.Request.immediate("one", "a"));
        var before = q.history();
        clock.remaining = 0;
        assertThrows(IllegalStateException.class, () -> q.claimBatch(2));
        assertEquals(before, q.history());
        clock.arm();
        assertEquals(1, q.stats().ready());
    }

    @Test
    void failureAndReplayUseOneTimestamp() {
        var clock = new SingleReadClock();
        var q = new ReliableTaskQueue(new ReliableTaskQueue.Config(3, 1,
                Duration.ofMillis(200), Duration.ZERO, Duration.ZERO, 100, 50), clock);
        q.submit(ReliableTaskQueue.Request.immediate("one", "a"));
        var lease = q.claim().orElseThrow();
        clock.now += 10;
        clock.arm();
        assertEquals(ReliableTaskQueue.FailureOutcome.DEAD_LETTER,
                q.fail("one", lease.token(), "synthetic failure"));
        assertEquals(5010L, q.history("one").get(2).atMillis());
        clock.now += 10;
        clock.arm();
        assertTrue(q.replayDeadLetter("one"));
        clock.arm();
        var replayed = q.inspect("one").orElseThrow();
        assertEquals(ReliableTaskQueue.State.READY, replayed.state());
        assertEquals(0, replayed.attempts());
        assertEquals(5020L, replayed.availableAtMillis());
        assertEquals(5020L, q.history("one").get(3).atMillis());
    }

    private static ReliableTaskQueue.Config config() {
        return new ReliableTaskQueue.Config(3, 3, Duration.ofMillis(200),
                Duration.ofMillis(100), Duration.ofMillis(400), 100, 50);
    }

    private static ReliableTaskQueue queue(MutableClock clock) {
        return new ReliableTaskQueue(config(), clock);
    }

    private static ReliableTaskQueue.Request request(String id, String payload,
                                                      int priority, long delay) {
        return new ReliableTaskQueue.Request(id, payload, priority,
                Duration.ofMillis(delay), null);
    }

    @Test
    void defaultsAreUsableAndCountersStartAtZero() {
        ReliableTaskQueue q = new ReliableTaskQueue();
        assertEquals(1_000, q.config().capacity());
        assertEquals(0, q.stats().active());
        assertEquals(0, q.stats().terminal());
        assertTrue(q.claim().isEmpty());
        assertEquals(List.of(), q.history());
    }

    @Test
    void priorityIsDescendingAndFifoWithinEqualPriority() {
        MutableClock clock = new MutableClock();
        ReliableTaskQueue q = queue(clock);
        assertTrue(q.submit(request("low", "a", -2, 0)));
        assertTrue(q.submit(request("high1", "b", 5, 0)));
        assertTrue(q.submit(request("high2", "c", 5, 0)));
        assertEquals("high1", q.claim().orElseThrow().id());
        assertEquals("high2", q.claim().orElseThrow().id());
        assertEquals("low", q.claim().orElseThrow().id());
        assertTrue(q.claim().isEmpty());
        assertEquals(3, q.stats().leased());
        assertEquals(3, q.stats().deliveries());
    }

    @Test
    void delayedJobsBecomeAvailableOnlyAfterTheirDeadline() {
        MutableClock clock = new MutableClock();
        ReliableTaskQueue q = queue(clock);
        q.submit(request("later", "later", 10, 200));
        q.submit(request("now", "now", 0, 0));
        assertEquals("now", q.claim().orElseThrow().id());
        assertTrue(q.claim().isEmpty());
        clock.advance(199);
        assertTrue(q.claim().isEmpty());
        clock.advance(1);
        assertEquals("later", q.claim().orElseThrow().id());
    }

    @Test
    void deduplicationProtectsActiveAndTerminalIds() {
        MutableClock clock = new MutableClock();
        ReliableTaskQueue q = queue(clock);
        assertTrue(q.submit(ReliableTaskQueue.Request.immediate("once", "first")));
        assertFalse(q.submit(ReliableTaskQueue.Request.immediate("once", "second")));
        var lease = q.claim().orElseThrow();
        assertTrue(q.acknowledge("once", lease.token()));
        assertFalse(q.submit(ReliableTaskQueue.Request.immediate("once", "third")));
        assertEquals("first", q.inspect("once").orElseThrow().payload());
        assertEquals(1, q.stats().submissions());
    }

    @Test
    void boundedCapacityCountsOnlyActiveJobs() {
        MutableClock clock = new MutableClock();
        ReliableTaskQueue q = queue(clock);
        for (int i = 0; i < 3; i++) {
            q.submit(ReliableTaskQueue.Request.immediate("job" + i, "payload"));
        }
        assertThrows(IllegalStateException.class,
                () -> q.submit(ReliableTaskQueue.Request.immediate("overflow", "x")));
        var lease = q.claim().orElseThrow();
        assertTrue(q.acknowledge(lease.id(), lease.token()));
        assertTrue(q.submit(ReliableTaskQueue.Request.immediate("next", "x")));
        assertEquals(3, q.stats().active());
        assertEquals(1, q.stats().succeeded());
    }

    @Test
    void retainedTerminalJobsCannotGrowWithoutBoundOrLoseDeduplication() {
        MutableClock clock = new MutableClock();
        ReliableTaskQueue q = new ReliableTaskQueue(
                new ReliableTaskQueue.Config(1, 1, Duration.ofMillis(100),
                        Duration.ZERO, Duration.ZERO, 100, 2), clock);
        assertEquals(3, q.maxRetainedEntries());
        // By default, retain at most capacity + historyLimit job records.
        for (int i = 0; i < 3; i++) {
            assertTrue(q.submit(ReliableTaskQueue.Request.immediate("retained" + i, "payload")));
            assertTrue(q.cancel("retained" + i));
        }
        assertFalse(q.submit(ReliableTaskQueue.Request.immediate("retained0", "duplicate")));
        assertThrows(IllegalStateException.class,
                () -> q.submit(ReliableTaskQueue.Request.immediate("new", "payload")));
        assertEquals(3, q.stats().terminal());
        assertEquals(3, q.stats().submissions());
        assertEquals(0, q.stats().active());
        assertEquals(3, q.purgeTerminal(Duration.ZERO));
        assertTrue(q.submit(ReliableTaskQueue.Request.immediate("new", "payload")));
        assertTrue(q.cancel("new"));
        assertTrue(q.submit(ReliableTaskQueue.Request.immediate("retained0", "reused")));
    }

    @Test
    void customRetentionCapDoesNotEvictDeadLetterOrBlockReplay() {
        MutableClock clock = new MutableClock();
        var cfg = new ReliableTaskQueue.Config(1, 1, Duration.ofMillis(100),
                Duration.ZERO, Duration.ZERO, 100, 2);
        assertThrows(IllegalArgumentException.class, () -> new ReliableTaskQueue(cfg, clock, 0));
        assertThrows(IllegalArgumentException.class, () -> new ReliableTaskQueue(cfg, clock, 200_001));
        ReliableTaskQueue q = new ReliableTaskQueue(cfg, clock, 1);
        assertEquals(1, q.maxRetainedEntries());
        q.submit(ReliableTaskQueue.Request.immediate("dead", "payload"));
        var lease = q.claim().orElseThrow();
        assertEquals(ReliableTaskQueue.FailureOutcome.DEAD_LETTER,
                q.fail("dead", lease.token(), "fixture"));
        assertThrows(IllegalStateException.class,
                () -> q.submit(ReliableTaskQueue.Request.immediate("new", "payload")));
        assertTrue(q.replayDeadLetter("dead"));
        assertEquals("dead", q.claim().orElseThrow().id());
        assertEquals(1, q.stats().submissions());
    }

    @Test
    void rejectsInvalidRequestFieldsWithoutPartialSubmission() {
        MutableClock clock = new MutableClock();
        ReliableTaskQueue q = queue(clock);
        assertThrows(IllegalArgumentException.class,
                () -> q.submit(request("bad space", "x", 0, 0)));
        assertThrows(IllegalArgumentException.class,
                () -> q.submit(request("ok", " ", 0, 0)));
        assertThrows(IllegalArgumentException.class,
                () -> q.submit(request("ok", "x", 101, 0)));
        assertThrows(IllegalArgumentException.class,
                () -> q.submit(request("ok", "x", -101, 0)));
        assertThrows(IllegalArgumentException.class,
                () -> q.submit(request("ok", "x".repeat(101), 0, 0)));
        assertThrows(NullPointerException.class, () -> q.submit(null));
        assertEquals(0, q.stats().submissions());
    }

    @Test
    void rejectsInvalidConfigAndRequestDurations() {
        assertThrows(IllegalArgumentException.class,
                () -> new ReliableTaskQueue.Config(0, 3, Duration.ofSeconds(1),
                        Duration.ZERO, Duration.ofSeconds(1), 100, 10));
        assertThrows(IllegalArgumentException.class,
                () -> new ReliableTaskQueue.Config(1, 0, Duration.ofSeconds(1),
                        Duration.ZERO, Duration.ofSeconds(1), 100, 10));
        assertThrows(IllegalArgumentException.class,
                () -> new ReliableTaskQueue.Config(1, 1, Duration.ZERO,
                        Duration.ZERO, Duration.ofSeconds(1), 100, 10));
        assertThrows(IllegalArgumentException.class,
                () -> new ReliableTaskQueue.Config(1, 1, Duration.ofSeconds(1),
                        Duration.ofSeconds(2), Duration.ofSeconds(1), 100, 10));
        assertThrows(IllegalArgumentException.class,
                () -> new ReliableTaskQueue.Request("x", "y", 0, Duration.ofMillis(-1), null));
        assertThrows(IllegalArgumentException.class,
                () -> new ReliableTaskQueue.Request("x", "y", 0, Duration.ZERO, Duration.ZERO));
    }

    @Test
    void retryBackoffDoublesAndEndsInDeadLetter() {
        MutableClock clock = new MutableClock();
        ReliableTaskQueue q = queue(clock);
        q.submit(ReliableTaskQueue.Request.immediate("retry", "payload"));
        var first = q.claim().orElseThrow();
        assertEquals(1, first.attempt());
        assertEquals(ReliableTaskQueue.FailureOutcome.RETRY_SCHEDULED,
                q.fail("retry", first.token(), "network"));
        assertTrue(q.claim().isEmpty());
        clock.advance(100);
        var second = q.claim().orElseThrow();
        assertEquals(2, second.attempt());
        assertEquals(ReliableTaskQueue.FailureOutcome.RETRY_SCHEDULED,
                q.fail("retry", second.token(), "network"));
        clock.advance(199);
        assertTrue(q.claim().isEmpty());
        clock.advance(1);
        var third = q.claim().orElseThrow();
        assertEquals(3, third.attempt());
        assertEquals(ReliableTaskQueue.FailureOutcome.DEAD_LETTER,
                q.fail("retry", third.token(), "permanent"));
        assertEquals(ReliableTaskQueue.State.DEAD, q.inspect("retry").orElseThrow().state());
        assertEquals(2, q.stats().retries());
        assertEquals(3, q.stats().deliveries());
        assertEquals("permanent", q.inspect("retry").orElseThrow().lastError());
    }

    @Test
    void leaseTimeoutReschedulesWithNewTokenAndRejectsStaleAck() {
        MutableClock clock = new MutableClock();
        ReliableTaskQueue q = queue(clock);
        q.submit(ReliableTaskQueue.Request.immediate("timeout", "payload"));
        var old = q.claim().orElseThrow();
        clock.advance(200);
        assertEquals(1, q.sweep());
        assertFalse(q.acknowledge("timeout", old.token()));
        assertEquals(1, q.stats().leaseTimeouts());
        clock.advance(100);
        var replacement = q.claim().orElseThrow();
        assertNotEquals(old.token(), replacement.token());
        assertEquals(2, replacement.attempt());
        assertTrue(q.acknowledge("timeout", replacement.token()));
        assertFalse(q.acknowledge("timeout", replacement.token()));
    }

    @Test
    void observedLeaseExpiryCannotBeReversedByClockRollback() {
        MutableClock clock = new MutableClock();
        ReliableTaskQueue q = queue(clock);
        q.submit(ReliableTaskQueue.Request.immediate("timeout", "payload"));
        var expired = q.claim().orElseThrow();
        clock.advance(200);
        var attempt = TaskQueueWorker.execute(q, payload -> fail("expired worker invoked"), expired);
        assertEquals(TaskQueueWorker.Outcome.STALE, attempt.outcome());

        clock.advance(-50);
        assertFalse(q.acknowledge(expired.id(), expired.token()));
        assertEquals(1, q.stats().leaseTimeouts());
        assertTrue(q.claim().isEmpty());
        clock.advance(150);
        var replacement = q.claim().orElseThrow();
        assertNotEquals(expired.token(), replacement.token());
        assertEquals(2, replacement.attempt());
    }

    @Test
    void observedTtlExpiryCannotBeReversedByClockRollback() {
        MutableClock clock = new MutableClock();
        ReliableTaskQueue q = queue(clock);
        q.submit(new ReliableTaskQueue.Request("ttl", "payload", 0,
                Duration.ZERO, Duration.ofMillis(100)));
        var lease = q.claim().orElseThrow();
        clock.advance(100);
        assertEquals(TaskQueueWorker.Outcome.STALE,
                TaskQueueWorker.execute(q, payload -> fail("expired worker invoked"), lease).outcome());
        clock.advance(-50);
        assertFalse(q.acknowledge(lease.id(), lease.token()));
        assertEquals(ReliableTaskQueue.State.EXPIRED, q.inspect(lease.id()).orElseThrow().state());
        assertEquals(0, q.stats().leaseTimeouts());
    }

    @Test
    void observedAvailabilityAndEventOrderSurviveClockRollback() {
        MutableClock clock = new MutableClock();
        ReliableTaskQueue q = queue(clock);
        q.submit(request("scheduled", "first", 0, 100));
        clock.advance(100);
        assertEquals(1, q.readiness().claimable());

        clock.advance(-25);
        q.submit(request("immediate", "second", 0, 0));
        assertEquals("scheduled", q.claim().orElseThrow().id());
        assertEquals("immediate", q.claim().orElseThrow().id());
        var events = q.history();
        for (int i = 1; i < events.size(); i++) {
            assertTrue(events.get(i).atMillis() >= events.get(i - 1).atMillis());
        }
        assertEquals(1_000_100L, events.get(events.size() - 1).atMillis());
        clock.advance(26);
        assertTrue(q.cancel("immediate"));
        assertEquals(1_000_101L, q.history().get(q.history().size() - 1).atMillis());
    }

    @Test
    void repeatedVisibilityTimeoutEventuallyDeadLetters() {
        MutableClock clock = new MutableClock();
        ReliableTaskQueue q = queue(clock);
        q.submit(ReliableTaskQueue.Request.immediate("stuck", "payload"));
        for (int attempt = 1; attempt <= 3; attempt++) {
            assertEquals(attempt, q.claim().orElseThrow().attempt());
            clock.advance(200);
            assertEquals(1, q.sweep());
            if (attempt < 3) {
                clock.advance(attempt == 1 ? 100 : 200);
            }
        }
        assertEquals(ReliableTaskQueue.State.DEAD, q.inspect("stuck").orElseThrow().state());
        assertEquals(3, q.stats().leaseTimeouts());
        assertEquals(2, q.stats().retries());
    }

    @Test
    void extensionProtectsRunningLease() {
        MutableClock clock = new MutableClock();
        ReliableTaskQueue q = queue(clock);
        q.submit(ReliableTaskQueue.Request.immediate("long", "payload"));
        var lease = q.claim().orElseThrow();
        clock.advance(150);
        assertTrue(q.extendLease("long", lease.token(), Duration.ofMillis(300)));
        clock.advance(100);
        assertEquals(0, q.sweep());
        assertTrue(q.acknowledge("long", lease.token()));
        assertFalse(q.extendLease("long", lease.token(), Duration.ofSeconds(1)));
        assertThrows(IllegalArgumentException.class,
                () -> q.extendLease("long", lease.token(), Duration.ZERO));
    }

    @Test
    void cancellationInvalidatesInFlightToken() {
        MutableClock clock = new MutableClock();
        ReliableTaskQueue q = queue(clock);
        q.submit(ReliableTaskQueue.Request.immediate("cancel", "payload"));
        var lease = q.claim().orElseThrow();
        assertTrue(q.cancel("cancel"));
        assertFalse(q.cancel("cancel"));
        assertFalse(q.acknowledge("cancel", lease.token()));
        assertEquals(ReliableTaskQueue.FailureOutcome.STALE,
                q.fail("cancel", lease.token(), "late"));
        assertEquals(1, q.stats().cancelled());
    }

    @Test
    void deadLetterReplayResetsAttemptsAndAllowsSuccess() {
        MutableClock clock = new MutableClock();
        ReliableTaskQueue q = new ReliableTaskQueue(
                new ReliableTaskQueue.Config(1, 1, Duration.ofMillis(100),
                        Duration.ZERO, Duration.ZERO, 100, 50), clock);
        q.submit(ReliableTaskQueue.Request.immediate("again", "payload"));
        var first = q.claim().orElseThrow();
        assertEquals(ReliableTaskQueue.FailureOutcome.DEAD_LETTER,
                q.fail("again", first.token(), "bad"));
        assertTrue(q.replayDeadLetter("again"));
        assertFalse(q.replayDeadLetter("again"));
        var second = q.claim().orElseThrow();
        assertEquals(1, second.attempt());
        assertTrue(q.acknowledge("again", second.token()));
        assertEquals(1, q.stats().succeeded());
    }

    @Test
    void ttlExpiresReadyJobBeforeClaim() {
        MutableClock clock = new MutableClock();
        ReliableTaskQueue q = queue(clock);
        q.submit(new ReliableTaskQueue.Request("expires", "payload", 0,
                Duration.ZERO, Duration.ofMillis(50)));
        clock.advance(50);
        assertTrue(q.claim().isEmpty());
        assertEquals(1, q.stats().expired());
        assertEquals(0, q.stats().deliveries());
    }

    @Test
    void claimedDeadlineUsesRemainingTtlAndRejectsAckAtThatInstant() {
        MutableClock clock = new MutableClock();
        ReliableTaskQueue q = queue(clock);
        long start = clock.millis();
        q.submit(new ReliableTaskQueue.Request("draft", "classify-sample", 0,
                Duration.ofMillis(75), Duration.ofMillis(100)));
        clock.advance(75);
        var lease = q.claim().orElseThrow();
        assertEquals(start + 100, lease.deadlineMillis());
        clock.advance(25);
        assertFalse(q.acknowledge(lease.id(), lease.token()));
        assertEquals(ReliableTaskQueue.State.EXPIRED, q.inspect(lease.id()).orElseThrow().state());
    }

    @Test
    void batchReportsVisibilityForLongerOrAbsentTtlAndCapsShortTtl() {
        MutableClock clock = new MutableClock();
        ReliableTaskQueue q = queue(clock);
        long now = clock.millis();
        q.submit(ReliableTaskQueue.Request.immediate("first", "count-items"));
        q.submit(new ReliableTaskQueue.Request("second", "sort-items", 0,
                Duration.ZERO, Duration.ofSeconds(1)));
        q.submit(new ReliableTaskQueue.Request("third", "format-items", 0,
                Duration.ZERO, Duration.ofMillis(60)));
        var leases = q.claimBatch(3);
        assertEquals(List.of(now + 200, now + 200, now + 60),
                leases.stream().map(ReliableTaskQueue.Lease::deadlineMillis).toList());
        clock.advance(59);
        assertTrue(q.acknowledge(leases.get(2).id(), leases.get(2).token()));
    }

    @Test
    void ttlExpiresLeasedJobAndInvalidatesToken() {
        MutableClock clock = new MutableClock();
        ReliableTaskQueue q = queue(clock);
        q.submit(new ReliableTaskQueue.Request("lease-ttl", "payload", 0,
                Duration.ZERO, Duration.ofMillis(100)));
        var lease = q.claim().orElseThrow();
        clock.advance(100);
        assertFalse(q.acknowledge("lease-ttl", lease.token()));
        assertEquals(ReliableTaskQueue.State.EXPIRED,
                q.inspect("lease-ttl").orElseThrow().state());
        assertEquals(0, q.stats().leaseTimeouts());
    }

    @Test
    void retryCannotOutliveTtl() {
        MutableClock clock = new MutableClock();
        ReliableTaskQueue q = queue(clock);
        q.submit(new ReliableTaskQueue.Request("ttl-retry", "payload", 0,
                Duration.ZERO, Duration.ofMillis(50)));
        var lease = q.claim().orElseThrow();
        assertEquals(ReliableTaskQueue.FailureOutcome.EXPIRED,
                q.fail("ttl-retry", lease.token(), "try again"));
        assertEquals(1, q.stats().expired());
    }

    @Test
    void delayCannotEqualOrExceedTtl() {
        MutableClock clock = new MutableClock();
        ReliableTaskQueue q = queue(clock);
        assertThrows(IllegalArgumentException.class,
                () -> q.submit(new ReliableTaskQueue.Request("invalid", "x", 0,
                        Duration.ofMillis(100), Duration.ofMillis(100))));
        assertEquals(0, q.stats().active());
    }

    @Test
    void historyIsBoundedAndSnapshotsCannotBeMutated() {
        MutableClock clock = new MutableClock();
        ReliableTaskQueue q = new ReliableTaskQueue(
                new ReliableTaskQueue.Config(10, 2, Duration.ofMillis(100),
                        Duration.ZERO, Duration.ZERO, 100, 2), clock);
        q.submit(ReliableTaskQueue.Request.immediate("a", "a"));
        q.submit(ReliableTaskQueue.Request.immediate("b", "b"));
        var lease = q.claim().orElseThrow();
        q.acknowledge(lease.id(), lease.token());
        assertEquals(2, q.history().size());
        assertThrows(UnsupportedOperationException.class, () -> q.history().clear());
        assertThrows(UnsupportedOperationException.class, () -> q.list().clear());
        assertEquals(2, q.history(lease.id()).size());
        assertEquals(2, q.list().size());
    }

    @Test
    void terminalRecordsCanBePurgedAndIdsReused() {
        MutableClock clock = new MutableClock();
        ReliableTaskQueue q = queue(clock);
        q.submit(ReliableTaskQueue.Request.immediate("purge", "first"));
        var lease = q.claim().orElseThrow();
        assertTrue(q.acknowledge("purge", lease.token()));
        assertEquals(0, q.purgeTerminal(Duration.ofSeconds(1)));
        clock.advance(1_000);
        assertEquals(1, q.purgeTerminal(Duration.ofSeconds(1)));
        assertTrue(q.inspect("purge").isEmpty());
        assertTrue(q.submit(ReliableTaskQueue.Request.immediate("purge", "second")));
        assertEquals("second", q.inspect("purge").orElseThrow().payload());
    }

    @Test
    void terminalRetentionKeepsEntriesWhenCutoffWouldUnderflow() {
        MutableClock clock = new MutableClock();
        clock.time.set(-2L);
        ReliableTaskQueue q = queue(clock);
        q.submit(ReliableTaskQueue.Request.immediate("done", "payload"));
        assertTrue(q.cancel("done"));
        assertEquals(0, q.purgeTerminal(Duration.ofMillis(Long.MAX_VALUE)));
        assertEquals(ReliableTaskQueue.State.CANCELLED, q.inspect("done").orElseThrow().state());
        assertEquals(1, q.purgeTerminal(Duration.ZERO));
    }

    @Test
    void errorMessagesAreSanitizedAndTruncated() {
        MutableClock clock = new MutableClock();
        ReliableTaskQueue q = queue(clock);
        q.submit(ReliableTaskQueue.Request.immediate("sanitize", "payload"));
        var lease = q.claim().orElseThrow();
        q.fail("sanitize", lease.token(), "bad\ninput\t" + "z".repeat(300));
        String error = q.inspect("sanitize").orElseThrow().lastError();
        assertEquals(160, error.length());
        assertFalse(error.contains("\n"));
        assertFalse(error.contains("\t"));
    }

    @Test
    void truncatingDiagnosticNeverLeavesAnUnpairedSurrogate() {
        ReliableTaskQueue q = queue(new MutableClock());
        q.submit(ReliableTaskQueue.Request.immediate("unicode", "fixture"));
        var lease = q.claim().orElseThrow();
        q.fail("unicode", lease.token(), "x".repeat(159) + "\uD83D\uDE00");
        assertEquals("x".repeat(159), q.inspect("unicode").orElseThrow().lastError());
    }

    @Test
    void batchClaimsAtMostAvailableAndRejectsInvalidLimit() {
        MutableClock clock = new MutableClock();
        ReliableTaskQueue q = queue(clock);
        q.submit(ReliableTaskQueue.Request.immediate("one", "a"));
        q.submit(ReliableTaskQueue.Request.immediate("two", "b"));
        assertEquals(2, q.claimBatch(3).size());
        assertTrue(q.claimBatch(1).isEmpty());
        assertThrows(IllegalArgumentException.class, () -> q.claimBatch(0));
        assertThrows(IllegalArgumentException.class, () -> q.claimBatch(1001));
    }

    @Test
    void concurrentClaimsNeverDeliverTheSameJobTwice() throws Exception {
        MutableClock clock = new MutableClock();
        ReliableTaskQueue q = queue(clock);
        q.submit(ReliableTaskQueue.Request.immediate("unique", "payload"));
        var executor = Executors.newFixedThreadPool(8);
        CountDownLatch ready = new CountDownLatch(8);
        CountDownLatch start = new CountDownLatch(1);
        try {
            var futures = new java.util.ArrayList<java.util.concurrent.Future<Integer>>();
            for (int i = 0; i < 8; i++) {
                futures.add(executor.submit(() -> {
                    ready.countDown();
                    start.await(5, TimeUnit.SECONDS);
                    return q.claim().isPresent() ? 1 : 0;
                }));
            }
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            start.countDown();
            int delivered = 0;
            for (var future : futures) {
                delivered += future.get(5, TimeUnit.SECONDS);
            }
            assertEquals(1, delivered);
            assertEquals(1, q.stats().deliveries());
        } finally {
            start.countDown();
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }
}
