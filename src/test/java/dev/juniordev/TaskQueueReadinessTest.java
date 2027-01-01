package dev.juniordev;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class TaskQueueReadinessTest {
    private static final class TestClock extends Clock {
        private Instant now = Instant.parse("2026-12-05T07:00:00Z");
        @Override public ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(ZoneId zone) { return Clock.fixed(now, zone); }
        @Override public Instant instant() { return now; }
        void advance(int seconds) { now = now.plusSeconds(seconds); }
    }

    @Test
    void distinguishesAvailableScheduledAndLeasedAtBoundaries() {
        var clock = new TestClock();
        var q = new ReliableTaskQueue(ReliableTaskQueue.Config.defaults(), clock);
        var initial = q.readiness();
        assertEquals(new ReliableTaskQueue.Readiness(0, 0, 0, null), initial);
        q.submit(ReliableTaskQueue.Request.immediate("example-one", "sample payload"));
        q.submit(new ReliableTaskQueue.Request("example-two", "more example data", 0,
                Duration.ofSeconds(7), null));
        long due = clock.instant().plusSeconds(7).toEpochMilli();
        assertEquals(new ReliableTaskQueue.Readiness(1, 1, 0, due), q.readiness());
        assertEquals(0, q.stats().deliveries());

        var claimed = q.claim().orElseThrow();
        assertEquals("example-one", claimed.id());
        assertEquals(new ReliableTaskQueue.Readiness(0, 1, 0, due), q.readiness());
        clock.advance(7);
        assertEquals(new ReliableTaskQueue.Readiness(1, 0, 0, null), q.readiness());
        assertEquals(1, q.stats().deliveries());
    }

    @Test
    void excludesRetryThatWillExpireBeforeItCanBeClaimed() {
        var clock = new TestClock();
        var config = new ReliableTaskQueue.Config(10, 2, Duration.ofSeconds(2),
                Duration.ofSeconds(5), Duration.ofSeconds(5), 200, 20);
        var q = new ReliableTaskQueue(config, clock);
        q.submit(new ReliableTaskQueue.Request("example", "private fixture", 0,
                Duration.ZERO, Duration.ofSeconds(3)));
        assertTrue(q.claim().isPresent());
        clock.advance(2);
        assertEquals(new ReliableTaskQueue.Readiness(0, 0, 1, null), q.readiness());
        assertEquals(1, q.stats().leaseTimeouts());
        assertEquals("{\"claimable\":0,\"scheduled\":0,\"expiringBeforeAvailable\":1,\"nextAvailableAtMillis\":null}",
                TaskQueueReports.readinessJson(q.readiness()));
        clock.advance(1);
        assertEquals(new ReliableTaskQueue.Readiness(0, 0, 0, null), q.readiness());
        assertEquals(1, q.stats().expired());
    }
    @Test
    void operationalSnapshotUsesOneClockReadingAndHidesTaskContents() {
        var base = Instant.parse("2026-12-05T07:00:00Z");
        var reads = new java.util.concurrent.atomic.AtomicInteger();
        Clock clock = new Clock() {
            @Override public ZoneId getZone() { return ZoneOffset.UTC; }
            @Override public Clock withZone(ZoneId zone) { return this; }
            @Override public Instant instant() { return base.plusSeconds(reads.getAndIncrement()); }
        };
        var q = new ReliableTaskQueue(ReliableTaskQueue.Config.defaults(), clock);
        q.submit(new ReliableTaskQueue.Request("private-id", "private payload", 2,
                Duration.ofSeconds(2), null));
        var snapshot = q.operationalSnapshot();
        assertEquals(2, reads.get());
        assertEquals(base.plusSeconds(1).toEpochMilli(), snapshot.observedAtMillis());
        assertEquals(1, snapshot.stats().ready());
        assertEquals(0, snapshot.readiness().claimable());
        assertEquals(1, snapshot.readiness().scheduled());
        assertEquals(base.plusSeconds(2).toEpochMilli(), snapshot.readiness().nextAvailableAtMillis());
        String json = TaskQueueReports.operationalJson(snapshot);
        assertFalse(json.contains("private"));
        assertTrue(json.contains("\"observedAtMillis\":" + snapshot.observedAtMillis()));
        assertTrue(json.contains("\"readiness\":" + TaskQueueReports.readinessJson(snapshot.readiness())));
        assertTrue(json.contains("\"stats\":" + TaskQueueReports.statsJson(snapshot.stats())));
        assertEquals(2, reads.get());
        assertEquals(1, q.operationalSnapshot().readiness().claimable());
        assertEquals(1, snapshot.readiness().scheduled());
    }

    @Test
    void operationalSnapshotSweepsExpiredLeaseBeforeBothCounts() {
        var clock = new TestClock();
        var config = new ReliableTaskQueue.Config(10, 2, Duration.ofSeconds(2),
                Duration.ofSeconds(5), Duration.ofSeconds(5), 200, 20);
        var q = new ReliableTaskQueue(config, clock);
        q.submit(new ReliableTaskQueue.Request("demo", "fixture", 0,
                Duration.ZERO, Duration.ofSeconds(3)));
        q.claim().orElseThrow();
        clock.advance(2);
        var snapshot = q.operationalSnapshot();
        assertEquals(1, snapshot.stats().ready());
        assertEquals(0, snapshot.stats().leased());
        assertEquals(1, snapshot.stats().retries());
        assertEquals(1, snapshot.readiness().expiringBeforeAvailable());
        assertEquals(0, snapshot.readiness().claimable());
        clock.advance(1);
        var after = q.operationalSnapshot();
        assertEquals(0, after.stats().ready());
        assertEquals(1, after.stats().expired());
        assertEquals(0, after.readiness().expiringBeforeAvailable());
    }

    @Test
    void leaseDeadlinesAreCountedAtInclusiveHorizonWithoutExposingTasks() {
        var clock = new TestClock();
        var config = new ReliableTaskQueue.Config(10, 2, Duration.ofSeconds(10),
                Duration.ofSeconds(1), Duration.ofSeconds(1), 200, 20);
        var q = new ReliableTaskQueue(config, clock);
        q.submit(new ReliableTaskQueue.Request("private-short", "private payload", 0,
                Duration.ZERO, Duration.ofSeconds(3)));
        q.submit(ReliableTaskQueue.Request.immediate("private-long", "fixture"));
        q.claimBatch(2);
        q.submit(ReliableTaskQueue.Request.immediate("not-leased", "fixture"));
        long now = clock.instant().toEpochMilli();
        var summary = q.leaseDeadlineSummary(3000);
        assertEquals(new ReliableTaskQueue.LeaseDeadlineSummary(now, 3000, 2, 1, 1,
                now + 3000), summary);
        assertEquals(0, q.leaseDeadlineSummary(2999).withinHorizon());
        assertEquals(2, q.leaseDeadlineSummary(Long.MAX_VALUE).withinHorizon());
        assertEquals(2, q.stats().deliveries());
        String json = TaskQueueReports.leaseDeadlineJson(summary);
        assertEquals("{\"observedAtMillis\":" + now + ",\"horizonMillis\":3000,\"leased\":2,"
                + "\"withinHorizon\":1,\"beyondHorizon\":1,\"nextDeadlineMillis\":" + (now + 3000) + "}", json);
        assertFalse(json.contains("private"));
        clock.advance(3);
        assertEquals(1, q.leaseDeadlineSummary(7000).withinHorizon());
        assertEquals(1, q.stats().expired());
        clock.advance(7);
        var empty = q.leaseDeadlineSummary(0);
        assertEquals(0, empty.leased());
        assertNull(empty.nextDeadlineMillis());
        assertTrue(TaskQueueReports.leaseDeadlineJson(empty).endsWith("\"nextDeadlineMillis\":null}"));
    }

    @Test
    void rejectsNegativeHorizonBeforeReadingClock() {
        var reads = new java.util.concurrent.atomic.AtomicInteger();
        Clock clock = new Clock() {
            @Override public ZoneId getZone() { return ZoneOffset.UTC; }
            @Override public Clock withZone(ZoneId zone) { return this; }
            @Override public Instant instant() { reads.incrementAndGet(); return Instant.EPOCH; }
        };
        var q = new ReliableTaskQueue(ReliableTaskQueue.Config.defaults(), clock);
        assertThrows(IllegalArgumentException.class, () -> q.leaseDeadlineSummary(-1));
        assertEquals(0, reads.get());
        assertEquals(0, q.leaseDeadlineSummary(0).leased());
        assertEquals(1, reads.get());
    }
}
