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
}
