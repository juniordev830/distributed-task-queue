package dev.juniordev;

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * An in-process, bounded, lease-based queue with deterministic clock injection.
 * This is deliberately not a distributed broker: all state is lost on restart.
 * No user callback runs under the queue monitor.
 */
public final class ReliableTaskQueue {
    public enum State { READY, LEASED, SUCCEEDED, DEAD, CANCELLED, EXPIRED }
    public enum FailureOutcome { RETRY_SCHEDULED, DEAD_LETTER, EXPIRED, STALE }

    public record Config(
            int capacity,
            int maxAttempts,
            Duration visibilityTimeout,
            Duration initialBackoff,
            Duration maxBackoff,
            int maxPayloadChars,
            int historyLimit) {
        public Config {
            if (capacity < 1 || capacity > 100_000) {
                throw new IllegalArgumentException("capacity must be 1..100000");
            }
            if (maxAttempts < 1 || maxAttempts > 100) {
                throw new IllegalArgumentException("maxAttempts must be 1..100");
            }
            Objects.requireNonNull(visibilityTimeout, "visibilityTimeout");
            Objects.requireNonNull(initialBackoff, "initialBackoff");
            Objects.requireNonNull(maxBackoff, "maxBackoff");
            if (visibilityTimeout.isZero() || visibilityTimeout.isNegative()
                    || visibilityTimeout.toMillis() < 1) {
                throw new IllegalArgumentException("visibilityTimeout must be positive");
            }
            if (initialBackoff.isNegative() || maxBackoff.isNegative()
                    || initialBackoff.compareTo(maxBackoff) > 0) {
                throw new IllegalArgumentException("invalid retry backoff");
            }
            if (maxPayloadChars < 1 || maxPayloadChars > 1_000_000) {
                throw new IllegalArgumentException("invalid payload limit");
            }
            if (historyLimit < 1 || historyLimit > 100_000) {
                throw new IllegalArgumentException("invalid history limit");
            }
            visibilityTimeout.toMillis();
            initialBackoff.toMillis();
            maxBackoff.toMillis();
        }

        public static Config defaults() {
            return new Config(1_000, 3, Duration.ofSeconds(30),
                    Duration.ofSeconds(1), Duration.ofMinutes(5), 16_384, 2_000);
        }
    }

    public record Request(String id, String payload, int priority,
                          Duration delay, Duration ttl) {
        public Request {
            Objects.requireNonNull(delay, "delay");
            if (delay.isNegative()) {
                throw new IllegalArgumentException("delay must not be negative");
            }
            if (ttl != null && (ttl.isZero() || ttl.isNegative())) {
                throw new IllegalArgumentException("ttl must be positive");
            }
        }

        public static Request immediate(String id, String payload) {
            return new Request(id, payload, 0, Duration.ZERO, null);
        }
    }

    public record Lease(String id, String payload, String token,
                        int attempt, long deadlineMillis) {}
    public record View(String id, String payload, int priority, State state,
                       int attempts, long availableAtMillis, Long expiresAtMillis,
                       Long leaseUntilMillis, String lastError) {}
    public record Event(long sequence, String id, String action,
                        long atMillis, String detail) {}
    public record Stats(int ready, int leased, int succeeded, int dead,
                        int cancelled, int expired, long submissions,
                        long deliveries, long retries, long leaseTimeouts) {
        public int active() {
            return ready + leased;
        }
        public int terminal() {
            return succeeded + dead + cancelled + expired;
        }
    }

    /** Aggregate availability only; does not expose individual tasks. */
    public record Readiness(int claimable, int scheduled, int expiringBeforeAvailable,
                            Long nextAvailableAtMillis) {}

    /** Consistent aggregate diagnostics at a single observed queue time. */
    public record OperationalSnapshot(long observedAtMillis, Stats stats, Readiness readiness) {}

    /** Aggregate of current live leases, with a relative inclusive deadline horizon. */
    public record LeaseDeadlineSummary(long observedAtMillis, long horizonMillis,
                                       int leased, int withinHorizon, int beyondHorizon,
                                       Long nextDeadlineMillis) {}

    private static final class Entry {
        private final String id;
        private final String payload;
        private final int priority;
        private final long sequence;
        private final Long expiresAt;
        private State state = State.READY;
        private long availableAt;
        private Long leaseUntil;
        private String token;
        private String lastError;
        private int attempts;
        private boolean workerStarted;
        private long changedAt;

        private Entry(Request request, long sequence, long now, long availableAt,
                      Long expiresAt) {
            id = request.id().trim();
            payload = request.payload();
            priority = request.priority();
            this.sequence = sequence;
            this.availableAt = availableAt;
            this.expiresAt = expiresAt;
            changedAt = now;
        }

        private View view() {
            return new View(id, payload, priority, state, attempts, availableAt,
                    expiresAt, leaseUntil, lastError);
        }
    }

    private final Config config;
    private final Clock clock;
    private final int maxRetainedEntries;
    private final Map<String, Entry> entries = new LinkedHashMap<>();
    private final ArrayDeque<Event> events = new ArrayDeque<>();
    private long lastObservedMillis = Long.MIN_VALUE;
    private long sequence;
    private long eventSequence;
    private long submissions;
    private long deliveries;
    private long retries;
    private long leaseTimeouts;

    public ReliableTaskQueue(Config config, Clock clock) {
        this(config, clock, Objects.requireNonNull(config, "config").capacity()
                + config.historyLimit());
    }

    /**
     * Limit the total number of active and terminal job records. Terminal
     * records are never silently evicted; the caller owns retention.
     */
    public ReliableTaskQueue(Config config, Clock clock, int maxRetainedEntries) {
        this.config = Objects.requireNonNull(config, "config");
        this.clock = Objects.requireNonNull(clock, "clock");
        if (maxRetainedEntries < config.capacity() || maxRetainedEntries > 200_000) {
            throw new IllegalArgumentException("maxRetainedEntries must be capacity..200000");
        }
        this.maxRetainedEntries = maxRetainedEntries;
    }

    public ReliableTaskQueue() {
        this(Config.defaults(), Clock.systemUTC());
    }

    public Config config() {
        return config;
    }

    public int maxRetainedEntries() {
        return maxRetainedEntries;
    }

    public synchronized boolean submit(Request request) {
        Objects.requireNonNull(request, "request");
        validate(request);
        long now = observeTime();
        sweepInternal(now);
        String id = request.id().trim();
        if (entries.containsKey(id)) {
            return false;
        }
        if (activeCount() >= config.capacity()) {
            throw new IllegalStateException("queue capacity reached");
        }
        if (entries.size() >= maxRetainedEntries) {
            throw new IllegalStateException("retained job records limit reached; purge terminal records explicitly");
        }
        long availableAt = plus(now, request.delay().toMillis());
        Long expiresAt = request.ttl() == null ? null : plus(now, request.ttl().toMillis());
        if (expiresAt != null && availableAt >= expiresAt) {
            throw new IllegalArgumentException("delay must be shorter than ttl");
        }
        Entry entry = new Entry(request, ++sequence, now, availableAt, expiresAt);
        entries.put(id, entry);
        submissions++;
        event(entry, "SUBMITTED", "priority=" + request.priority());
        return true;
    }

    private void validate(Request request) {
        if (request.id() == null || !request.id().matches("[a-zA-Z0-9][a-zA-Z0-9._-]{0,79}")) {
            throw new IllegalArgumentException("invalid job id");
        }
        if (request.payload() == null || request.payload().isBlank()
                || request.payload().length() > config.maxPayloadChars()) {
            throw new IllegalArgumentException("invalid payload");
        }
        if (request.priority() < -100 || request.priority() > 100) {
            throw new IllegalArgumentException("priority must be -100..100");
        }
        request.delay().toMillis();
        if (request.ttl() != null) {
            request.ttl().toMillis();
        }
    }

    private int activeCount() {
        int count = 0;
        for (Entry entry : entries.values()) {
            if (entry.state == State.READY || entry.state == State.LEASED) {
                count++;
            }
        }
        return count;
    }

    public synchronized Optional<Lease> claim() {
        long now = observeTime();
        sweepInternal(now);
        return claimAt(now);
    }

    private Optional<Lease> claimAt(long now) {
        Entry candidate = entries.values().stream()
                .filter(e -> e.state == State.READY && e.availableAt <= now)
                .min(Comparator.comparingInt((Entry e) -> e.priority).reversed()
                        .thenComparingLong(e -> e.availableAt)
                        .thenComparingLong(e -> e.sequence))
                .orElse(null);
        if (candidate == null) {
            return Optional.empty();
        }
        candidate.state = State.LEASED;
        candidate.attempts++;
        candidate.workerStarted = false;
        candidate.token = UUID.randomUUID().toString();
        candidate.leaseUntil = leaseDeadline(candidate, now, config.visibilityTimeout().toMillis());
        candidate.changedAt = now;
        deliveries++;
        event(candidate, "CLAIMED", "attempt=" + candidate.attempts);
        return Optional.of(new Lease(candidate.id, candidate.payload, candidate.token,
                candidate.attempts, candidate.leaseUntil));
    }

    public synchronized List<Lease> claimBatch(int limit) {
        if (limit < 1 || limit > 1000) {
            throw new IllegalArgumentException("batch size must be 1..1000");
        }
        long now = observeTime();
        sweepInternal(now);
        List<Lease> leases = new ArrayList<>();
        for (int i = 0; i < limit; i++) {
            Optional<Lease> lease = claimAt(now);
            if (lease.isEmpty()) {
                break;
            }
            leases.add(lease.orElseThrow());
        }
        return List.copyOf(leases);
    }

    /**
     * Return claims the worker could not dispatch. Preserve order and do not
     * charge a handler attempt. A claim already reclaimed or cancelled is ignored.
     */
    synchronized void returnUnstarted(List<Lease> leases) {
        long now = observeTime();
        for (Lease lease : leases) {
            Entry entry = currentLease(lease.id(), lease.token());
            if (entry == null || entry.workerStarted) {
                continue;
            }
            entry.attempts--;
            entry.leaseUntil = null;
            entry.token = null;
            entry.changedAt = now;
            if (entry.expiresAt != null && now >= entry.expiresAt) {
                terminal(entry, State.EXPIRED, "TTL_EXPIRED", now);
            } else {
                entry.state = State.READY;
                event(entry, "DISPATCH_REJECTED", "no handler attempt");
            }
        }
    }

    // Atomically permit one worker invocation per lease. Normal queue operations
    // still apply expiration and retries; user callbacks run outside the lock.
    synchronized boolean beginWorkerExecution(Lease lease) {
        Entry entry = currentLease(lease.id(), lease.token());
        // A public Lease record can be reconstructed by a caller. Validate the
        // immutable claim contents before the worker uses its payload.
        // Do not compare deadlines: extendLease can legitimately change them.
        if (entry == null || entry.workerStarted || entry.attempts != lease.attempt()
                || !entry.payload.equals(lease.payload())) {
            return false;
        }
        long now = observeTime();
        if (now >= entry.leaseUntil || (entry.expiresAt != null && now >= entry.expiresAt)) {
            return false;
        }
        entry.workerStarted = true;
        return true;
    }

    public synchronized boolean acknowledge(String id, String token) {
        long now = observeTime();
        sweepInternal(now);
        Entry entry = currentLease(id, token);
        if (entry == null) {
            return false;
        }
        terminal(entry, State.SUCCEEDED, "ACKNOWLEDGED", now);
        return true;
    }

    public synchronized FailureOutcome fail(String id, String token, String reason) {
        long now = observeTime();
        sweepInternal(now);
        Entry entry = currentLease(id, token);
        if (entry == null) {
            return FailureOutcome.STALE;
        }
        entry.lastError = sanitizeFailureReason(reason);
        if (entry.attempts >= config.maxAttempts()) {
            terminal(entry, State.DEAD, "DEAD_LETTER", now);
            return FailureOutcome.DEAD_LETTER;
        }
        long retryAt = plus(now, backoffMillis(entry.attempts));
        if (entry.expiresAt != null && retryAt >= entry.expiresAt) {
            terminal(entry, State.EXPIRED, "EXPIRED_BEFORE_RETRY", now);
            return FailureOutcome.EXPIRED;
        }
        entry.state = State.READY;
        entry.availableAt = retryAt;
        entry.leaseUntil = null;
        entry.token = null;
        entry.changedAt = now;
        retries++;
        event(entry, "RETRY_SCHEDULED", entry.lastError);
        return FailureOutcome.RETRY_SCHEDULED;
    }

    public synchronized boolean extendLease(String id, String token, Duration extension) {
        Objects.requireNonNull(extension, "extension");
        if (extension.isZero() || extension.isNegative() || extension.toMillis() < 1) {
            throw new IllegalArgumentException("extension must be positive");
        }
        long now = observeTime();
        sweepInternal(now);
        Entry entry = currentLease(id, token);
        if (entry == null) {
            return false;
        }
        long until = leaseDeadline(entry, now, extension.toMillis());
        if (until <= now) {
            return false;
        }
        entry.leaseUntil = Math.max(entry.leaseUntil, until);
        entry.changedAt = now;
        event(entry, "LEASE_EXTENDED", "until=" + entry.leaseUntil);
        return true;
    }

    public synchronized boolean cancel(String id) {
        long now = observeTime();
        sweepInternal(now);
        Entry entry = entries.get(id);
        if (entry == null || (entry.state != State.READY && entry.state != State.LEASED)) {
            return false;
        }
        terminal(entry, State.CANCELLED, "CANCELLED", now);
        return true;
    }

    public synchronized boolean replayDeadLetter(String id) {
        long now = observeTime();
        sweepInternal(now);
        Entry entry = entries.get(id);
        if (entry == null || entry.state != State.DEAD) {
            return false;
        }
        if (activeCount() >= config.capacity()) {
            throw new IllegalStateException("queue capacity reached");
        }
        if (entry.expiresAt != null && entry.expiresAt <= now) {
            return false;
        }
        entry.state = State.READY;
        entry.attempts = 0;
        entry.availableAt = now;
        entry.lastError = null;
        entry.changedAt = now;
        event(entry, "REPLAYED", "operator replay");
        return true;
    }

    public synchronized int sweep() {
        return sweepInternal(observeTime());
    }

    private int sweepInternal(long now) {
        int changed = 0;
        for (Entry entry : entries.values()) {
            if (entry.state != State.READY && entry.state != State.LEASED) {
                continue;
            }
            if (entry.expiresAt != null && now >= entry.expiresAt) {
                terminal(entry, State.EXPIRED, "TTL_EXPIRED", now);
                changed++;
                continue;
            }
            if (entry.state == State.LEASED && entry.leaseUntil <= now) {
                leaseTimeouts++;
                entry.lastError = "visibility timeout";
                if (entry.attempts >= config.maxAttempts()) {
                    terminal(entry, State.DEAD, "LEASE_TIMEOUT_DEAD", now);
                } else {
                    entry.state = State.READY;
                    entry.availableAt = plus(now, backoffMillis(entry.attempts));
                    entry.leaseUntil = null;
                    entry.token = null;
                    entry.changedAt = now;
                    retries++;
                    event(entry, "LEASE_TIMEOUT_RETRY", "attempt=" + entry.attempts);
                }
                changed++;
            }
        }
        return changed;
    }

    private Entry currentLease(String id, String token) {
        Entry entry = entries.get(id);
        if (entry == null || entry.state != State.LEASED || token == null
                || !token.equals(entry.token)) {
            return null;
        }
        return entry;
    }

    private void terminal(Entry entry, State state, String action, long now) {
        entry.state = state;
        entry.leaseUntil = null;
        entry.token = null;
        entry.changedAt = now;
        event(entry, action, entry.lastError == null ? "" : entry.lastError);
    }

    private long backoffMillis(int attempts) {
        long delay = config.initialBackoff().toMillis();
        long maximum = config.maxBackoff().toMillis();
        for (int i = 1; i < attempts && delay < maximum; i++) {
            delay = delay > maximum / 2 ? maximum : delay * 2;
        }
        return Math.min(delay, maximum);
    }

    // Called under the queue monitor. A backward wall-clock adjustment must
    // not undo an observed deadline or reorder recorded availability.
    private long observeTime() {
        long observed = clock.millis();
        lastObservedMillis = Math.max(lastObservedMillis, observed);
        return lastObservedMillis;
    }

    private static long leaseDeadline(Entry entry, long now, long durationMillis) {
        long deadline = plus(now, durationMillis);
        return entry.expiresAt == null ? deadline : Math.min(deadline, entry.expiresAt);
    }

    private static long plus(long now, long millis) {
        try {
            return Math.addExact(now, millis);
        } catch (ArithmeticException overflow) {
            return Long.MAX_VALUE;
        }
    }

    // Shared by direct failures and the worker's returned diagnostic.
    static String sanitizeFailureReason(String reason) {
        if (reason == null || reason.isBlank()) {
            return "worker reported failure";
        }
        String cleaned = reason.replaceAll("[\\p{Cc}\\p{Cf}\\p{Cs}\\p{Zl}\\p{Zp}]", " ").strip();
        if (cleaned.length() > 160) {
            int end = Character.isHighSurrogate(cleaned.charAt(159)) ? 159 : 160;
            cleaned = cleaned.substring(0, end).strip();
        }
        return cleaned.isBlank() ? "worker reported failure" : cleaned;
    }

    private void event(Entry entry, String action, String detail) {
        events.addLast(new Event(++eventSequence, entry.id, action, entry.changedAt, detail));
        while (events.size() > config.historyLimit()) {
            events.removeFirst();
        }
    }

    public synchronized Optional<View> inspect(String id) {
        sweepInternal(observeTime());
        Entry entry = entries.get(id);
        return entry == null ? Optional.empty() : Optional.of(entry.view());
    }

    public synchronized List<View> list() {
        sweepInternal(observeTime());
        return entries.values().stream().map(Entry::view)
                .sorted(Comparator.comparing(View::id)).toList();
    }

    public synchronized List<View> list(State state) {
        Objects.requireNonNull(state, "state");
        return list().stream().filter(view -> view.state() == state).toList();
    }

    public synchronized List<Event> history() {
        return List.copyOf(events);
    }

    public synchronized List<Event> history(String id) {
        return events.stream().filter(event -> event.id().equals(id)).toList();
    }

    public synchronized Readiness readiness() {
        long now = observeTime();
        sweepInternal(now);
        return readinessAt(now);
    }

    private Readiness readinessAt(long now) {
        int claimable = 0;
        int scheduled = 0;
        int expiring = 0;
        Long next = null;
        for (Entry entry : entries.values()) {
            if (entry.state != State.READY) continue;
            if (entry.expiresAt != null && entry.expiresAt <= entry.availableAt) {
                expiring++;
            } else if (entry.availableAt <= now) {
                claimable++;
            } else {
                scheduled++;
                if (next == null || entry.availableAt < next) next = entry.availableAt;
            }
        }
        return new Readiness(claimable, scheduled, expiring, next);
    }

    public synchronized Stats stats() {
        sweepInternal(observeTime());
        return statsAt();
    }

    private Stats statsAt() {
        int ready = 0;
        int leased = 0;
        int succeeded = 0;
        int dead = 0;
        int cancelled = 0;
        int expired = 0;
        for (Entry entry : entries.values()) {
            switch (entry.state) {
                case READY -> ready++;
                case LEASED -> leased++;
                case SUCCEEDED -> succeeded++;
                case DEAD -> dead++;
                case CANCELLED -> cancelled++;
                case EXPIRED -> expired++;
            }
        }
        return new Stats(ready, leased, succeeded, dead, cancelled, expired,
                submissions, deliveries, retries, leaseTimeouts);
    }

    /**
     * Sweep once and obtain consistent counters and readiness under one monitor.
     * Like stats() and readiness(), normal expiry and retry transitions may occur.
     */
    public synchronized OperationalSnapshot operationalSnapshot() {
        long now = observeTime();
        sweepInternal(now);
        return new OperationalSnapshot(now, statsAt(), readinessAt(now));
    }

    /**
     * Sweeps once, then summarizes remaining leases without reserving or invoking work.
     * Deadline includes the TTL cap. A lease at its deadline is swept, not counted.
     */
    public synchronized LeaseDeadlineSummary leaseDeadlineSummary(long horizonMillis) {
        if (horizonMillis < 0) {
            throw new IllegalArgumentException("horizonMillis must be nonnegative");
        }
        long now = observeTime();
        sweepInternal(now);
        long cutoff = plus(now, horizonMillis);
        int within = 0;
        int beyond = 0;
        Long next = null;
        for (Entry entry : entries.values()) {
            if (entry.state != State.LEASED) continue;
            long deadline = entry.leaseUntil;
            if (deadline <= cutoff) within++;
            else beyond++;
            if (next == null || deadline < next) next = deadline;
        }
        return new LeaseDeadlineSummary(now, horizonMillis, within + beyond, within, beyond, next);
    }

    public synchronized int purgeTerminal(Duration olderThan) {
        Objects.requireNonNull(olderThan, "olderThan");
        if (olderThan.isNegative()) {
            throw new IllegalArgumentException("olderThan must not be negative");
        }
        long retentionMillis = olderThan.toMillis();
        long now = observeTime();
        sweepInternal(now);
        final long threshold;
        try {
            threshold = Math.subtractExact(now, retentionMillis);
        } catch (ArithmeticException underflow) {
            // The cutoff precedes every representable task timestamp.
            return 0;
        }
        int before = entries.size();
        entries.values().removeIf(entry ->
                entry.state != State.READY && entry.state != State.LEASED
                        && entry.changedAt <= threshold);
        return before - entries.size();
    }
}
