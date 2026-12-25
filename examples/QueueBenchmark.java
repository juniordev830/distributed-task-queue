import dev.juniordev.ReliableTaskQueue;
import dev.juniordev.TaskQueueWorker;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;

/** Local synthetic timing sample, not a production load test. */
class QueueBenchmark {
    public static void main(String[] args) {
        System.out.println("tasks,run,submit_ms,drain_ms");
        for (int count : new int[] {100, 1_000, 5_000}) {
            for (int run = 0; run < 4; run++) {
                var config = new ReliableTaskQueue.Config(count, 2, Duration.ofSeconds(10),
                        Duration.ZERO, Duration.ZERO, 64, 100);
                var queue = new ReliableTaskQueue(config, Clock.fixed(Instant.EPOCH, ZoneOffset.UTC));
                long start = System.nanoTime();
                for (int i = 0; i < count; i++) {
                    queue.submit(ReliableTaskQueue.Request.immediate("job" + i, "sample"));
                }
                long submitted = System.nanoTime();
                var batch = TaskQueueWorker.drain(queue, payload -> {}, count);
                if (batch.successes() != count || queue.stats().succeeded() != count) {
                    throw new AssertionError("not all tasks completed");
                }
                long completed = System.nanoTime();
                if (run > 0) {
                    System.out.printf(java.util.Locale.ROOT, "%d,%d,%.3f,%.3f%n",
                            count, run, (submitted - start) / 1e6, (completed - submitted) / 1e6);
                }
            }
        }
    }
}
