import dev.juniordev.ReliableTaskQueue;
import dev.juniordev.TaskQueueWorker;
import java.time.Clock;
import java.time.Duration;

class QueueDemo {
    public static void main(String[] args) {
        var settings = new ReliableTaskQueue.Config(
            10, 3, Duration.ofSeconds(30), Duration.ofSeconds(1),
            Duration.ofMinutes(2), 4096, 100);
        var queue = new ReliableTaskQueue(settings, Clock.systemUTC());

        queue.submit(new ReliableTaskQueue.Request(
            "demo-01", "gerar-relatorio-ficticio", 10, Duration.ZERO, Duration.ofMinutes(5)));
        System.out.println("Prontas antes: " + queue.stats().ready());
        var attempt = TaskQueueWorker.processOne(queue, System.out::println);
        System.out.println("Resultado: " + attempt.outcome());
        System.out.println("Concluídas: " + queue.stats().succeeded());
    }
}
