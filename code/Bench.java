import java.util.*;

/** Замер времени выполнения для разного числа потоков. */
public final class Bench {
    public static void main(String[] args) {
        int taskCount = 8;
        long work = 200;
        int repeats = 5;
        int[] threadOptions = {1, 2, 4, 8, 12, 16};

        System.out.println("Задач: " + taskCount + ", длительность каждой: " + work
                + " мс, повторов: " + repeats);
        System.out.println("Процессоров: " + Runtime.getRuntime().availableProcessors());
        System.out.println("Разогрев: 1 прогон на 2 потоках (в измерения не входит)");
        System.out.println();
        System.out.println("Потоки\tМедиана, мс\tМин, мс\tМакс, мс\tУскорение");

        DagScheduler warmup = DagScheduler.independentGraph(taskCount, work);
        warmup.runParallel(2);

        long baseMedian = 0;
        for (int threads : threadOptions) {
            long[] samples = new long[repeats];
            for (int i = 0; i < repeats; i++) {
                DagScheduler g = DagScheduler.independentGraph(taskCount, work);
                DagScheduler.ScheduleResult r = (threads == 1)
                        ? g.runSequential()
                        : g.runParallel(threads);
                samples[i] = r.elapsedMs;
                try { Thread.sleep(30); } catch (InterruptedException ignored) { }
            }
            Arrays.sort(samples);
            long median = samples[repeats / 2];
            if (threads == 1) baseMedian = median;
            System.out.printf("%d\t%d\t\t%d\t\t%d\t\t%.2f%n",
                    threads, median, samples[0], samples[repeats - 1],
                    median > 0 ? (double) baseMedian / median : 0.0);
        }
    }
}
