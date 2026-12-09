import java.util.*;
import java.util.concurrent.*;

/**
 * Учебная система управления потоками выполнения задач на основе графа зависимостей.
 * Вершины графа — задачи, рёбра — зависимости вида «предшественник → последователь».
 */
public final class DagScheduler {

    /** Верхняя граница ожидания завершения всех задач, секунды. */
    private static final long AWAIT_TIMEOUT_SECONDS = 60;

    /** Верхняя граница мягкого завершения пула, секунды. */
    private static final long POOL_TERMINATION_SECONDS = 5;

    /** Состояние задачи в расписании. */
    public enum Status { WAITING, READY, RUNNING, SUCCESS, FAILED, SKIPPED }

    /** Описание одной задачи графа. */
    public static final class Task {
        private final String id;
        private final String name;
        private final long workMillis;
        private final boolean fail;

        public Task(String id, String name, long workMillis, boolean fail) {
            this.id = Objects.requireNonNull(id);
            this.name = name == null ? id : name;
            this.workMillis = Math.max(0, workMillis);
            this.fail = fail;
        }

        public String id() { return id; }
        public String name() { return name; }
        public long workMillis() { return workMillis; }

        void run() throws InterruptedException {
            Thread.sleep(workMillis);
            if (fail) {
                throw new IllegalStateException("Задача " + id + " завершилась ошибкой (моделируемый отказ)");
            }
        }

        @Override public String toString() { return id; }
    }

    /** Результат выполнения одной задачи. */
    public static final class TaskResult {
        public final String taskId;
        public final Status status;
        public final String thread;
        public final long startNanos;
        public final long endNanos;
        public final String error;

        TaskResult(String taskId, Status status, String thread, long startNanos, long endNanos, String error) {
            this.taskId = taskId;
            this.status = status;
            this.thread = thread;
            this.startNanos = startNanos;
            this.endNanos = endNanos;
            this.error = error;
        }

        public long durationMs() { return TimeUnit.NANOSECONDS.toMillis(endNanos - startNanos); }
    }

    /** Итог работы планировщика. */
    public static final class ScheduleResult {
        public final List<String> topologicalOrder;
        public final Map<String, TaskResult> results;
        public final long elapsedMs;
        public final boolean hasCycle;
        public final String error;

        ScheduleResult(List<String> order, Map<String, TaskResult> results, long elapsedMs,
                       boolean hasCycle, String error) {
            this.topologicalOrder = order;
            this.results = results;
            this.elapsedMs = elapsedMs;
            this.hasCycle = hasCycle;
            this.error = error;
        }

        public boolean success() {
            return !hasCycle && error == null
                    && results.values().stream().allMatch(r -> r.status == Status.SUCCESS);
        }
    }

    /** Исключение для некорректно заданного графа. */
    public static final class CyclicGraphException extends Exception {
        public final List<String> remaining;

        CyclicGraphException(List<String> remaining) {
            super("Обнаружен цикл. Вершины, не вошедшие в порядок: " + remaining);
            this.remaining = List.copyOf(remaining);
        }
    }

    private final Map<String, Task> tasks = new LinkedHashMap<>();
    private final Map<String, Set<String>> successors = new LinkedHashMap<>();
    private final Map<String, Integer> inDegree = new LinkedHashMap<>();

    public void addTask(Task task) {
        Objects.requireNonNull(task);
        if (tasks.containsKey(task.id())) {
            throw new IllegalArgumentException("Дубликат задачи: " + task.id());
        }
        tasks.put(task.id(), task);
        successors.put(task.id(), new LinkedHashSet<>());
        inDegree.put(task.id(), 0);
    }

    public void addDependency(String from, String to) {
        if (!tasks.containsKey(from) || !tasks.containsKey(to)) {
            throw new IllegalArgumentException("Неизвестная вершина: " + from + " -> " + to);
        }
        if (from.equals(to)) {
            throw new IllegalArgumentException("Самозависимость недопустима: " + from);
        }
        if (successors.get(from).add(to)) {
            inDegree.put(to, inDegree.get(to) + 1);
        }
    }

    public int vertexCount() { return tasks.size(); }

    public int edgeCount() {
        return successors.values().stream().mapToInt(Set::size).sum();
    }

    /** Топологическая сортировка алгоритмом Кана. Сложность O(V + E). */
    public List<String> topologicalSort() throws CyclicGraphException {
        Map<String, Integer> degree = new HashMap<>(inDegree);
        Deque<String> ready = new ArrayDeque<>();
        for (String id : tasks.keySet()) {
            if (degree.get(id) == 0) ready.addLast(id);
        }
        List<String> order = new ArrayList<>(tasks.size());
        while (!ready.isEmpty()) {
            String id = ready.removeFirst();
            order.add(id);
            for (String next : successors.get(id)) {
                int left = degree.get(next) - 1;
                degree.put(next, left);
                if (left == 0) ready.addLast(next);
            }
        }
        if (order.size() != tasks.size()) {
            Set<String> inOrder = new HashSet<>(order);
            List<String> remaining = new ArrayList<>();
            for (String id : tasks.keySet()) {
                if (!inOrder.contains(id)) remaining.add(id);
            }
            throw new CyclicGraphException(remaining);
        }
        return List.copyOf(order);
    }

    /** Последовательное выполнение в порядке топологической сортировки. */
    public ScheduleResult runSequential() {
        long t0 = System.nanoTime();
        Map<String, TaskResult> results = new LinkedHashMap<>();
        List<String> order;
        try {
            order = topologicalSort();
        } catch (CyclicGraphException e) {
            return new ScheduleResult(List.of(), results, elapsedMs(t0), true, e.getMessage());
        }
        boolean failed = false;
        Set<String> blocked = new HashSet<>();
        for (String id : order) {
            if (blocked.contains(id)) {
                results.put(id, new TaskResult(id, Status.SKIPPED, "-", 0, 0,
                        "предшественник завершился ошибкой"));
                continue;
            }
            long start = System.nanoTime();
            try {
                tasks.get(id).run();
                results.put(id, new TaskResult(id, Status.SUCCESS, Thread.currentThread().getName(),
                        start, System.nanoTime(), null));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return new ScheduleResult(order, results, elapsedMs(t0), false, "выполнение прервано");
            } catch (RuntimeException e) {
                results.put(id, new TaskResult(id, Status.FAILED, Thread.currentThread().getName(),
                        start, System.nanoTime(), e.getMessage()));
                failed = true;
                blocked.addAll(descendantsOf(id));
            }
        }
        return new ScheduleResult(order, results, elapsedMs(t0), false,
                failed ? "есть неуспешные задачи" : null);
    }

    /**
     * Параллельное выполнение. Перед запуском граф проверяется на цикл;
     * в пул отправляются только задачи с нулевой входящей степенью.
     */
    public ScheduleResult runParallel(int threads) {
        if (threads < 1) throw new IllegalArgumentException("threads должен быть >= 1");
        long t0 = System.nanoTime();
        List<String> order;
        try {
            order = topologicalSort();
        } catch (CyclicGraphException e) {
            return new ScheduleResult(List.of(), Map.of(), elapsedMs(t0), true, e.getMessage());
        }
        if (tasks.isEmpty()) {
            return new ScheduleResult(order, Map.of(), elapsedMs(t0), false, null);
        }

        Map<String, Integer> degree = new ConcurrentHashMap<>(inDegree);
        Map<String, TaskResult> results = new ConcurrentHashMap<>();
        for (String id : tasks.keySet()) {
            results.put(id, new TaskResult(id, Status.WAITING, "-", 0, 0, null));
        }
        Set<String> failedTasks = ConcurrentHashMap.newKeySet();
        CountDownLatch unfinished = new CountDownLatch(tasks.size());
        ExecutorService pool = Executors.newFixedThreadPool(threads);

        for (String id : tasks.keySet()) {
            if (degree.get(id) == 0) submit(id, degree, results, failedTasks, unfinished, pool);
        }

        boolean completed;
        try {
            completed = unfinished.await(AWAIT_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            completed = false;
        }
        stopPool(pool);

        String error = null;
        if (!completed) error = "не все задачи завершились за отведённое время";
        else if (!failedTasks.isEmpty()) error = "есть неуспешные задачи: " + failedTasks;

        return new ScheduleResult(order, results, elapsedMs(t0), false, error);
    }

    private static void stopPool(ExecutorService pool) {
        pool.shutdown();
        try {
            if (!pool.awaitTermination(POOL_TERMINATION_SECONDS, TimeUnit.SECONDS)) pool.shutdownNow();
        } catch (InterruptedException e) {
            pool.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    private void submit(String id, Map<String, Integer> degree,
                        Map<String, TaskResult> results, Set<String> failedTasks,
                        CountDownLatch unfinished, ExecutorService pool) {
        // Переход WAITING → READY выполняется атомарно и служит защитой от
        // повторной постановки: второй вызов для той же задачи ничего не делает.
        // Без этого инвариант «ровно один запуск» держался бы только на том, что
        // степень обнуляется ровно одним потоком, и любая правка это ломала бы молча.
        boolean[] first = {false};
        results.computeIfPresent(id, (key, old) -> {
            if (old.status != Status.WAITING) return old;
            first[0] = true;
            return new TaskResult(id, Status.READY, "-", 0, 0, null);
        });
        if (!first[0]) return;
        pool.submit(() -> execute(id, degree, results, failedTasks, unfinished, pool));
    }

    private void execute(String id, Map<String, Integer> degree,
                         Map<String, TaskResult> results, Set<String> failedTasks,
                         CountDownLatch unfinished, ExecutorService pool) {
        long start = System.nanoTime();
        String worker = Thread.currentThread().getName();
        List<String> toRelease = new ArrayList<>();
        // внешний try гарантирует уменьшение счётчика при любом исходе,
        // включая Error, который не перехватывают блоки catch ниже
        try {
            try {
                results.put(id, new TaskResult(id, Status.RUNNING, worker, start, 0, null));
                tasks.get(id).run();
                results.put(id, new TaskResult(id, Status.SUCCESS, worker,
                        start, System.nanoTime(), null));
                for (String next : successors.get(id)) {
                    if (degree.merge(next, -1, Integer::sum) == 0) toRelease.add(next);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                fail(id, start, "выполнение прервано", results, failedTasks, unfinished);
            } catch (RuntimeException e) {
                fail(id, start, e.getMessage(), results, failedTasks, unfinished);
            } catch (Error e) {
                // фиксируем сбой, но исключение пробрасываем:
                // пул не должен скрывать фатальную ошибку
                fail(id, start, "критическая ошибка: " + e, results, failedTasks, unfinished);
                throw e;
            }
            // освобождённые задачи отправляются после обработки текущей:
            // исключение пула не относится к уже успешному родителю
            for (String next : toRelease) {
                try {
                    submit(next, degree, results, failedTasks, unfinished, pool);
                } catch (RejectedExecutionException e) {
                    results.put(next, new TaskResult(next, Status.SKIPPED, "-", 0, 0,
                            "пул остановлен"));
                    unfinished.countDown();
                }
            }
        } finally {
            unfinished.countDown();
        }
    }

    /**
     * Фиксирует отказ задачи: результат, отметку в множестве отказов и каскадный пропуск потомков.
     * Вынесено в отдельный метод, чтобы все исходы отказа обрабатывались в одном месте.
     */
    private void fail(String id, long start, String reason,
                      Map<String, TaskResult> results,
                      Set<String> failedTasks, CountDownLatch unfinished) {
        results.put(id, new TaskResult(id, Status.FAILED, Thread.currentThread().getName(),
                start, System.nanoTime(), reason));
        failedTasks.add(id);
        markSkipped(id, results, unfinished);
    }

    /**
     * Каскадно помечает зависимые задачи как пропущенные при отказе предшественника.
     * Переход WAITING → SKIPPED выполняется атомарно: при одновременном отказе двух
     * задач с общим потомком счётчик ожидания уменьшается ровно один раз.
     */
    private void markSkipped(String failedId, Map<String, TaskResult> results, CountDownLatch unfinished) {
        Deque<String> queue = new ArrayDeque<>(successors.get(failedId));
        while (!queue.isEmpty()) {
            String id = queue.removeFirst();
            boolean[] marked = {false};
            results.computeIfPresent(id, (key, old) -> {
                if (old.status != Status.WAITING) return old;
                marked[0] = true;
                return new TaskResult(key, Status.SKIPPED, "-", 0, 0,
                        "предшественник " + failedId + " завершился ошибкой");
            });
            if (!marked[0]) continue;
            unfinished.countDown();
            for (String next : successors.get(id)) queue.addLast(next);
        }
    }

    /** Все потомки вершины, кроме неё самой. */
    private Set<String> descendantsOf(String id) {
        Set<String> seen = new LinkedHashSet<>();
        Deque<String> queue = new ArrayDeque<>(successors.get(id));
        while (!queue.isEmpty()) {
            String next = queue.removeFirst();
            if (seen.add(next)) queue.addAll(successors.get(next));
        }
        return seen;
    }

    private static long elapsedMs(long t0) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
    }

    /** Демонстрационный граф: подготовка → [загрузка A, загрузка B] → проверка → очистка → отчёт. */
    public static DagScheduler demoGraph() {
        DagScheduler g = new DagScheduler();
        g.addTask(new Task("prepare", "Подготовка", 120, false));
        g.addTask(new Task("loadA", "Загрузка A", 300, false));
        g.addTask(new Task("loadB", "Загрузка B", 300, false));
        g.addTask(new Task("validate", "Проверка", 150, false));
        g.addTask(new Task("clean", "Очистка", 180, false));
        g.addTask(new Task("report", "Отчёт", 100, false));
        g.addDependency("prepare", "loadA");
        g.addDependency("prepare", "loadB");
        g.addDependency("loadA", "validate");
        g.addDependency("loadB", "validate");
        g.addDependency("validate", "clean");
        g.addDependency("clean", "report");
        return g;
    }

    /** Граф из n независимых задач одинаковой длительности — для замера ускорения. */
    public static DagScheduler independentGraph(int n, long workMillis) {
        DagScheduler g = new DagScheduler();
        for (int i = 1; i <= n; i++) {
            g.addTask(new Task("t" + i, "Задача " + i, workMillis, false));
        }
        return g;
    }

    public static void main(String[] args) {
        System.out.println("=== ДЕМОНСТРАЦИЯ ПЛАНИРОВЩИКА ЗАДАЧ ===");
        System.out.println("Java: " + System.getProperty("java.version")
                + ", доступно процессоров: " + Runtime.getRuntime().availableProcessors());

        DagScheduler graph = demoGraph();
        System.out.println("\nВершин: " + graph.vertexCount() + ", дуг: " + graph.edgeCount());
        try {
            System.out.println("Топологический порядок: " + graph.topologicalSort());
        } catch (CyclicGraphException e) {
            System.out.println(e.getMessage());
        }

        ScheduleResult seq = graph.runSequential();
        System.out.println("\n--- Последовательный режим ---");
        printResults(seq);
        System.out.println("Время: " + seq.elapsedMs + " мс");

        ScheduleResult par = graph.runParallel(4);
        System.out.println("\n--- Параллельный режим (4 потока) ---");
        printResults(par);
        System.out.println("Время: " + par.elapsedMs + " мс");
        if (par.elapsedMs > 0) {
            System.out.printf("Ускорение: %.2fx%n", (double) seq.elapsedMs / par.elapsedMs);
        }

        System.out.println("\n--- Сценарий: циклический граф ---");
        DagScheduler cyclic = new DagScheduler();
        cyclic.addTask(new Task("a", "A", 10, false));
        cyclic.addTask(new Task("b", "B", 10, false));
        cyclic.addTask(new Task("c", "C", 10, false));
        cyclic.addDependency("a", "b");
        cyclic.addDependency("b", "c");
        cyclic.addDependency("c", "a");
        try {
            cyclic.topologicalSort();
            System.out.println("ЦИКЛ НЕ ОБНАРУЖЕН — ОШИБКА");
        } catch (CyclicGraphException e) {
            System.out.println(e.getMessage());
        }
        ScheduleResult cyclicRun = cyclic.runParallel(2);
        System.out.println("Результат parallel: hasCycle=" + cyclicRun.hasCycle
                + ", error=" + cyclicRun.error);

        System.out.println("\n--- Сценарий: отказ задачи ---");
        DagScheduler failing = new DagScheduler();
        failing.addTask(new Task("start", "Старт", 20, false));
        failing.addTask(new Task("bad", "Падающая задача", 40, true));
        failing.addTask(new Task("next", "Зависимая задача", 40, false));
        failing.addTask(new Task("independent", "Независимая задача", 40, false));
        failing.addDependency("start", "bad");
        failing.addDependency("bad", "next");
        ScheduleResult failedRun = failing.runParallel(3);
        printResults(failedRun);
        System.out.println("Итог: " + (failedRun.success() ? "SUCCESS" : "FAILED")
                + ", error=" + failedRun.error);

        System.out.println("\n=== КОНЕЦ ДЕМОНСТРАЦИИ ===");
    }

    private static void printResults(ScheduleResult result) {
        // печатаем в порядке топологической сортировки, а не в порядке хеш-таблицы
        List<String> order = new ArrayList<>(result.topologicalOrder);
        Set<String> shown = new HashSet<>(order);
        result.results.keySet().stream().sorted().filter(id -> !shown.contains(id)).forEach(order::add);
        for (String id : order) {
            TaskResult r = result.results.get(id);
            if (r == null) continue;
            System.out.printf("  %-12s %-8s thread=%-12s %4d мс%s%n",
                    r.taskId, r.status, r.thread, r.durationMs(),
                    r.error == null ? "" : " | " + r.error);
        }
    }
}
