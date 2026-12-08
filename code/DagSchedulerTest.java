import java.util.*;

/**
 * Набор проверок планировщика. Каждый тест печатает результат и завершает работу
 * с ненулевым кодом при первом нарушении.
 */
public final class DagSchedulerTest {

    private static int passed = 0;
    private static int failed = 0;

    public static void main(String[] args) {
        testTopologicalOrderRespectsDependencies();
        testCycleDetected();
        testSelfDependencyRejected();
        testDuplicateTaskRejected();
        testAllTasksExecutedExactlyOnce();
        testDependentWaitsForPredecessor();
        testFailureSkipsDependents();
        testTwoFailuresSharedDependent();
        testEmptyGraph();
        testParallelFasterThanSequential();
        testParallelRespectsDependencies();

        System.out.println();
        System.out.println("Пройдено: " + passed + ", провалено: " + failed);
        if (failed > 0) System.exit(1);
    }

    private static void testTopologicalOrderRespectsDependencies() {
        DagScheduler g = DagScheduler.demoGraph();
        try {
            List<String> order = g.topologicalSort();
            check("порядок содержит все вершины", order.size() == g.vertexCount());
            check("prepare раньше loadA", order.indexOf("prepare") < order.indexOf("loadA"));
            check("prepare раньше loadB", order.indexOf("prepare") < order.indexOf("loadB"));
            check("loadA раньше validate", order.indexOf("loadA") < order.indexOf("validate"));
            check("loadB раньше validate", order.indexOf("loadB") < order.indexOf("validate"));
            check("report последний", "report".equals(order.get(order.size() - 1)));
        } catch (DagScheduler.CyclicGraphException e) {
            fail("неожиданный цикл: " + e.getMessage());
        }
    }

    private static void testCycleDetected() {
        DagScheduler g = new DagScheduler();
        g.addTask(new DagScheduler.Task("a", "A", 0, false));
        g.addTask(new DagScheduler.Task("b", "B", 0, false));
        g.addDependency("a", "b");
        g.addDependency("b", "a");
        try {
            g.topologicalSort();
            fail("цикл не обнаружен");
        } catch (DagScheduler.CyclicGraphException e) {
            check("цикл обнаружен", e.remaining.size() == 2);
        }
    }

    private static void testSelfDependencyRejected() {
        DagScheduler g = new DagScheduler();
        g.addTask(new DagScheduler.Task("a", "A", 0, false));
        try {
            g.addDependency("a", "a");
            fail("самозависимость принята");
        } catch (IllegalArgumentException e) {
            check("самозависимость отклонена", true);
        }
    }

    private static void testDuplicateTaskRejected() {
        DagScheduler g = new DagScheduler();
        g.addTask(new DagScheduler.Task("a", "A", 0, false));
        try {
            g.addTask(new DagScheduler.Task("a", "A2", 0, false));
            fail("дубликат принят");
        } catch (IllegalArgumentException e) {
            check("дубликат отклонён", true);
        }
    }

    private static void testAllTasksExecutedExactlyOnce() {
        DagScheduler g = DagScheduler.demoGraph();
        DagScheduler.ScheduleResult r = g.runParallel(4);
        long success = r.results.values().stream()
                .filter(x -> x.status == DagScheduler.Status.SUCCESS).count();
        check("все 6 задач успешны", success == 6);
        check("нет ошибки", r.error == null);
        check("результат success()", r.success());
    }

    private static void testDependentWaitsForPredecessor() {
        DagScheduler g = new DagScheduler();
        g.addTask(new DagScheduler.Task("first", "Первый", 150, false));
        g.addTask(new DagScheduler.Task("second", "Второй", 20, false));
        g.addDependency("first", "second");
        DagScheduler.ScheduleResult r = g.runParallel(2);
        DagScheduler.TaskResult first = r.results.get("first");
        DagScheduler.TaskResult second = r.results.get("second");
        check("второй начался после завершения первого", second.startNanos >= first.endNanos);
    }

    private static void testFailureSkipsDependents() {
        DagScheduler g = new DagScheduler();
        g.addTask(new DagScheduler.Task("ok", "Ок", 10, false));
        g.addTask(new DagScheduler.Task("bad", "Плохая", 10, true));
        g.addTask(new DagScheduler.Task("child", "Зависимая", 10, false));
        g.addDependency("ok", "bad");
        g.addDependency("bad", "child");
        DagScheduler.ScheduleResult r = g.runParallel(2);
        check("bad помечена FAILED", r.results.get("bad").status == DagScheduler.Status.FAILED);
        check("child помечена SKIPPED", r.results.get("child").status == DagScheduler.Status.SKIPPED);
        check("итог неуспешен", !r.success());
    }

    private static void testTwoFailuresSharedDependent() {
        DagScheduler g = new DagScheduler();
        g.addTask(new DagScheduler.Task("a", "Плохая A", 20, true));
        g.addTask(new DagScheduler.Task("b", "Плохая B", 20, true));
        g.addTask(new DagScheduler.Task("c", "Общий потомок", 10, false));
        g.addTask(new DagScheduler.Task("d", "Потомок второго уровня", 10, false));
        g.addDependency("a", "c");
        g.addDependency("b", "c");
        g.addDependency("c", "d");
        DagScheduler.ScheduleResult r = g.runParallel(4);
        long failures = r.results.values().stream()
                .filter(x -> x.status == DagScheduler.Status.FAILED).count();
        check("оба отказа зафиксированы", failures == 2);
        check("общий потомок пропущен", r.results.get("c").status == DagScheduler.Status.SKIPPED);
        check("потомок второго уровня пропущен", r.results.get("d").status == DagScheduler.Status.SKIPPED);
        check("ожидание не истекло по таймауту",
                r.error != null && !r.error.contains("отведённое время"));
    }

    private static void testEmptyGraph() {
        DagScheduler g = new DagScheduler();
        DagScheduler.ScheduleResult r = g.runParallel(2);
        check("пустой граф: нет ошибки", r.error == null);
        check("пустой граф: результат успешен", r.success());
        check("пустой граф: нет результатов", r.results.isEmpty());
    }

    private static void testParallelFasterThanSequential() {
        DagScheduler seqGraph = DagScheduler.independentGraph(6, 150);
        DagScheduler parGraph = DagScheduler.independentGraph(6, 150);
        long seq = seqGraph.runSequential().elapsedMs;
        long par = parGraph.runParallel(6).elapsedMs;
        check("параллельно быстрее последовательного (" + par + " < " + seq + ")", par < seq);
    }

    private static void testParallelRespectsDependencies() {
        DagScheduler g = DagScheduler.demoGraph();
        DagScheduler.ScheduleResult r = g.runParallel(4);
        Map<String, DagScheduler.TaskResult> m = r.results;
        check("loadA начался после prepare", m.get("loadA").startNanos >= m.get("prepare").endNanos);
        check("loadB начался после prepare", m.get("loadB").startNanos >= m.get("prepare").endNanos);
        check("validate после loadA", m.get("validate").startNanos >= m.get("loadA").endNanos);
        check("validate после loadB", m.get("validate").startNanos >= m.get("loadB").endNanos);
        check("clean после validate", m.get("clean").startNanos >= m.get("validate").endNanos);
        check("report после clean", m.get("report").startNanos >= m.get("clean").endNanos);
    }

    private static void check(String name, boolean condition) {
        if (condition) {
            passed++;
            System.out.println("[OK]   " + name);
        } else {
            fail(name);
        }
    }

    private static void fail(String name) {
        failed++;
        System.out.println("[FAIL] " + name);
    }
}
