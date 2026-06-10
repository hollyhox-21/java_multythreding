import threadpool.CustomThreadPool;
import threadpool.DistributionStrategy;
import threadpool.PoolLogger;
import threadpool.RejectionPolicies;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class Main {

    public static void main(String[] args) throws Exception {
        String scenario = (args.length > 0) ? args[0] : "all";

        switch (scenario) {
            case "demo"        -> basicDemo();
            case "overload"    -> overloadDemo();
            case "future"      -> futureDemo();
            case "idle"        -> idleTimeoutDemo();
            case "shutdownNow" -> shutdownNowDemo();
            case "bench"       -> Benchmark.run();
            case "all" -> {
                basicDemo();
                futureDemo();
                overloadDemo();
                idleTimeoutDemo();
                shutdownNowDemo();
                Benchmark.run();
            }
            default -> System.out.println("Unknown scenario: " + scenario);
        }
    }

    private static void basicDemo() throws InterruptedException {
        banner("СЦЕНАРИЙ 1 — базовый прогон (core=2, max=4, queue=5, keepAlive=5s)");

        CustomThreadPool pool = new CustomThreadPool(
                "MyPool", 2, 4, 5, TimeUnit.SECONDS, 5, 1);

        for (int i = 1; i <= 10; i++) {
            pool.execute(new SleepTask("task-" + i, 300));
        }

        Thread.sleep(800);
        System.out.println(">>> snapshot after 800ms: " + pool);

        pool.shutdown();
        boolean done = pool.awaitTermination(10, TimeUnit.SECONDS);
        System.out.println(">>> terminated=" + done
                + ", completed=" + pool.getCompletedTaskCount()
                + ", poolSize=" + pool.getPoolSize());
    }

    private static void futureDemo() throws Exception {
        banner("СЦЕНАРИЙ 2 — submit(Callable) -> Future и CompletableFuture");

        CustomThreadPool pool = new CustomThreadPool(
                "FuturePool", 2, 4, 5, TimeUnit.SECONDS, 10, 1);

        Future<Integer> f = pool.submit(() -> {
            PoolLogger.info("[task] computing 21*2 ...");
            Thread.sleep(200);
            return 42;
        });
        System.out.println(">>> Future result = " + f.get());

        CompletableFuture<String> cf = CompletableFuture
                .supplyAsync(() -> "hello", pool)
                .thenApplyAsync(s -> s + " world", pool);
        System.out.println(">>> CompletableFuture result = " + cf.get());

        pool.shutdown();
        pool.awaitTermination(5, TimeUnit.SECONDS);
    }

    private static void overloadDemo() throws InterruptedException {
        banner("СЦЕНАРИЙ 3 — перегрузка (AbortPolicy): часть задач будет отклонена");

        CustomThreadPool pool = new CustomThreadPool(
                "TinyPool", 1, 2, 1, TimeUnit.SECONDS, 2, 0,
                new RejectionPolicies.AbortPolicy(), DistributionStrategy.ROUND_ROBIN);

        int rejected = 0;
        for (int i = 1; i <= 20; i++) {
            try {
                pool.execute(new SleepTask("burst-" + i, 500));
            } catch (RejectedExecutionException ex) {
                rejected++;
            }
        }
        System.out.println(">>> rejected " + rejected + " of 20 tasks (overload)");

        pool.shutdown();
        pool.awaitTermination(10, TimeUnit.SECONDS);
        System.out.println(">>> completed=" + pool.getCompletedTaskCount());

        banner("СЦЕНАРИЙ 3b — та же перегрузка, но CallerRunsPolicy (backpressure, без потерь)");
        CustomThreadPool pool2 = new CustomThreadPool(
                "BackpressurePool", 1, 2, 1, TimeUnit.SECONDS, 2, 0,
                new RejectionPolicies.CallerRunsPolicy(), DistributionStrategy.LEAST_LOADED);
        for (int i = 1; i <= 20; i++) {
            pool2.execute(new SleepTask("bp-" + i, 100));
        }
        pool2.shutdown();
        pool2.awaitTermination(30, TimeUnit.SECONDS);
        System.out.println(">>> completed by pool=" + pool2.getCompletedTaskCount()
                + " + остальные выполнены в caller-потоке = 20 всего, без потерь");
    }

    private static void idleTimeoutDemo() throws InterruptedException {
        banner("СЦЕНАРИЙ 4 — idle timeout (core=1, max=4, keepAlive=1s)");

        CustomThreadPool pool = new CustomThreadPool(
                "IdlePool", 1, 4, 1, TimeUnit.SECONDS, 1, 0);

        for (int i = 1; i <= 8; i++) {
            pool.execute(new SleepTask("spike-" + i, 200));
        }
        Thread.sleep(300);
        System.out.println(">>> after spike: poolSize=" + pool.getPoolSize());

        Thread.sleep(2500);
        System.out.println(">>> after idle: poolSize=" + pool.getPoolSize() + " (ожидаем ~1 — core)");

        pool.shutdown();
        pool.awaitTermination(5, TimeUnit.SECONDS);
    }

    private static void shutdownNowDemo() throws InterruptedException {
        banner("СЦЕНАРИЙ 5 — shutdownNow (прерывание воркеров, сброс очередей)");

        CustomThreadPool pool = new CustomThreadPool(
                "StopPool", 2, 2, 5, TimeUnit.SECONDS, 20, 0);

        for (int i = 1; i <= 20; i++) {
            pool.execute(new SleepTask("long-" + i, 1000));
        }
        Thread.sleep(300);
        System.out.println(">>> before shutdownNow: " + pool);

        pool.shutdownNow();
        boolean done = pool.awaitTermination(5, TimeUnit.SECONDS);
        System.out.println(">>> terminated=" + done
                + ", completed=" + pool.getCompletedTaskCount()
                + " (из 20 — остальные сброшены/прерваны)");
    }

    static final class SleepTask implements Runnable {
        private final String name;
        private final long millis;

        SleepTask(String name, long millis) {
            this.name = name;
            this.millis = millis;
        }

        @Override
        public void run() {
            try {
                Thread.sleep(millis);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                PoolLogger.warn("[task] %s interrupted", name);
            }
        }

        @Override
        public String toString() {
            return name;
        }
    }

    private static void banner(String title) {
        System.out.println();
        System.out.println("==================================================================");
        System.out.println("  " + title);
        System.out.println("==================================================================");
    }

    static final class Benchmark {
        static void run() throws InterruptedException {
            banner("СЦЕНАРИЙ 6 — мини-бенчмарк vs ThreadPoolExecutor (логи отключены)");

            final int tasks = 200_000;
            final int threads = Runtime.getRuntime().availableProcessors();

            boolean prev = PoolLogger.isEnabled();
            PoolLogger.setEnabled(false);
            try {

                benchCustom(threads, 20_000);
                benchJdk(threads, 20_000);

                long custom = benchCustom(threads, tasks);
                long jdk = benchJdk(threads, tasks);

                PoolLogger.setEnabled(true);
                System.out.printf("threads=%d, tasks=%d%n", threads, tasks);
                System.out.printf("CustomThreadPool : %6d ms  (%,d tasks/sec)%n",
                        custom, tasks * 1000L / Math.max(1, custom));
                System.out.printf("FixedThreadPool  : %6d ms  (%,d tasks/sec)%n",
                        jdk, tasks * 1000L / Math.max(1, jdk));
            } finally {
                PoolLogger.setEnabled(prev);
            }
        }

        private static long benchCustom(int threads, int tasks) throws InterruptedException {

            CustomThreadPool pool = new CustomThreadPool(
                    "Bench", threads, threads, 1, TimeUnit.SECONDS,
                    Math.max(16, tasks / threads + threads), 0);
            return measure(pool::execute, () -> {
                pool.shutdown();
                try {
                    pool.awaitTermination(60, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                }
            }, tasks);
        }

        private static long benchJdk(int threads, int tasks) throws InterruptedException {
            ExecutorService pool = Executors.newFixedThreadPool(threads);
            return measure(pool::execute, () -> {
                pool.shutdown();
                try {
                    pool.awaitTermination(60, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                }
            }, tasks);
        }

        private interface Sink {
            void accept(Runnable r);
        }

        private static long measure(Sink sink, Runnable finisher, int tasks) {
            AtomicInteger counter = new AtomicInteger();
            List<Runnable> work = new ArrayList<>(tasks);

            for (int i = 0; i < tasks; i++) {
                work.add(() -> {
                    long acc = 0;
                    for (int k = 0; k < 50; k++) {
                        acc += k * 31L;
                    }
                    if (acc == -1) {
                        System.out.print("");
                    }
                    counter.incrementAndGet();
                });
            }
            long t0 = System.nanoTime();
            for (Runnable r : work) {
                sink.accept(r);
            }
            finisher.run();
            long elapsed = (System.nanoTime() - t0) / 1_000_000;
            if (counter.get() != tasks) {
                System.out.println("WARNING: completed " + counter.get() + " of " + tasks);
            }
            return elapsed;
        }
    }
}
