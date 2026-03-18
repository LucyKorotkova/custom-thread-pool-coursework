package demo;

import pool.CustomThreadPool;
import pool.Log;
import pool.RejectedHandler;

import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

public class BenchmarkMain {


    private static final int TASKS = 300;
    private static final int SLEEP_MS = 20;
    private static final int REPEATS = 3;

    public static void main(String[] args) throws Exception {

        Log.ENABLED = false;


        List<Case> cases = List.of(
                new Case("A q=1", 2, 4, 3, 1, 1),
                new Case("B q=3", 2, 4, 3, 3, 1),
                new Case("C q=10", 2, 4, 3, 10, 1),

                new Case("D max=2", 2, 2, 3, 3, 1),
                new Case("E max=8", 2, 8, 3, 3, 1),

                new Case("F spare=0", 2, 4, 3, 3, 0),
                new Case("G spare=2", 2, 4, 3, 3, 2)
        );

        System.out.println("---- CustomThreadPool benchmark ----");
        for (Case c : cases) {
            runCustomPoolCase(c);
        }

        System.out.println();
        System.out.println("---- ThreadPoolExecutor benchmark (for comparison) ----");
        for (Case c : cases) {
            runThreadPoolExecutorCase(c);
        }

        System.out.println();
        System.out.println("Note: run 2-3 times; ignore the first run (JIT warm-up).");
    }

    private static void runCustomPoolCase(Case c) throws Exception {
        long totalMs = 0;
        long submitMs = 0;
        int rejectedSum = 0;

        for (int r = 1; r <= REPEATS; r++) {
            AtomicInteger rejected = new AtomicInteger(0);

            RejectedHandler handler = (task, executor) -> {
                rejected.incrementAndGet();
                task.run();
            };

            CustomThreadPool pool = new CustomThreadPool(
                    "BenchPool",
                    c.core, c.max,
                    c.keepAliveSec, TimeUnit.SECONDS,
                    c.queueSizePerWorker,
                    c.minSpare,
                    handler,
                    CustomThreadPool.BalancingStrategy.ROUND_ROBIN
            );

            CountDownLatch latch = new CountDownLatch(TASKS);

            long startAll = System.nanoTime();

            long startSubmit = System.nanoTime();
            for (int i = 0; i < TASKS; i++) {
                pool.execute(() -> {
                    try {
                        Thread.sleep(SLEEP_MS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        latch.countDown();
                    }
                });
            }
            long endSubmit = System.nanoTime();

            boolean finished = latch.await(60, TimeUnit.SECONDS);

            pool.shutdown();
            pool.awaitTermination(60, TimeUnit.SECONDS);

            long endAll = System.nanoTime();

            if (!finished) {
                System.out.println("Custom " + c.name + " -> NOT FINISHED (timeout)");
            }

            totalMs += TimeUnit.NANOSECONDS.toMillis(endAll - startAll);
            submitMs += TimeUnit.NANOSECONDS.toMillis(endSubmit - startSubmit);
            rejectedSum += rejected.get();
        }

        System.out.printf(
                "Custom %-10s | core=%d max=%d keepAlive=%ds q(per-worker)=%d spare=%d | avgTotal=%d ms | avgSubmit=%d ms | avgRejected=%d%n",
                c.name, c.core, c.max, c.keepAliveSec, c.queueSizePerWorker, c.minSpare,
                totalMs / REPEATS,
                submitMs / REPEATS,
                rejectedSum / REPEATS
        );
    }

    private static void runThreadPoolExecutorCase(Case c) throws Exception {
        long totalMs = 0;
        long submitMs = 0;
        int rejectedSum = 0;

        for (int r = 1; r <= REPEATS; r++) {
            AtomicInteger rejected = new AtomicInteger(0);

            int queueCapacity = Math.max(1, c.queueSizePerWorker * c.max);
            BlockingQueue<Runnable> q = new ArrayBlockingQueue<>(queueCapacity);

            RejectedExecutionHandler reh = (task, executor) -> {
                rejected.incrementAndGet();
                task.run();
            };

            ThreadPoolExecutor tpe = new ThreadPoolExecutor(
                    c.core,
                    c.max,
                    c.keepAliveSec,
                    TimeUnit.SECONDS,
                    q,
                    r1 -> {
                        Thread t = new Thread(r1);
                        t.setName("TPE-worker");
                        return t;
                    },
                    reh
            );

            CountDownLatch latch = new CountDownLatch(TASKS);

            long startAll = System.nanoTime();

            long startSubmit = System.nanoTime();
            for (int i = 0; i < TASKS; i++) {
                tpe.execute(() -> {
                    try {
                        Thread.sleep(SLEEP_MS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        latch.countDown();
                    }
                });
            }
            long endSubmit = System.nanoTime();

            boolean finished = latch.await(60, TimeUnit.SECONDS);

            tpe.shutdown();
            tpe.awaitTermination(60, TimeUnit.SECONDS);

            long endAll = System.nanoTime();

            if (!finished) {
                System.out.println("TPE " + c.name + " -> NOT FINISHED (timeout)");
            }

            totalMs += TimeUnit.NANOSECONDS.toMillis(endAll - startAll);
            submitMs += TimeUnit.NANOSECONDS.toMillis(endSubmit - startSubmit);
            rejectedSum += rejected.get();
        }

        System.out.printf(
                "TPE    %-10s | core=%d max=%d keepAlive=%ds queueCapacity=%d spare(na)=%d | avgTotal=%d ms | avgSubmit=%d ms | avgRejected=%d%n",
                c.name, c.core, c.max, c.keepAliveSec, Math.max(1, c.queueSizePerWorker * c.max), c.minSpare,
                totalMs / REPEATS,
                submitMs / REPEATS,
                rejectedSum / REPEATS
        );
    }

    private record Case(String name, int core, int max, int keepAliveSec, int queueSizePerWorker, int minSpare) {}
}