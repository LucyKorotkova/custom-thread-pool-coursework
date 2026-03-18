package demo;

import pool.CustomThreadPool;
import pool.Log;

import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

public class Main {

    public static void main(String[] args) throws Exception {
        int tasks = 30;

        int core = 2;
        int max = 4;
        int keepAliveSec = 3;
        int queueSizePerWorker = 3;
        int minSpare = 1;

        CustomThreadPool pool = new CustomThreadPool(
                "MyPool",
                core,                   // corePoolSize
                max,                    // maxPoolSize
                keepAliveSec, TimeUnit.SECONDS, // keepAliveTime
                queueSizePerWorker,     // queueSize per worker
                minSpare,               // minSpareThreads (idle)
                null,                   // rejectedHandler (null => CallerRuns)
                CustomThreadPool.BalancingStrategy.ROUND_ROBIN
        );


        Callable<Integer> namedCallable = new Callable<>() {
            @Override
            public Integer call() throws Exception {
                Log.info("[Callable] start compute 2+2");
                Thread.sleep(300);
                Log.info("[Callable] end compute 2+2");
                return 4;
            }

            @Override
            public String toString() {
                return "callable-2+2";
            }
        };

        var future = pool.submit(namedCallable);
        Log.info("[Main] Future result = " + future.get());


        CountDownLatch done = new CountDownLatch(tasks);

        for (int i = 1; i <= tasks; i++) {
            pool.execute(new NamedSleepTask("task-" + i, 700, done));
        }


        boolean allTasksFinished = done.await(60, TimeUnit.SECONDS);
        Log.info("[Main] allTasksFinished=" + allTasksFinished + " (doneLatch=" + done.getCount() + ")");


        Log.info("[Main] waiting to observe keepAlive idle-timeout (" + keepAliveSec + "s) ...");
        Thread.sleep((keepAliveSec + 2L) * 1000L);


        Log.info("[Main] calling shutdown()");
        pool.shutdown();


        try {
            pool.execute(() -> Log.info("[Task] SHOULD NOT RUN (after shutdown)"));
        } catch (RejectedExecutionException e) {
            Log.info("[Main] execute after shutdown rejected as expected: " + e);
        }


        boolean terminated = pool.awaitTermination(30, TimeUnit.SECONDS);
        Log.info("[Main] terminated=" + terminated);
    }


    static class NamedSleepTask implements Runnable {
        private final String name;
        private final long sleepMs;
        private final CountDownLatch latch;

        NamedSleepTask(String name, long sleepMs, CountDownLatch latch) {
            this.name = name;
            this.sleepMs = sleepMs;
            this.latch = latch;
        }

        @Override
        public void run() {
            Log.info("[Task] start " + name);
            try {
                Thread.sleep(sleepMs);
            } catch (InterruptedException e) {
                Log.info("[Task] interrupted " + name);
                Thread.currentThread().interrupt();
            } finally {
                Log.info("[Task] end " + name);
                latch.countDown();
            }
        }

        @Override
        public String toString() {
            return name;
        }
    }
}