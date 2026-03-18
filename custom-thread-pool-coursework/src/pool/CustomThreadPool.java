package pool;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.*;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class CustomThreadPool implements CustomExecutor {

    public enum State { RUNNING, SHUTDOWN, STOP }

    public enum BalancingStrategy { ROUND_ROBIN, LEAST_LOADED }

    private final String name;

    private final int corePoolSize;
    private final int maxPoolSize;
    private final int queueSize;
    private final int minSpareThreads;

    private final long keepAliveNanos;

    private final int minAliveThreads;

    private final BalancingStrategy balancingStrategy;

    private final LoggingThreadFactory threadFactory;
    private final RejectedHandler rejectedHandler;

    private final AtomicReference<State> state = new AtomicReference<>(State.RUNNING);

    private final CopyOnWriteArrayList<Worker> workers = new CopyOnWriteArrayList<>();

    private final AtomicInteger liveWorkers = new AtomicInteger(0);

    private final AtomicInteger rr = new AtomicInteger(0);

    private final AtomicInteger idleWorkers = new AtomicInteger(0);

    public CustomThreadPool(
            String name,
            int corePoolSize,
            int maxPoolSize,
            long keepAliveTime,
            TimeUnit timeUnit,
            int queueSize,
            int minSpareThreads,
            RejectedHandler rejectedHandler
    ) {
        this(name, corePoolSize, maxPoolSize, keepAliveTime, timeUnit, queueSize, minSpareThreads,
                rejectedHandler, BalancingStrategy.ROUND_ROBIN);
    }

    public CustomThreadPool(
            String name,
            int corePoolSize,
            int maxPoolSize,
            long keepAliveTime,
            TimeUnit timeUnit,
            int queueSize,
            int minSpareThreads,
            RejectedHandler rejectedHandler,
            BalancingStrategy balancingStrategy
    ) {
        this.name = Objects.requireNonNull(name, "name");

        if (corePoolSize < 0) throw new IllegalArgumentException("corePoolSize < 0");
        if (maxPoolSize <= 0) throw new IllegalArgumentException("maxPoolSize <= 0");
        if (maxPoolSize < corePoolSize) throw new IllegalArgumentException("maxPoolSize < corePoolSize");
        if (queueSize <= 0) throw new IllegalArgumentException("queueSize <= 0");
        if (keepAliveTime < 0) throw new IllegalArgumentException("keepAliveTime < 0");
        if (minSpareThreads < 0) throw new IllegalArgumentException("minSpareThreads < 0");
        if (minSpareThreads > maxPoolSize) throw new IllegalArgumentException("minSpareThreads > maxPoolSize");

        this.corePoolSize = corePoolSize;
        this.maxPoolSize = maxPoolSize;
        this.queueSize = queueSize;
        this.minSpareThreads = minSpareThreads;
        this.keepAliveNanos = timeUnit.toNanos(keepAliveTime);

        this.minAliveThreads = Math.max(corePoolSize, minSpareThreads);
        this.balancingStrategy = (balancingStrategy != null) ? balancingStrategy : BalancingStrategy.ROUND_ROBIN;

        this.threadFactory = new LoggingThreadFactory(name);


        this.rejectedHandler = (rejectedHandler != null) ? rejectedHandler : (task, executor) -> {
            Log.info("[Rejected] Task " + task + " was rejected due to overload! -> CallerRuns");
            task.run();
        };


        for (int i = 0; i < minAliveThreads; i++) {
            addWorkerIfPossible();
        }

        Log.info("[Pool] Started: name=" + name +
                ", core=" + corePoolSize +
                ", max=" + maxPoolSize +
                ", keepAlive=" + keepAliveTime + " " + timeUnit +
                ", queueSize(per-worker)=" + queueSize +
                ", minSpare=" + minSpareThreads +
                ", minAlive=" + minAliveThreads +
                ", balancing=" + this.balancingStrategy);
    }

    private boolean isRunning()  { return state.get() == State.RUNNING; }
    private boolean isShutdown() { return state.get() == State.SHUTDOWN; }
    private boolean isStop()     { return state.get() == State.STOP; }


    private void ensureMinSpareThreads() {
        if (!isRunning()) return;

        int idle = idleWorkers.get();
        if (idle >= minSpareThreads) return;

        int canCreate = maxPoolSize - liveWorkers.get();
        if (canCreate <= 0) return;

        int need = minSpareThreads - idle;
        int toCreate = Math.min(need, canCreate);

        for (int i = 0; i < toCreate; i++) {
            addWorkerIfPossible();
        }
    }


    private Worker addWorkerIfPossible() {
        if (!isRunning()) return null;

        int cur;
        do {
            cur = liveWorkers.get();
            if (cur >= maxPoolSize) return null;
        } while (!liveWorkers.compareAndSet(cur, cur + 1));

        Worker w = new Worker(new ArrayBlockingQueue<>(queueSize));
        Thread t = threadFactory.newThread(w);
        w.thread = t;

        workers.add(w);
        t.start();

        Log.info("[Pool] Worker added: " + t.getName() + ", poolSize=" + liveWorkers.get());
        return w;
    }

    private boolean tryEnqueue(Runnable task) {
        int n = workers.size();
        if (n == 0) return false;

        if (balancingStrategy == BalancingStrategy.LEAST_LOADED) {
            Worker best = null;
            int bestSize = Integer.MAX_VALUE;

            for (Worker w : workers) {
                int s = w.queue.size();
                if (s < bestSize) {
                    bestSize = s;
                    best = w;
                }
            }

            if (best != null && best.queue.offer(task)) {
                Log.info("[Pool] Task accepted into queue #" + best.queueId + " (leastLoaded=" + bestSize + "): " + task);
                return true;
            }


            for (Worker w : workers) {
                if (w.queue.offer(task)) {
                    Log.info("[Pool] Task accepted into queue #" + w.queueId + ": " + task);
                    return true;
                }
            }
            return false;
        }


        int start = Math.floorMod(rr.getAndIncrement(), n);
        for (int i = 0; i < n; i++) {
            Worker w = workers.get((start + i) % n);
            if (w.queue.offer(task)) {
                Log.info("[Pool] Task accepted into queue #" + w.queueId + ": " + task);
                return true;
            }
        }
        return false;
    }

    @Override
    public void execute(Runnable command) {
        Objects.requireNonNull(command, "command");

        if (!isRunning()) {
            Log.info("[Rejected] Task rejected because executor state=" + state.get() + ": " + command);
            throw new RejectedExecutionException("Executor is not RUNNING: state=" + state.get());
        }

        ensureMinSpareThreads();


        if (workers.isEmpty()) {
            addWorkerIfPossible();
        }


        if (tryEnqueue(command)) return;


        Worker w = addWorkerIfPossible();
        if (w != null && w.queue.offer(command)) {
            Log.info("[Pool] Task accepted into NEW queue #" + w.queueId + ": " + command);
            return;
        }


        rejectedHandler.rejected(command, this);
    }

    @Override
    public <T> Future<T> submit(Callable<T> callable) {
        Objects.requireNonNull(callable, "callable");
        FutureTask<T> ft = new FutureTask<>(callable);
        execute(ft);
        return ft;
    }

    @Override
    public void shutdown() {
        State prev = state.getAndUpdate(s -> (s == State.RUNNING ? State.SHUTDOWN : s));
        if (prev != State.RUNNING) return;

        Log.info("[Pool] shutdown() requested");


        for (Worker w : workers) {
            if (w.idle.get()) {
                w.thread.interrupt();
            }
        }
    }


    @Override
    public void shutdownNow() {
        List<Runnable> drained = shutdownNowAndDrain();
        Log.info("[Pool] shutdownNow() done, drained=" + drained.size());
    }


    public List<Runnable> shutdownNowAndDrain() {
        State prev = state.getAndSet(State.STOP);
        Log.info("[Pool] shutdownNowAndDrain() requested (prevState=" + prev + ")");

        List<Runnable> notStarted = new ArrayList<>();

        for (Worker w : workers) {
            w.queue.drainTo(notStarted);
        }

        Log.info("[Pool] shutdownNowAndDrain() drained tasks: " + notStarted.size());

        for (Worker w : workers) {
            w.thread.interrupt();
        }

        return notStarted;
    }


    public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
        long deadline = System.nanoTime() + unit.toNanos(timeout);

        List<Thread> threads = new ArrayList<>();
        for (Worker w : workers) threads.add(w.thread);

        for (Thread t : threads) {
            long left = deadline - System.nanoTime();
            if (left <= 0) return false;
            t.join(TimeUnit.NANOSECONDS.toMillis(left));
        }
        return true;
    }

    private final class Worker implements Runnable {
        private static final AtomicInteger QID = new AtomicInteger(0);

        final int queueId;
        final BlockingQueue<Runnable> queue;
        volatile Thread thread;


        final AtomicBoolean idle = new AtomicBoolean(false);

        Worker(BlockingQueue<Runnable> queue) {
            this.queue = queue;
            this.queueId = QID.incrementAndGet();
        }

        @Override
        public void run() {
            boolean decrementedByIdleExit = false;

            try {
                while (true) {
                    if (isStop()) return;


                    if (isShutdown() && queue.isEmpty()) return;


                    boolean canTimeout = isRunning() && liveWorkers.get() > minAliveThreads;

                    Runnable task = null;

                    idle.set(true);
                    idleWorkers.incrementAndGet();
                    try {
                        if (canTimeout) {
                            task = (keepAliveNanos == 0)
                                    ? queue.poll()
                                    : queue.poll(keepAliveNanos, TimeUnit.NANOSECONDS);
                        } else {
                            task = queue.take();
                        }
                    } catch (InterruptedException ignored) {

                    } finally {
                        idleWorkers.decrementAndGet();
                        idle.set(false);
                    }


                    if (task == null) {
                        if (isRunning() && tryDecrementForIdleExit()) {
                            decrementedByIdleExit = true;
                            Log.info("[Worker] " + Thread.currentThread().getName() + " idle timeout, stopping.");
                            return;
                        }
                        continue;
                    }

                    if (isStop()) return;

                    Log.info("[Worker] " + Thread.currentThread().getName() + " executes " + task);
                    try {
                        task.run();
                    } catch (Throwable t) {
                        Log.info("[Worker] Task crashed: " + task + ", ex=" + t);
                    }
                }
            } finally {
                workers.remove(this);

                if (!decrementedByIdleExit) {
                    liveWorkers.decrementAndGet();
                }

                Log.info("[Worker] " + Thread.currentThread().getName() +
                        " terminated. poolSize=" + liveWorkers.get());
            }
        }

        private boolean tryDecrementForIdleExit() {
            while (true) {
                int cur = liveWorkers.get();
                if (cur <= minAliveThreads) return false;
                if (liveWorkers.compareAndSet(cur, cur - 1)) return true;
            }
        }
    }
}