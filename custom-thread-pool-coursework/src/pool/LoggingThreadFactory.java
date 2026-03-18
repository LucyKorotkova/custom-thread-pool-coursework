package pool;

import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

public class LoggingThreadFactory implements ThreadFactory {

    private final String poolName;
    private final AtomicInteger seq = new AtomicInteger(0);

    public LoggingThreadFactory(String poolName) {
        this.poolName = poolName;
    }

    @Override
    public Thread newThread(Runnable r) {
        String threadName = poolName + "-worker-" + seq.incrementAndGet();
        Log.info("[ThreadFactory] Creating new thread: " + threadName);

        Runnable wrapped = () -> {
            try {
                r.run();
            } finally {
                Log.info("[ThreadFactory] Thread finished: " + threadName);
            }
        };

        Thread t = new Thread(wrapped, threadName);
        t.setDaemon(false);
        t.setUncaughtExceptionHandler((th, ex) ->
                Log.info("[ThreadFactory] Uncaught exception in " + th.getName() + ": " + ex));
        return t;
    }
}