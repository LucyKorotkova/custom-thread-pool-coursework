package pool;

import java.time.LocalTime;
import java.time.format.DateTimeFormatter;

public final class Log {
    private static final DateTimeFormatter FMT = DateTimeFormatter.ofPattern("HH:mm:ss.SSS");

    private Log() {}

    public static volatile boolean ENABLED = true;

    public static synchronized void info(String msg) {
        if (!ENABLED) return;
        System.out.println("[" + LocalTime.now().format(FMT) + "][" +
                Thread.currentThread().getName() + "] " + msg);
    }
}