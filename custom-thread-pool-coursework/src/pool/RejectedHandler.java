package pool;

@FunctionalInterface
public interface RejectedHandler {
    void rejected(Runnable task, CustomThreadPool executor);
}