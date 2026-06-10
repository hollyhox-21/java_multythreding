package threadpool;

import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

public class WorkerThreadFactory implements ThreadFactory {

    private final String poolName;
    private final AtomicInteger seq = new AtomicInteger(1);

    public WorkerThreadFactory(String poolName) {
        this.poolName = poolName;
    }

    @Override
    public Thread newThread(Runnable r) {
        String name = poolName + "-worker-" + seq.getAndIncrement();
        PoolLogger.info("[ThreadFactory] Creating new thread: %s", name);

        Thread t = new Thread(r, name);
        t.setDaemon(false);
        t.setUncaughtExceptionHandler((thread, ex) ->
                PoolLogger.error("[ThreadFactory] Thread %s died with uncaught %s: %s",
                        thread.getName(), ex.getClass().getSimpleName(), ex.getMessage()));
        return t;
    }
}
