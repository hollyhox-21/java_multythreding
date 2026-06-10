package threadpool;

import java.util.concurrent.RejectedExecutionException;

public final class RejectionPolicies {

    private RejectionPolicies() {
    }

    public static final class AbortPolicy implements RejectedExecutionHandler {
        @Override
        public void rejectedExecution(Runnable task, CustomThreadPool pool) {
            PoolLogger.warn("[Rejected] Task %s was rejected due to overload!", task);
            throw new RejectedExecutionException("Task " + task + " rejected from " + pool);
        }
    }

    public static final class CallerRunsPolicy implements RejectedExecutionHandler {
        @Override
        public void rejectedExecution(Runnable task, CustomThreadPool pool) {
            if (pool.isShutdown()) {
                PoolLogger.warn("[Rejected] Task %s dropped (pool is shutting down).", task);
                return;
            }
            PoolLogger.warn("[Rejected] Pool overloaded — running %s in caller thread %s",
                    task, Thread.currentThread().getName());
            task.run();
        }
    }

    public static final class DiscardPolicy implements RejectedExecutionHandler {
        @Override
        public void rejectedExecution(Runnable task, CustomThreadPool pool) {
            PoolLogger.warn("[Rejected] Task %s discarded (DiscardPolicy).", task);
        }
    }
}
