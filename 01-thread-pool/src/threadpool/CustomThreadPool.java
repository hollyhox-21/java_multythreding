package threadpool;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

public class CustomThreadPool implements CustomExecutor {

    private static final int RUNNING = 0;
    private static final int SHUTDOWN = 1;
    private static final int STOP = 2;
    private static final int TERMINATED = 3;

    private final int corePoolSize;
    private final int maxPoolSize;
    private final long keepAliveTime;
    private final TimeUnit timeUnit;
    private final int queueSize;
    private final int minSpareThreads;

    private final ThreadFactory threadFactory;
    private final RejectedExecutionHandler rejectedHandler;
    private final DistributionStrategy strategy;
    private final String poolName;

    private final ReentrantLock mainLock = new ReentrantLock();

    private final Condition termination = mainLock.newCondition();

    private final List<Worker> workers = new ArrayList<>();

    private volatile int state = RUNNING;

    private final AtomicInteger activeCount = new AtomicInteger(0);
    private final AtomicInteger workerSeq = new AtomicInteger(0);
    private final AtomicInteger rrIndex = new AtomicInteger(0);
    private final AtomicLong completedTaskCount = new AtomicLong(0);
    private final AtomicLong rejectedTaskCount = new AtomicLong(0);

    public CustomThreadPool(String poolName,
                            int corePoolSize,
                            int maxPoolSize,
                            long keepAliveTime,
                            TimeUnit timeUnit,
                            int queueSize,
                            int minSpareThreads,
                            RejectedExecutionHandler rejectedHandler,
                            DistributionStrategy strategy) {
        if (corePoolSize < 0 || maxPoolSize <= 0 || maxPoolSize < corePoolSize
                || keepAliveTime < 0 || queueSize <= 0 || minSpareThreads < 0) {
            throw new IllegalArgumentException("Некорректные параметры пула");
        }
        if (minSpareThreads > maxPoolSize) {
            throw new IllegalArgumentException("minSpareThreads не может превышать maxPoolSize");
        }
        this.poolName = poolName;
        this.corePoolSize = corePoolSize;
        this.maxPoolSize = maxPoolSize;
        this.keepAliveTime = keepAliveTime;
        this.timeUnit = timeUnit;
        this.queueSize = queueSize;
        this.minSpareThreads = minSpareThreads;
        this.rejectedHandler = rejectedHandler;
        this.strategy = strategy;
        this.threadFactory = new WorkerThreadFactory(poolName);

        PoolLogger.info("[Pool] '%s' created: core=%d max=%d queueSize=%d keepAlive=%d%s "
                        + "minSpare=%d strategy=%s",
                poolName, corePoolSize, maxPoolSize, queueSize, keepAliveTime,
                shortUnit(timeUnit), minSpareThreads, strategy);
    }

    public CustomThreadPool(String poolName,
                            int corePoolSize,
                            int maxPoolSize,
                            long keepAliveTime,
                            TimeUnit timeUnit,
                            int queueSize,
                            int minSpareThreads) {
        this(poolName, corePoolSize, maxPoolSize, keepAliveTime, timeUnit, queueSize,
                minSpareThreads, new RejectionPolicies.AbortPolicy(), DistributionStrategy.ROUND_ROBIN);
    }

    @Override
    public void execute(Runnable command) {
        if (command == null) {
            throw new NullPointerException("command == null");
        }

        if (state != RUNNING) {
            reject(command);
            return;
        }

        mainLock.lock();
        try {
            if (state == RUNNING && workers.size() < corePoolSize) {
                addWorker(command);
                return;
            }
        } finally {
            mainLock.unlock();
        }

        if (state == RUNNING && offerTask(command)) {

            ensureSpareThreads();

            if (state >= STOP && removeFromAnyQueue(command)) {
                reject(command);
            }
            return;
        }

        mainLock.lock();
        try {
            if (state == RUNNING && workers.size() < maxPoolSize) {
                addWorker(command);
                return;
            }
        } finally {
            mainLock.unlock();
        }

        reject(command);
    }

    @Override
    public <T> Future<T> submit(Callable<T> callable) {
        if (callable == null) {
            throw new NullPointerException("callable == null");
        }

        FutureTask<T> future = new FutureTask<>(callable);
        execute(future);
        return future;
    }

    public <T> Future<T> submit(Runnable task, T result) {
        FutureTask<T> future = new FutureTask<>(task, result);
        execute(future);
        return future;
    }

    @Override
    public void shutdown() {
        mainLock.lock();
        try {
            if (state < SHUTDOWN) {
                state = SHUTDOWN;
                PoolLogger.info("[Pool] shutdown requested — draining queues, no new tasks accepted.");
            }
        } finally {
            mainLock.unlock();
        }
        interruptIdleWorkers();
        tryTerminate();
    }

    @Override
    public void shutdownNow() {
        List<Runnable> discarded = new ArrayList<>();
        mainLock.lock();
        try {
            if (state < STOP) {
                state = STOP;
                PoolLogger.info("[Pool] shutdownNow requested — discarding queued tasks, interrupting workers.");
            }
            for (Worker w : workers) {
                w.queue.drainTo(discarded);
                Thread t = w.thread;
                if (t != null) {
                    t.interrupt();
                }
            }
        } finally {
            mainLock.unlock();
        }
        PoolLogger.info("[Pool] shutdownNow discarded %d queued task(s).", discarded.size());
        tryTerminate();
    }

    public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
        long nanos = unit.toNanos(timeout);
        mainLock.lock();
        try {
            while (state != TERMINATED) {
                if (nanos <= 0) {
                    return false;
                }
                nanos = termination.awaitNanos(nanos);
            }
            return true;
        } finally {
            mainLock.unlock();
        }
    }

    private void addWorker(Runnable firstTask) {
        int id = workerSeq.incrementAndGet();
        Worker w = new Worker(this, firstTask, id, queueSize);
        Thread t = threadFactory.newThread(w);
        w.thread = t;
        workers.add(w);
        if (firstTask != null) {
            PoolLogger.info("[Pool] Task assigned directly to new worker (queue #%d): %s",
                    id, firstTask);
        }
        t.start();
    }

    private boolean offerTask(Runnable task) {
        mainLock.lock();
        try {
            int n = workers.size();
            if (n == 0) {
                return false;
            }
            if (strategy == DistributionStrategy.LEAST_LOADED) {
                Worker best = null;
                int min = Integer.MAX_VALUE;
                for (Worker w : workers) {
                    int sz = w.queue.size();
                    if (sz < min) {
                        min = sz;
                        best = w;
                    }
                }
                if (best != null && best.queue.offer(task)) {
                    PoolLogger.info("[Pool] Task accepted into queue #%d (least-loaded, depth=%d): %s",
                            best.id, min + 1, task);
                    return true;
                }

            }

            int start = Math.floorMod(rrIndex.getAndIncrement(), n);
            for (int i = 0; i < n; i++) {
                Worker w = workers.get((start + i) % n);
                if (w.queue.offer(task)) {
                    PoolLogger.info("[Pool] Task accepted into queue #%d: %s", w.id, task);
                    return true;
                }
            }
            return false;
        } finally {
            mainLock.unlock();
        }
    }

    private void ensureSpareThreads() {
        if (minSpareThreads == 0) {
            return;
        }
        mainLock.lock();
        try {
            while (state == RUNNING
                    && freeThreads() < minSpareThreads
                    && workers.size() < maxPoolSize) {
                PoolLogger.info("[Pool] Free threads below minSpareThreads (%d) — spawning a spare worker.",
                        minSpareThreads);
                addWorker(null);
            }
        } finally {
            mainLock.unlock();
        }
    }

    void runWorker(Worker w) {
        Runnable task = w.firstTask;
        w.firstTask = null;
        try {
            while (task != null || (task = getTask(w)) != null) {
                w.lock.lock();

                if (state >= STOP && !w.thread.isInterrupted()) {
                    w.thread.interrupt();
                }
                try {
                    activeCount.incrementAndGet();
                    PoolLogger.info("[Worker] %s executes %s", w.thread.getName(), task);
                    task.run();
                } catch (Throwable ex) {

                    PoolLogger.error("[Worker] %s task %s threw %s: %s",
                            w.thread.getName(), task, ex.getClass().getSimpleName(), ex.getMessage());
                } finally {
                    activeCount.decrementAndGet();
                    w.completedTasks++;
                    completedTaskCount.incrementAndGet();
                    task = null;
                    w.lock.unlock();
                }
            }
        } finally {
            workerTerminated(w);
        }
    }

    private Runnable getTask(Worker w) {
        for (;;) {
            int rs = state;

            if (rs >= STOP) {
                retire(w);
                return null;
            }

            if (rs == SHUTDOWN && w.queue.isEmpty()) {
                retire(w);
                return null;
            }
            try {
                Runnable r = w.queue.poll(keepAliveTime, timeUnit);
                if (r != null) {
                    return r;
                }
            } catch (InterruptedException ie) {

                continue;
            }

            if (tryRetireOnTimeout(w)) {
                PoolLogger.info("[Worker] %s idle timeout, stopping.", w.thread.getName());
                return null;
            }

        }
    }

    private boolean tryRetireOnTimeout(Worker w) {
        mainLock.lock();
        try {
            if (workers.size() > corePoolSize && w.queue.isEmpty()) {
                workers.remove(w);
                return true;
            }
            return false;
        } finally {
            mainLock.unlock();
        }
    }

    private void retire(Worker w) {
        mainLock.lock();
        try {
            workers.remove(w);
        } finally {
            mainLock.unlock();
        }
    }

    private void workerTerminated(Worker w) {
        mainLock.lock();
        try {
            workers.remove(w);
        } finally {
            mainLock.unlock();
        }
        String name = (w.thread != null) ? w.thread.getName() : (poolName + "-worker-" + w.id);
        PoolLogger.info("[Worker] %s terminated. (completed=%d)", name, w.completedTasks);
        tryTerminate();
    }

    private void interruptIdleWorkers() {
        mainLock.lock();
        try {
            for (Worker w : workers) {
                Thread t = w.thread;

                if (t != null && !t.isInterrupted() && w.lock.tryLock()) {
                    try {
                        t.interrupt();
                    } finally {
                        w.lock.unlock();
                    }
                }
            }
        } finally {
            mainLock.unlock();
        }
    }

    private void tryTerminate() {
        mainLock.lock();
        try {
            if (state >= SHUTDOWN && state != TERMINATED && workers.isEmpty()) {
                state = TERMINATED;
                termination.signalAll();
                PoolLogger.info("[Pool] '%s' terminated — all workers finished. (completed total=%d)",
                        poolName, completedTaskCount.get());
            }
        } finally {
            mainLock.unlock();
        }
    }

    private boolean removeFromAnyQueue(Runnable task) {
        mainLock.lock();
        try {
            for (Worker w : workers) {
                if (w.queue.remove(task)) {
                    return true;
                }
            }
            return false;
        } finally {
            mainLock.unlock();
        }
    }

    private void reject(Runnable task) {

        rejectedTaskCount.incrementAndGet();
        rejectedHandler.rejectedExecution(task, this);
    }

    private int freeThreads() {
        return workers.size() - activeCount.get();
    }

    private static String shortUnit(TimeUnit u) {
        return switch (u) {
            case NANOSECONDS -> "ns";
            case MICROSECONDS -> "us";
            case MILLISECONDS -> "ms";
            case SECONDS -> "s";
            case MINUTES -> "m";
            case HOURS -> "h";
            case DAYS -> "d";
        };
    }

    public boolean isShutdown() {
        return state >= SHUTDOWN;
    }

    public boolean isTerminated() {
        return state == TERMINATED;
    }

    public int getPoolSize() {
        mainLock.lock();
        try {
            return workers.size();
        } finally {
            mainLock.unlock();
        }
    }

    public int getActiveCount() {
        return activeCount.get();
    }

    public int getQueuedTaskCount() {
        mainLock.lock();
        try {
            int sum = 0;
            for (Worker w : workers) {
                sum += w.queue.size();
            }
            return sum;
        } finally {
            mainLock.unlock();
        }
    }

    public long getCompletedTaskCount() {
        return completedTaskCount.get();
    }

    public long getRejectedTaskCount() {
        return rejectedTaskCount.get();
    }

    public String stateName() {
        return switch (state) {
            case RUNNING -> "RUNNING";
            case SHUTDOWN -> "SHUTDOWN";
            case STOP -> "STOP";
            default -> "TERMINATED";
        };
    }

    public String getPoolName() {
        return poolName;
    }

    public int getMaxPoolSize() {
        return maxPoolSize;
    }

    public record WorkerStat(int id, String name, int queueDepth, int queueCapacity,
                             long completed, boolean busy) {
    }

    public List<WorkerStat> workerStats() {
        mainLock.lock();
        try {
            List<WorkerStat> list = new ArrayList<>(workers.size());
            for (Worker w : workers) {
                String name = (w.thread != null) ? w.thread.getName() : poolName + "-worker-" + w.id;
                list.add(new WorkerStat(w.id, name, w.queue.size(), queueSize,
                        w.completedTasks, w.lock.isLocked()));
            }
            return list;
        } finally {
            mainLock.unlock();
        }
    }

    @Override
    public String toString() {
        return "CustomThreadPool['" + poolName + "', state=" + state
                + ", workers=" + getPoolSize() + ", active=" + getActiveCount()
                + ", queued=" + getQueuedTaskCount() + "]";
    }
}
