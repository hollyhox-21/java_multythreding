package threadpool;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.locks.ReentrantLock;

final class Worker implements Runnable {

    final int id;

    final BlockingQueue<Runnable> queue;

    final ReentrantLock lock = new ReentrantLock();

    Runnable firstTask;

    volatile Thread thread;

    volatile long completedTasks;

    private final CustomThreadPool pool;

    Worker(CustomThreadPool pool, Runnable firstTask, int id, int queueCapacity) {
        this.pool = pool;
        this.firstTask = firstTask;
        this.id = id;
        this.queue = new ArrayBlockingQueue<>(queueCapacity);
    }

    @Override
    public void run() {

        pool.runWorker(this);
    }
}
