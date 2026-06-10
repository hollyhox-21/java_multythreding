package rx;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public final class IOThreadScheduler implements Scheduler {

    private final ExecutorService executor =
            Executors.newCachedThreadPool(new NamedThreadFactory("rx-io"));

    @Override
    public void execute(Runnable task) {
        executor.execute(task);
    }

    @Override
    public void shutdown() {
        executor.shutdownNow();
    }
}
