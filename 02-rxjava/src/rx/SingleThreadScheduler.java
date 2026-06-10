package rx;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public final class SingleThreadScheduler implements Scheduler {

    private final ExecutorService executor =
            Executors.newSingleThreadExecutor(new NamedThreadFactory("rx-single"));

    @Override
    public void execute(Runnable task) {
        executor.execute(task);
    }

    @Override
    public void shutdown() {
        executor.shutdownNow();
    }
}
