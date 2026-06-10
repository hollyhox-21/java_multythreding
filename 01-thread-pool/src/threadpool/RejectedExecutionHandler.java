package threadpool;

@FunctionalInterface
public interface RejectedExecutionHandler {

    void rejectedExecution(Runnable task, CustomThreadPool pool);
}
