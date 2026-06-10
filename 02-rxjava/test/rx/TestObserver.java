package rx;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public final class TestObserver<T> implements Observer<T> {

    private final List<T> values = Collections.synchronizedList(new ArrayList<>());
    private final List<Throwable> errors = Collections.synchronizedList(new ArrayList<>());
    private final List<String> threads = Collections.synchronizedList(new ArrayList<>());
    private final AtomicInteger completions = new AtomicInteger(0);
    private final CountDownLatch terminal = new CountDownLatch(1);

    @Override
    public void onNext(T item) {
        threads.add(Thread.currentThread().getName());
        values.add(item);
    }

    @Override
    public void onError(Throwable t) {
        errors.add(t);
        terminal.countDown();
    }

    @Override
    public void onComplete() {
        completions.incrementAndGet();
        terminal.countDown();
    }

    public boolean awaitTerminal(long timeoutMs) throws InterruptedException {
        return terminal.await(timeoutMs, TimeUnit.MILLISECONDS);
    }

    public List<T> values() {
        return new ArrayList<>(values);
    }

    public List<Throwable> errors() {
        return new ArrayList<>(errors);
    }

    public List<String> threadNames() {
        return new ArrayList<>(threads);
    }

    public int valueCount() {
        return values.size();
    }

    public int completions() {
        return completions.get();
    }
}
