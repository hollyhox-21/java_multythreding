package rx;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SchedulerTest {

    @Test
    void subscribeOnRunsSourceOnSchedulerThread() throws InterruptedException {
        AtomicReference<String> sourceThread = new AtomicReference<>();

        Observable<Integer> o = Observable.<Integer>create(emitter -> {
            sourceThread.set(Thread.currentThread().getName());
            emitter.onNext(1);
            emitter.onComplete();
        }).subscribeOn(Schedulers.io());

        TestObserver<Integer> to = new TestObserver<>();
        o.subscribe(to);

        assertTrue(to.awaitTerminal(2000), "поток должен завершиться");
        assertTrue(sourceThread.get().startsWith("rx-io"),
                "источник должен исполняться на rx-io, а был: " + sourceThread.get());

        assertTrue(to.threadNames().stream().allMatch(n -> n.startsWith("rx-io")));
    }

    @Test
    void observeOnDeliversOnSchedulerThread() throws InterruptedException {
        TestObserver<Integer> to = new TestObserver<>();

        Observable.range(1, 5)
                .observeOn(Schedulers.single())
                .subscribe(to);

        assertTrue(to.awaitTerminal(2000));
        assertEquals(List.of(1, 2, 3, 4, 5), to.values());
        assertTrue(to.threadNames().stream().allMatch(n -> n.startsWith("rx-single")),
                "доставка должна идти на rx-single, потоки: " + to.threadNames());
    }

    @Test
    void subscribeOnAndObserveOnUseDifferentThreads() throws InterruptedException {
        AtomicReference<String> sourceThread = new AtomicReference<>();

        Observable<Integer> o = Observable.<Integer>create(emitter -> {
            sourceThread.set(Thread.currentThread().getName());
            emitter.onNext(42);
            emitter.onComplete();
        })
                .subscribeOn(Schedulers.io())
                .observeOn(Schedulers.single());

        TestObserver<Integer> to = new TestObserver<>();
        o.subscribe(to);

        assertTrue(to.awaitTerminal(2000));
        assertEquals(List.of(42), to.values());
        assertTrue(sourceThread.get().startsWith("rx-io"), "источник: " + sourceThread.get());
        assertTrue(to.threadNames().stream().allMatch(n -> n.startsWith("rx-single")),
                "доставка: " + to.threadNames());
        assertNotEquals(sourceThread.get(), to.threadNames().get(0));
    }

    @Test
    void observeOnPreservesOrderOnMultiThreadedScheduler() throws InterruptedException {
        int n = 1000;
        TestObserver<Integer> to = new TestObserver<>();

        Observable.range(1, n)
                .observeOn(Schedulers.computation())
                .subscribe(to);

        assertTrue(to.awaitTerminal(5000));

        List<Integer> expected = new ArrayList<>(n);
        for (int i = 1; i <= n; i++) {
            expected.add(i);
        }
        assertEquals(expected, to.values(), "порядок элементов должен сохраняться");
        assertEquals(1, to.completions());
    }

    @Test
    void worksAcrossThreadsWithFullPipeline() throws InterruptedException {
        TestObserver<Integer> to = new TestObserver<>();

        Observable.range(1, 10)
                .subscribeOn(Schedulers.io())
                .map(x -> x * 2)
                .filter(x -> x % 4 == 0)
                .observeOn(Schedulers.computation())
                .subscribe(to);

        assertTrue(to.awaitTerminal(5000));
        assertEquals(List.of(4, 8, 12, 16, 20), to.values());
        assertEquals(1, to.completions());
    }
}
