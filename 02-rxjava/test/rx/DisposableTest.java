package rx;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DisposableTest {

    @Test
    void disposeStopsEmission() throws InterruptedException {
        AtomicInteger emitted = new AtomicInteger(0);
        Observable<Integer> src = Observable.<Integer>create(emitter -> {
            int i = 0;
            while (!emitter.isDisposed()) {
                emitter.onNext(i++);
                emitted.incrementAndGet();
                Thread.sleep(5);
            }
        }).subscribeOn(Schedulers.io());

        TestObserver<Integer> to = new TestObserver<>();
        Disposable d = src.subscribe(to);

        Thread.sleep(60);
        d.dispose();
        int afterDispose = to.valueCount();
        Thread.sleep(60);

        assertTrue(afterDispose > 0, "до отмены должно прийти несколько элементов");
        assertTrue(to.valueCount() - afterDispose <= 2,
                "после dispose доставка почти сразу прекращается");
        assertEquals(0, to.completions(), "отменённый поток не вызывает onComplete");
        assertTrue(d.isDisposed());
    }

    @Test
    void disposeCascadesThroughOperators() throws InterruptedException {
        Observable<Integer> src = Observable.<Integer>create(emitter -> {
            int i = 0;
            while (!emitter.isDisposed()) {
                emitter.onNext(i++);
                Thread.sleep(5);
            }
        }).subscribeOn(Schedulers.io())
                .map(x -> x * 2)
                .filter(x -> true);

        TestObserver<Integer> to = new TestObserver<>();
        Disposable d = src.subscribe(to);

        Thread.sleep(60);
        d.dispose();
        int after = to.valueCount();
        Thread.sleep(60);

        assertTrue(after > 0);
        assertTrue(to.valueCount() - after <= 2,
                "отмена должна каскадно дойти до источника через map/filter");
    }

    @Test
    void finishedStreamIsDisposed() {
        Disposable d = Observable.just(1, 2, 3).subscribe(new TestObserver<>());

        assertTrue(d.isDisposed());
    }

    @Test
    void disposeIsIdempotent() {
        AtomicInteger runs = new AtomicInteger(0);
        Disposable d = Disposables.fromRunnable(runs::incrementAndGet);

        assertTrue(!d.isDisposed());
        d.dispose();
        d.dispose();
        d.dispose();

        assertTrue(d.isDisposed());
        assertEquals(1, runs.get(), "действие отмены выполняется ровно один раз");
    }
}
