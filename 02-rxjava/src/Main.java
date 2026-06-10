import rx.Disposable;
import rx.Observable;
import rx.Observer;
import rx.Schedulers;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

public class Main {

    public static void main(String[] args) throws Exception {
        basics();
        mapFilter();
        flatMap();
        errorHandling();
        disposing();
        schedulers();
        System.out.println("\nГотово.");
    }

    private static void basics() {
        banner("1. create() + subscribe() — базовый поток");
        Observable<String> source = Observable.create(emitter -> {
            emitter.onNext("hello");
            emitter.onNext("reactive");
            emitter.onNext("world");
            emitter.onComplete();
        });
        source.subscribe(printObserver("basic"));
    }

    private static void mapFilter() {
        banner("2. map() и filter()");
        Observable.range(1, 10)
                .filter(x -> x % 2 == 0)
                .map(x -> "x" + x + "=" + (x * x))
                .subscribe(printObserver("map+filter"));
    }

    private static void flatMap() {
        banner("4. flatMap() — разворачиваем каждый элемент в под-поток");
        Observable.just(1, 2, 3)
                .flatMap(n -> Observable.range(n * 10, 3))
                .subscribe(printObserver("flatMap"));
    }

    private static void errorHandling() {
        banner("4. Обработка ошибок — исключение в map уходит в onError");
        Observable.range(1, 5)
                .map(x -> {
                    if (x == 3) {
                        throw new IllegalStateException("не люблю тройки");
                    }
                    return x * 100;
                })
                .subscribe(printObserver("errors"));
    }

    private static void disposing() throws InterruptedException {
        banner("4. Disposable — отменяем бесконечный поток на полпути");
        Observable<Long> ticker = Observable.<Long>create(emitter -> {
            long i = 0;
            while (!emitter.isDisposed()) {
                emitter.onNext(i++);
                Thread.sleep(100);
            }
            System.out.println("   [источник] заметил отмену и остановился");
        }).subscribeOn(Schedulers.io());

        Disposable d = ticker.subscribe(item ->
                System.out.println("   tick " + item + "  [" + Thread.currentThread().getName() + "]"));

        Thread.sleep(550);
        System.out.println("   -> dispose()");
        d.dispose();
        Thread.sleep(300);
    }

    private static void schedulers() throws InterruptedException {
        banner("3. Schedulers — subscribeOn (где работает источник) и observeOn (где доставка)");
        System.out.println("   main thread = " + Thread.currentThread().getName());

        CountDownLatch latch = new CountDownLatch(1);
        Observable.<Integer>create(emitter -> {
            System.out.println("   [источник эмитит] на потоке: " + Thread.currentThread().getName());
            for (int i = 1; i <= 3; i++) {
                emitter.onNext(i);
            }
            emitter.onComplete();
        })
                .subscribeOn(Schedulers.io())
                .map(x -> x * 10)
                .observeOn(Schedulers.computation())
                .subscribe(new Observer<>() {
                    @Override
                    public void onNext(Integer item) {
                        System.out.println("   onNext " + item + "  [" + Thread.currentThread().getName() + "]");
                    }

                    @Override
                    public void onError(Throwable t) {
                        System.out.println("   onError " + t);
                        latch.countDown();
                    }

                    @Override
                    public void onComplete() {
                        System.out.println("   onComplete  [" + Thread.currentThread().getName() + "]");
                        latch.countDown();
                    }
                });

        latch.await(2, TimeUnit.SECONDS);
    }

    private static <T> Observer<T> printObserver(String tag) {
        return new Observer<>() {
            @Override
            public void onNext(T item) {
                System.out.println("   [" + tag + "] onNext: " + item);
            }

            @Override
            public void onError(Throwable t) {
                System.out.println("   [" + tag + "] onError: " + t.getMessage());
            }

            @Override
            public void onComplete() {
                System.out.println("   [" + tag + "] onComplete");
            }
        };
    }

    private static void banner(String title) {
        System.out.println();
        System.out.println("==================================================================");
        System.out.println("  " + title);
        System.out.println("==================================================================");
    }
}
