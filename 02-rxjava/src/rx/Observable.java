package rx;

import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;

public final class Observable<T> {

    private final ObservableOnSubscribe<T> source;

    private Observable(ObservableOnSubscribe<T> source) {
        this.source = source;
    }

    public static <T> Observable<T> create(ObservableOnSubscribe<T> source) {
        return new Observable<>(source);
    }

    @SafeVarargs
    public static <T> Observable<T> just(T... items) {
        return create(emitter -> {
            for (T item : items) {
                if (emitter.isDisposed()) {
                    return;
                }
                emitter.onNext(item);
            }
            emitter.onComplete();
        });
    }

    public static <T> Observable<T> fromIterable(Iterable<? extends T> items) {
        return create(emitter -> {
            for (T item : items) {
                if (emitter.isDisposed()) {
                    return;
                }
                emitter.onNext(item);
            }
            emitter.onComplete();
        });
    }

    public static Observable<Integer> range(int start, int count) {
        return create(emitter -> {
            for (int i = 0; i < count; i++) {
                if (emitter.isDisposed()) {
                    return;
                }
                emitter.onNext(start + i);
            }
            emitter.onComplete();
        });
    }

    public static <T> Observable<T> empty() {
        return create(Emitter::onComplete);
    }

    public static <T> Observable<T> error(Throwable error) {
        return create(emitter -> emitter.onError(error));
    }

    public Disposable subscribe(Observer<? super T> observer) {
        EmitterImpl<T> emitter = new EmitterImpl<>(observer);
        subscribeActual(emitter);
        return emitter;
    }

    private void subscribeActual(EmitterImpl<T> emitter) {
        try {
            source.subscribe(emitter);
        } catch (Throwable t) {

            emitter.onError(t);
        }
    }

    public Disposable subscribe(Consumer<? super T> onNext) {
        return subscribe(onNext, err -> {
            throw new RuntimeException("Unhandled onError", err);
        }, () -> {
        });
    }

    public Disposable subscribe(Consumer<? super T> onNext, Consumer<? super Throwable> onError) {
        return subscribe(onNext, onError, () -> {
        });
    }

    public Disposable subscribe(Consumer<? super T> onNext,
                                Consumer<? super Throwable> onError,
                                Runnable onComplete) {
        return subscribe(new Observer<T>() {
            @Override
            public void onNext(T item) {
                onNext.accept(item);
            }

            @Override
            public void onError(Throwable t) {
                onError.accept(t);
            }

            @Override
            public void onComplete() {
                onComplete.run();
            }
        });
    }

    public <R> Observable<R> map(Function<? super T, ? extends R> mapper) {
        return create(downstream -> {
            EmitterImpl<T> upstream = new EmitterImpl<>(new Observer<T>() {
                @Override
                public void onNext(T item) {
                    R mapped;
                    try {
                        mapped = mapper.apply(item);
                    } catch (Throwable e) {
                        downstream.onError(e);
                        return;
                    }
                    downstream.onNext(mapped);
                }

                @Override
                public void onError(Throwable t) {
                    downstream.onError(t);
                }

                @Override
                public void onComplete() {
                    downstream.onComplete();
                }
            });
            downstream.setDisposable(upstream);
            this.subscribeActual(upstream);
        });
    }

    public Observable<T> filter(Predicate<? super T> predicate) {
        return create(downstream -> {
            EmitterImpl<T> upstream = new EmitterImpl<>(new Observer<T>() {
                @Override
                public void onNext(T item) {
                    boolean keep;
                    try {
                        keep = predicate.test(item);
                    } catch (Throwable e) {
                        downstream.onError(e);
                        return;
                    }
                    if (keep) {
                        downstream.onNext(item);
                    }
                }

                @Override
                public void onError(Throwable t) {
                    downstream.onError(t);
                }

                @Override
                public void onComplete() {
                    downstream.onComplete();
                }
            });
            downstream.setDisposable(upstream);
            this.subscribeActual(upstream);
        });
    }

    public <R> Observable<R> flatMap(Function<? super T, ? extends Observable<? extends R>> mapper) {
        return create(downstream -> {
            Disposables.CompositeDisposable group = new Disposables.CompositeDisposable();
            downstream.setDisposable(group);

            AtomicInteger active = new AtomicInteger(1);
            Object lock = new Object();

            EmitterImpl<T> outerUpstream = new EmitterImpl<>(new Observer<T>() {
                @Override
                public void onNext(T item) {
                    Observable<? extends R> inner;
                    try {
                        inner = mapper.apply(item);
                    } catch (Throwable e) {
                        synchronized (lock) {
                            downstream.onError(e);
                        }
                        return;
                    }
                    active.incrementAndGet();
                    Disposable innerSub = inner.subscribe(new Observer<R>() {
                        @Override
                        public void onNext(R r) {
                            synchronized (lock) {
                                downstream.onNext(r);
                            }
                        }

                        @Override
                        public void onError(Throwable t) {
                            synchronized (lock) {
                                downstream.onError(t);
                            }
                        }

                        @Override
                        public void onComplete() {
                            if (active.decrementAndGet() == 0) {
                                synchronized (lock) {
                                    downstream.onComplete();
                                }
                            }
                        }
                    });
                    group.add(innerSub);
                }

                @Override
                public void onError(Throwable t) {
                    synchronized (lock) {
                        downstream.onError(t);
                    }
                }

                @Override
                public void onComplete() {
                    if (active.decrementAndGet() == 0) {
                        synchronized (lock) {
                            downstream.onComplete();
                        }
                    }
                }
            });
            group.add(outerUpstream);
            this.subscribeActual(outerUpstream);
        });
    }

    public Observable<T> subscribeOn(Scheduler scheduler) {
        return create(downstream -> {
            EmitterImpl<T> upstream = new EmitterImpl<>(new ForwardingObserver<>(downstream));

            downstream.setDisposable(upstream);
            scheduler.execute(() -> this.subscribeActual(upstream));
        });
    }

    public Observable<T> observeOn(Scheduler scheduler) {
        return create(downstream -> {
            ObserveOnWorker<T> worker = new ObserveOnWorker<>(scheduler, downstream);
            EmitterImpl<T> upstream = new EmitterImpl<>(worker);
            downstream.setDisposable(upstream);
            this.subscribeActual(upstream);
        });
    }

    private static final class EmitterImpl<T> implements Emitter<T>, Disposable {
        private final Observer<? super T> downstream;
        private final AtomicBoolean terminated = new AtomicBoolean(false);
        private final AtomicBoolean disposed = new AtomicBoolean(false);
        private volatile Disposable upstream;

        EmitterImpl(Observer<? super T> downstream) {
            this.downstream = downstream;
        }

        @Override
        public void onNext(T item) {
            if (disposed.get() || terminated.get()) {
                return;
            }
            try {
                downstream.onNext(item);
            } catch (Throwable e) {
                onError(e);
            }
        }

        @Override
        public void onError(Throwable t) {
            if (!terminated.compareAndSet(false, true)) {
                return;
            }
            try {
                if (!disposed.get()) {
                    downstream.onError(t);
                }
            } finally {
                dispose();
            }
        }

        @Override
        public void onComplete() {
            if (!terminated.compareAndSet(false, true)) {
                return;
            }
            try {
                if (!disposed.get()) {
                    downstream.onComplete();
                }
            } finally {
                dispose();
            }
        }

        @Override
        public boolean isDisposed() {
            return disposed.get();
        }

        @Override
        public void dispose() {
            if (disposed.compareAndSet(false, true)) {
                Disposable u = upstream;
                if (u != null) {
                    u.dispose();
                }
            }
        }

        @Override
        public void setDisposable(Disposable d) {
            this.upstream = d;
            if (disposed.get()) {
                d.dispose();
            }
        }
    }

    private static final class ForwardingObserver<T> implements Observer<T> {
        private final Emitter<T> downstream;

        ForwardingObserver(Emitter<T> downstream) {
            this.downstream = downstream;
        }

        @Override
        public void onNext(T item) {
            downstream.onNext(item);
        }

        @Override
        public void onError(Throwable t) {
            downstream.onError(t);
        }

        @Override
        public void onComplete() {
            downstream.onComplete();
        }
    }

    private static final class ObserveOnWorker<T> implements Observer<T> {
        private final Scheduler scheduler;
        private final Emitter<T> downstream;
        private final Queue<T> queue = new ConcurrentLinkedQueue<>();
        private final AtomicInteger wip = new AtomicInteger(0);
        private volatile boolean done;
        private volatile Throwable error;

        ObserveOnWorker(Scheduler scheduler, Emitter<T> downstream) {
            this.scheduler = scheduler;
            this.downstream = downstream;
        }

        @Override
        public void onNext(T item) {
            queue.offer(item);
            schedule();
        }

        @Override
        public void onError(Throwable t) {
            error = t;
            done = true;
            schedule();
        }

        @Override
        public void onComplete() {
            done = true;
            schedule();
        }

        private void schedule() {
            if (wip.getAndIncrement() == 0) {
                scheduler.execute(this::drain);
            }
        }

        private void drain() {
            int missed = 1;
            for (;;) {
                for (;;) {
                    if (downstream.isDisposed()) {
                        queue.clear();
                        return;
                    }
                    boolean isDone = done;
                    T item = queue.poll();
                    boolean empty = (item == null);
                    if (isDone && empty) {
                        if (error != null) {
                            downstream.onError(error);
                        } else {
                            downstream.onComplete();
                        }
                        return;
                    }
                    if (empty) {
                        break;
                    }
                    downstream.onNext(item);
                }
                missed = wip.addAndGet(-missed);
                if (missed == 0) {
                    break;
                }
            }
        }
    }

    @Override
    public String toString() {
        return "Observable@" + Integer.toHexString(System.identityHashCode(this));
    }
}
