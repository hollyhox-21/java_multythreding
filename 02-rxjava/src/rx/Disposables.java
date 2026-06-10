package rx;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

public final class Disposables {

    private Disposables() {
    }

    public static Disposable disposed() {
        Disposable d = empty();
        d.dispose();
        return d;
    }

    public static Disposable empty() {
        return new Disposable() {
            private final AtomicBoolean disposed = new AtomicBoolean(false);

            @Override
            public void dispose() {
                disposed.set(true);
            }

            @Override
            public boolean isDisposed() {
                return disposed.get();
            }
        };
    }

    public static Disposable fromRunnable(Runnable onDispose) {
        return new Disposable() {
            private final AtomicBoolean disposed = new AtomicBoolean(false);

            @Override
            public void dispose() {
                if (disposed.compareAndSet(false, true)) {
                    onDispose.run();
                }
            }

            @Override
            public boolean isDisposed() {
                return disposed.get();
            }
        };
    }

    public static final class CompositeDisposable implements Disposable {
        private final List<Disposable> resources = new ArrayList<>();
        private boolean disposed = false;

        public synchronized void add(Disposable d) {
            if (disposed) {
                d.dispose();
                return;
            }
            resources.add(d);
        }

        @Override
        public void dispose() {
            List<Disposable> toDispose;
            synchronized (this) {
                if (disposed) {
                    return;
                }
                disposed = true;
                toDispose = new ArrayList<>(resources);
                resources.clear();
            }
            for (Disposable d : toDispose) {
                d.dispose();
            }
        }

        @Override
        public synchronized boolean isDisposed() {
            return disposed;
        }
    }
}
