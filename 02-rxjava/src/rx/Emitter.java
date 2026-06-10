package rx;

public interface Emitter<T> {

    void onNext(T item);

    void onError(Throwable t);

    void onComplete();

    boolean isDisposed();

    void setDisposable(Disposable d);
}
