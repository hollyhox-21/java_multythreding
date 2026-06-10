package rx;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ErrorHandlingTest {

    @Test
    void exceptionInSourceGoesToOnError() {
        RuntimeException boom = new RuntimeException("boom");
        TestObserver<Integer> to = new TestObserver<>();

        Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            throw boom;
        }).subscribe(to);

        assertEquals(List.of(1), to.values());
        assertEquals(1, to.errors().size());
        assertEquals(boom, to.errors().get(0));
        assertEquals(0, to.completions(), "после onError не должно быть onComplete");
    }

    @Test
    void exceptionInMapperGoesToOnError() {
        TestObserver<Integer> to = new TestObserver<>();

        Observable.range(1, 5)
                .map(x -> {
                    if (x == 3) {
                        throw new IllegalStateException("на тройке плохо");
                    }
                    return x;
                })
                .subscribe(to);

        assertEquals(List.of(1, 2), to.values(), "до ошибки элементы доходят");
        assertEquals(1, to.errors().size());
        assertInstanceOf(IllegalStateException.class, to.errors().get(0));
        assertEquals(0, to.completions());
    }

    @Test
    void exceptionInPredicateGoesToOnError() {
        TestObserver<Integer> to = new TestObserver<>();

        Observable.range(1, 5)
                .filter(x -> {
                    if (x == 2) {
                        throw new IllegalArgumentException("bad predicate");
                    }
                    return true;
                })
                .subscribe(to);

        assertEquals(List.of(1), to.values());
        assertInstanceOf(IllegalArgumentException.class, to.errors().get(0));
    }

    @Test
    void errorFactoryDeliversThrowable() {
        Throwable err = new IllegalStateException("predefined");
        TestObserver<Object> to = new TestObserver<>();

        Observable.error(err).subscribe(to);

        assertTrue(to.values().isEmpty());
        assertEquals(err, to.errors().get(0));
    }

    @Test
    void onErrorIsTerminalNoMoreEvents() {
        TestObserver<Integer> to = new TestObserver<>();

        Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            emitter.onError(new RuntimeException("first"));

            emitter.onNext(2);
            emitter.onComplete();
            emitter.onError(new RuntimeException("second"));
        }).subscribe(to);

        assertEquals(List.of(1), to.values());
        assertEquals(1, to.errors().size(), "ровно одна ошибка");
        assertEquals("first", to.errors().get(0).getMessage());
        assertEquals(0, to.completions());
    }
}
