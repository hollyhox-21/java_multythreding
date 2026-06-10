package rx;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OperatorsTest {

    @Test
    void mapTransformsEachItem() {
        TestObserver<Integer> to = new TestObserver<>();
        Observable.range(1, 5)
                .map(x -> x * 10)
                .subscribe(to);

        assertEquals(List.of(10, 20, 30, 40, 50), to.values());
        assertEquals(1, to.completions());
    }

    @Test
    void mapCanChangeType() {
        TestObserver<String> to = new TestObserver<>();
        Observable.just(1, 2, 3)
                .map(x -> "n" + x)
                .subscribe(to);

        assertEquals(List.of("n1", "n2", "n3"), to.values());
    }

    @Test
    void filterKeepsMatchingItems() {
        TestObserver<Integer> to = new TestObserver<>();
        Observable.range(1, 10)
                .filter(x -> x % 2 == 0)
                .subscribe(to);

        assertEquals(List.of(2, 4, 6, 8, 10), to.values());
        assertEquals(1, to.completions());
    }

    @Test
    void mapAndFilterCompose() {
        TestObserver<Integer> to = new TestObserver<>();
        Observable.range(1, 6)
                .map(x -> x * x)
                .filter(x -> x > 10)
                .subscribe(to);

        assertEquals(List.of(16, 25, 36), to.values());
    }

    @Test
    void flatMapMergesInnerObservables() {
        TestObserver<Integer> to = new TestObserver<>();
        Observable.just(1, 2, 3)
                .flatMap(x -> Observable.range(x * 10, 2))
                .subscribe(to);

        assertEquals(List.of(10, 11, 20, 21, 30, 31), to.values());
        assertEquals(1, to.completions());
    }

    @Test
    void flatMapCompletesOnlyAfterAllInnersComplete() {
        TestObserver<String> to = new TestObserver<>();
        Observable.just("a", "b")
                .flatMap(s -> Observable.just(s + "1", s + "2"))
                .subscribe(to);

        assertEquals(List.of("a1", "a2", "b1", "b2"), to.values());
        assertEquals(1, to.completions());
    }

    @Test
    void flatMapWithEmptyInnerProducesNothingButCompletes() {
        TestObserver<Integer> to = new TestObserver<>();
        Observable.just(1, 2)
                .flatMap(x -> Observable.<Integer>empty())
                .subscribe(to);

        assertTrue(to.values().isEmpty());
        assertEquals(1, to.completions());
    }
}
