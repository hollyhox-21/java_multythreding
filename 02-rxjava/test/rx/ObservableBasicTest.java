package rx;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ObservableBasicTest {

    @Test
    void createEmitsItemsThenCompletes() {
        Observable<String> source = Observable.create(emitter -> {
            emitter.onNext("a");
            emitter.onNext("b");
            emitter.onNext("c");
            emitter.onComplete();
        });

        TestObserver<String> to = new TestObserver<>();
        source.subscribe(to);

        assertEquals(List.of("a", "b", "c"), to.values());
        assertEquals(1, to.completions());
        assertTrue(to.errors().isEmpty());
    }

    @Test
    void justEmitsAllArguments() {
        TestObserver<Integer> to = new TestObserver<>();
        Observable.just(1, 2, 3).subscribe(to);

        assertEquals(List.of(1, 2, 3), to.values());
        assertEquals(1, to.completions());
    }

    @Test
    void rangeProducesSequentialIntegers() {
        TestObserver<Integer> to = new TestObserver<>();
        Observable.range(5, 4).subscribe(to);

        assertEquals(List.of(5, 6, 7, 8), to.values());
        assertEquals(1, to.completions());
    }

    @Test
    void emptyCompletesWithoutValues() {
        TestObserver<Object> to = new TestObserver<>();
        Observable.empty().subscribe(to);

        assertTrue(to.values().isEmpty());
        assertEquals(1, to.completions());
        assertTrue(to.errors().isEmpty());
    }

    @Test
    void lambdaSubscribeReceivesItems() {
        StringBuilder sb = new StringBuilder();
        Observable.just("x", "y").subscribe(sb::append);
        assertEquals("xy", sb.toString());
    }

    @Test
    void coldObservableRunsForEachSubscriber() {
        int[] subscribeCount = {0};
        Observable<Integer> source = Observable.create(emitter -> {
            subscribeCount[0]++;
            emitter.onNext(subscribeCount[0]);
            emitter.onComplete();
        });

        TestObserver<Integer> a = new TestObserver<>();
        TestObserver<Integer> b = new TestObserver<>();
        source.subscribe(a);
        source.subscribe(b);

        assertEquals(2, subscribeCount[0], "источник должен запускаться на каждую подписку");
        assertEquals(List.of(1), a.values());
        assertEquals(List.of(2), b.values());
    }
}
