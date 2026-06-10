package rx;

public final class Schedulers {

    private Schedulers() {
    }

    private static final class Holder {
        static final Scheduler IO = new IOThreadScheduler();
        static final Scheduler COMPUTATION = new ComputationScheduler();
        static final Scheduler SINGLE = new SingleThreadScheduler();
    }

    public static Scheduler io() {
        return Holder.IO;
    }

    public static Scheduler computation() {
        return Holder.COMPUTATION;
    }

    public static Scheduler single() {
        return Holder.SINGLE;
    }
}
