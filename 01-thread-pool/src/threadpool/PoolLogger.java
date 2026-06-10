package threadpool;

import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

public final class PoolLogger {

    private static final DateTimeFormatter TS = DateTimeFormatter.ofPattern("HH:mm:ss.SSS");

    private static volatile boolean enabled = true;

    private static final List<Consumer<String>> listeners = new CopyOnWriteArrayList<>();

    private PoolLogger() {
    }

    public static void addListener(Consumer<String> listener) {
        listeners.add(listener);
    }

    public static void removeListener(Consumer<String> listener) {
        listeners.remove(listener);
    }

    public static void setEnabled(boolean value) {
        enabled = value;
    }

    public static boolean isEnabled() {
        return enabled;
    }

    public static void info(String fmt, Object... args) {
        log("INFO", fmt, args);
    }

    public static void warn(String fmt, Object... args) {
        log("WARN", fmt, args);
    }

    public static void error(String fmt, Object... args) {
        log("ERROR", fmt, args);
    }

    private static void log(String level, String fmt, Object... args) {
        if (!enabled) {
            return;
        }
        String msg = (args.length == 0) ? fmt : String.format(fmt, args);
        String line = LocalTime.now().format(TS)
                + " [" + pad(level) + "] [" + Thread.currentThread().getName() + "] " + msg;

        System.out.println(line);

        for (Consumer<String> l : listeners) {
            try {
                l.accept(line);
            } catch (RuntimeException ignored) {

            }
        }
    }

    private static String pad(String level) {

        return level.length() >= 5 ? level : level + " ".repeat(5 - level.length());
    }
}
