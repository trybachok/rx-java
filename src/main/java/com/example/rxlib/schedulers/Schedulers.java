package com.example.rxlib.schedulers;

import com.example.rxlib.Scheduler;

/**
 * Статический доступ к стандартным планировщикам.
 */
public final class Schedulers {
    private static final Scheduler IO = new IOThreadScheduler();
    private static final Scheduler COMPUTATION = new ComputationScheduler();
    private static final Scheduler SINGLE = new SingleThreadScheduler();

    private Schedulers() {
        throw new AssertionError("Utility class");
    }

    public static Scheduler io() {
        return IO;
    }

    public static Scheduler computation() {
        return COMPUTATION;
    }

    public static Scheduler single() {
        return SINGLE;
    }

    /**
     * Полезно для тестов, чтобы завершить все потоки.
     */
    public static void shutdown() {
        IO.shutdown();
        COMPUTATION.shutdown();
        SINGLE.shutdown();
    }
}
