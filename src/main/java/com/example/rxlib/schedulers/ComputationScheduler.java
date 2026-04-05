package com.example.rxlib.schedulers;

import com.example.rxlib.Scheduler;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Аналог Schedulers.computation(), использующий FixedThreadPool.
 */
public class ComputationScheduler implements Scheduler {
    private final ExecutorService executor = Executors.newFixedThreadPool(
            Runtime.getRuntime().availableProcessors()
    );

    @Override
    public void execute(Runnable task) {
        executor.execute(task);
    }

    @Override
    public void shutdown() {
        executor.shutdown();
    }
}
