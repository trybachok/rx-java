package com.example.rxlib;

/**
 * Интерфейс управления потоками выполнения.
 */
public interface Scheduler {
    /**
     * Выполняет задачу.
     * @param task задача для выполнения.
     */
    void execute(Runnable task);

    /**
     * Останавливает Scheduler и освобождает ресурсы.
     */
    void shutdown();
}
