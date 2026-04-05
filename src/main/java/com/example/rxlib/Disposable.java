package com.example.rxlib;

/**
 * Позволяет отменять подписку.
 */
public interface Disposable {
    /**
     * Отменяет подписку.
     */
    void dispose();

    /**
     * Проверяет, была ли подписка отменена.
     * @return true, если подписка отменена.
     */
    boolean isDisposed();
}
