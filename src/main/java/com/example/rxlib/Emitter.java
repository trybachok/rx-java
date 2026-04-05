package com.example.rxlib;

/**
 * Интерфейс для передачи элементов в поток.
 * @param <T> тип элементов.
 */
public interface Emitter<T> {
    void onNext(T item);
    void onError(Throwable t);
    void onComplete();
}
