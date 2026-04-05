package com.example.rxlib;

/**
 * Интерфейс для настройки подписки в Observable.create().
 * @param <T> тип элементов.
 */
@FunctionalInterface
public interface ObservableOnSubscribe<T> {
    /**
     * Вызывается при каждой подписке.
     * @param emitter объект для управления потоком.
     */
    void subscribe(Emitter<T> emitter);
}
