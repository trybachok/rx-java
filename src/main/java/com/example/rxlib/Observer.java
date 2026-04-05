package com.example.rxlib;

/**
 * Получает элементы потока.
 * @param <T> тип элементов.
 */
public interface Observer<T> {
    /**
     * Вызывается при подписке на поток.
     * @param d объект для отмены подписки.
     */
    void onSubscribe(Disposable d);

    /**
     * Вызывается, когда поток генерирует новый элемент.
     * @param item элемент.
     */
    void onNext(T item);

    /**
     * Обрабатывает ошибки.
     * @param t исключение.
     */
    void onError(Throwable t);

    /**
     * Вызывается при успешном завершении потока.
     */
    void onComplete();
}
