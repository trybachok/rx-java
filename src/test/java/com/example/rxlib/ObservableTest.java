package com.example.rxlib;

import com.example.rxlib.schedulers.Schedulers;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

public class ObservableTest {

    @AfterAll
    public static void tearDown() {
        Schedulers.shutdown();
    }

    @Test
    public void testBasicCreateAndSubscribe() {
        System.out.println();
        System.out.println("==================================================");
        System.out.println("Запуск теста: testBasicCreateAndSubscribe");
        System.out.println("Логика: Создание Observable через create и подписка через Observer. Передача 1, 2, 3 и завершение.");
        List<Integer> results = new ArrayList<>();
        AtomicBoolean completed = new AtomicBoolean(false);

        Observable<Integer> observable = Observable.create(emitter -> {
            emitter.onNext(1);
            emitter.onNext(2);
            emitter.onNext(3);
            emitter.onComplete();
        });

        observable.subscribe(new Observer<Integer>() {
            @Override public void onSubscribe(Disposable d) {}
            @Override public void onNext(Integer item) { results.add(item); }
            @Override public void onError(Throwable t) { fail(t); }
            @Override public void onComplete() { completed.set(true); }
        });

        System.out.println("Проверка: Список результатов должен содержать [1, 2, 3], и статус завершения должен быть true.");
        assertEquals(Arrays.asList(1, 2, 3), results);
        assertTrue(completed.get());
        System.out.println("==================================================");
        System.out.println();
    }

    @Test
    public void testMapAndFilter() {
        System.out.println();
        System.out.println("==================================================");
        System.out.println("Запуск теста: testMapAndFilter");
        System.out.println("Логика: Применение операторов filter (только четные) и map (преобразование в строку) к потоку [1, 2, 3, 4].");
        List<String> results = new ArrayList<>();

        Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            emitter.onNext(2);
            emitter.onNext(3);
            emitter.onNext(4);
            emitter.onComplete();
        })
        .filter(i -> i % 2 == 0)
        .map(i -> "Item: " + i)
        .subscribe(results::add);

        System.out.println("Проверка: Результат должен содержать только четные числа, преобразованные в строки: [Item: 2, Item: 4].");
        assertEquals(Arrays.asList("Item: 2", "Item: 4"), results);
        System.out.println("==================================================");
        System.out.println();
    }

    @Test
    public void testFlatMap() {
        System.out.println();
        System.out.println("==================================================");
        System.out.println("Запуск теста: testFlatMap");
        System.out.println("Логика: Преобразование элементов 10 и 20 во вложенные Observable, каждый из которых выдает i+1 и i+2.");
        List<Integer> results = new ArrayList<>();

        Observable.<Integer>create(emitter -> {
            emitter.onNext(10);
            emitter.onNext(20);
            emitter.onComplete();
        })
        .flatMap(i -> Observable.<Integer>create(inner -> {
            inner.onNext(i + 1);
            inner.onNext(i + 2);
            inner.onComplete();
        }))
        .subscribe(results::add);

        System.out.println("Проверка: Все элементы из вложенных Observable должны быть объединены в один плоский список: [11, 12, 21, 22].");
        assertEquals(Arrays.asList(11, 12, 21, 22), results);
        System.out.println("==================================================");
        System.out.println();
    }

    @Test
    public void testErrorHandling() {
        System.out.println();
        System.out.println("==================================================");
        System.out.println("Запуск теста: testErrorHandling");
        System.out.println("Логика: Имитация ошибки в потоке через emitter.onError().");
        AtomicReference<Throwable> errorRef = new AtomicReference<>();
        RuntimeException exception = new RuntimeException("Test error");

        Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            emitter.onError(exception);
        }).subscribe(
                item -> {},
                errorRef::set
        );

        System.out.println("Проверка: Пойманная ошибка должна совпадать с выброшенным исключением.");
        assertEquals(exception, errorRef.get());
        System.out.println("==================================================");
        System.out.println();
    }

    @Test
    public void testSubscribeOn() throws InterruptedException {
        System.out.println();
        System.out.println("==================================================");
        System.out.println("Запуск теста: testSubscribeOn");
        System.out.println("Логика: Использование Schedulers.io() для выполнения кода подписки (генерации данных) в фоновом потоке.");
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<String> threadName = new AtomicReference<>();

        Observable.<Integer>create(emitter -> {
            threadName.set(Thread.currentThread().getName());
            emitter.onNext(1);
            emitter.onComplete();
        })
        .subscribeOn(Schedulers.io())
        .subscribe(item -> latch.countDown());

        System.out.println("Проверка: Код подписки должен выполниться в пуле потоков (thread name contains 'pool').");
        assertTrue(latch.await(2, TimeUnit.SECONDS));
        assertNotNull(threadName.get());
        assertTrue(threadName.get().contains("pool")); // JUnit threads don't usually contain "pool"
        System.out.println("==================================================");
        System.out.println();
    }

    @Test
    public void testObserveOn() throws InterruptedException {
        System.out.println();
        System.out.println("==================================================");
        System.out.println("Запуск теста: testObserveOn");
        System.out.println("Логика: Использование Schedulers.single() для обработки полученных данных в отдельном фоновом потоке.");
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<String> observerThreadName = new AtomicReference<>();

        Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            emitter.onComplete();
        })
        .observeOn(Schedulers.single())
        .subscribe(item -> {
            observerThreadName.set(Thread.currentThread().getName());
            latch.countDown();
        });

        System.out.println("Проверка: Обработка (onNext) должна выполниться в фоновом потоке (thread name contains 'pool' or 'Thread').");
        assertTrue(latch.await(2, TimeUnit.SECONDS));
        assertNotNull(observerThreadName.get());
        assertTrue(observerThreadName.get().contains("pool") || observerThreadName.get().contains("Thread"));
        System.out.println("==================================================");
        System.out.println();
    }

    @Test
    public void testDisposable() throws InterruptedException {
        System.out.println();
        System.out.println("==================================================");
        System.out.println("Запуск теста: testDisposable");
        System.out.println("Логика: Отмена подписки во время выполнения. Источник делает паузу между onNext(1) и onNext(2).");
        CountDownLatch subscribedLatch = new CountDownLatch(1);
        
        Observable<Integer> observable = Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            subscribedLatch.countDown();
            try {
                Thread.sleep(200);
            } catch (InterruptedException e) {}
            emitter.onNext(2);
            emitter.onComplete();
        });

        List<Integer> results = new ArrayList<>();
        Disposable disposable = observable.subscribeOn(Schedulers.io()).subscribe(results::add);
        
        assertTrue(subscribedLatch.await(2, TimeUnit.SECONDS));
        disposable.dispose();
        System.out.println("Вызван dispose().");
        
        Thread.sleep(300);
        
        System.out.println("Проверка: После dispose() новые элементы не должны попадать к подписчику. В списке должен быть только 1 элемент.");
        assertEquals(1, results.size(), "Should have only 1 item because it was disposed");
        System.out.println("==================================================");
        System.out.println();
    }
}
