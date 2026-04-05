package com.example.rxlib;

import java.util.function.Function;
import java.util.function.Predicate;

/**
 * Базовый класс для реактивных потоков.
 * @param <T> тип элементов.
 */
public abstract class Observable<T> {

    /**
     * Переключает выполнение подписки на указанный Scheduler.
     * @param scheduler планировщик для подписки.
     * @return новый Observable.
     */
    public final Observable<T> subscribeOn(Scheduler scheduler) {
        return new Observable<T>() {
            @Override
            public Disposable subscribe(Observer<? super T> observer) {
                ProxyDisposable pd = new ProxyDisposable();
                observer.onSubscribe(pd);
                scheduler.execute(() -> {
                    if (!pd.isDisposed()) {
                        Observable.this.subscribe(new Observer<T>() {
                            @Override
                            public void onSubscribe(Disposable d) {
                                pd.setActual(d);
                            }

                            @Override
                            public void onNext(T item) {
                                observer.onNext(item);
                            }

                            @Override
                            public void onError(Throwable t) {
                                observer.onError(t);
                            }

                            @Override
                            public void onComplete() {
                                observer.onComplete();
                            }
                        });
                    }
                });
                return pd;
            }
        };
    }

    /**
     * Переключает выполнение обработки элементов на указанный Scheduler.
     * @param scheduler планировщик для обработки.
     * @return новый Observable.
     */
    public final Observable<T> observeOn(Scheduler scheduler) {
        return new Observable<T>() {
            @Override
            public Disposable subscribe(Observer<? super T> observer) {
                return Observable.this.subscribe(new Observer<T>() {
                    @Override
                    public void onSubscribe(Disposable d) {
                        observer.onSubscribe(d);
                    }

                    @Override
                    public void onNext(T item) {
                        scheduler.execute(() -> observer.onNext(item));
                    }

                    @Override
                    public void onError(Throwable t) {
                        scheduler.execute(() -> observer.onError(t));
                    }

                    @Override
                    public void onComplete() {
                        scheduler.execute(observer::onComplete);
                    }
                });
            }
        };
    }

    /**
     * Основной метод подписки.
     * @param observer наблюдатель.
     * @return объект для отмены подписки.
     */
    public abstract Disposable subscribe(Observer<? super T> observer);

    /**
     * Подписка с использованием лямбда-выражений.
     * @param onNext обработка элементов.
     * @return объект для отмены подписки.
     */
    public final Disposable subscribe(java.util.function.Consumer<? super T> onNext) {
        return subscribe(new Observer<T>() {
            @Override
            public void onSubscribe(Disposable d) {}

            @Override
            public void onNext(T item) {
                onNext.accept(item);
            }

            @Override
            public void onError(Throwable t) {
                t.printStackTrace();
            }

            @Override
            public void onComplete() {
            }
        });
    }

    /**
     * Подписка с обработкой элементов и ошибок.
     * @param onNext обработка элементов.
     * @param onError обработка ошибок.
     * @return объект для отмены подписки.
     */
    public final Disposable subscribe(java.util.function.Consumer<? super T> onNext, 
                                     java.util.function.Consumer<Throwable> onError) {
        return subscribe(new Observer<T>() {
            @Override
            public void onSubscribe(Disposable d) {}

            @Override
            public void onNext(T item) {
                onNext.accept(item);
            }

            @Override
            public void onError(Throwable t) {
                onError.accept(t);
            }

            @Override
            public void onComplete() {
            }
        });
    }

    /**
     * Преобразует каждый элемент потока в новый элемент.
     * @param mapper функция преобразования.
     * @return новый Observable.
     */
    public final <R> Observable<R> map(Function<? super T, ? extends R> mapper) {
        return new Observable<R>() {
            @Override
            public Disposable subscribe(Observer<? super R> observer) {
                return Observable.this.subscribe(new Observer<T>() {
                    @Override
                    public void onSubscribe(Disposable d) {
                        observer.onSubscribe(d);
                    }

                    @Override
                    public void onNext(T item) {
                        try {
                            observer.onNext(mapper.apply(item));
                        } catch (Throwable t) {
                            observer.onError(t);
                        }
                    }

                    @Override
                    public void onError(Throwable t) {
                        observer.onError(t);
                    }

                    @Override
                    public void onComplete() {
                        observer.onComplete();
                    }
                });
            }
        };
    }

    /**
     * Фильтрует элементы потока.
     * @param predicate условие фильтрации.
     * @return новый Observable.
     */
    public final Observable<T> filter(Predicate<? super T> predicate) {
        return new Observable<T>() {
            @Override
            public Disposable subscribe(Observer<? super T> observer) {
                return Observable.this.subscribe(new Observer<T>() {
                    @Override
                    public void onSubscribe(Disposable d) {
                        observer.onSubscribe(d);
                    }

                    @Override
                    public void onNext(T item) {
                        try {
                            if (predicate.test(item)) {
                                observer.onNext(item);
                            }
                        } catch (Throwable t) {
                            observer.onError(t);
                        }
                    }

                    @Override
                    public void onError(Throwable t) {
                        observer.onError(t);
                    }

                    @Override
                    public void onComplete() {
                        observer.onComplete();
                    }
                });
            }
        };
    }

    /**
     * Преобразует каждый элемент в новый Observable и объединяет их в один поток.
     * @param mapper функция преобразования.
     * @return новый Observable.
     */
    public final <R> Observable<R> flatMap(Function<? super T, ? extends Observable<? extends R>> mapper) {
        return new Observable<R>() {
            @Override
            public Disposable subscribe(Observer<? super R> observer) {
                return Observable.this.subscribe(new Observer<T>() {
                    @Override
                    public void onSubscribe(Disposable d) {
                        observer.onSubscribe(d);
                    }

                    @Override
                    public void onNext(T item) {
                        try {
                            Observable<? extends R> innerObservable = mapper.apply(item);
                            innerObservable.subscribe(new Observer<R>() {
                                @Override
                                public void onSubscribe(Disposable d) {
                                    // Для упрощения мы не отменяем внутренние подписки
                                    // при отмене внешней. В реальном RxJava это делается
                                    // через CompositeDisposable.
                                }

                                @Override
                                public void onNext(R innerItem) {
                                    observer.onNext(innerItem);
                                }

                                @Override
                                public void onError(Throwable t) {
                                    observer.onError(t);
                                }

                                @Override
                                public void onComplete() {
                                }
                            });
                        } catch (Throwable t) {
                            observer.onError(t);
                        }
                    }

                    @Override
                    public void onError(Throwable t) {
                        observer.onError(t);
                    }

                    @Override
                    public void onComplete() {
                        observer.onComplete();
                    }
                });
            }
        };
    }

    /**
     * Создаёт Observable с использованием функционального интерфейса.
     * @param source интерфейс подписки.
     * @return новый Observable.
     */
    public static <T> Observable<T> create(ObservableOnSubscribe<T> source) {
        return new Observable<T>() {
            @Override
            public Disposable subscribe(Observer<? super T> observer) {
                EmitterProxy<T> emitter = new EmitterProxy<>(observer);
                observer.onSubscribe(emitter);
                try {
                    source.subscribe(emitter);
                } catch (Throwable t) {
                    emitter.onError(t);
                }
                return emitter;
            }
        };
    }

    /**
     * Прокси для Disposable, используемый при асинхронной подписке.
     */
    private static class ProxyDisposable implements Disposable {
        private Disposable actual;
        private volatile boolean disposed = false;

        public synchronized void setActual(Disposable actual) {
            this.actual = actual;
            if (disposed && actual != null) {
                actual.dispose();
            }
        }

        @Override
        public synchronized void dispose() {
            disposed = true;
            if (actual != null) {
                actual.dispose();
            }
        }

        @Override
        public boolean isDisposed() {
            return disposed;
        }
    }

    /**
     * Класс для управления жизненным циклом подписки и передачи данных.
     */
    private static class EmitterProxy<T> implements Emitter<T>, Disposable {
        private final Observer<? super T> actual;
        private volatile boolean disposed = false;

        public EmitterProxy(Observer<? super T> actual) {
            this.actual = actual;
        }

        @Override
        public void onNext(T item) {
            if (!disposed) {
                actual.onNext(item);
            }
        }

        @Override
        public void onError(Throwable t) {
            if (!disposed) {
                disposed = true;
                actual.onError(t);
            }
        }

        @Override
        public void onComplete() {
            if (!disposed) {
                disposed = true;
                actual.onComplete();
            }
        }

        @Override
        public void dispose() {
            disposed = true;
        }

        @Override
        public boolean isDisposed() {
            return disposed;
        }
    }
}
