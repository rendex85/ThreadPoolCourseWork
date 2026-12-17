# Python Thread Pool

 Пул потоков с фиксированным числом Worker, очередью `deque`, `Lock` и двумя `Condition`.

## Запуск из корня проекта

```bash
python main.py                                  # миллион задач; 4 потока
python main.py --workers 8 --tasks 1000000      # миллион задач; 8 потоков

## API

```

```python
from thread_pool import ThreadPool

with ThreadPool(4) as pool:
    future = pool.submit(pow, 2, 10)
    print(future.result(timeout=5))  # 1024
    pool.wait_completion()
    print(pool.stats())
```

- `submit(func, *args, **kwargs)` принимает задачу и возвращает собственный фьючер класса `Future`
-  класс `Future` дает посмотреть состояние и результат отдельной задачи. Таймаут не отменяет задачу; её исключение передаётся через `result()`
- `wait_completion()` ждет завершения всех задач
- `shutdown()` ставит запрет на новые задачи, выполняет принятые и делает join всех потоков
- `stats()` возвращает снимок счётчиков
