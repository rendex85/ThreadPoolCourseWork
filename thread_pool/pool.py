from collections import deque
from dataclasses import dataclass
from threading import Condition, Lock, Thread
from .future import Future, _worker_context
from .task import Task


@dataclass(frozen=True, slots=True)
class PoolStats:
    workers: int
    submitted: int
    queued: int
    active: int
    waiting: int
    pending: int
    finished: int
    failed: int
    stopping: bool


class ThreadPool:
    def __init__(self, workers: int):
        if type(workers) is not int or workers <= 0:
            raise ValueError("workers должны быть >0")
        self._tasks = deque() # двустороняя очередь тасков
        self._lock = Lock()
        self._has_tasks = Condition(self._lock)
        self._all_done = Condition(self._lock)
        self._token = object()
        self._pending = self._finished = self._failed = self._waiting = 0 # считаем стату тредов
        self._stopping = False
        self._threads = [
            Thread(target=self._worker, name=f"worker-{i + 1}", daemon=False)
            for i in range(workers)
        ] # делаем экземпляры объектов треда + пропихиваем функцию-обработчик, но не стартуем их
        started = []
        try:
            for thread in self._threads:
                thread.start()
                started.append(thread)
        except BaseException:
            with self._has_tasks:
                self._stopping = True
                self._has_tasks.notify_all()
            for thread in started:
                thread.join()
            raise

    def submit(self, func, /, *args, **kwargs) -> Future:
        if not callable(func):
            raise TypeError("task must be callable")
        future = Future(self._token)
        task = Task(func, args, kwargs, future)
        with self._has_tasks:
            if self._stopping:
                raise RuntimeError("pool is shutting down")
            self._tasks.append(task)
            self._pending += 1
            self._has_tasks.notify()
        return future

    def _worker(self):
        _worker_context.token = self._token
        while True:
            with self._has_tasks:
                while not self._tasks and not self._stopping:
                    self._waiting += 1
                    try:
                        self._has_tasks.wait() # сидим в трай/файнали пока ждем задачки
                    finally:
                        self._waiting -= 1
                if self._stopping and not self._tasks:
                    return
                task = self._tasks.popleft()


            task.future._set_running()
            result = error = None
            try:
                result = task.execute()
            except BaseException as exc:
                # одна задача не убивает воркер
                error = exc
            finally:
                # сначала публикуем результат потом отмечаем задачу завершённой
                task.future._complete(result, error)
                with self._all_done:
                    self._pending -= 1
                    self._finished += 1
                    if error is not None:
                        self._failed += 1
                    if self._pending == 0:
                        self._all_done.notify_all()
            # удаляем объекты после окончания работы
            del task, result, error

    def _require_external_thread(self):
        if getattr(_worker_context, "token", None) is self._token:
            raise RuntimeError("worker cannot wait for or shut down its own pool")

    def wait_completion(self):
        """пока пендинг не ноль ждет на локе алл дон для завершения всех задач"""
        self._require_external_thread()
        with self._all_done:
            while self._pending:
                self._all_done.wait()

    def shutdown(self):
        """стопает новые задачи и принуждает завершить старые"""
        self._require_external_thread()
        with self._has_tasks:
            self._stopping = True
            self._has_tasks.notify_all()
        for thread in self._threads:
            thread.join()

    def stats(self) -> PoolStats:
        with self._lock:
            queued = len(self._tasks)
            return PoolStats(
                workers=len(self._threads),
                submitted=self._finished + self._pending,
                queued=queued,
                active=self._pending - queued,
                waiting=self._waiting,
                pending=self._pending,
                finished=self._finished,
                failed=self._failed,
                stopping=self._stopping,
            )

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.shutdown()
