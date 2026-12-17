from enum import Enum
from threading import Condition, Lock, local

_worker_context = local()  # каждый поток видит собственный токен


class TaskState(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    FINISHED = "finished"
    FAILED = "failed"


class Future:
    """результат выполнения задачи"""

    def __init__(self, owner_token):
        self._owner_token = owner_token
        self._condition = Condition(Lock())
        self._state = TaskState.PENDING
        self._result = None
        self._error = None

    @property
    def state(self):
        with self._condition:
            return self._state

    def _done(self):
        return self._state in (TaskState.FINISHED, TaskState.FAILED)

    def done(self):
        with self._condition:
            return self._done()

    def _set_running(self):
        with self._condition:
            self._state = TaskState.RUNNING

    def _complete(self, result, error):
        with self._condition:
            self._result = result
            self._error = error
            self._state = TaskState.FAILED if error is not None else TaskState.FINISHED
            self._condition.notify_all()

    def _wait(self, timeout):
        # Запрещаем ожидание незавершённой задачи того же пула из Worker.
        if not self._done() and getattr(_worker_context, "token", None) is self._owner_token:
            raise RuntimeError("worker cannot wait for an unfinished future of its own pool")
        if not self._condition.wait_for(self._done, timeout):
            raise TimeoutError("task has not completed")

    def result(self, timeout=None):
        with self._condition:
            self._wait(timeout)
            result, error = self._result, self._error
        # Не бросаем пользовательское исключение под блокировкой.
        if error is not None:
            raise error
        return result

    def exception(self, timeout=None):
        with self._condition:
            self._wait(timeout)
            return self._error
