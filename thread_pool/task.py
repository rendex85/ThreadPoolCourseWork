"""Единица работы: функция, её аргументы и связанный Future."""
from dataclasses import dataclass
from typing import Callable
from .future import Future


@dataclass(slots=True)
class Task:
    func: Callable
    args: tuple
    kwargs: dict
    future: Future

    def execute(self):
        return self.func(*self.args, **self.kwargs)
