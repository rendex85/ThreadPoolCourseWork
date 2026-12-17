"""
дисклеймер: реализовано на версии питона 3.11 где еще существует GIL, это не совсем процессорные потоки в плане
параллелизма вычислений но такая реализация решает проблему множественного ожидания одного ресурса
дефолтл значения миллион задач
"""
import argparse
from threading import Lock
from time import perf_counter
from thread_pool import ThreadPool


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--tasks", type=int, default=1_000_000)
    args = parser.parse_args()
    if args.workers <= 0 or args.tasks < 0:
        parser.error("workers > 0 and tasks >= 0 required")

    seen = bytearray(args.tasks)
    check_lock = Lock()

    def mark(index):
        # блокировка тестового массива
        with check_lock:
            seen[index] = min(2, seen[index] + 1)

    with ThreadPool(args.workers) as pool:
        start = perf_counter()
        for index in range(args.tasks):
            pool.submit(mark, index)
        submitted_at = perf_counter()
        pool.wait_completion()
        elapsed = perf_counter() - start
        stats = pool.stats()

    once, missing, repeated = seen.count(1), seen.count(0), seen.count(2)
    print(f"Workers: {stats.workers}")
    print(f"Submitted: {stats.submitted:,}; finished: {stats.finished:,}")
    print(f"Failed: {stats.failed}; pending: {stats.pending}")
    print(f"Exactly once: {once:,}; missing: {missing}; repeated: {repeated}")
    print(f"Submission: {submitted_at - start:.3f}s; total to completion: {elapsed:.3f}s")
    if elapsed:
        print(f"Throughput: {args.tasks / elapsed:,.0f} tasks/s")
    if not (stats.submitted == stats.finished == once == args.tasks
            and stats.failed == stats.pending == missing == repeated == 0):
        raise RuntimeError(f"Verification failed: {stats}")
    print("OK: all tasks executed exactly once; workers joined.")


if __name__ == "__main__":
    main()
