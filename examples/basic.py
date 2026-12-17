from thread_pool import ThreadPool


def divide(a, b):
    return a / b


def main():
    with ThreadPool(2) as pool:
        good = pool.submit(divide, 12, b=3)
        bad = pool.submit(divide, 1, 0)
        print("Result:", good.result(timeout=5))
        try:
            bad.result(timeout=5)
        except ZeroDivisionError as exc:
            print("Task error:", type(exc).__name__)
        pool.wait_completion()
        print(pool.stats())
        print("Pool still works:", pool.submit(sum, [1, 2, 3]).result(timeout=5))


if __name__ == "__main__":
    main()
