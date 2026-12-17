"""простой сэмпл того как работает блокировка при лимите пула"""

from threading import current_thread
from time import sleep
from thread_pool import ThreadPool


def work(number):
    print(current_thread().name, "выполняет задачу", number)
    sleep(1)


def wait_idle(pool):
    while pool.stats().waiting != pool.stats().workers:
        sleep(0.01)


def main():
    with ThreadPool(2) as pool:

        wait_idle(pool)
        print("Потоки ожидают:", pool.stats().waiting)

        print("\n Отправляем первую партию задач")

        pool.submit(work, 1)
        pool.submit(work, 2)

        pool.wait_completion()
        wait_idle(pool)

        print("Потоки снова ожидают:", pool.stats().waiting)

        print("\n Отправляем вторую партию задач")

        pool.submit(work, 3)
        pool.submit(work, 4)

        pool.wait_completion()
        wait_idle(pool)

        print("Потоки снова ожидают:", pool.stats().waiting)

    print("Пул завершил работу")


if __name__ == "__main__":
    main()