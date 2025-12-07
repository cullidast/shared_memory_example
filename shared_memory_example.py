from multiprocessing import Process, Event, shared_memory


def producer(buf, event):
    message = "GG VP отправил"
    encoded = message.encode("utf-8")
    buf[:len(encoded)] = encoded 
    event.set()

def consumer(buf, event, length):
    event.wait()
    data = bytes(buf[:length])
    message = data.rstrip(b'\x00').decode("utf-8")
    print("ggg vp получил")


if __name__ == "__main__":
    # Размер буфера в байтах
    buf_size = 1024

    # Создаем общую память
    shm = shared_memory.SharedMemory(create=True, size=buf_size)
    buf = shm.buf  # интерфейс к памяти

    # Создаем Event для синхронизации
    event = Event()

    # Создаем процессы
    p_prod = Process(target=producer, args=(buf, event))
    p_cons = Process(target=consumer, args=(buf, event, buf_size))

    # Запускаем процессы
    p_prod.start()
    p_cons.start()

    # Ждем завершения
    p_prod.join()
    p_cons.join()

    # Освобождаем память
    shm.close()
    shm.unlink()