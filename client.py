#!/usr/bin/env python3
"""client.py - клиент ping/pong через один общий файл (n1 на диаграмме).

Состояния:
    1  создание запроса (выбор сервера)
    2  отправка запроса
    3  чтение ответа
    4  обработка ошибки

Переходы:
    1 -> 2 -> 3 -> 1
    3 -> 4 -> 1
"""

import time
import ipc_common as ipc


def main():
    print("ping/pong клиент")
    path = ipc.ask("файл [shared.dat]: ", "shared.dat")

    open(path, "a").close()          # создаём файл, если его нет
    ipc.open_lock(path)
    af = ipc.open_append(path)       # дескриптор для дозаписи в конец
    my_id = ipc.register(af, ipc.ROLE_CLIENT)
    rf = ipc.open_rw(path)           # дескриптор для чтения и стирания
    print(f"клиент зарегистрирован, id={my_id} (слот {ipc.slot(my_id)})")

    state = 1
    target = 0         # смещение выбранного сервера
    msg_id = 0
    count = 0          # сколько ping отправили
    sent_time = 0      # когда отправили (для таймаута)
    send_error = ""    # ошибка отправки, если была
    error = ""

    try:
        while True:
            if state == 1:
                # создаём запрос: выбираем сервер
                servers = ipc.list_servers(rf)
                if not servers:
                    print("\nсерверов нет")
                    answer = ipc.ask("Enter - обновить, q - выход: ")
                    if answer.lower() == "q":
                        break
                    continue

                print("\nдоступные серверы:")
                for i, off in enumerate(servers, 1):
                    print(f"  {i}) слот {ipc.slot(off)} (смещение {off})")
                answer = ipc.ask("номер сервера (Enter - обновить, q - выход): ")
                if answer.lower() == "q":
                    break
                if answer == "":
                    continue         # просто обновляем список
                try:
                    number = int(answer)
                except ValueError:
                    number = 0       # не число - считаем неверным выбором
                if not 1 <= number <= len(servers):
                    print(f"введите число от 1 до {len(servers)}")
                    continue

                target = servers[number - 1]
                count += 1
                msg_id = count       # id клиента уникален, поэтому хватит счётчика
                state = 2

            elif state == 2:
                # отправляем ping
                send_error = ""
                try:
                    ipc.append_rec(af, ipc.pack_record(
                        ipc.T_PING, ipc.ping_body(target, my_id, msg_id)))
                    sent_time = time.time()
                    print(f"-> отправлен ping #{msg_id} на слот {ipc.slot(target)}")
                except OSError as e:
                    send_error = f"не удалось записать: {e}"
                state = 3

            elif state == 3:
                # читаем ответ
                if send_error:
                    error = send_error
                    state = 4
                    continue
                try:
                    off = ipc.find_pong(rf, my_id, msg_id)
                    if off is not None:
                        print(f"<- получен pong от слота {ipc.slot(target)}")
                        ipc.clear_block(rf, off)   # ответ прочитан - стираем
                        state = 1
                    elif time.time() - sent_time > ipc.TIMEOUT_SEC:
                        error = f"нет ответа за {ipc.TIMEOUT_SEC} сек (сервер не отвечает?)"
                        state = 4
                    else:
                        ipc.pause(ipc.POLL_MS)
                except OSError as e:
                    error = f"не удалось прочитать: {e}"
                    state = 4

            elif state == 4:
                # обработка ошибки: сообщаем и возвращаемся в начало
                print("ошибка:", error)
                state = 1

    except (KeyboardInterrupt, EOFError):
        print("\nвыход")
    finally:
        ipc.clear_block(rf, my_id)   # снимаем свою регистрацию
        af.close()
        rf.close()
        ipc.close_lock()
        print("пока")


main()
