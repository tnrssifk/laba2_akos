#!/usr/bin/env python3
"""server.py - сервер ping/pong через один общий файл (n2 на диаграмме).

Состояния:
    1   ждёт запрос
    21  обработка запроса   (2.1 на диаграмме)
    22  ошибка              (2.2 на диаграмме)
    3   отправка ответа

Переходы:
    1 -> 21 -> 3 -> 1
    1 -> 22 -> 1
"""

import ipc_common as ipc


def main():
    print("ping/pong сервер")
    path = ipc.ask("файл [shared.dat]: ", "shared.dat")

    open(path, "a").close()          # создаём файл, если его нет
    ipc.open_lock(path)

    # сервер может быть только один
    if not ipc.lock_server(path):
        print("ошибка: сервер для этого файла уже запущен")
        ipc.close_lock()
        return

    rf = ipc.open_rw(path)           # дескриптор для чтения и стирания
    # раз мы единственный сервер, все старые записи серверов - от упавших
    for off in ipc.list_servers(rf):
        ipc.clear_block(rf, off)

    af = ipc.open_append(path)       # дескриптор для дозаписи в конец
    my_id = ipc.register(af, ipc.ROLE_SERVER)
    print(f"сервер зарегистрирован, id={my_id} (слот {ipc.slot(my_id)})")
    print("жду запросы (Ctrl+C - выход)\n")

    state = 1
    ping_off = -1      # где лежит найденный ping
    sender = 0         # id клиента
    msg_id = 0         # номер сообщения
    bad_off = -1       # где лежит битая запись
    error = ""

    try:
        while True:
            try:
                if state == 1:
                    # ищем ping для себя и заодно битые записи
                    found = False
                    bad_off = -1
                    for off, rtype, ok, body in ipc.read_records(rf):
                        if rtype == ipc.T_PING and ok:
                            if ipc.body_u64(body, 0) != my_id:
                                continue      # ping для другого сервера
                            ping_off = off
                            sender = ipc.body_u64(body, 8)
                            msg_id = ipc.body_u64(body, 16)
                            found = True
                            break
                        elif not ok:
                            bad_off = off

                    if found:
                        state = 21
                    elif bad_off >= 0:
                        error = f"битая запись по смещению {bad_off}"
                        state = 22
                    else:
                        ipc.pause(ipc.POLL_MS)

                elif state == 21:
                    print(f"получен ping #{msg_id} от слота {ipc.slot(sender)}")
                    # запрос обработан - стираем его, чтобы не ответить дважды
                    ipc.clear_block(rf, ping_off)
                    state = 3

                elif state == 22:
                    print("ошибка:", error)
                    if bad_off >= 0:
                        ipc.clear_block(rf, bad_off)   # убираем мусор
                        bad_off = -1
                    ipc.pause(ipc.POLL_MS)
                    state = 1

                elif state == 3:
                    ipc.append_rec(af, ipc.pack_record(
                        ipc.T_PONG, ipc.pong_body(msg_id, sender)))
                    print(f"отправлен pong на #{msg_id}")
                    state = 1

            except OSError as e:
                # любая ошибка ввода-вывода - это тоже состояние 22
                error = f"ошибка файла: {e}"
                state = 22

    except (KeyboardInterrupt, EOFError):
        print("\nостанавливаюсь")
    finally:
        ipc.clear_block(rf, my_id)   # снимаем свою регистрацию
        af.close()
        rf.close()
        ipc.unlock_server()
        ipc.close_lock()
        print("пока")


main()
