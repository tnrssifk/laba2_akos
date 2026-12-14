import ipc_common as ipc


def main():
    print("ping/pong сервер")
    path = ipc.ask("файл [shared.dat]: ", "shared.dat")

    open(path, "a").close()
    ipc.open_lock(path)

    if not ipc.lock_server(path):
        print("ошибка: сервер для этого файла уже запущен")
        ipc.close_lock()
        return

    rf = ipc.open_rw(path)
    for off in ipc.list_servers(rf):
        ipc.clear_block(rf, off)

    af = ipc.open_append(path)
    my_id = ipc.register(af, ipc.ROLE_SERVER)
    print(f"сервер зарегистрирован, id={my_id} (слот {ipc.slot(my_id)})")
    print("жду запросы (Ctrl+C - выход)\n")

    state = 1
    ping_off = -1
    sender = 0
    msg_id = 0
    bad_off = -1
    error = ""

    try:
        while True:
            try:
                if state == 1:
                    found = False
                    bad_off = -1
                    for off, rtype, ok, body in ipc.read_records(rf):
                        if rtype == ipc.T_PING and ok:
                            if ipc.body_u64(body, 0) != my_id:
                                continue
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
                    ipc.clear_block(rf, ping_off)
                    state = 3

                elif state == 22:
                    print("ошибка:", error)
                    if bad_off >= 0:
                        ipc.clear_block(rf, bad_off)
                        bad_off = -1
                    ipc.pause(ipc.POLL_MS)
                    state = 1

                elif state == 3:
                    ipc.append_rec(af, ipc.pack_record(
                        ipc.T_PONG, ipc.pong_body(msg_id, sender)))
                    print(f"отправлен pong на #{msg_id}")
                    state = 1

            except OSError as e:
                error = f"ошибка файла: {e}"
                state = 22

    except (KeyboardInterrupt, EOFError):
        print("\nостанавливаюсь")
    finally:
        ipc.clear_block(rf, my_id)
        af.close()
        rf.close()
        ipc.unlock_server()
        ipc.close_lock()
        print("пока")


main()
