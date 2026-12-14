import time
import ipc_common as ipc


def main():
    print("ping/pong клиент")
    path = ipc.ask("файл [shared.dat]: ", "shared.dat")

    open(path, "a").close()
    ipc.open_lock(path)
    af = ipc.open_append(path)
    my_id = ipc.register(af, ipc.ROLE_CLIENT)
    rf = ipc.open_rw(path)
    print(f"клиент зарегистрирован, id={my_id} (слот {ipc.slot(my_id)})")

    state = 1
    target = 0
    msg_id = 0
    count = 0
    sent_time = 0
    send_error = ""
    error = ""

    try:
        while True:
            if state == 1:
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
                    continue
                try:
                    number = int(answer)
                except ValueError:
                    number = 0
                if not 1 <= number <= len(servers):
                    print(f"введите число от 1 до {len(servers)}")
                    continue

                target = servers[number - 1]
                count += 1
                msg_id = count
                state = 2

            elif state == 2:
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
                if send_error:
                    error = send_error
                    state = 4
                    continue
                try:
                    off = ipc.find_pong(rf, my_id, msg_id)
                    if off is not None:
                        print(f"<- получен pong от слота {ipc.slot(target)}")
                        ipc.clear_block(rf, off)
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
                print("ошибка:", error)
                state = 1

    except (KeyboardInterrupt, EOFError):
        print("\nвыход")
    finally:
        ipc.clear_block(rf, my_id)
        af.close()
        rf.close()
        ipc.close_lock()
        print("пока")


main()
