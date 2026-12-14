import os
import time
import zlib

try:
    import fcntl
except ImportError:
    fcntl = None
    import msvcrt

REC = 128
BODY = REC - 7
OFF_TYPE = 0
OFF_LEN = 1
OFF_SUM = 3
OFF_BODY = 7

T_EMPTY = 0
T_REG = ord('R')
T_PING = ord('P')
T_PONG = ord('O')

ROLE_SERVER = ord('S')
ROLE_CLIENT = ord('C')

POLL_MS = 200
TIMEOUT_SEC = 5


_lock_file = None


def open_lock(path):
    global _lock_file
    _lock_file = open(path + ".lock", "a+b")


def close_lock():
    if _lock_file is not None:
        _lock_file.close()


def lock():
    if fcntl:
        fcntl.flock(_lock_file, fcntl.LOCK_EX)
    else:
        _lock_file.seek(0)
        while True:
            try:
                msvcrt.locking(_lock_file.fileno(), msvcrt.LK_NBLCK, 1)
                break
            except OSError:
                time.sleep(0.01)


def unlock():
    if fcntl:
        fcntl.flock(_lock_file, fcntl.LOCK_UN)
    else:
        _lock_file.seek(0)
        msvcrt.locking(_lock_file.fileno(), msvcrt.LK_UNLCK, 1)


_server_lock = None


def lock_server(path):
    global _server_lock
    f = open(path + ".server", "a+b")
    try:
        if fcntl:
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        else:
            f.seek(0)
            msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
    except OSError:
        f.close()
        return False
    _server_lock = f
    return True


def unlock_server():
    global _server_lock
    if _server_lock is not None:
        _server_lock.close()
        _server_lock = None


def u64(x):
    return int(x).to_bytes(8, "little")


def body_u64(body, off):
    return int.from_bytes(body[off:off + 8], "little")


def calc_sum(rec):
    return zlib.crc32(rec[:OFF_SUM] + rec[OFF_SUM + 4:])


def pack_record(rtype, body):
    body = bytes(body)[:BODY].ljust(BODY, b"\x00")
    rec = bytearray(REC)
    rec[OFF_TYPE] = rtype
    rec[OFF_LEN:OFF_LEN + 2] = BODY.to_bytes(2, "little")
    rec[OFF_BODY:] = body
    rec[OFF_SUM:OFF_SUM + 4] = calc_sum(rec).to_bytes(4, "little")
    return bytes(rec)


def unpack_record(rec):
    if len(rec) < REC or not any(rec):
        return T_EMPTY, False, b""
    rtype = rec[OFF_TYPE]
    length = int.from_bytes(rec[OFF_LEN:OFF_LEN + 2], "little")
    want = int.from_bytes(rec[OFF_SUM:OFF_SUM + 4], "little")
    if rtype == T_EMPTY or length != BODY or calc_sum(rec) != want:
        return rtype, False, b""
    return rtype, True, bytes(rec[OFF_BODY:])


def open_append(path):
    return open(path, "ab", buffering=0)


def open_rw(path):
    return open(path, "r+b", buffering=0)


def append_rec(f, rec):
    lock()
    try:
        f.write(rec)
    finally:
        unlock()


def register(f, role):
    lock()
    try:
        offset = os.fstat(f.fileno()).st_size
        f.write(pack_record(T_REG, bytes([role])))
    finally:
        unlock()
    return offset


def clear_block(f, offset):
    if offset < 0:
        return
    lock()
    try:
        f.seek(offset)
        f.write(b"\x00" * REC)
    finally:
        unlock()


def read_records(f):
    lock()
    try:
        f.seek(0)
        data = f.read()
    finally:
        unlock()

    result = []
    pos = 0
    while pos + REC <= len(data):
        rtype, ok, body = unpack_record(data[pos:pos + REC])
        if rtype != T_EMPTY:
            result.append((pos, rtype, ok, body))
        pos += REC
    return result


def list_servers(f):
    return [off for off, rtype, ok, body in read_records(f)
            if rtype == T_REG and ok and body[:1] == bytes([ROLE_SERVER])]


def find_pong(f, target, msg_id):
    for off, rtype, ok, body in read_records(f):
        if rtype == T_PONG and ok:
            if body_u64(body, 0) == msg_id and body_u64(body, 8) == target:
                return off
    return None


def ask(prompt, default=""):
    return input(prompt).strip() or default


def slot(off):
    return off // REC


def pause(ms):
    time.sleep(ms / 1000)


def ping_body(target, sender, msg_id):
    return u64(target) + u64(sender) + u64(msg_id)


def pong_body(reply_to, target):
    return u64(reply_to) + u64(target)
