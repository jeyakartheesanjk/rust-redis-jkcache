import socket

HOST = "127.0.0.1"
PORT = 6380

def encode_command(*parts):
    encoded = [part if isinstance(part, bytes) else str(part).encode()
               for part in parts]

    result = f"*{len(encoded)}\r\n".encode()
    for item in encoded:
        result += f"${len(item)}\r\n".encode()
        result += item + b"\r\n"
    return result

def read_line(sock_file):
    line = sock_file.readline()
    if not line:
        raise ConnectionError("server closed connection")
    return line

def read_reply(sock_file):
    prefix = read_line(sock_file)
    kind = prefix[:1]
    body = prefix[1:-2]

    if kind == b"+":
        return body.decode(errors="replace")

    if kind == b"-":
        raise RuntimeError(body.decode(errors="replace"))

    if kind == b":":
        return int(body)

    if kind == b"$":
        length = int(body)
        if length == -1:
            return None
        data = sock_file.read(length)
        terminator = sock_file.read(2)
        if len(data) != length or terminator != b"\r\n":
            raise ConnectionError("invalid bulk response")
        return data

    raise ValueError(f"unsupported reply type: {kind!r}")

with socket.create_connection((HOST, PORT)) as sock:
    reader = sock.makefile("rb")

    commands = [
        ("PING",),
        ("SET", "name", "JK"),
        ("GET", "name"),
        ("INCR", "views"),
        ("INCR", "views"),
        ("GET", "views"),
        ("EXISTS", "name"),
        ("DBSIZE",),
        ("DEL", "name"),
        ("GET", "name"),
    ]

    for command in commands:
        sock.sendall(encode_command(*command))
        result = read_reply(reader)
        print(command, "=>", result)
