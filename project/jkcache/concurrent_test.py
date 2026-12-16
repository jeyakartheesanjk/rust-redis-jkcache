import socket
import threading

HOST = "127.0.0.1"
PORT = 6380
CLIENTS = 20

def encode(*parts):
    values = [str(part).encode() for part in parts]
    message = f"*{len(values)}\r\n".encode()
    for value in values:
        message += f"${len(value)}\r\n".encode()
        message += value + b"\r\n"
    return message

def worker(client_id):
    with socket.create_connection((HOST, PORT)) as sock:
        reader = sock.makefile("rb")

        for index in range(100):
            key = f"client:{client_id}:{index}"
            sock.sendall(encode("SET", key, index))
            reader.readline()  # +OK

            sock.sendall(encode("GET", key))
            header = reader.readline()
            length = int(header[1:-2])
            value = reader.read(length)
            reader.read(2)

            if value != str(index).encode():
                raise AssertionError((key, value))

threads = [
    threading.Thread(target=worker, args=(client_id,))
    for client_id in range(CLIENTS)
]

for thread in threads:
    thread.start()

for thread in threads:
    thread.join()

print("Concurrent test completed successfully")
