# CP372 - Computer Networks - Fall 2026
# Authors: Luka Zivkovic
# Server.py - Multithreaded TCP chat and file server

import json
import socket
import struct
import threading
from datetime import datetime
from pathlib import Path

HOST = "127.0.0.1"
PORT = 5000
MAX_CLIENTS = 3
CHUNK_SIZE = 65536
MAX_MESSAGE_SIZE = 1024 * 1024

REPOSITORY = Path(__file__).resolve().parent / "repository"

# Shared state is protected by this lock.
state_lock = threading.Lock()
client_cache = {}
active_clients = 0
next_client_number = 1


def timestamp():
    """Return a readable local date and time."""
    return datetime.now().astimezone().isoformat(timespec="seconds")


def receive_exact(sock, count):
    """Receive exactly count bytes, or report a disconnected peer."""
    data = bytearray()

    while len(data) < count:
        chunk = sock.recv(min(CHUNK_SIZE, count - len(data)))
        if not chunk:
            raise ConnectionError("Peer disconnected.")
        data.extend(chunk)

    return bytes(data)


def send_message(sock, message):
    """Send a JSON message preceded by its four-byte length."""
    data = json.dumps(message).encode("utf-8")
    sock.sendall(struct.pack("!I", len(data)))
    sock.sendall(data)


def receive_message(sock):
    """Read the length header, then read and decode the JSON message."""
    header = receive_exact(sock, 4)
    length = struct.unpack("!I", header)[0]

    if length > MAX_MESSAGE_SIZE:
        raise ValueError("Message exceeds the allowed size.")

    return json.loads(receive_exact(sock, length).decode("utf-8"))


def finish_client(name):
    """Mark a client finished and release its slot exactly once."""
    global active_clients

    with state_lock:
        record = client_cache[name]

        if record["finished"] is None:
            record["finished"] = timestamp()
            active_clients -= 1


def get_status():
    """Take a consistent snapshot of the connection cache."""
    with state_lock:
        lines = [
            f"Active clients: {active_clients}/{MAX_CLIENTS}",
            "Client | Address | Accepted | Finished",
        ]

        for name, record in client_cache.items():
            finished = record["finished"] or "ACTIVE"
            lines.append(
                f"{name} | {record['address']} | "
                f"{record['accepted']} | {finished}"
            )

    return "\n".join(lines)


def find_file(filename):
    """Allow only ordinary files directly inside the repository."""
    if not filename or Path(filename).name != filename:
        return None

    candidate = REPOSITORY / filename

    # Do not expose files through symbolic links.
    if candidate.is_symlink() or not candidate.is_file():
        return None

    return candidate


def send_file(conn, path):
    """Send file metadata, followed by exactly the announced byte count."""
    try:
        file = path.open("rb")
    except OSError as error:
        send_message(
            conn,
            {"type": "text", "text": f"Cannot open file: {error}"},
        )
        return

    with file:
        size = file.seek(0, 2)
        file.seek(0)

        send_message(
            conn,
            {"type": "file", "name": path.name, "size": size},
        )

        remaining = size

        while remaining:
            chunk = file.read(min(CHUNK_SIZE, remaining))

            if not chunk:
                raise ConnectionError("Repository file changed during transfer.")

            conn.sendall(chunk)
            remaining -= len(chunk)

    print(f"Sent {path.name} ({size} bytes)", flush=True)


def handle_client(conn, address, name):
    """Handle one client's handshake and command loop."""
    try:
        # A timeout prevents an incomplete handshake holding a slot forever.
        conn.settimeout(15)
        send_message(conn, {"type": "welcome", "name": name})

        introduction = receive_message(conn)

        if (
            introduction.get("type") != "hello"
            or introduction.get("name") != name
        ):
            send_message(
                conn,
                {"type": "error", "text": "Invalid client introduction."},
            )
            return

        conn.settimeout(None)
        send_message(
            conn,
            {
                "type": "text",
                "text": (
                    f"Connected as {name}. Commands: "
                    "status, list, exit, or a filename."
                ),
            },
        )

        print(f"{name} introduced itself from {address}", flush=True)

        while True:
            request = receive_message(conn)

            if (
                request.get("type") != "message"
                or not isinstance(request.get("text"), str)
            ):
                raise ValueError("Invalid request format.")

            text = request["text"]
            command = text.strip()
            print(f"{name}: {text}", flush=True)

            if command.lower() == "exit":
                # Release the slot before sending the goodbye response.
                finish_client(name)
                send_message(
                    conn,
                    {"type": "text", "text": f"Goodbye, {name}."},
                )
                break

            elif command.lower() == "status":
                status = get_status()
                print(status, flush=True)
                send_message(conn, {"type": "text", "text": status})

            elif command.lower() == "list":
                files = sorted(
                    path.name
                    for path in REPOSITORY.iterdir()
                    if path.is_file() and not path.is_symlink()
                )

                listing = (
                    "Repository files:\n" + "\n".join(files)
                    if files
                    else "Repository is empty."
                )
                send_message(conn, {"type": "text", "text": listing})

            else:
                # "get filename" explicitly requests a file.
                # An existing filename by itself also downloads that file.
                explicit_get = command.lower().startswith("get ")
                filename = command[4:].strip() if explicit_get else command
                path = find_file(filename)

                if path is not None:
                    send_file(conn, path)
                elif explicit_get:
                    send_message(
                        conn,
                        {
                            "type": "text",
                            "text": f"ERROR: File not found: {filename}",
                        },
                    )
                else:
                    # Preserve arbitrary chat messages, including filenames.
                    send_message(
                        conn,
                        {"type": "text", "text": text + " ACK"},
                    )

    except (OSError, ConnectionError, ValueError, TypeError, AttributeError) as error:
        print(f"{name} connection ended: {error}", flush=True)

    finally:
        finish_client(name)
        conn.close()
        print(f"{name} disconnected.", flush=True)


def main():
    global active_clients, next_client_number

    REPOSITORY.mkdir(exist_ok=True)

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server:
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind((HOST, PORT))
        server.listen()
        server.settimeout(1)

        print(f"Server listening on {HOST}:{PORT}")
        print(f"Maximum active clients: {MAX_CLIENTS}")
        print(f"Repository: {REPOSITORY}")
        print("Press Ctrl+C to stop.")

        try:
            while True:
                try:
                    conn, address = server.accept()
                except socket.timeout:
                    continue

                with state_lock:
                    if active_clients >= MAX_CLIENTS:
                        name = None
                    else:
                        name = f"Client{next_client_number:02d}"
                        next_client_number += 1
                        active_clients += 1

                        client_cache[name] = {
                            "address": f"{address[0]}:{address[1]}",
                            "accepted": timestamp(),
                            "finished": None,
                        }

                if name is None:
                    try:
                        conn.settimeout(3)
                        send_message(
                            conn,
                            {
                                "type": "reject",
                                "text": "Server full: only 3 clients allowed.",
                            },
                        )
                    except OSError:
                        pass
                    finally:
                        conn.close()

                    print(f"Rejected {address}: server full.", flush=True)
                    continue

                worker = threading.Thread(
                    target=handle_client,
                    args=(conn, address, name),
                    daemon=True,
                )

                try:
                    worker.start()
                except RuntimeError:
                    finish_client(name)
                    conn.close()
                    raise

        except KeyboardInterrupt:
            print("\nServer stopping.")


if __name__ == "__main__":
    main()