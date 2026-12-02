# CP372 - Computer Networks - Fall 2026
# Authors: YOUR NAME, PARTNER NAME
# Client.py - TCP command-line chat and file client

import json
import socket
import struct
from pathlib import Path

HOST = "127.0.0.1"
PORT = 5000
CHUNK_SIZE = 65536
MAX_MESSAGE_SIZE = 1024 * 1024

DOWNLOAD_ROOT = Path(__file__).resolve().parent / "downloads"


def receive_exact(sock, count):
    """Receive exactly count bytes, or report a disconnected peer."""
    data = bytearray()

    while len(data) < count:
        chunk = sock.recv(min(CHUNK_SIZE, count - len(data)))
        if not chunk:
            raise ConnectionError("Server disconnected.")
        data.extend(chunk)

    return bytes(data)


def send_message(sock, message):
    """Send a JSON message preceded by its four-byte length."""
    data = json.dumps(message).encode("utf-8")

    if len(data) > MAX_MESSAGE_SIZE:
        raise ValueError("Message exceeds the allowed size.")

    sock.sendall(struct.pack("!I", len(data)))
    sock.sendall(data)


def receive_message(sock):
    """Receive one length-prefixed JSON message."""
    header = receive_exact(sock, 4)
    length = struct.unpack("!I", header)[0]

    if length > MAX_MESSAGE_SIZE:
        raise ValueError("Message exceeds the allowed size.")

    return json.loads(receive_exact(sock, length).decode("utf-8"))


def receive_file(sock, response, download_folder):
    """Receive the announced file size into a temporary partial file."""
    filename = response["name"]
    size = response["size"]

    if (
        not isinstance(filename, str)
        or Path(filename).name != filename
        or filename in ("", ".", "..")
    ):
        raise ValueError("Invalid download filename.")

    if not isinstance(size, int) or size < 0:
        raise ValueError("Invalid file size.")

    destination = download_folder / filename
    partial = download_folder / (filename + ".part")
    remaining = size

    try:
        with partial.open("wb") as file:
            while remaining:
                chunk = sock.recv(min(CHUNK_SIZE, remaining))

                if not chunk:
                    raise ConnectionError("Connection lost during download.")

                file.write(chunk)
                remaining -= len(chunk)

        partial.replace(destination)

    except BaseException:
        partial.unlink(missing_ok=True)
        raise

    print(f"Downloaded {filename} ({size} bytes)")
    print(f"Saved to: {destination}")


def main():
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.settimeout(10)
            sock.connect((HOST, PORT))

            welcome = receive_message(sock)

            if welcome.get("type") == "reject":
                print(welcome["text"])
                return

            if welcome.get("type") != "welcome":
                raise ValueError("Unexpected server greeting.")

            name = welcome["name"]

            # Send the assigned name back to satisfy the introduction step.
            send_message(sock, {"type": "hello", "name": name})

            response = receive_message(sock)

            if response.get("type") != "text":
                raise ValueError(response.get("text", "Handshake failed."))

            sock.settimeout(None)

            download_folder = DOWNLOAD_ROOT / name
            download_folder.mkdir(parents=True, exist_ok=True)

            print(response["text"])
            print("Type any message to receive an ACK.")
            print("Use list, status, exit, a filename, or get filename.")

            while True:
                try:
                    text = input(f"{name}> ")
                except EOFError:
                    text = "exit"

                send_message(sock, {"type": "message", "text": text})
                response = receive_message(sock)

                if response.get("type") == "file":
                    receive_file(sock, response, download_folder)
                elif response.get("type") == "text":
                    print(response["text"])
                else:
                    raise ValueError("Unexpected server response.")

                if text.strip().lower() == "exit":
                    break

    except KeyboardInterrupt:
        print("\nClient stopped.")

    except (OSError, ConnectionError, ValueError, TypeError, KeyError) as error:
        print(f"Error: {error}")


if __name__ == "__main__":
    main()