"""Zajednička podešavanja za black-box testove protokola.

Testovi ne znaju u kom jeziku je server napisan: samo se povezuju na host:port.
Server mora već da radi (to radi skripta run_tests.sh).
"""

import socket

import pytest


def pytest_addoption(parser):
    parser.addoption("--host", default="127.0.0.1")
    parser.addoption("--port", type=int, default=7000)


class Client:
    """Jednostavan sinhroni klijent sa vremenskim ograničenjem čitanja."""

    def __init__(self, host: str, port: int, timeout: float = 2.0):
        self.timeout = timeout
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.buffer = b""  # primljeni bajtovi koji još nisu vraćeni kao linija

    def send(self, line: str) -> None:
        self.sock.sendall(line.encode("utf-8") + b"\n")

    def send_raw(self, data: bytes) -> None:
        self.sock.sendall(data)

    def recv(self, timeout: float | None = None) -> str:
        """Čita jednu liniju; baca TimeoutError ako ništa ne stigne na vreme."""
        self.sock.settimeout(timeout if timeout is not None else self.timeout)
        while b"\n" not in self.buffer:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError("server je zatvorio vezu")
            self.buffer += chunk
        line, self.buffer = self.buffer.split(b"\n", 1)
        return line.decode("utf-8")

    def expect_nothing(self, wait: float = 0.3) -> None:
        """Proverava da u zadatom vremenu nije stigla nijedna linija."""
        try:
            line = self.recv(timeout=wait)
        except (socket.timeout, TimeoutError):
            return
        raise AssertionError(f"nije očekivana poruka, a stiglo je: {line!r}")

    def subscribe(self, topic: str) -> None:
        self.send(f"SUBSCRIBE {topic}")
        assert self.recv() == f"OK SUBSCRIBE {topic}"

    def close(self) -> None:
        try:
            self.sock.close()
        except OSError:
            pass


@pytest.fixture
def connect(request):
    """Fabrika klijenata; svi se zatvaraju na kraju testa."""
    host = request.config.getoption("--host")
    port = request.config.getoption("--port")
    clients = []

    def factory() -> Client:
        client = Client(host, port)
        clients.append(client)
        return client

    yield factory
    for client in clients:
        client.close()
