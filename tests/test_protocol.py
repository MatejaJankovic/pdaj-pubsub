"""Black-box testovi protokola (PROTOCOL.md), isti za Rust i Kotlin server.

Pokretanje:  ./tests/run_tests.sh rust   ili   ./tests/run_tests.sh kotlin
"""

import socket
import threading
import time
import uuid


def unique(prefix: str) -> str:
    """Jedinstvena tema po testu, da se testovi međusobno ne mešaju."""
    return f"{prefix}-{uuid.uuid4().hex[:8]}"


def test_subscribe_publish_unsubscribe(connect):
    topic = unique("sport")
    sub, pub = connect(), connect()
    sub.subscribe(topic)

    pub.send(f"PUBLISH {topic} zdravo")
    assert sub.recv() == f"MESSAGE {topic} zdravo"

    sub.send(f"UNSUBSCRIBE {topic}")
    assert sub.recv() == f"OK UNSUBSCRIBE {topic}"
    pub.send(f"PUBLISH {topic} posle odjave")
    sub.expect_nothing()


def test_only_subscribers_receive(connect):
    a_topic, b_topic = unique("a"), unique("b")
    a, b, pub = connect(), connect(), connect()
    a.subscribe(a_topic)
    b.subscribe(b_topic)

    pub.send(f"PUBLISH {a_topic} samo za A")
    assert a.recv() == f"MESSAGE {a_topic} samo za A"
    b.expect_nothing()


def test_many_subscribers_same_topic(connect):
    topic = unique("vesti")
    subs = [connect() for _ in range(5)]
    for s in subs:
        s.subscribe(topic)
    connect().send(f"PUBLISH {topic} svima")
    for s in subs:
        assert s.recv() == f"MESSAGE {topic} svima"


def test_client_with_multiple_topics(connect):
    t1, t2 = unique("x"), unique("y")
    sub, pub = connect(), connect()
    sub.subscribe(t1)
    sub.subscribe(t2)
    pub.send(f"PUBLISH {t1} jedan")
    pub.send(f"PUBLISH {t2} dva")
    assert sub.recv() == f"MESSAGE {t1} jedan"
    assert sub.recv() == f"MESSAGE {t2} dva"


def test_message_keeps_spaces_and_unicode(connect):
    topic = unique("tekst")
    sub, pub = connect(), connect()
    sub.subscribe(topic)
    pub.send(f"PUBLISH {topic} Zvezda je pobedila 3:1 — čćžšđ ✓")
    assert sub.recv() == f"MESSAGE {topic} Zvezda je pobedila 3:1 — čćžšđ ✓"


def test_empty_message(connect):
    topic = unique("prazno")
    sub, pub = connect(), connect()
    sub.subscribe(topic)
    pub.send(f"PUBLISH {topic} ")
    assert sub.recv() == f"MESSAGE {topic} "


def test_crlf_and_lowercase_keyword(connect):
    topic = unique("crlf")
    sub, pub = connect(), connect()
    sub.send_raw(f"subscribe {topic}\r\n".encode())
    assert sub.recv() == f"OK SUBSCRIBE {topic}"
    pub.send_raw(f"publish {topic} telnet\r\n".encode())
    assert sub.recv() == f"MESSAGE {topic} telnet"


def test_publisher_subscribed_to_own_topic_receives_message(connect):
    topic = unique("echo")
    client = connect()
    client.subscribe(topic)
    client.send(f"PUBLISH {topic} sebi")
    assert client.recv() == f"MESSAGE {topic} sebi"


def test_repeated_subscribe_and_unknown_unsubscribe_are_ok(connect):
    topic = unique("idem")
    sub, pub = connect(), connect()
    sub.subscribe(topic)
    sub.subscribe(topic)  # ponovljena pretplata nije greška
    pub.send(f"PUBLISH {topic} jednom")
    assert sub.recv() == f"MESSAGE {topic} jednom"
    sub.expect_nothing()  # i dalje samo JEDNA kopija poruke
    sub.send("UNSUBSCRIBE nepostojeca-tema")
    assert sub.recv() == "OK UNSUBSCRIBE nepostojeca-tema"


def test_error_replies_keep_connection_open(connect):
    client = connect()
    cases = {
        "": "ERROR empty command",
        "HELLO": "ERROR unknown command",
        "SUBSCRIBE": "ERROR missing topic",
        "SUBSCRIBE a b": "ERROR invalid topic",
        "UNSUBSCRIBE": "ERROR missing topic",
        "PUBLISH": "ERROR missing topic",
        "PUBLISH tema": "ERROR missing message",
    }
    for line, expected in cases.items():
        client.send(line)
        assert client.recv() == expected, line
    # Veza je i dalje otvorena posle grešaka.
    client.subscribe(unique("posle-greske"))


def test_line_too_long_closes_connection(connect):
    client = connect()
    try:
        client.send_raw(b"PUBLISH t " + b"x" * (1024 * 1024 + 10) + b"\n")
        reply = client.recv()
        assert reply == "ERROR line too long"
        # Posle greške server zatvara vezu.
        client.recv()
        raise AssertionError("veza je trebalo da bude zatvorena")
    except TimeoutError:
        raise AssertionError("server nije odgovorio ili nije zatvorio vezu")
    except (ConnectionError, OSError):
        # Server može zatvoriti vezu pre nego što pročitamo ERROR (TCP RST zbog
        # nepročitanih podataka); i to je ispravno ponašanje.
        pass


def test_invalid_utf8_closes_connection(connect):
    client = connect()
    client.send_raw(b"PUBLISH t \xc3\x28\n")
    assert client.recv() == "ERROR invalid utf-8"
    try:
        client.recv()
        raise AssertionError("veza je trebalo da bude zatvorena")
    except ConnectionError:
        pass


def test_disconnect_removes_subscriptions(connect):
    topic = unique("odlazak")
    gone, stays, pub = connect(), connect(), connect()
    gone.subscribe(topic)
    stays.subscribe(topic)
    gone.close()
    time.sleep(0.2)  # server treba da primeti prekid veze
    pub.send(f"PUBLISH {topic} posle odlaska")
    assert stays.recv() == f"MESSAGE {topic} posle odlaska"
    # Server i dalje radi normalno i prima nove klijente.
    connect().subscribe(topic)


def test_messages_from_one_publisher_arrive_in_order(connect):
    topic = unique("redosled")
    sub, pub = connect(), connect()
    sub.subscribe(topic)
    for i in range(500):
        pub.send(f"PUBLISH {topic} {i}")
    for i in range(500):
        assert sub.recv() == f"MESSAGE {topic} {i}"


def test_hundred_concurrent_clients(connect):
    topic = unique("masa")
    subs = [connect() for _ in range(100)]
    for s in subs:
        s.subscribe(topic)

    publishers = [connect() for _ in range(10)]
    threads = [
        threading.Thread(target=lambda p=p, k=k: [p.send(f"PUBLISH {topic} p{k}-{i}") for i in range(10)])
        for k, p in enumerate(publishers)
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    # Svaki od 100 pretplatnika dobija svih 10 × 10 = 100 poruka.
    for s in subs:
        received = {s.recv() for _ in range(100)}
        assert len(received) == 100
