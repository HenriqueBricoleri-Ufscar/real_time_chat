"""Distributed message/SSE integration test using two Flask processes."""

import json
import os
import socket
import subprocess
import sys
import time
from http.client import HTTPConnection
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from uuid import uuid4

import pytest

from app.repositories.message_repository import MessageRepository
from app.repositories.room_repository import RoomRepository


pytestmark = pytest.mark.integration

PROJECT_ROOT = Path(__file__).resolve().parents[1]

SERVER_STARTUP_TIMEOUT_SECONDS = 20
SSE_CONNECT_TIMEOUT_SECONDS = 10
SSE_EVENT_TIMEOUT_SECONDS = 10


def _reserve_two_ports() -> tuple[int, int]:
    """Reserve two distinct ephemeral TCP ports."""
    sockets = []

    try:
        for _ in range(2):
            server_socket = socket.socket(
                socket.AF_INET,
                socket.SOCK_STREAM,
            )
            server_socket.setsockopt(
                socket.SOL_SOCKET,
                socket.SO_REUSEADDR,
                1,
            )
            server_socket.bind(("127.0.0.1", 0))
            sockets.append(server_socket)

        ports = (
            sockets[0].getsockname()[1],
            sockets[1].getsockname()[1],
        )

        if ports[0] == ports[1]:
            raise RuntimeError("Duplicate TCP ports returned.")

        return ports

    finally:
        for server_socket in sockets:
            server_socket.close()


def _http_json(
    port: int,
    method: str,
    path: str,
    payload=None,
    headers: dict[str, str] | None = None,
    timeout: float = 3,
):
    """Send an HTTP request and return its status and decoded JSON."""
    body = (
        None
        if payload is None
        else json.dumps(payload).encode("utf-8")
    )

    request_headers = dict(headers or {})

    if body is not None:
        request_headers.setdefault(
            "Content-Type",
            "application/json",
        )

    request = Request(
        f"http://127.0.0.1:{port}{path}",
        data=body,
        headers=request_headers,
        method=method,
    )

    try:
        with urlopen(request, timeout=timeout) as response:
            raw_body = response.read()
            decoded = json.loads(raw_body) if raw_body else {}
            return response.status, decoded

    except HTTPError as error:
        raw_body = error.read()
        decoded = json.loads(raw_body) if raw_body else {}
        return error.code, decoded


def _read_process_log(log_path: Path) -> str:
    try:
        return log_path.read_text(
            encoding="utf-8",
            errors="replace",
        )
    except OSError:
        return "<server log unavailable>"


def _start_instance(
    port: int,
    log_path: Path,
) -> subprocess.Popen:
    """Start an independent Flask process."""
    env = os.environ.copy()
    env["PYTHONUNBUFFERED"] = "1"

    log_file = log_path.open("w", encoding="utf-8")

    try:
        process = subprocess.Popen(
            [sys.executable, "run.py", str(port)],
            cwd=PROJECT_ROOT,
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=log_file,
            stderr=subprocess.STDOUT,
        )
    finally:
        log_file.close()

    return process


def _wait_until_ready(
    process: subprocess.Popen,
    port: int,
    room_id: int,
    log_path: Path,
) -> None:
    """Wait until the Flask process serves the presence endpoint."""
    deadline = (
        time.monotonic()
        + SERVER_STARTUP_TIMEOUT_SECONDS
    )

    last_error = None

    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise AssertionError(
                f"Flask process on port {port} exited "
                f"with code {process.returncode}.\n"
                f"Log:\n{_read_process_log(log_path)}"
            )

        try:
            status, payload = _http_json(
                port,
                "GET",
                f"/rooms/{room_id}/presence",
                timeout=1,
            )

            if (
                status == 200
                and payload.get("room_id") == room_id
            ):
                return

            last_error = f"HTTP {status}: {payload}"

        except (OSError, URLError, TimeoutError) as error:
            last_error = str(error)

        time.sleep(0.2)

    raise AssertionError(
        f"Flask process on port {port} did not become ready. "
        f"Last error: {last_error}\n"
        f"Log:\n{_read_process_log(log_path)}"
    )


def _open_sse(
    port: int,
    room_id: int,
) -> tuple[HTTPConnection, object]:
    """Open an SSE connection and validate the response headers."""
    connection = HTTPConnection(
        "127.0.0.1",
        port,
        timeout=SSE_CONNECT_TIMEOUT_SECONDS,
    )

    try:
        connection.request(
            "GET",
            f"/rooms/{room_id}/events",
        )

        response = connection.getresponse()

        if response.status != 200:
            body = response.read().decode(
                "utf-8",
                errors="replace",
            )

            raise AssertionError(
                f"SSE endpoint on port {port} returned "
                f"HTTP {response.status}: {body}"
            )

        content_type = response.getheader(
            "Content-Type",
            "",
        )

        if (
            content_type.split(";", 1)[0].strip()
            != "text/event-stream"
        ):
            raise AssertionError(
                f"Unexpected SSE Content-Type: {content_type!r}"
            )

        return connection, response

    except Exception:
        connection.close()
        raise


def _read_sse_event(
    connection: HTTPConnection,
    response,
    timeout: float = SSE_EVENT_TIMEOUT_SECONDS,
) -> dict:
    """Read the next complete SSE frame and decode its JSON data."""
    if connection.sock is not None:
        connection.sock.settimeout(timeout)

    fields: dict[str, str] = {}
    data_lines: list[str] = []

    while True:
        try:
            raw_line = response.readline()

        except (socket.timeout, TimeoutError) as error:
            raise AssertionError(
                f"Timed out after {timeout}s waiting for an SSE event."
            ) from error

        if not raw_line:
            raise AssertionError(
                "SSE connection closed before the expected event arrived."
            )

        line = raw_line.decode(
            "utf-8",
            errors="replace",
        ).rstrip("\r\n")

        # SSE comments are keep-alive frames, not application events.
        if line.startswith(":"):
            continue

        if line == "":
            if not fields and not data_lines:
                continue

            event = dict(fields)

            if data_lines:
                event["data"] = json.loads(
                    "\n".join(data_lines)
                )

            if "id" in event:
                event["id"] = int(event["id"])

            return event

        field, separator, value = line.partition(":")

        if not separator:
            value = ""
        elif value.startswith(" "):
            value = value[1:]

        if field == "data":
            data_lines.append(value)

        elif field in {"id", "event", "retry"}:
            fields[field] = value


def _stop_instance(
    process: subprocess.Popen | None,
) -> None:
    if process is None or process.poll() is not None:
        return

    process.terminate()

    try:
        process.wait(timeout=6)

    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=3)


def _assert_message_event(
    event: dict,
    *,
    expected_event_seq: int,
    expected_message_seq: int,
    expected_author: str,
    expected_content: str,
) -> None:
    assert event["id"] == expected_event_seq
    assert event["event"] == "message"

    payload = event["data"]

    assert payload["event_seq"] == expected_event_seq
    assert payload["type"] == "message"
    assert payload["message_seq"] == expected_message_seq

    assert payload["data"]["seq"] == expected_message_seq
    assert payload["data"]["author"] == expected_author
    assert payload["data"]["content"] == expected_content


def test_messages_sent_to_either_flask_instance_reach_both_sse_clients(
    redis_conn,
    tmp_path,
):
    """Verify message delivery A->A/B and B->A/B."""
    room_repository = RoomRepository(redis_conn)
    message_repository = MessageRepository(redis_conn)

    room = room_repository.createRoom(
        f"pytest-two-instances-{uuid4().hex}"
    )
    room_id = int(room["id"])

    seed_idempotency_key = (
        f"two-instance-seed-{uuid4().hex}"
    )

    idempotency_keys = [
        f"two-instance-a-{uuid4().hex}",
        f"two-instance-b-{uuid4().hex}",
    ]

    port_a, port_b = _reserve_two_ports()

    log_a = tmp_path / "flask-a.log"
    log_b = tmp_path / "flask-b.log"

    process_a = None
    process_b = None

    connection_a = None
    connection_b = None

    response_a = None
    response_b = None

    try:
        # Seed the event history before opening SSE connections.
        # This makes the stream yield an initial replay frame immediately.
        seed_message, seed_created = message_repository.send_message(
            room_id=room_id,
            author="integration-test",
            content="SSE replay seed",
            idempotency_key=seed_idempotency_key,
        )

        assert seed_created is True
        assert seed_message["seq"] == 1

        # Start two independent Flask processes.
        process_a = _start_instance(port_a, log_a)
        process_b = _start_instance(port_b, log_b)

        _wait_until_ready(
            process_a,
            port_a,
            room_id,
            log_a,
        )

        _wait_until_ready(
            process_b,
            port_b,
            room_id,
            log_b,
        )

        assert process_a.pid != process_b.pid

        # Establish both SSE subscriptions before publishing live messages.
        connection_a, response_a = _open_sse(
            port_a,
            room_id,
        )

        connection_b, response_b = _open_sse(
            port_b,
            room_id,
        )

        # Consume the initial replay event from both connections.
        seed_event_a = _read_sse_event(
            connection_a,
            response_a,
        )

        seed_event_b = _read_sse_event(
            connection_b,
            response_b,
        )

        _assert_message_event(
            seed_event_a,
            expected_event_seq=1,
            expected_message_seq=1,
            expected_author="integration-test",
            expected_content="SSE replay seed",
        )

        _assert_message_event(
            seed_event_b,
            expected_event_seq=1,
            expected_message_seq=1,
            expected_author="integration-test",
            expected_content="SSE replay seed",
        )

        # Send a message through Flask A.
        author_a = "client-a"
        content_a = "Message sent through Flask A"

        status_a, result_a = _http_json(
            port_a,
            "POST",
            f"/rooms/{room_id}/messages",
            {
                "author": author_a,
                "content": content_a,
            },
            headers={
                "Idempotency-Key": idempotency_keys[0],
            },
        )

        assert status_a == 201
        assert result_a["message"]["seq"] == 2

        event_a_on_a = _read_sse_event(
            connection_a,
            response_a,
        )

        event_a_on_b = _read_sse_event(
            connection_b,
            response_b,
        )

        for event in (event_a_on_a, event_a_on_b):
            _assert_message_event(
                event,
                expected_event_seq=2,
                expected_message_seq=2,
                expected_author=author_a,
                expected_content=content_a,
            )

        # Send another message through Flask B.
        author_b = "client-b"
        content_b = "Message sent through Flask B"

        status_b, result_b = _http_json(
            port_b,
            "POST",
            f"/rooms/{room_id}/messages",
            {
                "author": author_b,
                "content": content_b,
            },
            headers={
                "Idempotency-Key": idempotency_keys[1],
            },
        )

        assert status_b == 201
        assert result_b["message"]["seq"] == 3

        event_b_on_a = _read_sse_event(
            connection_a,
            response_a,
        )

        event_b_on_b = _read_sse_event(
            connection_b,
            response_b,
        )

        for event in (event_b_on_a, event_b_on_b):
            _assert_message_event(
                event,
                expected_event_seq=3,
                expected_message_seq=3,
                expected_author=author_b,
                expected_content=content_b,
            )

        # Verify persisted messages and their sequence numbers.
        stored = message_repository.get_messages(
            room_id,
            after_seq=0,
        )

        assert [
            message["seq"]
            for message in stored["messages"]
        ] == [1, 2, 3]

        assert [
            message["content"]
            for message in stored["messages"]
        ] == [
            "SSE replay seed",
            content_a,
            content_b,
        ]

        # Verify the persistent event history.
        raw_events = redis_conn.lrange(
            message_repository._event_history_key(room_id),
            0,
            -1,
        )

        events = [
            json.loads(raw_event)
            for raw_event in raw_events
        ]

        assert [
            event["event_seq"]
            for event in events
        ] == [1, 2, 3]

        assert [
            event["message_seq"]
            for event in events
        ] == [1, 2, 3]

        assert process_a.poll() is None
        assert process_b.poll() is None

    finally:
        # Close SSE connections before stopping the Flask processes.
        if response_a is not None:
            response_a.close()

        if response_b is not None:
            response_b.close()

        if connection_a is not None:
            connection_a.close()

        if connection_b is not None:
            connection_b.close()

        _stop_instance(process_b)
        _stop_instance(process_a)

        # Remove only the Redis keys created by this test.
        cleanup_keys = [
            message_repository._seq_key(room_id),
            message_repository._order_key(room_id),
            message_repository._messages_key(room_id),
            message_repository._event_seq_key(room_id),
            message_repository._event_history_key(room_id),
            message_repository._idempotency_key(
                room_id,
                seed_idempotency_key,
            ),
            room_repository._meta_key(room_id),
        ]

        cleanup_keys.extend(
            message_repository._idempotency_key(room_id, key)
            for key in idempotency_keys
        )

        redis_conn.delete(*cleanup_keys)
        redis_conn.srem(RoomRepository.ROOMS_KEY, room_id)