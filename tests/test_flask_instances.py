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
from app.repositories.presence_repository import PresenceRepository

pytestmark = pytest.mark.integration

PROJECT_ROOT = Path(__file__).resolve().parents[1]

SERVER_STARTUP_TIMEOUT_SECONDS = 20
SSE_CONNECT_TIMEOUT_SECONDS = 10
SSE_EVENT_TIMEOUT_SECONDS = 10
SSE_PRESENCE_TIMEOUT_SECONDS = 25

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

def _assert_message_event(
    event: dict,
    *,
    expected_event_seq: int,
    expected_message_seq: int,
    expected_author: str,
    expected_content: str,
) -> None:
    """Validate the structure and contents of an SSE message event."""

    assert event["id"] == expected_event_seq
    assert event["event"] == "message"

    payload = event["data"]

    assert payload["event_seq"] == expected_event_seq
    assert payload["type"] == "message"
    assert payload["message_seq"] == expected_message_seq

    assert payload["data"]["seq"] == expected_message_seq
    assert payload["data"]["author"] == expected_author
    assert payload["data"]["content"] == expected_content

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
    """Wait until Flask, Redis and Redis Pub/Sub are ready."""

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
                "/health/ready",
                timeout=1,
            )

            if (
                status == 200
                and payload.get("status") == "ready"
            ):
                # Also verify that the room-presence route is available.
                presence_status, presence_payload = _http_json(
                    port,
                    "GET",
                    f"/rooms/{room_id}/presence",
                    timeout=1,
                )

                if (
                    presence_status == 200
                    and presence_payload.get("room_id") == room_id
                ):
                    return

                last_error = (
                    f"Presence endpoint HTTP {presence_status}: "
                    f"{presence_payload}"
                )
            else:
                last_error = f"HTTP {status}: {payload}"

        except (OSError, URLError, TimeoutError) as error:
            last_error = str(error)

        time.sleep(0.2)

    raise AssertionError(
        f"Flask instance on port {port} did not become ready. "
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


def _assert_delete_event(
    event: dict,
    *,
    expected_event_seq: int,
    expected_message_seq: int,
) -> None:
    assert event["id"] == expected_event_seq
    assert event["event"] == "delete"

    payload = event["data"]

    assert payload["event_seq"] == expected_event_seq
    assert payload["type"] == "delete"
    assert payload["message_seq"] == expected_message_seq

    assert payload["data"]["seq"] == expected_message_seq
    assert payload["data"]["deleted"] is True
    assert payload["data"]["content"] is None


def _assert_presence_event(
    event: dict,
    *,
    expected_event_seq: int,
    expected_type: str,
    expected_user_id: str,
) -> None:
    assert event["id"] == expected_event_seq
    assert event["event"] == expected_type

    payload = event["data"]

    assert payload["event_seq"] == expected_event_seq
    assert payload["type"] == expected_type
    assert payload["data"]["user_id"] == expected_user_id


def test_messages_deletions_and_presence_cross_two_flask_instances(
    redis_conn,
    tmp_path,
):
    """
    Validate cross-instance delivery of:
    - Message creation.
    - Message deletion.
    - User online transition.
    - User offline transition.

    Both independent Flask processes share Redis, and both SSE clients
    must receive every event exactly once and in sequence order.
    """

    room_repository = RoomRepository(redis_conn)
    message_repository = MessageRepository(redis_conn)
    presence_repository = PresenceRepository(redis_conn)

    room = room_repository.createRoom(
        f"pytest-two-instances-{uuid4().hex}"
    )

    room_id = int(room["id"])

    author = "integration-test-user"

    seed_key = f"two-instance-seed-{uuid4().hex}"
    idempotency_key_a = f"two-instance-a-{uuid4().hex}"
    idempotency_key_b = f"two-instance-b-{uuid4().hex}"

    presence_user_id = f"presence-{uuid4().hex}"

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
        # --------------------------------------------------
        # 1. Seed an event for SSE replay.
        # --------------------------------------------------

        seed_message, seed_created = message_repository.send_message(
            room_id=room_id,
            author=author,
            content="SSE replay seed",
            idempotency_key=seed_key,
        )

        assert seed_created is True
        assert seed_message["seq"] == 1

        # --------------------------------------------------
        # 2. Start two independent Flask processes.
        # --------------------------------------------------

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

        # --------------------------------------------------
        # 3. Establish both SSE subscriptions.
        # --------------------------------------------------

        connection_a, response_a = _open_sse(
            port_a,
            room_id,
        )

        connection_b, response_b = _open_sse(
            port_b,
            room_id,
        )

        # Both instances must replay the same persistent event.
        seed_event_a = _read_sse_event(
            connection_a,
            response_a,
        )

        seed_event_b = _read_sse_event(
            connection_b,
            response_b,
        )

        for event in (seed_event_a, seed_event_b):
            _assert_message_event(
                event,
                expected_event_seq=1,
                expected_message_seq=1,
                expected_author=author,
                expected_content="SSE replay seed",
            )

        # --------------------------------------------------
        # 4. Create a message through Flask A.
        # --------------------------------------------------

        content_a = "Message created through Flask A"

        status_a, result_a = _http_json(
            port_a,
            "POST",
            f"/rooms/{room_id}/messages",
            {
                "author": author,
                "content": content_a,
            },
            headers={
                "Idempotency-Key": idempotency_key_a,
            },
        )

        assert status_a == 201

        message_a = result_a["message"]

        assert message_a["seq"] == 2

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
                expected_author=author,
                expected_content=content_a,
            )

        # --------------------------------------------------
        # 5. Create another message through Flask B.
        # --------------------------------------------------

        content_b = "Message created through Flask B"

        status_b, result_b = _http_json(
            port_b,
            "POST",
            f"/rooms/{room_id}/messages",
            {
                "author": author,
                "content": content_b,
            },
            headers={
                "Idempotency-Key": idempotency_key_b,
            },
        )

        assert status_b == 201

        message_b = result_b["message"]

        assert message_b["seq"] == 3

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
                expected_author=author,
                expected_content=content_b,
            )

        # --------------------------------------------------
        # 6. Delete the message through Flask B.
        # --------------------------------------------------

        delete_status, delete_result = _http_json(
            port_b,
            "DELETE",
            f"/rooms/{room_id}/messages/{message_a['seq']}",
            {
                "author": author,
            },
        )

        assert delete_status == 200
        assert delete_result["deleted"] is True

        deleted_message = delete_result["message"]

        assert deleted_message["seq"] == message_a["seq"]
        assert deleted_message["deleted"] is True

        delete_event_a = _read_sse_event(
            connection_a,
            response_a,
        )

        delete_event_b = _read_sse_event(
            connection_b,
            response_b,
        )

        for event in (delete_event_a, delete_event_b):
            _assert_delete_event(
                event,
                expected_event_seq=4,
                expected_message_seq=message_a["seq"],
            )

        # --------------------------------------------------
        # 7. Publish user_online through Flask A.
        # --------------------------------------------------

        heartbeat_status, heartbeat_result = _http_json(
            port_a,
            "POST",
            f"/rooms/{room_id}/heartbeat",
            {
                "user_id": presence_user_id,
            },
        )

        assert heartbeat_status == 200
        assert heartbeat_result["became_online"] is True

        online_event_a = _read_sse_event(
            connection_a,
            response_a,
        )

        online_event_b = _read_sse_event(
            connection_b,
            response_b,
        )

        for event in (online_event_a, online_event_b):
            _assert_presence_event(
                event,
                expected_event_seq=5,
                expected_type="user_online",
                expected_user_id=presence_user_id,
            )

        # --------------------------------------------------
        # 8. Query presence through Flask B.
        # --------------------------------------------------

        presence_status, presence_result = _http_json(
            port_b,
            "GET",
            f"/rooms/{room_id}/presence",
        )

        assert presence_status == 200
        assert presence_result["count"] == 1

        online_user_ids = {
            user["user_id"]
            for user in presence_result["users"]
        }

        assert presence_user_id in online_user_ids

        # A repeated heartbeat through B must not emit another
        # user_online event.
        repeated_status, repeated_result = _http_json(
            port_b,
            "POST",
            f"/rooms/{room_id}/heartbeat",
            {
                "user_id": presence_user_id,
            },
        )

        assert repeated_status == 200
        assert repeated_result["became_online"] is False

        assert redis_conn.get(
            message_repository._event_seq_key(room_id)
        ) == "5"

        # --------------------------------------------------
        # 9. Force an expired heartbeat and let the cleanup
        #    workers started by run.py publish user_offline.
        # --------------------------------------------------

        redis_seconds, redis_microseconds = redis_conn.time()

        now_ms = (
            int(redis_seconds) * 1000
            + int(redis_microseconds) // 1000
        )

        stale_score = now_ms - 31_000

        redis_conn.zadd(
            presence_repository._presence_key(room_id),
            {
                presence_user_id: stale_score,
            },
        )

        # The cleanup worker runs every 10 seconds.
        # Allow one worker interval plus scheduling margin.
        offline_event_a = _read_sse_event(
            connection_a,
            response_a,
            timeout=SSE_PRESENCE_TIMEOUT_SECONDS,
        )

        offline_event_b = _read_sse_event(
            connection_b,
            response_b,
            timeout=SSE_PRESENCE_TIMEOUT_SECONDS,
        )

        for event in (offline_event_a, offline_event_b):
            _assert_presence_event(
                event,
                expected_event_seq=6,
                expected_type="user_offline",
                expected_user_id=presence_user_id,
            )

        # --------------------------------------------------
        # 10. Confirm presence is now offline through Flask B.
        # --------------------------------------------------

        final_presence_status, final_presence = _http_json(
            port_b,
            "GET",
            f"/rooms/{room_id}/presence",
        )

        assert final_presence_status == 200
        assert final_presence["count"] == 0
        assert final_presence["users"] == []

        # --------------------------------------------------
        # 11. Confirm the deleted message is visible as a
        #     tombstone through the other Flask instance.
        # --------------------------------------------------

        messages_status, messages_result = _http_json(
            port_b,
            "GET",
            f"/rooms/{room_id}/messages?after_seq=0",
        )

        assert messages_status == 200

        stored_messages = messages_result["messages"]

        assert [
            message["seq"]
            for message in stored_messages
        ] == [1, 2, 3]

        deleted_from_shared_state = next(
            message
            for message in stored_messages
            if message["seq"] == message_a["seq"]
        )

        assert deleted_from_shared_state["deleted"] is True
        assert deleted_from_shared_state["content"] is None

        # --------------------------------------------------
        # 12. Verify one globally ordered event history.
        # --------------------------------------------------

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
        ] == [1, 2, 3, 4, 5, 6]

        assert [
            event["type"]
            for event in events
        ] == [
            "message",
            "message",
            "message",
            "delete",
            "user_online",
            "user_offline",
        ]

        assert sum(
            event["type"] == "user_online"
            for event in events
        ) == 1

        assert sum(
            event["type"] == "user_offline"
            for event in events
        ) == 1

        assert redis_conn.get(
            message_repository._seq_key(room_id)
        ) == "3"

        assert redis_conn.get(
            message_repository._event_seq_key(room_id)
        ) == "6"

        assert process_a.poll() is None
        assert process_b.poll() is None

    finally:
        # Close SSE connections before stopping Flask processes.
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

        # Remove only resources created by this test.
        cleanup_keys = [
            message_repository._seq_key(room_id),
            message_repository._order_key(room_id),
            message_repository._messages_key(room_id),
            message_repository._event_seq_key(room_id),
            message_repository._event_history_key(room_id),
            message_repository._idempotency_key(
                room_id,
                seed_key,
            ),
            message_repository._idempotency_key(
                room_id,
                idempotency_key_a,
            ),
            message_repository._idempotency_key(
                room_id,
                idempotency_key_b,
            ),
            presence_repository._presence_key(room_id),
            room_repository._meta_key(room_id),
        ]

        redis_conn.delete(*cleanup_keys)

        redis_conn.srem(
            RoomRepository.ROOMS_KEY,
            room_id,
        )