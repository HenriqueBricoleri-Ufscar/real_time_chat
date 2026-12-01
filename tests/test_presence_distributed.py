"""End-to-end presence test using two independent Flask processes.

Requires the Redis instance configured by the project's .env file. The test
starts two real ``run.py`` processes, connects an SSE client to instance B,
changes presence through instance A, and verifies Redis Pub/Sub delivery and
atomic offline cleanup across both workers.
"""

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

from app.infrastructure.redis_client import RedisConnectionHandle
from app.repositories.message_repository import MessageRepository
from app.repositories.presence_repository import PresenceRepository
from app.repositories.room_repository import RoomRepository
from app.services.presence_service import PresenceService


pytestmark = pytest.mark.integration


PROJECT_ROOT = Path(__file__).resolve().parents[1]
SERVER_STARTUP_TIMEOUT_SECONDS = 20
OFFLINE_EVENT_TIMEOUT_SECONDS = 22


def _get_redis_connection_or_skip():
    """Use the same Redis configuration as run.py; skip if Redis is offline."""
    redis_conn = RedisConnectionHandle().connect()
    try:
        redis_conn.ping()
    except Exception as err:
        redis_conn.close()
        pytest.skip(f"Redis is unavailable for distributed integration test: {err}")
    return redis_conn


def _reserve_two_ports() -> tuple[int, int]:
    """Reserve two distinct ephemeral TCP ports, then release them."""
    sockets = []
    try:
        for _ in range(2):
            server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            server_socket.bind(("127.0.0.1", 0))
            sockets.append(server_socket)
        return sockets[0].getsockname()[1], sockets[1].getsockname()[1]
    finally:
        for server_socket in sockets:
            server_socket.close()


def _http_json(port: int, method: str, path: str, payload=None, timeout=3):
    body = None if payload is None else json.dumps(payload).encode("utf-8")
    headers = {}
    if body is not None:
        headers["Content-Type"] = "application/json"

    request = Request(
        f"http://127.0.0.1:{port}{path}",
        data=body,
        headers=headers,
        method=method,
    )

    try:
        with urlopen(request, timeout=timeout) as response:
            raw = response.read()
            return response.status, json.loads(raw) if raw else {}
    except HTTPError as err:
        raw = err.read()
        return err.code, json.loads(raw) if raw else {}


def _read_process_log(log_path: Path) -> str:
    try:
        return log_path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return "<server log unavailable>"


def _start_flask_instance(port: int, log_path: Path):
    env = os.environ.copy()
    env["PYTHONUNBUFFERED"] = "1"

    log_file = log_path.open("w", encoding="utf-8")
    process = subprocess.Popen(
        [sys.executable, "run.py", str(port)],
        cwd=PROJECT_ROOT,
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=log_file,
        stderr=subprocess.STDOUT,
    )
    # The child owns its duplicated file descriptor after Popen returns.
    log_file.close()
    return process


def _wait_until_ready(process, port: int, room_id: int, log_path: Path):
    deadline = time.monotonic() + SERVER_STARTUP_TIMEOUT_SECONDS
    last_error = None

    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise AssertionError(
                f"Flask process on port {port} exited with code {process.returncode}.\n"
                f"Log:\n{_read_process_log(log_path)}"
            )

        try:
            status, payload = _http_json(
                port,
                "GET",
                f"/rooms/{room_id}/presence",
                timeout=1,
            )
            if status == 200 and payload.get("room_id") == room_id:
                return
            last_error = f"HTTP {status}: {payload}"
        except (OSError, URLError, TimeoutError) as err:
            last_error = str(err)

        time.sleep(0.2)

    raise AssertionError(
        f"Flask process on port {port} did not become ready. Last error: {last_error}\n"
        f"Log:\n{_read_process_log(log_path)}"
    )


def _open_sse_connection(port: int, room_id: int):
    connection = HTTPConnection("127.0.0.1", port, timeout=OFFLINE_EVENT_TIMEOUT_SECONDS)
    connection.request("GET", f"/rooms/{room_id}/events")
    response = connection.getresponse()

    if response.status != 200:
        body = response.read().decode("utf-8", errors="replace")
        connection.close()
        raise AssertionError(
            f"SSE endpoint returned HTTP {response.status}: {body}"
        )

    if response.getheader("Content-Type", "").split(";", 1)[0] != "text/event-stream":
        connection.close()
        raise AssertionError("SSE endpoint returned an unexpected content type.")

    return connection, response


def _read_sse_event(connection: HTTPConnection, response, timeout: float):
    """Read and decode the next non-comment SSE event frame."""
    if connection.sock is not None:
        connection.sock.settimeout(timeout)

    fields: dict[str, str] = {}
    data_lines = []

    while True:
        try:
            raw_line = response.readline()
        except socket.timeout as err:
            raise AssertionError(
                f"Timed out after {timeout}s waiting for the next SSE event."
            ) from err

        if not raw_line:
            raise AssertionError("SSE connection closed before the expected event arrived.")

        line = raw_line.decode("utf-8", errors="replace").rstrip("\r\n")

        # SSE comments are keep-alive frames and do not represent events.
        if line.startswith(":"):
            continue

        if not line:
            if not fields and not data_lines:
                continue

            event = dict(fields)
            if data_lines:
                event["data"] = json.loads("\n".join(data_lines))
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


def _redis_now_ms(redis_conn) -> int:
    seconds, microseconds = redis_conn.time()
    return seconds * 1000 + microseconds // 1000


def _stop_process(process: subprocess.Popen) -> None:
    if process.poll() is not None:
        return

    process.terminate()
    try:
        process.wait(timeout=6)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=3)


def test_presence_and_sse_work_across_two_flask_processes(tmp_path):
    """Exercise online, deduplication, offline and rejoin across replicas."""
    redis_conn = _get_redis_connection_or_skip()
    room_repository = RoomRepository(redis_conn)
    message_repository = MessageRepository(redis_conn)

    room = room_repository.createRoom(f"distributed-presence-{uuid4().hex}")
    room_id = int(room["id"])
    user_id = f"distributed-user-{uuid4().hex}"
    idempotency_key = f"presence-sse-seed-{uuid4().hex}"

    port_a, port_b = _reserve_two_ports()
    log_a = tmp_path / "flask-a.log"
    log_b = tmp_path / "flask-b.log"
    process_a = None
    process_b = None
    sse_connection = None
    sse_response = None

    try:
        # A seed event ensures the SSE response begins with a replay frame.
        # This is necessary because the current EventService emits its first
        # keep-alive only after the configured 15-second wait when history is empty.
        seed_message, created = message_repository.send_message(
            room_id=room_id,
            author="integration-test",
            content="SSE replay seed",
            idempotency_key=idempotency_key,
        )
        assert created is True
        assert seed_message["seq"] == 1

        process_a = _start_flask_instance(port_a, log_a)
        process_b = _start_flask_instance(port_b, log_b)

        _wait_until_ready(process_a, port_a, room_id, log_a)
        _wait_until_ready(process_b, port_b, room_id, log_b)

        assert process_a.pid != process_b.pid

        # The stream is connected to B; the heartbeat will be sent to A.
        sse_connection, sse_response = _open_sse_connection(port_b, room_id)
        replay = _read_sse_event(
            sse_connection,
            sse_response,
            timeout=5,
        )
        assert replay["id"] == 1
        assert replay["event"] == "message"
        assert replay["data"]["message_seq"] == 1

        # 1. A new heartbeat through A is delivered live to SSE on B.
        status, online_result = _http_json(
            port_a,
            "POST",
            f"/rooms/{room_id}/heartbeat",
            {"user_id": user_id},
        )
        assert status == 200
        assert online_result["became_online"] is True

        online_event = _read_sse_event(
            sse_connection,
            sse_response,
            timeout=5,
        )
        assert online_event["id"] == 2
        assert online_event["event"] == "user_online"
        assert online_event["data"]["data"]["user_id"] == user_id

        # 2. B must observe the same presence state through its own API process.
        status, presence = _http_json(
            port_b,
            "GET",
            f"/rooms/{room_id}/presence",
        )
        assert status == 200
        assert presence["count"] == 1
        assert presence["users"][0]["user_id"] == user_id

        # 3. A repeated heartbeat must refresh presence without another event.
        status, repeated_result = _http_json(
            port_a,
            "POST",
            f"/rooms/{room_id}/heartbeat",
            {"user_id": user_id},
        )
        assert status == 200
        assert repeated_result["became_online"] is False

        raw_history = redis_conn.lrange(
            PresenceRepository._event_history_key(room_id),
            0,
            -1,
        )
        history = [json.loads(raw_event) for raw_event in raw_history]
        assert [event["event_seq"] for event in history] == [1, 2]
        assert [event["type"] for event in history] == ["message", "user_online"]

        # 4. Backdate the score to simulate the 30-second inactivity threshold.
        # Both independent Flask processes run a cleanup worker. Whichever
        # reaches Redis first removes the member and emits the offline event.
        stale_score = (
            _redis_now_ms(redis_conn)
            - PresenceService.OFFLINE_TIMEOUT_MS
            - 1
        )
        redis_conn.zadd(
            PresenceRepository._presence_key(room_id),
            {user_id: stale_score},
        )

        offline_event = _read_sse_event(
            sse_connection,
            sse_response,
            timeout=OFFLINE_EVENT_TIMEOUT_SECONDS,
        )
        assert offline_event["id"] == 3
        assert offline_event["event"] == "user_offline"
        assert offline_event["data"]["data"]["user_id"] == user_id

        # 5. Presence is now offline when queried through the other process.
        status, presence = _http_json(
            port_b,
            "GET",
            f"/rooms/{room_id}/presence",
        )
        assert status == 200
        assert presence["count"] == 0

        # 6. Concurrent cleanup workers must have produced exactly one offline
        #    transition, despite both processes running their own worker.
        raw_history = redis_conn.lrange(
            PresenceRepository._event_history_key(room_id),
            0,
            -1,
        )
        history = [json.loads(raw_event) for raw_event in raw_history]
        assert [event["event_seq"] for event in history] == [1, 2, 3]
        assert [event["type"] for event in history] == [
            "message",
            "user_online",
            "user_offline",
        ]
        offline_events = [event for event in history if event["type"] == "user_offline"]
        assert len(offline_events) == 1
        assert offline_events[0]["data"]["user_id"] == user_id

        # 7. A subsequent heartbeat re-enters online and is visible live on B.
        status, rejoin_result = _http_json(
            port_a,
            "POST",
            f"/rooms/{room_id}/heartbeat",
            {"user_id": user_id},
        )
        assert status == 200
        assert rejoin_result["became_online"] is True

        rejoin_event = _read_sse_event(
            sse_connection,
            sse_response,
            timeout=5,
        )
        assert rejoin_event["id"] == 4
        assert rejoin_event["event"] == "user_online"
        assert rejoin_event["data"]["data"]["user_id"] == user_id

        assert process_a.poll() is None
        assert process_b.poll() is None

    finally:
        if sse_response is not None:
            sse_response.close()
        if sse_connection is not None:
            sse_connection.close()

        if process_b is not None:
            _stop_process(process_b)
        if process_a is not None:
            _stop_process(process_a)

        redis_conn.delete(
            PresenceRepository._presence_key(room_id),
            PresenceRepository._event_seq_key(room_id),
            PresenceRepository._event_history_key(room_id),
            message_repository._seq_key(room_id),
            message_repository._order_key(room_id),
            message_repository._messages_key(room_id),
            message_repository._idempotency_key(room_id, idempotency_key),
            room_repository._meta_key(room_id),
        )
        redis_conn.srem(RoomRepository.ROOMS_KEY, room_id)
        redis_conn.close()
