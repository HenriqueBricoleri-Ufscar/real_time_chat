from redis import Redis


class PresenceRepository:
    """Persists room presence and publishes presence transitions atomically.

    Presence is stored in a sorted set:
        chat:rooms:{room_id}:presence

    Each member is a user ID and its score is the last heartbeat timestamp
    in Unix milliseconds, according to Redis server time.

    The online/offline events use the same event sequence, history list and
    Pub/Sub channel as messages. This keeps one ordered SSE stream per room.
    """

    EVENT_HISTORY_LIMIT = 1000
    DEFAULT_EXPIRATION_BATCH_SIZE = 100
    MAX_EXPIRATION_BATCH_SIZE = 1000

    # Update the heartbeat and, only when the user is absent or already stale,
    # append/publish an online transition. Redis TIME avoids relying on clocks
    # from independent Flask replicas.
    HEARTBEAT_SCRIPT = """
        local time = redis.call("TIME")
        local now_ms = tonumber(time[1]) * 1000
            + math.floor(tonumber(time[2]) / 1000)

        local timeout_ms = tonumber(ARGV[3])
        local previous_score = redis.call("ZSCORE", KEYS[1], ARGV[1])
        local became_online = 0

        local function emit_event(event_type, data)
            local event_seq = redis.call("INCR", KEYS[2])
            local event = {
                event_seq = tonumber(event_seq),
                room_id = ARGV[2],
                type = event_type,
                data = data
            }
            local event_json = cjson.encode(event)

            redis.call("RPUSH", KEYS[4], event_json)
            redis.call(
                "LTRIM",
                KEYS[4],
                -tonumber(ARGV[4]),
                -1
            )
            redis.call("PUBLISH", KEYS[3], event_json)
        end

        if not previous_score then
            became_online = 1
        elseif tonumber(previous_score) <= (now_ms - timeout_ms) then
            -- The user crossed the inactivity threshold before the cleanup
            -- worker removed the member. Preserve both transitions in order.
            became_online = 1
            redis.call("ZREM", KEYS[1], ARGV[1])
            emit_event("user_offline", {
                user_id = ARGV[1],
                last_seen_ms = tonumber(previous_score),
                offline_at_ms = now_ms
            })
        end

        redis.call("ZADD", KEYS[1], now_ms, ARGV[1])

        if became_online == 1 then
            emit_event("user_online", {
                user_id = ARGV[1],
                last_seen_ms = now_ms
            })
        end

        return became_online
    """

    # Fetching active users and calculating the cutoff happen in one Lua
    # execution using Redis TIME, so the cutoff and the ZSET read are atomic.
    GET_ACTIVE_USERS_SCRIPT = """
        local time = redis.call("TIME")
        local now_ms = tonumber(time[1]) * 1000
            + math.floor(tonumber(time[2]) / 1000)
        local cutoff = now_ms - tonumber(ARGV[1])
        local exclusive_cutoff = "(" .. tostring(cutoff)

        return redis.call(
            "ZRANGEBYSCORE",
            KEYS[1],
            exclusive_cutoff,
            "+inf",
            "WITHSCORES"
        )
    """

    # Removal, event_seq increment, event history persistence and publication
    # are one atomic operation. Concurrent cleanup workers therefore cannot
    # publish more than one offline transition for the same ZSET member.
    EXPIRE_INACTIVE_USERS_SCRIPT = """
        local time = redis.call("TIME")
        local now_ms = tonumber(time[1]) * 1000
            + math.floor(tonumber(time[2]) / 1000)

        local cutoff = now_ms - tonumber(ARGV[1])

        -- O limite exclusivo garante que usuários com exatamente
        -- 30 segundos de inatividade ainda não sejam expirados.
        local exclusive_cutoff = "(" .. tostring(cutoff)

        local stale_users = redis.call(
            "ZRANGEBYSCORE",
            KEYS[1],
            "-inf",
            exclusive_cutoff,
            "WITHSCORES",
            "LIMIT",
            0,
            tonumber(ARGV[3])
        )

        local expired_users = {}

        for i = 1, #stale_users, 2 do
            local user_id = stale_users[i]
            local last_seen_ms = tonumber(stale_users[i + 1])
            local removed = redis.call("ZREM", KEYS[1], user_id)

            if removed == 1 then
                local event_seq = redis.call("INCR", KEYS[2])

                local event = {
                    event_seq = tonumber(event_seq),
                    room_id = ARGV[2],
                    type = "user_offline",
                    data = {
                        user_id = user_id,
                        last_seen_ms = last_seen_ms,
                        offline_at_ms = now_ms
                    }
                }

                local event_json = cjson.encode(event)

                redis.call("RPUSH", KEYS[4], event_json)

                redis.call(
                    "LTRIM",
                    KEYS[4],
                    -tonumber(ARGV[4]),
                    -1
                )

                redis.call("PUBLISH", KEYS[3], event_json)

                table.insert(expired_users, user_id)
            end
        end

        return expired_users
    """

    def __init__(self, redis_conn: Redis) -> None:
        self._conn = redis_conn
        
        self._heartbeat_script = self._conn.register_script(self.HEARTBEAT_SCRIPT)
        
        self._get_active_users_script = self._conn.register_script(self.GET_ACTIVE_USERS_SCRIPT)
        
        self._expire_inactive_users_script = self._conn.register_script(self.EXPIRE_INACTIVE_USERS_SCRIPT)

    @staticmethod
    def _presence_key(room_id: int) -> str:
        return f"chat:rooms:{room_id}:presence"

    @staticmethod
    def _event_seq_key(room_id: int) -> str:
        return f"chat:rooms:{room_id}:event_seq"

    @staticmethod
    def _event_history_key(room_id: int) -> str:
        return f"chat:rooms:{room_id}:event_history"

    @staticmethod
    def _events_channel(room_id: int) -> str:
        return f"chat:rooms:{room_id}:events"

    @staticmethod
    def _validate_room_id(room_id: int) -> None:
        if isinstance(room_id, bool) or not isinstance(room_id, int):
            raise TypeError("room_id must be an integer.")
        if room_id <= 0:
            raise ValueError("room_id must be positive.")

    @staticmethod
    def _validate_timeout(timeout_ms: int) -> None:
        if isinstance(timeout_ms, bool) or not isinstance(timeout_ms, int):
            raise TypeError("timeout_ms must be an integer.")
        if timeout_ms <= 0:
            raise ValueError("timeout_ms must be positive.")

    @staticmethod
    def _normalize_user_id(user_id: str | int) -> str:
        if isinstance(user_id, bool) or not isinstance(user_id, (str, int)):
            raise TypeError("user_id must be a string or integer.")

        normalized = str(user_id).strip()
        if not normalized:
            raise ValueError("user_id must not be empty.")

        return normalized

    def record_heartbeat(self, room_id: int, user_id: str | int, timeout_ms: int) -> bool:
        """Record a heartbeat and return True for a new online transition.

        Repeated heartbeats from a user who is still online only update its
        last-seen score. A missing or stale member generates one user_online
        event. A stale member is treated as offline even if the cleanup worker
        has not removed it yet.
        """
        self._validate_room_id(room_id)
        self._validate_timeout(timeout_ms)
        normalized_user_id = self._normalize_user_id(user_id)

        result = self._heartbeat_script(
            keys=[
                self._presence_key(room_id),
                self._event_seq_key(room_id),
                self._events_channel(room_id),
                self._event_history_key(room_id),
            ],
            args=[
                normalized_user_id,
                str(room_id),
                timeout_ms,
                self.EVENT_HISTORY_LIMIT,
            ],
        )

        return bool(int(result))

    def get_active_users(self, room_id: int, timeout_ms: int) -> list[dict[str, str | int]]:
        """Return users whose last heartbeat is newer than the timeout."""
        self._validate_room_id(room_id)
        self._validate_timeout(timeout_ms)

        raw_users = self._get_active_users_script(
            keys=[self._presence_key(room_id)],
            args=[timeout_ms],
        )

        if len(raw_users) % 2 != 0:
            raise RuntimeError("Redis returned an invalid presence ZSET result.")

        users = []
        for index in range(0, len(raw_users), 2):
            users.append(
                {
                    "user_id": str(raw_users[index]),
                    "last_seen_ms": int(float(raw_users[index + 1])),
                }
            )

        return users

    def expire_inactive_users(self, room_id: int, timeout_ms: int, batch_size: int = DEFAULT_EXPIRATION_BATCH_SIZE) -> list[str]:
        """Atomically mark one batch of stale users offline.

        The returned IDs are exactly the users removed by this invocation.
        Calling this method again (or concurrently from another process) will
        not emit duplicate user_offline events for already-removed members.
        """
        self._validate_room_id(room_id)
        self._validate_timeout(timeout_ms)

        if isinstance(batch_size, bool) or not isinstance(batch_size, int):
            raise TypeError("batch_size must be an integer.")
        if batch_size <= 0:
            raise ValueError("batch_size must be positive.")
        if batch_size > self.MAX_EXPIRATION_BATCH_SIZE:
            raise ValueError(
                f"batch_size must not exceed {self.MAX_EXPIRATION_BATCH_SIZE}."
            )

        result = self._expire_inactive_users_script(
            keys=[
                self._presence_key(room_id),
                self._event_seq_key(room_id),
                self._events_channel(room_id),
                self._event_history_key(room_id),
            ],
            args=[
                timeout_ms,
                str(room_id),
                batch_size,
                self.EVENT_HISTORY_LIMIT,
            ],
        )

        return [str(user_id) for user_id in (result or [])]
