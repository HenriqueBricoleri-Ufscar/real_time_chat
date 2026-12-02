import os

from dotenv import load_dotenv
from redis import Redis

load_dotenv()


class RedisConnectionHandle:
    """Create and reuse the application's Redis connection.

    REDIS_HOST, REDIS_PORT and REDIS_DB are the preferred environment
    variables. HOST, PORT and DB remain supported for compatibility with
    existing local .env files. DB_PORT is also accepted as a legacy port key
    because it was present in the previous .env.example.
    """

    def __init__(self) -> None:
        self.__host = (
            os.getenv("REDIS_HOST")
            or os.getenv("HOST")
            or "127.0.0.1"
        )

        raw_port = (
            os.getenv("REDIS_PORT")
            or os.getenv("PORT")
            or os.getenv("DB_PORT")
            or "6379"
        )

        raw_db = (
            os.getenv("REDIS_DB")
            or os.getenv("DB")
            or "0"
        )

        try:
            self.__port = int(raw_port)
        except (TypeError, ValueError) as exc:
            raise ValueError("Redis port must be an integer.") from exc

        try:
            self.__db = int(raw_db)
        except (TypeError, ValueError) as exc:
            raise ValueError("Redis DB index must be an integer.") from exc

        if not 1 <= self.__port <= 65535:
            raise ValueError("Redis port must be between 1 and 65535.")

        if self.__db < 0:
            raise ValueError("Redis DB index must be non-negative.")

        self.__connection: Redis | None = None

    def connect(self) -> Redis:
        """Return the cached Redis client, creating it on first use."""
        if self.__connection is None:
            self.__connection = Redis(
                host=self.__host,
                port=self.__port,
                db=self.__db,
                decode_responses=True,
                socket_connect_timeout=5,
                socket_timeout=5,
            )

        return self.__connection
