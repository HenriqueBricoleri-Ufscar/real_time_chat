from flask import current_app
from flask_restful import Resource
from redis.exceptions import RedisError


class LivenessResource(Resource):
    """Report only whether the Flask HTTP process can serve requests.

    This endpoint deliberately does not contact Redis. A temporary Redis
    outage must not make Kubernetes restart every Flask replica.
    """

    def get(self):
        return {"status": "alive"}, 200


class ReadinessResource(Resource):
    """Report whether this replica can safely receive application traffic.

    Readiness requires both a working Redis connection and an active Redis
    Pub/Sub subscription. The latter is essential for cross-replica SSE
    delivery. A failed readiness check removes this Pod from Service
    endpoints without restarting its container.
    """

    def get(self):
        redis_conn = current_app.extensions.get("redis")
        if redis_conn is None:
            return {
                "status": "not_ready",
                "reason": "redis_client_not_initialized",
            }, 503

        try:
            redis_conn.ping()
        except RedisError:
            current_app.logger.warning(
                "Readiness check failed: Redis is unavailable."
            )
            return {
                "status": "not_ready",
                "reason": "redis_unavailable",
            }, 503

        subscriber = current_app.extensions.get("redis_subscriber")
        if subscriber is None:
            return {
                "status": "not_ready",
                "reason": "redis_subscriber_not_initialized",
            }, 503

        if not subscriber.is_ready:
            return {
                "status": "not_ready",
                "reason": "redis_subscriber_not_ready",
            }, 503

        return {"status": "ready"}, 200
