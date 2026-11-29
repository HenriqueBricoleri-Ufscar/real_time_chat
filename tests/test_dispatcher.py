
from queue import Empty

from app.services.event_dispatcher import (
    EventDispatcher,
    EVENT_QUEUE_OVERFLOW
)


dispatcher = EventDispatcher()

# Dois clientes conectados à sala 1.
client_a = dispatcher.subscribe(1)
client_b = dispatcher.subscribe(1)

# Um cliente conectado à sala 2.
client_c = dispatcher.subscribe(2)

event = {
    "event_seq": 1,
    "room_id": "1",
    "type": "message",
    "message_seq": 1,
    "data": {
        "author": "Henrique",
        "content": "Teste de distribuição"
    }
}

# Simula um evento recebido do Redis.
delivered = dispatcher.dispatch(
    "chat:rooms:1:events",
    event
)

assert delivered == 2

assert client_a.get(timeout=1) == event
assert client_b.get(timeout=1) == event

# O cliente da sala 2 não recebe o evento da sala 1.
try:
    client_c.get(timeout=0.1)
    raise AssertionError("Unexpected event received.")

except Empty:
    pass

# Remove um cliente.
dispatcher.unsubscribe(1, client_a)

assert dispatcher.subscriber_count(1) == 1
assert dispatcher.subscriber_count() == 2

# O cliente restante continua recebendo eventos.
event["event_seq"] = 2

delivered = dispatcher.dispatch(
    "chat:rooms:1:events",
    event
)

assert delivered == 1
assert client_b.get(timeout=1) == event

# Testa o comportamento de uma fila cheia.
small_dispatcher = EventDispatcher(max_queue_size=2)

client_d = small_dispatcher.subscribe(1)

small_dispatcher.dispatch("chat:rooms:1:events", {
    "room_id": "1",
    "event_seq": 1
})

small_dispatcher.dispatch("chat:rooms:1:events", {
    "room_id": "1",
    "event_seq": 2
})

# O terceiro evento provoca overflow.
small_dispatcher.dispatch("chat:rooms:1:events", {
    "room_id": "1",
    "event_seq": 3
})

assert client_d.overflowed

assert client_d.get(timeout=1) is EVENT_QUEUE_OVERFLOW

assert small_dispatcher.subscriber_count(1) == 0

print("All EventDispatcher tests passed.")
