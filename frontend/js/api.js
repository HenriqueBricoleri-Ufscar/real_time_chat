export const API_CONFIG = Object.freeze({
    BASE: "/api",
    USER_STORAGE_KEY: "realtime_chat_username",
    HEARTBEAT_INTERVAL: 10000,
    MESSAGE_RETRIES: 3,
    MESSAGE_MAX_LENGTH: 1000,
    USER_MAX_LENGTH: 80,
    ROOM_MAX_LENGTH: 80,

    // Contrato confirmado nas rotas e repositórios Flask.
    FIELDS: Object.freeze({
        room: Object.freeze({
            id: "id",
            name: "name",
            createdAt: "created_at"
        }),
        message: Object.freeze({
            id: "id",
            seq: "seq",
            author: "author",
            content: "content",
            createdAt: "created_at",
            deleted: "deleted",
            deletedAt: "deleted_at"
        }),
        event: Object.freeze({
            sequence: "event_seq",
            roomId: "room_id",
            type: "type",
            messageSequence: "message_seq",
            data: "data"
        }),
        presence: Object.freeze({
            users: "users",
            userId: "user_id",
            count: "count"
        })
    }),

    EVENTS: Object.freeze({
        MESSAGE: "message",
        DELETE: "delete",
        ONLINE: "user_online",
        OFFLINE: "user_offline"
    })
});

export class APIError extends Error {
    constructor(message, status = 0, payload = null) {
        super(message);
        this.name = "APIError";
        this.status = status;
        this.payload = payload;
    }
}

async function request(path, options = {}) {
    let response;

    try {
        response = await fetch(`${API_CONFIG.BASE}${path}`, {
            ...options,
            headers: {
                ...(options.body ? {
                    "Content-Type": "application/json"
                } : {}),
                ...options.headers
            }
        });
    } catch (error) {
        throw new APIError(
            `Falha de conexão: ${error.message}`,
            0
        );
    }

    const contentType = response.headers.get("Content-Type") || "";
    let payload = null;

    if (contentType.includes("application/json")) {
        try {
            payload = await response.json();
        } catch {
            payload = null;
        }
    } else if (!response.ok) {
        payload = { error: await response.text() };
    }

    if (!response.ok) {
        const message =
            payload?.error ||
            payload?.Error ||
            `Erro HTTP ${response.status}`;

        throw new APIError(message, response.status, payload);
    }

    return {
        status: response.status,
        data: payload
    };
}

function encodeId(id) {
    return encodeURIComponent(String(id));
}

export function normalizeRoom(room) {
    return {
        id: room?.id,
        name: String(room?.name ?? "Sem nome"),
        createdAt: room?.created_at ?? null
    };
}

export function normalizeMessage(message) {
    return {
        id: message?.id ?? message?.seq,
        seq: Number(message?.seq ?? message?.id),
        author: String(message?.author ?? "Desconhecido"),
        content: message?.content == null
            ? ""
            : String(message.content),
        createdAt: message?.created_at ?? null,
        deleted: Boolean(message?.deleted),
        deletedAt: message?.deleted_at ?? null
    };
}

export function normalizePresence(payload) {
    const users = Array.isArray(payload?.users)
        ? payload.users
        : [];

    return users.map(user => ({
        userId: String(user?.user_id ?? ""),
        lastSeen: user?.last_seen_ms ?? null
    })).filter(user => user.userId);
}

export const api = {
    async listRooms() {
        const result = await request("/rooms");
        const rooms = result.data?.rooms;

        if (!Array.isArray(rooms)) {
            throw new APIError(
                "Resposta inválida ao listar salas.",
                result.status,
                result.data
            );
        }

        return rooms.map(normalizeRoom);
    },

    async createRoom(name) {
        const result = await request("/rooms", {
            method: "POST",
            body: JSON.stringify({ name })
        });

        return normalizeRoom(result.data?.room);
    },

    async getMessages(roomId, afterSeq = 0) {
        const query = new URLSearchParams({
            after_seq: String(afterSeq)
        });

        const result = await request(
            `/rooms/${encodeId(roomId)}/messages?${query}`
        );

        const messages = result.data?.messages;

        if (!Array.isArray(messages)) {
            throw new APIError(
                "Resposta inválida ao consultar mensagens.",
                result.status,
                result.data
            );
        }

        return {
            messages: messages.map(normalizeMessage),
            historyTruncated: Boolean(
                result.data?.history_truncated
            )
        };
    },

    async sendMessage(roomId, author, content, idempotencyKey) {
        return request(
            `/rooms/${encodeId(roomId)}/messages`,
            {
                method: "POST",
                headers: {
                    "Idempotency-Key": idempotencyKey
                },
                body: JSON.stringify({
                    author,
                    content
                })
            }
        );
    },

    async deleteMessage(roomId, messageSeq, author) {
        const result = await request(
            `/rooms/${encodeId(roomId)}/messages/${encodeId(messageSeq)}`,
            {
                method: "DELETE",
                body: JSON.stringify({ author })
            }
        );

        return result.data?.message
            ? normalizeMessage(result.data.message)
            : null;
    },

    async heartbeat(roomId, userId) {
        const result = await request(
            `/rooms/${encodeId(roomId)}/heartbeat`,
            {
                method: "POST",
                body: JSON.stringify({
                    user_id: userId
                })
            }
        );

        return result.data;
    },

    async getPresence(roomId) {
        const result = await request(
            `/rooms/${encodeId(roomId)}/presence`
        );

        return normalizePresence(result.data);
    },

    eventsUrl(roomId, afterSeq) {
        const query = new URLSearchParams({
            after_seq: String(afterSeq)
        });

        return `${API_CONFIG.BASE}/rooms/${encodeId(roomId)}/events?${query}`;
    }
};