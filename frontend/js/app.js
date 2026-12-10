import {
    API_CONFIG,
    APIError,
    api,
    normalizeMessage
} from "./api.js";

const state = {
    username: localStorage.getItem(API_CONFIG.USER_STORAGE_KEY) || "",
    activeRoom: null,
    rooms: [],
    messages: new Map(),
    lastMessageSeq: 0,
    lastEventSeq: 0,
    eventSource: null,
    heartbeatTimer: null,
    onlineUsers: new Set(),
    sending: false,

    connectionGeneration: 0,
    resyncing: false,
    resyncAttempts: 0
};

const $ = id => document.getElementById(id);

const elements = {
    roomList: $("room-list"),
    refreshRooms: $("refresh-rooms"),
    createRoom: $("create-room"),
    roomDialog: $("room-dialog"),
    roomForm: $("room-form"),
    roomName: $("room-name-input"),
    cancelRoom: $("cancel-room"),

    userDialog: $("user-dialog"),
    userForm: $("user-form"),
    username: $("username-input"),
    userDialogTitle: $("user-dialog-title"),
    cancelUser: $("cancel-user"),

    currentUsername: $("current-username"),
    currentAvatar: $("current-avatar"),
    changeUser: $("change-user"),

    activeRoomName: $("active-room-name"),
    messagesList: $("messages-list"),
    chatContent: $("chat-content"),
    welcomeScreen: $("welcome-screen"),
    messageForm: $("message-form"),
    messageInput: $("message-input"),
    sendButton: $("send-button"),

    onlineList: $("online-list"),
    onlineCount: $("online-count"),

    connectionLabel: $("connection-label"),
    connectionDot: $("connection-dot"),
    headerConnectionDot: $("header-connection-dot"),

    toastContainer: $("toast-container"),
    sidebar: $("sidebar"),
    sidebarOverlay: $("sidebar-overlay"),
    mobileMenu: $("mobile-menu")
};

function toast(message, type = "error") {
    const node = document.createElement("div");
    node.className = `toast ${type}`;
    node.textContent = message;

    elements.toastContainer.appendChild(node);

    setTimeout(() => node.remove(), 4000);
}

function hashName(name) {
    let hash = 0;

    for (let i = 0; i < name.length; i++) {
        hash = ((hash << 5) - hash) + name.charCodeAt(i);
        hash |= 0;
    }

    return Math.abs(hash);
}

function avatarColor(name) {
    const hue = hashName(name) % 360;
    return `hsl(${hue}, 52%, 42%)`;
}

function makeAvatar(name, className = "avatar") {
    const avatar = document.createElement("div");
    avatar.className = className;
    avatar.textContent = name.trim().charAt(0).toUpperCase() || "?";
    avatar.style.backgroundColor = avatarColor(name);
    return avatar;
}

function formatTime(timestamp) {
    if (!timestamp) return "--:--";

    const date = new Date(timestamp);

    if (Number.isNaN(date.getTime())) return "--:--";

    return date.toLocaleTimeString("pt-BR", {
        hour: "2-digit",
        minute: "2-digit"
    });
}

function timestampValue(timestamp) {
    const value = new Date(timestamp || 0).getTime();
    return Number.isNaN(value) ? 0 : value;
}

function isNearBottom() {
    const el = elements.messagesList;
    return el.scrollHeight - el.scrollTop - el.clientHeight < 130;
}

function scrollToBottom() {
    elements.messagesList.scrollTop =
        elements.messagesList.scrollHeight;
}

function updateConnection(status) {
    const labels = {
        connected: "Conectado",
        reconnecting: "Reconectando...",
        disconnected: "Desconectado"
    };

    elements.connectionLabel.textContent = labels[status];

    for (const dot of [
        elements.connectionDot,
        elements.headerConnectionDot
    ]) {
        dot.className = `connection-dot ${status}`;
    }

    elements.connectionDot.title = labels[status];
}

function updateUserPanel() {
    elements.currentUsername.textContent = state.username;
    elements.currentAvatar.textContent =
        state.username.charAt(0).toUpperCase() || "?";

    elements.currentAvatar.style.backgroundColor =
        avatarColor(state.username);
}

function showUserDialog(required = false) {
    elements.userDialogTitle.textContent = required
        ? "Como devemos chamar você?"
        : "Trocar nome de usuário";

    elements.username.value = state.username;
    elements.cancelUser.hidden = required;

    elements.userDialog.showModal();
    elements.username.focus();
}

function closeSidebar() {
    elements.sidebar.classList.remove("open");
    elements.sidebarOverlay.classList.remove("visible");
}

function openSidebar() {
    elements.sidebar.classList.add("open");
    elements.sidebarOverlay.classList.add("visible");
}

function renderRooms() {
    elements.roomList.replaceChildren();

    if (!state.rooms.length) {
        const empty = document.createElement("div");
        empty.className = "empty-sidebar";
        empty.textContent = "Nenhuma sala encontrada.";
        elements.roomList.appendChild(empty);
        return;
    }

    for (const room of state.rooms) {
        const item = document.createElement("div");
        item.className = "room-item";

        if (
            state.activeRoom &&
            String(state.activeRoom.id) === String(room.id)
        ) {
            item.classList.add("active");
        }

        const hash = document.createElement("span");
        hash.className = "hash";
        hash.textContent = "#";

        const name = document.createElement("span");
        name.className = "room-name";
        name.textContent = room.name;

        item.append(hash, name);
        item.addEventListener("click", () => enterRoom(room));

        elements.roomList.appendChild(item);
    }
}

async function loadRooms() {
    elements.refreshRooms.disabled = true;

    try {
        state.rooms = await api.listRooms();
        renderRooms();
    } catch (error) {
        toast(`Não foi possível listar as salas: ${error.message}`);
    } finally {
        elements.refreshRooms.disabled = false;
    }
}

function stopRoomConnections() {
    // Invalida callbacks e recuperações pertencentes à conexão anterior.
    state.connectionGeneration++;

    if (state.eventSource) {
        state.eventSource.close();
        state.eventSource = null;
    }

    if (state.heartbeatTimer) {
        clearInterval(state.heartbeatTimer);
        state.heartbeatTimer = null;
    }

    state.resyncing = false;
    state.resyncAttempts = 0;

    updateConnection("disconnected");
}

function clearMessages() {
    state.messages.clear();
    state.lastMessageSeq = 0;
    state.lastEventSeq = 0;
    elements.messagesList.replaceChildren();
}

async function enterRoom(room) {
    stopRoomConnections();

    state.activeRoom = room;
    state.onlineUsers.clear();

    clearMessages();
    renderRooms();
    renderPresence();

    elements.activeRoomName.textContent = room.name;
    elements.welcomeScreen.classList.add("hidden");
    elements.messageInput.disabled = false;
    elements.sendButton.disabled = false;
    elements.messageInput.placeholder =
        `Conversar em #${room.name}`;

    closeSidebar();

    try {
        const history = await api.getMessages(room.id, 0);

        if (
            !state.activeRoom ||
            String(state.activeRoom.id) !== String(room.id)
        ) {
            return;
        }

        for (const message of history.messages) {
            insertMessage(message, false);
        }

        if (history.historyTruncated) {
            toast(
                "Parte do histórico antigo não está mais disponível.",
                "error"
            );
        }

        scrollToBottom();

        /*
         * O backend possui duas sequências independentes:
         * message.seq e event.event_seq.
         * A primeira não pode ser usada como cursor da segunda.
         * Por isso, iniciamos o replay de eventos em zero e
         * deduplicamos mensagens pelo campo message.seq.
         */
        connectEvents(room.id, 0);

        await refreshPresence(room.id);

        await sendHeartbeat(room.id);

        state.heartbeatTimer = setInterval(
            () => sendHeartbeat(room.id),
            API_CONFIG.HEARTBEAT_INTERVAL
        );

    } catch (error) {
        toast(`Erro ao entrar na sala: ${error.message}`);
    }
}

function isCurrentRoomConnection(roomId, generation) {
    return (
        generation === state.connectionGeneration &&
        state.activeRoom !== null &&
        String(state.activeRoom.id) === String(roomId)
    );
}

function isCurrentEventSource(source, roomId, generation) {
    return (
        state.eventSource === source &&
        isCurrentRoomConnection(roomId, generation)
    );
}

/**
 * Reconstrói o estado atual da sala usando as APIs REST.
 *
 * GET /rooms/{id}/messages?after_seq=0
 * GET /rooms/{id}/presence
 *
 * O snapshot substitui o estado local: não basta adicionar
 * mensagens, pois eventos de exclusão também podem ter sido perdidos.
 */
async function synchronizeRoomSnapshot(roomId, generation) {
    const [history, users] = await Promise.all([
        api.getMessages(roomId, 0),
        api.getPresence(roomId)
    ]);

    // A sala pode ter sido trocada enquanto as requisições estavam ativas.
    if (!isCurrentRoomConnection(roomId, generation)) {
        return false;
    }

    const shouldScroll = isNearBottom();

    // Reconstrói integralmente as mensagens retidas no Redis.
    state.messages.clear();
    state.lastMessageSeq = 0;

    for (const message of history.messages) {
        state.messages.set(message.seq, message);

        state.lastMessageSeq = Math.max(
            state.lastMessageSeq,
            message.seq
        );
    }

    // Reconstrói a presença atual, em vez de reaplicar eventos antigos.
    state.onlineUsers = new Set(
        users.map(user => user.userId)
    );

    renderMessages();
    renderPresence();

    if (shouldScroll) {
        scrollToBottom();
    }

    if (history.historyTruncated) {
        toast(
            "O histórico antigo de mensagens também sofreu retenção. As mensagens atualmente disponíveis foram sincronizadas."
        );
    }

    return true;
}

/**
 * Trata o evento de controle history_truncated.
 *
 * O latest_seq representa o último evento incluído no snapshot
 * de histórico que o servidor consultou ao abrir o fluxo.
 */
async function handleHistoryTruncated(
    event,
    source,
    roomId,
    generation
) {
    if (!isCurrentEventSource(source, roomId, generation)) {
        return;
    }

    if (state.resyncing) {
        return;
    }

    const payload = parseEvent(event);

    if (!payload) {
        return;
    }

    const latestSeq = Number(payload.latest_seq);

    if (
        !Number.isSafeInteger(latestSeq) ||
        latestSeq < 0
    ) {
        toast("O servidor enviou um cursor de recuperação inválido.");
        return;
    }

    state.resyncing = true;

    // Interrompe o fluxo que contém uma lacuna irrecuperável.
    source.close();

    if (state.eventSource === source) {
        state.eventSource = null;
    }

    updateConnection("reconnecting");

    try {
        const synchronized = await synchronizeRoomSnapshot(
            roomId,
            generation
        );

        if (!synchronized) {
            return;
        }

        EventSeq = latestSeq;
        state.resyncAttempts = 0;

        toast(
            "Fluxo recuperado: mensagens e presença foram sincronizadas.",
            "success"
        );

        connectEvents(
            roomId,
            state.lastEventSeq,
            generation
        );

    } catch (error) {
        if (!isCurrentRoomConnection(roomId, generation)) {
            return;
        }

        state.resyncAttempts++;

        const attempt = state.resyncAttempts;
        const maxAttempts = 3;

        if (attempt <= maxAttempts) {
            toast(
                `Falha ao sincronizar a sala. Nova tentativa ${attempt}/${maxAttempts}: ${error.message}`
            );

            // Backoff simples para evitar reconexões em sequência.
            window.setTimeout(() => {
                if (
                    isCurrentRoomConnection(roomId, generation) &&
                    !state.eventSource
                ) {
                    connectEvents(
                        roomId,
                        state.lastEventSeq,
                        generation
                    );
                }
            }, 1000 * attempt);

        } else {
            updateConnection("disconnected");

            toast(
                "Não foi possível recuperar a sala após três tentativas. Entre novamente na sala para tentar sincronizar o estado."
            );
        }

    } finally {
        if (generation === state.connectionGeneration) {
            state.resyncing = false;
        }
    }
}

function connectEvents(
    roomId,
    cursor,
    generation = state.connectionGeneration
) {
    if (!isCurrentRoomConnection(roomId, generation)) {
        return;
    }

    if (state.eventSource) {
        state.eventSource.close();
        state.eventSource = null;
    }

    const source = new EventSource(
        api.eventsUrl(roomId, cursor)
    );

    state.eventSource = source;

    source.onopen = () => {
        if (isCurrentEventSource(source, roomId, generation)) {
            updateConnection("connected");
        }
    };

    source.onerror = () => {
        if (isCurrentEventSource(source, roomId, generation)) {
            updateConnection("reconnecting");
        }
    };

    source.addEventListener("message", event => {
        if (!isCurrentEventSource(source, roomId, generation)) {
            return;
        }

        handleMessageEvent(event);
    });

    source.addEventListener("delete", event => {
        if (!isCurrentEventSource(source, roomId, generation)) {
            return;
        }

        handleDeleteEvent(event);
    });

    source.addEventListener("user_online", event => {
        if (!isCurrentEventSource(source, roomId, generation)) {
            return;
        }

        handlePresenceEvent(event, true);
    });

    source.addEventListener("user_offline", event => {
        if (!isCurrentEventSource(source, roomId, generation)) {
            return;
        }

        handlePresenceEvent(event, false);
    });

    source.addEventListener("presence", event => {
        if (!isCurrentEventSource(source, roomId, generation)) {
            return;
        }

        handleGenericPresenceEvent(event);
    });

    source.addEventListener("history_truncated", event => {
        handleHistoryTruncated(
            event,
            source,
            roomId,
            generation
        );
    });

    source.addEventListener("resync", () => {
        if (!isCurrentEventSource(source, roomId, generation)) {
            return;
        }

        toast(
            "Fluxo SSE interrompido. Reconectando para recuperar eventos."
        );

        source.close();

        if (state.eventSource === source) {
            state.eventSource = null;
        }

        connectEvents(
            roomId,
            state.lastEventSeq,
            generation
        );
    });
}

function parseEvent(event) {
    try {
        return JSON.parse(event.data);
    } catch {
        toast("O servidor enviou um evento inválido.");
        return null;
    }
}

function updateEventCursor(event) {
    const id = Number(event.lastEventId);

    if (
        Number.isSafeInteger(id) &&
        id >= 0
    ) {
        state.lastEventSeq = Math.max(
            state.lastEventSeq,
            id
        );
    }
}

function handleMessageEvent(event) {
    const payload = parseEvent(event);

    if (!payload) return;

    updateEventCursor(event);

    const message = normalizeMessage(
        payload.data || payload
    );

    insertMessage(message, true);
}

function handleDeleteEvent(event) {
    const payload = parseEvent(event);

    if (!payload) return;

    updateEventCursor(event);

    const message = normalizeMessage(
        payload.data || payload
    );

    markDeleted(message.seq, message);
}

function handlePresenceEvent(event, online) {
    const payload = parseEvent(event);

    if (!payload) return;

    updateEventCursor(event);

    const data = payload.data || payload;
    const userId = String(data.user_id ?? "");

    if (!userId) return;

    if (online) {
        state.onlineUsers.add(userId);
    } else {
        state.onlineUsers.delete(userId);
    }

    renderPresence();
}

function handleGenericPresenceEvent(event) {
    const payload = parseEvent(event);

    if (!payload) return;

    updateEventCursor(event);

    const data = payload.data || payload;
    const users = Array.isArray(data.users)
        ? data.users
        : [];

    state.onlineUsers = new Set(
        users.map(user => String(user.user_id))
    );

    renderPresence();
}

function insertMessage(message, shouldScroll = true) {
    if (!message || !Number.isFinite(message.seq)) return;

    if (state.messages.has(message.seq)) return;

    const nearBottom = isNearBottom();

    state.messages.set(message.seq, message);

    state.lastMessageSeq = Math.max(
        state.lastMessageSeq,
        message.seq
    );

    renderMessages();

    if (shouldScroll && nearBottom) {
        scrollToBottom();
    }
}

function markDeleted(sequence, updatedMessage = null) {
    const existing = state.messages.get(Number(sequence));

    if (!existing) {
        // A exclusão pode chegar antes do carregamento da mensagem.
        return;
    }

    if (updatedMessage) {
        state.messages.set(Number(sequence), updatedMessage);
    } else {
        state.messages.set(Number(sequence), {
            ...existing,
            deleted: true,
            content: ""
        });
    }

    renderMessages();
}

function createDeleteIcon() {
    const svg = document.createElementNS(
        "http://www.w3.org/2000/svg",
        "svg"
    );

    svg.setAttribute("viewBox", "0 0 24 24");
    svg.setAttribute("aria-hidden", "true");

    const path = document.createElementNS(
        "http://www.w3.org/2000/svg",
        "path"
    );

    path.setAttribute(
        "d",
        "M4 7h16M10 11v6m4-6v6M5 7l1 14h12l1-14M9 7V4h6v3"
    );

    path.setAttribute("fill", "none");
    path.setAttribute("stroke", "currentColor");
    path.setAttribute("stroke-width", "1.8");
    path.setAttribute("stroke-linecap", "round");
    path.setAttribute("stroke-linejoin", "round");

    svg.appendChild(path);
    return svg;
}

function renderMessages() {
    const fragment = document.createDocumentFragment();

    const messages = [...state.messages.values()]
        .sort((a, b) => a.seq - b.seq);

    let previous = null;

    for (const message of messages) {
        const previousTime = timestampValue(
            previous?.createdAt
        );

        const currentTime = timestampValue(
            message.createdAt
        );

        const grouped =
            previous &&
            previous.author === message.author &&
            currentTime >= previousTime &&
            currentTime - previousTime <= 5 * 60 * 1000;

        const group = document.createElement("article");
        group.className = "message-group";

        if (grouped) {
            group.classList.add("grouped");
        }

        if (!grouped) {
            const avatar = makeAvatar(
                message.author,
                "avatar message-avatar"
            );
            group.appendChild(avatar);
        } else {
            const placeholder = document.createElement("div");
            placeholder.className = "avatar message-avatar";
            group.appendChild(placeholder);
        }

        const body = document.createElement("div");
        body.className = "message-body";

        if (!grouped) {
            const header = document.createElement("div");
            header.className = "message-header";

            const author = document.createElement("span");
            author.className = "message-author";
            author.textContent = message.author;
            author.style.color = avatarColor(message.author);

            const time = document.createElement("time");
            time.className = "message-time";
            time.textContent = formatTime(message.createdAt);

            header.append(author, time);
            body.appendChild(header);
        }

        const text = document.createElement("div");

        if (message.deleted) {
            text.className = "deleted-message";
            text.textContent = "Mensagem apagada";
        } else {
            text.className = "message-text";
            text.textContent = message.content;
        }

        body.appendChild(text);
        group.appendChild(body);

        if (
            !message.deleted &&
            message.author === state.username
        ) {
            const actions = document.createElement("div");
            actions.className = "message-actions";

            const button = document.createElement("button");
            button.className = "delete-button";
            button.type = "button";
            button.title = "Excluir mensagem";
            button.setAttribute(
                "aria-label",
                "Excluir mensagem"
            );

            button.appendChild(createDeleteIcon());

            button.addEventListener("click", () => {
                deleteMessage(message.seq);
            });

            actions.appendChild(button);
            group.appendChild(actions);
        }

        fragment.appendChild(group);
        previous = message;
    }

    elements.messagesList.replaceChildren(fragment);
}

async function deleteMessage(sequence) {
    if (!state.activeRoom) return;

    try {
        const deleted = await api.deleteMessage(
            state.activeRoom.id,
            sequence,
            state.username
        );

        if (deleted) {
            markDeleted(sequence, deleted);
        }

        toast("Solicitação de exclusão processada.", "success");

    } catch (error) {
        if (error.status === 403) {
            toast("Você não pode excluir mensagens de outro usuário.");
        } else if (error.status === 404) {
            toast("Mensagem não encontrada ou removida do histórico.");
        } else {
            toast(`Falha ao excluir mensagem: ${error.message}`);
        }
    }
}

async function refreshPresence(roomId) {
    try {
        const users = await api.getPresence(roomId);

        if (
            !state.activeRoom ||
            String(state.activeRoom.id) !== String(roomId)
        ) {
            return;
        }

        state.onlineUsers = new Set(
            users.map(user => user.userId)
        );

        renderPresence();

    } catch (error) {
        toast(`Não foi possível consultar presença: ${error.message}`);
    }
}

function renderPresence() {
    elements.onlineList.replaceChildren();

    const users = [...state.onlineUsers].sort((a, b) =>
        a.localeCompare(b, "pt-BR")
    );

    elements.onlineCount.textContent = String(users.length);

    if (!users.length) {
        const empty = document.createElement("p");
        empty.className = "members-empty";
        empty.textContent = "Nenhum usuário online.";
        elements.onlineList.appendChild(empty);
        return;
    }

    for (const username of users) {
        const item = document.createElement("div");
        item.className = "online-user";

        const avatar = makeAvatar(
            username,
            "avatar online-avatar"
        );

        const name = document.createElement("span");
        name.className = "online-name";
        name.textContent = username;

        const dot = document.createElement("span");
        dot.className = "online-status";

        item.append(avatar, name, dot);
        elements.onlineList.appendChild(item);
    }
}

async function sendHeartbeat(roomId) {
    if (
        !state.activeRoom ||
        String(state.activeRoom.id) !== String(roomId) ||
        !state.username
    ) {
        return;
    }

    try {
        await api.heartbeat(roomId, state.username);
    } catch (error) {
        console.warn("Heartbeat não enviado:", error.message);
    }
}

async function sendMessage() {
    if (state.sending || !state.activeRoom) return;

    const content = elements.messageInput.value;

    if (!content.trim()) return;

    if (content.length > API_CONFIG.MESSAGE_MAX_LENGTH) {
        toast("A mensagem ultrapassa o limite de 1000 caracteres.");
        return;
    }

    state.sending = true;
    elements.sendButton.disabled = true;

    const roomId = state.activeRoom.id;
    const author = state.username;

    // Uma chave por operação lógica, preservada nas retentativas.
    const idempotencyKey = crypto.randomUUID();

    let succeeded = false;
    let lastError = null;

    try {
        for (
            let attempt = 1;
            attempt <= API_CONFIG.MESSAGE_RETRIES;
            attempt++
        ) {
            try {
                const result = await api.sendMessage(
                    roomId,
                    author,
                    content,
                    idempotencyKey
                );

                if (result.status === 201 || result.status === 200) {
                    succeeded = true;
                    break;
                }

                throw new APIError(
                    "Resposta inesperada ao enviar mensagem.",
                    result.status
                );

            } catch (error) {
                lastError = error;

                if (error.status === 422) {
                    toast(
                        "Conflito de idempotência: a chave já foi usada com outro conteúdo."
                    );
                    break;
                }

                if (
                    error.status > 0 &&
                    error.status < 500
                ) {
                    toast(`Não foi possível enviar: ${error.message}`);
                    break;
                }

                if (attempt < API_CONFIG.MESSAGE_RETRIES) {
                    await new Promise(resolve =>
                        setTimeout(resolve, 400 * attempt)
                    );
                }
            }
        }

        if (succeeded) {
            // A mensagem só é renderizada quando chega pelo SSE.
            elements.messageInput.value = "";
            elements.messageInput.style.height = "auto";
        } else if (lastError) {
            toast(
                `Falha no envio após as tentativas: ${lastError.message}`
            );
        }

    } finally {
        state.sending = false;
        elements.sendButton.disabled = !state.activeRoom;
        elements.messageInput.focus();
    }
}

async function createRoom(name) {
    try {
        const room = await api.createRoom(name);

        await loadRooms();

        elements.roomDialog.close();

        const created = state.rooms.find(
            item => String(item.id) === String(room.id)
        ) || room;

        await enterRoom(created);

        toast("Sala criada com sucesso.", "success");

    } catch (error) {
        toast(`Não foi possível criar a sala: ${error.message}`);
    }
}

function bindEvents() {
    elements.refreshRooms.addEventListener("click", loadRooms);

    elements.createRoom.addEventListener("click", () => {
        elements.roomName.value = "";
        elements.roomDialog.showModal();
        elements.roomName.focus();
    });

    elements.cancelRoom.addEventListener("click", () => {
        elements.roomDialog.close();
    });

    elements.roomForm.addEventListener("submit", async event => {
        event.preventDefault();

        const name = elements.roomName.value.trim();

        if (!name) {
            toast("Informe um nome para a sala.");
            return;
        }

        if (name.length > API_CONFIG.ROOM_MAX_LENGTH) {
            toast("O nome da sala ultrapassa 80 caracteres.");
            return;
        }

        await createRoom(name);
    });

    elements.changeUser.addEventListener("click", () => {
        showUserDialog(false);
    });

    elements.userForm.addEventListener("submit", event => {
        event.preventDefault();

        const username = elements.username.value.trim();

        if (!username) {
            toast("Informe seu nome.");
            return;
        }

        if (username.length > API_CONFIG.USER_MAX_LENGTH) {
            toast("O nome ultrapassa 80 caracteres.");
            return;
        }

        state.username = username;

        localStorage.setItem(
            API_CONFIG.USER_STORAGE_KEY,
            username
        );

        updateUserPanel();
        elements.userDialog.close();

        if (state.activeRoom) {
            sendHeartbeat(state.activeRoom.id);
        }
    });

    elements.cancelUser.addEventListener("click", () => {
        if (!state.username) return;
        elements.userDialog.close();
    });

    elements.messageForm.addEventListener("submit", event => {
        event.preventDefault();
        sendMessage();
    });

    elements.messageInput.addEventListener("keydown", event => {
        if (
            event.key === "Enter" &&
            !event.shiftKey &&
            !event.isComposing
        ) {
            event.preventDefault();
            sendMessage();
        }
    });

    elements.messageInput.addEventListener("input", () => {
        const input = elements.messageInput;
        input.style.height = "auto";
        input.style.height =
            `${Math.min(input.scrollHeight, 180)}px`;
    });

    elements.mobileMenu.addEventListener("click", openSidebar);

    elements.sidebarOverlay.addEventListener(
        "click",
        closeSidebar
    );

    window.addEventListener("beforeunload", () => {
        stopRoomConnections();
    });
}

async function initialize() {
    bindEvents();
    updateUserPanel();

    await loadRooms();

    if (!state.username) {
        showUserDialog(true);
    }
}

initialize();