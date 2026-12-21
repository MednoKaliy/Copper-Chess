/**
 * Copper Chess — сервер онлайн-лобби.
 * Раздаёт index.html и пересылает сообщения между двумя игроками одного лобби по WebSocket.
 * Третьи и следующие посетители лобби становятся наблюдателями: видят партию и могут писать в чат.
 * Запуск: npm install && npm start   (порт берётся из переменной PORT, по умолчанию 3000)
 */
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const INDEX_FILE = path.join(__dirname, 'index.html');

// ---------- HTTP: отдаём игру ----------
const server = http.createServer((req, res) => {
    const url = req.url.split('?')[0];
    if (url === '/' || url === '/index.html') {
        fs.readFile(INDEX_FILE, (err, data) => {
            if (err) {
                res.writeHead(500, { 'Content-Type': 'text/plain; charset=utf-8' });
                res.end('index.html не найден рядом с server.js');
                return;
            }
            res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
            res.end(data);
        });
    } else if (url === '/health') {
        res.writeHead(200, { 'Content-Type': 'text/plain' });
        res.end('ok');
    } else {
        res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
        res.end('Not found');
    }
});

// ---------- WebSocket: лобби ----------
const wss = new WebSocketServer({ server, maxPayload: 256 * 1024 }); // аватар-картинка до ~80 КБ
const MAX_SPECTATORS = 30;
const MAX_LOG = 3000;       // сообщений партии, которые помним для вошедших посреди игры наблюдателей
const MAX_ENTRY_SIZE = 4000; // байт на одно запись журнала
const REACTIONS = ['👍', '♥️', '🙏', '🔥', '👀', '😭', '😎', '✍️',
    ':brilliant', ':great', ':best', ':excellent', ':good', ':book', ':inaccuracy', ':mistake', ':miss', ':blunder'];
const MAX_AVATAR_SIZE = 90000; // символов в JSON аватарки
const LOGGED_TYPES = new Set(['start', 'move', 'resign', 'flag', 'draw_accept', 'rewind', 'hen_pick', 'jester_pick']);
// code -> { host, guest, specs: Set<ws>, hello: {host, guest}, settings, log: [], chat: [] }
const lobbies = new Map();

const LETTERS = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ';
function generateCode() {
    for (let attempt = 0; attempt < 200; attempt++) {
        let code = '';
        for (let i = 0; i < 4; i++) code += LETTERS[Math.floor(Math.random() * 26)];
        if (!lobbies.has(code)) return code;
    }
    return null; // все коды заняты (практически невозможно)
}

function send(ws, obj) {
    if (ws && ws.readyState === 1) ws.send(JSON.stringify(obj));
}

function sendAll(lobby, obj, except) {
    const targets = [lobby.host, lobby.guest, ...lobby.specs];
    targets.forEach(t => { if (t && t !== except) send(t, obj); });
}

// Правила чата и признак «партия идёт» — рассылаются всем в лобби
function chatState(lobby) {
    return { t: 'chat_state', rules: lobby.chatRules, running: lobby.running };
}
function broadcastChatState(lobby) {
    sendAll(lobby, chatState(lobby));
}

function specNames(lobby) {
    return [...lobby.specs].map(w => w.nick || 'Наблюдатель');
}

// ---------- Реакции на сообщения чата ----------
function validChatId(lobby, id) {
    return typeof id === 'string' && /^[a-z0-9]{6,40}$/.test(id) && !lobby.chat.some(e => e.data.id === id);
}

function cleanAvatar(a) {
    return a && typeof a === 'object' && JSON.stringify(a).length <= MAX_AVATAR_SIZE ? a : null;
}

// Ник и аватарка участника — чтобы рисовать их рядом с реакцией
function userInfo(lobby, ws) {
    if (ws === lobby.host || ws === lobby.guest) {
        const hello = lobby.hello[ws === lobby.host ? 'host' : 'guest'];
        const p = (hello && hello.profile) || {};
        return { nick: cleanNick(p.nick || 'Игрок'), avatar: cleanAvatar(p.avatar) };
    }
    return { nick: ws.nick || 'Наблюдатель', avatar: ws.avatar || null };
}

// Одна реакция от участника на сообщение: та же ещё раз — снять, другая — заменить
function toggleReaction(lobby, ws, data) {
    if (!REACTIONS.includes(data.emoji)) return;
    const entry = lobby.chat.find(e => e.data.id && e.data.id === data.id);
    if (!entry) return;
    // Если чат на время партии отключён, реакции отключены тоже
    const allowed = lobby.specs.has(ws) ? lobby.chatRules.spectators : lobby.chatRules.players;
    if (lobby.running && !allowed) { send(ws, { t: 'chat_denied' }); return; }

    const list = entry.reactions || (entry.reactions = []);
    const i = list.findIndex(r => r.uid === ws.uid);
    const same = i >= 0 && list[i].emoji === data.emoji;
    if (i >= 0) list.splice(i, 1);
    if (!same) {
        list.push({ uid: ws.uid, emoji: data.emoji });
        if (!lobby.users.has(ws.uid)) {
            const info = userInfo(lobby, ws);
            lobby.users.set(ws.uid, info);
            sendAll(lobby, { t: 'chat_user', uid: ws.uid, ...info });
        }
    }
    sendAll(lobby, { t: 'reactions', id: data.id, list });
}

function cleanNick(v) {
    return String(v || '').replace(/[\u0000-\u001f<>]/g, '').trim().slice(0, 20) || 'Наблюдатель';
}

function leaveLobby(ws) {
    const code = ws.lobby;
    if (!code) return;
    ws.lobby = null;
    const lobby = lobbies.get(code);
    if (!lobby) return;

    if (lobby.host === ws) {
        // Хозяин вышел — лобби закрывается для всех
        lobbies.delete(code);
        [lobby.guest, ...lobby.specs].forEach(t => {
            if (!t) return;
            t.lobby = null;
            send(t, { t: 'peer_left', lobbyClosed: true });
        });
    } else if (lobby.guest === ws) {
        lobby.guest = null;
        lobby.hello.guest = null;
        if (lobby.running) { lobby.running = false; }
        const left = { from: 'guest', data: { type: 'left' }, ts: Date.now() };
        if (lobby.log.length < MAX_LOG) lobby.log.push(left);
        send(lobby.host, { t: 'peer_left' });
        lobby.specs.forEach(sp => send(sp, { t: 'relay', from: 'guest', data: left.data }));
        broadcastChatState(lobby);
    } else if (lobby.specs.delete(ws)) {
        sendAll(lobby, { t: 'spec_list', names: specNames(lobby) });
    }
}

let nextUid = 1;
wss.on('connection', ws => {
    ws.uid = nextUid++;
    ws.isAlive = true;
    ws.lobby = null;
    ws.msgCount = 0;

    ws.on('pong', () => { ws.isAlive = true; });
    ws.on('error', () => {});

    ws.on('message', raw => {
        // Простая защита от флуда: не больше 40 сообщений в секунду
        if (++ws.msgCount > 40) { ws.close(1008, 'rate limit'); return; }

        let msg;
        try { msg = JSON.parse(raw.toString()); } catch (e) { return; }
        if (!msg || typeof msg !== 'object') return;

        switch (msg.t) {
            case 'create': {
                leaveLobby(ws);
                const code = generateCode();
                if (!code) { send(ws, { t: 'error', reason: 'busy' }); return; }
                lobbies.set(code, { host: ws, guest: null, specs: new Set(), hello: { host: null, guest: null }, settings: null, log: [], chat: [], users: new Map(), chatRules: { players: true, spectators: true }, running: false });
                ws.lobby = code;
                send(ws, { t: 'created', code, uid: ws.uid });
                send(ws, chatState(lobbies.get(code)));
                break;
            }
            case 'join': {
                const code = String(msg.code || '').toUpperCase().replace(/[^A-Z]/g, '');
                if (code.length !== 4) { send(ws, { t: 'error', reason: 'badcode' }); return; }
                const lobby = lobbies.get(code);
                if (!lobby) { send(ws, { t: 'error', reason: 'notfound' }); return; }
                if (lobby.host === ws || lobby.guest === ws || lobby.specs.has(ws)) { send(ws, { t: 'error', reason: 'full' }); return; }
                if (lobby.guest) {
                    // Оба игрока уже на месте — новый посетитель становится наблюдателем
                    if (lobby.specs.size >= MAX_SPECTATORS) { send(ws, { t: 'error', reason: 'full' }); return; }
                    leaveLobby(ws);
                    ws.nick = cleanNick(msg.nick);
                    ws.avatar = cleanAvatar(msg.avatar);
                    lobby.specs.add(ws);
                    ws.lobby = code;
                    send(ws, { t: 'joined', code, role: 'spectator', uid: ws.uid });
                    send(ws, chatState(lobby));
                    // Всё, что произошло до прихода: профили, настройки, ход партии, чат
                    const now = Date.now();
                    const entries = [];
                    if (lobby.hello.host) entries.push({ from: 'host', data: lobby.hello.host, age: 0 });
                    if (lobby.hello.guest) entries.push({ from: 'guest', data: lobby.hello.guest, age: 0 });
                    if (lobby.settings) entries.push({ from: 'host', data: lobby.settings, age: 0 });
                    lobby.log.forEach(e => entries.push({ from: e.from, data: e.data, age: now - e.ts }));
                    lobby.users.forEach((info, uid) => send(ws, { t: 'chat_user', uid, ...info }));
                    send(ws, { t: 'spec_log', entries, chat: lobby.chat });
                    sendAll(lobby, { t: 'spec_list', names: specNames(lobby) });
                    break;
                }
                leaveLobby(ws);
                lobby.guest = ws;
                ws.lobby = code;
                // Сначала хозяину, потом гостю — чтобы порядок сообщений был предсказуем
                send(lobby.host, { t: 'peer_joined' });
                send(ws, { t: 'joined', code, role: 'guest', uid: ws.uid });
                send(ws, chatState(lobby));
                lobby.specs.forEach(sp => send(sp, { t: 'spec_list', names: specNames(lobby) }));
                break;
            }
            case 'relay': {
                const lobby = lobbies.get(ws.lobby);
                if (!lobby || !msg.data || typeof msg.data !== 'object') return;
                const data = msg.data;

                // Наблюдатель может только писать в чат — игру он изменить не может
                if (data.type === 'react') { toggleReaction(lobby, ws, data); return; }
                if (lobby.specs.has(ws)) {
                    if (data.type !== 'chat' || typeof data.text !== 'string') return;
                    if (lobby.running && !lobby.chatRules.spectators) { send(ws, { t: 'chat_denied' }); return; }
                    const chat = { type: 'chat', text: data.text.slice(0, 300), nick: ws.nick || 'Наблюдатель' };
                    if (validChatId(lobby, data.id)) chat.id = data.id;
                    lobby.chat.push({ from: 'spectator', data: chat });
                    if (lobby.chat.length > 100) lobby.chat.shift();
                    sendAll(lobby, { t: 'relay', from: 'spectator', data: chat }, ws);
                    return;
                }

                const role = lobby.host === ws ? 'host' : 'guest';
                const other = role === 'host' ? lobby.guest : lobby.host;

                // Настройка чата — только у хозяина лобби
                if (data.type === 'chat_rules') {
                    if (role === 'host') {
                        lobby.chatRules = { players: data.players !== false, spectators: data.spectators !== false };
                        broadcastChatState(lobby);
                    }
                    return;
                }
                // Партия закончилась (сообщает любой из игроков; мат и пат сервер сам не видит)
                if (data.type === 'game_over') {
                    if (lobby.running) { lobby.running = false; broadcastChatState(lobby); }
                    return;
                }
                if (data.type === 'chat' && lobby.running && !lobby.chatRules.players) { send(ws, { t: 'chat_denied' }); return; }

                // Запоминаем то, что нужно наблюдателям, пришедшим позже
                if (data.type === 'hello') lobby.hello[role] = data;
                else if (data.type === 'settings' && role === 'host') lobby.settings = data;
                else if (data.type === 'chat' && typeof data.text === 'string') {
                    if (!validChatId(lobby, data.id)) delete data.id;
                    lobby.chat.push({ from: role, data: { type: 'chat', id: data.id, text: data.text.slice(0, 300), nick: String(data.nick || '').slice(0, 20) } });
                    if (lobby.chat.length > 100) lobby.chat.shift();
                } else if (LOGGED_TYPES.has(data.type)) {
                    if (data.type === 'start') lobby.log = []; // новая партия — старый журнал не нужен
                    if (lobby.log.length < MAX_LOG && JSON.stringify(data).length <= MAX_ENTRY_SIZE) {
                        lobby.log.push({ from: role, data, ts: Date.now() });
                    }
                }

                send(other, { t: 'relay', from: role, data });
                lobby.specs.forEach(sp => send(sp, { t: 'relay', from: role, data }));

                // Начало и конец партии меняют действие правил чата
                if (data.type === 'start' && role === 'host') { lobby.running = true; broadcastChatState(lobby); }
                else if ((data.type === 'resign' || data.type === 'flag' || data.type === 'draw_accept') && lobby.running) { lobby.running = false; broadcastChatState(lobby); }
                break;
            }
        }
    });

    ws.on('close', () => leaveLobby(ws));
});

// Сброс счётчика флуда и проверка «живости» соединений (держит соединение открытым на хостингах)
setInterval(() => { wss.clients.forEach(ws => { ws.msgCount = 0; }); }, 1000);
setInterval(() => {
    wss.clients.forEach(ws => {
        if (!ws.isAlive) { ws.terminate(); return; }
        ws.isAlive = false;
        try { ws.ping(); } catch (e) {}
    });
}, 30000);

server.listen(PORT, () => console.log('Copper Chess: сервер запущен на порту ' + PORT));
