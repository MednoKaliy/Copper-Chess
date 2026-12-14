/**
 * Copper Chess — сервер онлайн-лобби.
 * Раздаёт index.html и пересылает сообщения между двумя игроками одного лобби по WebSocket.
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
const lobbies = new Map(); // code -> { host: ws, guest: ws | null }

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

function leaveLobby(ws) {
    const code = ws.lobby;
    if (!code) return;
    ws.lobby = null;
    const lobby = lobbies.get(code);
    if (!lobby) return;

    if (lobby.host === ws) {
        // Хозяин вышел — лобби закрывается
        lobbies.delete(code);
        if (lobby.guest) {
            lobby.guest.lobby = null;
            send(lobby.guest, { t: 'peer_left', lobbyClosed: true });
        }
    } else if (lobby.guest === ws) {
        lobby.guest = null;
        send(lobby.host, { t: 'peer_left' });
    }
}

wss.on('connection', ws => {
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
                lobbies.set(code, { host: ws, guest: null });
                ws.lobby = code;
                send(ws, { t: 'created', code });
                break;
            }
            case 'join': {
                const code = String(msg.code || '').toUpperCase().replace(/[^A-Z]/g, '');
                if (code.length !== 4) { send(ws, { t: 'error', reason: 'badcode' }); return; }
                const lobby = lobbies.get(code);
                if (!lobby) { send(ws, { t: 'error', reason: 'notfound' }); return; }
                if (lobby.guest || lobby.host === ws) { send(ws, { t: 'error', reason: 'full' }); return; }
                leaveLobby(ws);
                lobby.guest = ws;
                ws.lobby = code;
                // Сначала хозяину, потом гостю — чтобы порядок сообщений был предсказуем
                send(lobby.host, { t: 'peer_joined' });
                send(ws, { t: 'joined', code });
                break;
            }
            case 'relay': {
                const lobby = lobbies.get(ws.lobby);
                if (!lobby || !msg.data || typeof msg.data !== 'object') return;
                const other = lobby.host === ws ? lobby.guest : lobby.host;
                send(other, { t: 'relay', data: msg.data });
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
