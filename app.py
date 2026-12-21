import json
import os
import re
from datetime import datetime
from typing import Dict, List

import psycopg2
from psycopg2.extras import RealDictCursor
import uvicorn
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse

app = FastAPI()

CREATOR_USERNAMES = {"arboten"}

DB_HOST = ".".join(["aws-1-eu-west-1", "pooler", "supabase", "com"])
DB_USER = "postgres.ziqkitejykmxgxbvpuan"
DB_PASS = os.environ.get("DB_PASSWORD", "")

def get_conn():
    return psycopg2.connect(
        host=DB_HOST,
        port=5432,
        dbname="postgres",
        user=DB_USER,
        password=DB_PASS,
        sslmode="require",
        cursor_factory=RealDictCursor
    )

def init_db():
    if not DB_PASS:
        return
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS users (
                    username TEXT PRIMARY KEY,
                    nickname TEXT NOT NULL,
                    avatar TEXT DEFAULT '',
                    bio TEXT DEFAULT 'На связи в PulseGram',
                    verified BOOLEAN DEFAULT FALSE,
                    premium BOOLEAN DEFAULT FALSE,
                    secret_token TEXT DEFAULT ''
                );
            """)
            cur.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS bio TEXT DEFAULT 'На связи в PulseGram';")
            cur.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS verified BOOLEAN DEFAULT FALSE;")
            cur.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS premium BOOLEAN DEFAULT FALSE;")
            cur.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS secret_token TEXT DEFAULT '';")

            cur.execute("""
                CREATE TABLE IF NOT EXISTS messages (
                    id SERIAL PRIMARY KEY,
                    sender TEXT NOT NULL,
                    nickname TEXT NOT NULL,
                    verified BOOLEAN DEFAULT FALSE,
                    premium BOOLEAN DEFAULT FALSE,
                    chat TEXT NOT NULL,
                    text TEXT NOT NULL,
                    image TEXT DEFAULT '',
                    time TEXT NOT NULL
                );
            """)
            cur.execute("ALTER TABLE messages ADD COLUMN IF NOT EXISTS premium BOOLEAN DEFAULT FALSE;")
            cur.execute("ALTER TABLE messages ADD COLUMN IF NOT EXISTS image TEXT DEFAULT '';")
        conn.commit()

init_db()

def get_all_users() -> List[dict]:
    if not DB_PASS:
        return list()
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT username, nickname, avatar, bio, verified, premium FROM users;")
            rows = list()
            for r in cur.fetchall():
                d = dict(r)
                if d["username"] in CREATOR_USERNAMES:
                    d["verified"] = True
                    d["premium"] = True
                rows.append(d)
            return rows

def get_user(username: str):
    if not DB_PASS:
        return None
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT username, nickname, avatar, bio, verified, premium, secret_token FROM users WHERE username = %s;", (username,))
            row = cur.fetchone()
            if not row:
                return None
            d = dict(row)
            if d["username"] in CREATOR_USERNAMES:
                d["verified"] = True
                d["premium"] = True
            return d

def save_message(msg: dict):
    if not DB_PASS:
        return
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO messages (sender, nickname, verified, premium, chat, text, image, time)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s);
            """, (msg["sender"], msg["nickname"], msg["verified"], msg["premium"], msg["chat"], msg["text"], msg.get("image", ""), msg["time"]))
        conn.commit()

def get_recent_messages(limit: int = 300) -> List[dict]:
    if not DB_PASS:
        return list()
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT sender, nickname, verified, premium, chat, text, image, time
                FROM messages ORDER BY id DESC LIMIT %s;
            """, (limit,))
            rows = [dict(row) for row in cur.fetchall()]
            rows.reverse()
            return rows

class ConnectionManager:
    def __init__(self):
        self.active: Dict[str, List[WebSocket]] = {}

    async def connect(self, username: str, ws: WebSocket):
        await ws.accept()
        self.active.setdefault(username, list()).append(ws)
        await self.broadcast_users()

    def disconnect(self, username: str, ws: WebSocket):
        if username in self.active and ws in self.active[username]:
            self.active[username].remove(ws)
            if not self.active[username]:
                del self.active[username]

    async def broadcast_users(self):
        users_list = [
            {**u, "online": u["username"] in self.active}
            for u in get_all_users()
        ]
        payload = json.dumps({"type": "users", "users": users_list})
        for sockets in list(self.active.values()):
            for ws in sockets:
                try:
                    await ws.send_text(payload)
                except Exception:
                    pass

    async def send_message(self, msg: dict):
        save_message(msg)
        payload = json.dumps({"type": "message", "message": msg})
        if msg["chat"] == "general":
            for sockets in list(self.active.values()):
                for ws in sockets:
                    try:
                        await ws.send_text(payload)
                    except Exception:
                        pass
        else:
            for uname in {msg["sender"], msg["chat"]}:
                for ws in self.active.get(uname, list()):
                    try:
                        await ws.send_text(payload)
                    except Exception:
                        pass

manager = ConnectionManager()

@app.get("/")
async def index():
    with open("index.html", "r", encoding="utf-8") as f:
        return HTMLResponse(f.read())

@app.post("/api/register")
async def register(payload: dict):
    nickname = str(payload.get("nickname", "")).strip()[:24]
    username = str(payload.get("username", "")).strip().lstrip("@").lower()
    avatar = str(payload.get("avatar", ""))
    bio = str(payload.get("bio", "На связи в PulseGram")).strip()[:120]
    token = str(payload.get("secret_token", "")).strip()

    if not nickname or not re.fullmatch(r"[a-z0-9_]{3,20}", username):
        return {"ok": False, "error": "Юзернейм: 3–20 символов (a-z, 0-9, _)"}

    existing = get_user(username)
    if existing:
        # Если юзернейм уже существует: пускаем только владельца с тем же токеном (или если токен еще не был задан)
        if existing.get("secret_token") and existing["secret_token"] != token:
            return {"ok": False, "error": f"Юзернейм @{username} уже занят другим пользователем!"}

    new_token = token if token else os.urandom(16).hex()
    is_creator = username in CREATOR_USERNAMES

    with get_conn() as conn:
        with conn.cursor() as cur:
            if existing:
                cur.execute("""
                    UPDATE users SET nickname = %s, bio = %s, secret_token = %s
                    WHERE username = %s;
                """, (nickname, bio, new_token, username))
                if avatar:
                    cur.execute("UPDATE users SET avatar = %s WHERE username = %s;", (avatar, username))
            else:
                cur.execute("""
                    INSERT INTO users (username, nickname, avatar, bio, verified, premium, secret_token)
                    VALUES (%s, %s, %s, %s, %s, %s, %s);
                """, (username, nickname, avatar, bio, is_creator, is_creator, new_token))
        conn.commit()

    user_out = get_user(username)
    await manager.broadcast_users()
    return {"ok": True, "user": user_out}

@app.post("/api/update_profile")
async def update_profile(payload: dict):
    old_username = str(payload.get("old_username", "")).strip().lower()
    new_username = str(payload.get("new_username", "")).strip().lstrip("@").lower()
    nickname = str(payload.get("nickname", "")).strip()[:24]
    bio = str(payload.get("bio", "")).strip()[:120]
    avatar = str(payload.get("avatar", ""))
    token = str(payload.get("secret_token", "")).strip()

    user = get_user(old_username)
    if not user or (user.get("secret_token") and user["secret_token"] != token):
        return {"ok": False, "error": "Ошибка доступа к профилю"}

    if not nickname or not re.fullmatch(r"[a-z0-9_]{3,20}", new_username):
        return {"ok": False, "error": "Некорректное имя или @username"}

    if new_username != old_username:
        if get_user(new_username):
            return {"ok": False, "error": f"Юзернейм @{new_username} уже занят!"}

    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE users SET username = %s, nickname = %s, bio = %s
                WHERE username = %s;
            """, (new_username, nickname, bio, old_username))
            if avatar:
                cur.execute("UPDATE users SET avatar = %s WHERE username = %s;", (avatar, new_username))
        conn.commit()

    user_out = get_user(new_username)
    await manager.broadcast_users()
    return {"ok": True, "user": user_out}

@app.post("/api/admin/toggle_badge")
async def toggle_badge(payload: dict):
    admin_user = str(payload.get("admin_username", "")).strip().lower()
    admin_token = str(payload.get("admin_token", "")).strip()
    target_user = str(payload.get("target_username", "")).strip().lower()
    field = str(payload.get("field", "verified"))

    if admin_user not in CREATOR_USERNAMES:
        return {"ok": False, "error": "Только создатель может выдавать статусы"}

    admin_db = get_user(admin_user)
    if not admin_db or (admin_db.get("secret_token") and admin_db["secret_token"] != admin_token):
        return {"ok": False, "error": "Неверный токен создателя"}

    target_db = get_user(target_user)
    if not target_db:
        return {"ok": False, "error": "Пользователь не найден"}

    if field not in ("verified", "premium"):
        return {"ok": False, "error": "Неверное поле"}

    new_val = not bool(target_db.get(field, False))
    if target_user in CREATOR_USERNAMES and field == "verified":
        new_val = True

    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(f"UPDATE users SET {field} = %s WHERE username = %s;", (new_val, target_user))
        conn.commit()

    await manager.broadcast_users()
    return {"ok": True, field: new_val}
@app.get("/api/history")
async def history():
    return {"messages": get_recent_messages(300)}

@app.websocket("/ws/{username}")
async def websocket_endpoint(ws: WebSocket, username: str):
    user = get_user(username)
    if not user:
        await ws.close()
        return
    await manager.connect(username, ws)
    try:
        while True:
            data = json.loads(await ws.receive_text())
            text = str(data.get("text", "")).strip()
            chat = str(data.get("chat", "general")).strip()
            if not text:
                continue
            user = get_user(username) or user
            is_ver = bool(user.get("is_verified")) or (username in CREATOR_USERNAMES)
            msg = {
                "sender": username,
                "nickname": user["nickname"],
                "verified": is_ver,
                "chat": chat,
                "text": text,
                "time": datetime.now().strftime("%H:%M"),
            }
            await manager.send_message(msg)
    except WebSocketDisconnect:
        manager.disconnect(username, ws)
        await manager.broadcast_users()

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8000))
    uvicorn.run(app, host="0.0.0.0", port=port)
