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

CREATOR_USERNAMES = {"arboten", "creator", "admin", "boss"}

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
                    avatar TEXT DEFAULT ''
                );
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS messages (
                    id SERIAL PRIMARY KEY,
                    sender TEXT NOT NULL,
                    nickname TEXT NOT NULL,
                    verified BOOLEAN DEFAULT FALSE,
                    chat TEXT NOT NULL,
                    text TEXT NOT NULL,
                    time TEXT NOT NULL
                );
            """)
        conn.commit()

init_db()

def get_all_users() -> List[dict]:
    if not DB_PASS:
        return list()
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT username, nickname, avatar FROM users;")
            return [dict(row) for row in cur.fetchall()]

def upsert_user(username: str, nickname: str, avatar: str):
    if not DB_PASS:
        return
    with get_conn() as conn:
        with conn.cursor() as cur:
            if avatar:
                cur.execute("""
                    INSERT INTO users (username, nickname, avatar)
                    VALUES (%s, %s, %s)
                    ON CONFLICT (username) DO UPDATE
                    SET nickname = EXCLUDED.nickname, avatar = EXCLUDED.avatar;
                """, (username, nickname, avatar))
            else:
                cur.execute("""
                    INSERT INTO users (username, nickname, avatar)
                    VALUES (%s, %s, '')
                    ON CONFLICT (username) DO UPDATE
                    SET nickname = EXCLUDED.nickname;
                """, (username, nickname))
        conn.commit()

def get_user(username: str):
    if not DB_PASS:
        return None
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT username, nickname, avatar FROM users WHERE username = %s;", (username,))
            row = cur.fetchone()
            return dict(row) if row else None

def save_message(msg: dict):
    if not DB_PASS:
        return
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO messages (sender, nickname, verified, chat, text, time)
                VALUES (%s, %s, %s, %s, %s, %s);
            """, (msg["sender"], msg["nickname"], msg["verified"], msg["chat"], msg["text"], msg["time"]))
        conn.commit()

def get_recent_messages(limit: int = 300) -> List[dict]:
    if not DB_PASS:
        return list()
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT sender, nickname, verified, chat, text, time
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
            {
                "username": u["username"],
                "nickname": u["nickname"],
                "avatar": u.get("avatar", ""),
                "verified": u["username"] in CREATOR_USERNAMES,
                "online": u["username"] in self.active,
            }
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

    if not nickname or not re.fullmatch(r"[a-z0-9_]{3,20}", username):
        return {"ok": False, "error": "Некорректное имя или юзернейм"}

    upsert_user(username, nickname, avatar)
    user_db = get_user(username)
    user_out = {**user_db, "verified": username in CREATOR_USERNAMES}
    await manager.broadcast_users()
    return {"ok": True, "user": user_out}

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
            msg = {
                "sender": username,
                "nickname": user["nickname"],
                "verified": username in CREATOR_USERNAMES,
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
