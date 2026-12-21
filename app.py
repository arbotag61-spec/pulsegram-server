import json
import os
import re
import secrets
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

SUPABASE_URL = "https://supabase.co"
SUPABASE_ANON_KEY = os.environ.get("SUPABASE_ANON_KEY", "")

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
                    bio TEXT DEFAULT '',
                    email TEXT DEFAULT '',
                    auth_token TEXT DEFAULT '',
                    is_verified BOOLEAN DEFAULT FALSE,
                    is_premium BOOLEAN DEFAULT FALSE
                );
            """)
            cur.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS bio TEXT DEFAULT '';")
            cur.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS email TEXT DEFAULT '';")
            cur.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS auth_token TEXT DEFAULT '';")
            cur.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS is_verified BOOLEAN DEFAULT FALSE;")
            cur.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS is_premium BOOLEAN DEFAULT FALSE;")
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
            cur.execute("UPDATE users SET is_verified = TRUE WHERE username = 'arboten';")
        conn.commit()

init_db()

def get_all_users() -> List[dict]:
    if not DB_PASS:
        return list()
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT username, nickname, avatar, bio, is_verified, is_premium FROM users;")
            return [dict(row) for row in cur.fetchall()]

def get_user(username: str):
    if not DB_PASS:
        return None
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM users WHERE username = %s;", (username,))
            row = cur.fetchone()
            return dict(row) if row else None

def get_user_by_email(email: str):
    if not DB_PASS or not email:
        return None
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM users WHERE email = %s;", (email,))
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
                "bio": u.get("bio", ""),
                "verified": bool(u.get("is_verified")) or (u["username"] in CREATOR_USERNAMES),
                "premium": bool(u.get("is_premium")),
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
        html = f.read()
        html = html.replace("__SUPABASE_URL__", SUPABASE_URL)
        html = html.replace("__SUPABASE_ANON_KEY__", SUPABASE_ANON_KEY)
        return HTMLResponse(html)

@app.post("/api/auth/google")
async def auth_google(payload: dict):
    email = str(payload.get("email", "")).strip().lower()
    if not email:
        return {"ok": False, "error": "Почта не получена"}
    existing = get_user_by_email(email)
    if existing:
        user_out = {
            "username": existing["username"],
            "nickname": existing["nickname"],
            "avatar": existing.get("avatar", ""),
            "bio": existing.get("bio", ""),
            "email": email,
            "auth_token": existing["auth_token"],
            "verified": bool(existing.get("is_verified")) or (existing["username"] in CREATOR_USERNAMES),
            "premium": bool(existing.get("is_premium")),
        }
        return {"ok": True, "registered": True, "user": user_out}
    return {"ok": True, "registered": False, "email": email}

@app.post("/api/register")
async def register(payload: dict):
    nickname = str(payload.get("nickname", "")).strip()[:24]
    username = str(payload.get("username", "")).strip().lstrip("@").lower()
    avatar = str(payload.get("avatar", ""))
    bio = str(payload.get("bio", "")).strip()[:120]
    email = str(payload.get("email", "")).strip().lower()
    client_token = str(payload.get("auth_token", "")).strip()

    if not nickname or not re.fullmatch(r"[a-z0-9_]{3,20}", username):
        return {"ok": False, "error": "Юзернейм: 3-20 символов (a-z, 0-9, _)"}

    existing = get_user(username)
    if existing:
        saved_token = existing.get("auth_token", "")
        saved_email = existing.get("email", "")
        if saved_token and saved_token != client_token:
            if not (email and saved_email and email == saved_email):
                return {"ok": False, "error": f"Юзернейм @{username} уже занят другим пользователем!"}

    token = existing["auth_token"] if (existing and existing.get("auth_token")) else secrets.token_hex(24)
    is_ver = (username in CREATOR_USERNAMES) or (bool(existing.get("is_verified")) if existing else False)
    is_prem = bool(existing.get("is_premium")) if existing else False
    final_email = email or (existing.get("email", "") if existing else "")

    with get_conn() as conn:
        with conn.cursor() as cur:
            if avatar:
                cur.execute("""
                    INSERT INTO users (username, nickname, avatar, bio, email, auth_token, is_verified, is_premium)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (username) DO UPDATE SET
                        nickname = EXCLUDED.nickname,
                        avatar = EXCLUDED.avatar,
                        bio = EXCLUDED.bio,
                        email = COALESCE(NULLIF(EXCLUDED.email, ''), users.email),
                        auth_token = COALESCE(NULLIF(users.auth_token, ''), EXCLUDED.auth_token),
                        is_verified = EXCLUDED.is_verified;
                """, (username, nickname, avatar, bio, final_email, token, is_ver, is_prem))
            else:
                cur.execute("""
                    INSERT INTO users (username, nickname, avatar, bio, email, auth_token, is_verified, is_premium)
                    VALUES (%s, %s, '', %s, %s, %s, %s, %s)
                    ON CONFLICT (username) DO UPDATE SET
                        nickname = EXCLUDED.nickname,
                        bio = EXCLUDED.bio,
                        email = COALESCE(NULLIF(EXCLUDED.email, ''), users.email),
                        auth_token = COALESCE(NULLIF(users.auth_token, ''), EXCLUDED.auth_token),
                        is_verified = EXCLUDED.is_verified;
                """, (username, nickname, bio, final_email, token, is_ver, is_prem))
        conn.commit()

    user_db = get_user(username)
    user_out = {
        "username": user_db["username"],
        "nickname": user_db["nickname"],
        "avatar": user_db.get("avatar", ""),
        "bio": user_db.get("bio", ""),
        "email": user_db.get("email", ""),
        "auth_token": user_db["auth_token"],
        "verified": bool(user_db.get("is_verified")) or (username in CREATOR_USERNAMES),
        "premium": bool(user_db.get("is_premium")),
    }
    await manager.broadcast_users()
    return {"ok": True, "user": user_out}

@app.post("/api/admin/verify")
async def admin_verify(payload: dict):
    admin_user = str(payload.get("admin_username", "")).strip().lower()
    admin_token = str(payload.get("admin_token", "")).strip()
    target_user = str(payload.get("target_username", "")).strip().lower()
    state = bool(payload.get("verified", True))

    admin_db = get_user(admin_user)
    if admin_user not in CREATOR_USERNAMES or not admin_db or admin_db.get("auth_token") != admin_token:
        return {"ok": False, "error": "Доступ запрещён"}

    if target_user in CREATOR_USERNAMES:
        state = True

    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("UPDATE users SET is_verified = %s WHERE username = %s;", (state, target_user))
        conn.commit()

    await manager.broadcast_users()
    return {"ok": True}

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
