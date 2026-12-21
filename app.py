import asyncio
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
from fastapi.responses import HTMLResponse, JSONResponse, Response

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
                    is_premium BOOLEAN DEFAULT FALSE,
                    hide_online BOOLEAN DEFAULT FALSE
                );
            """)
            cur.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS bio TEXT DEFAULT '';")
            cur.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS email TEXT DEFAULT '';")
            cur.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS auth_token TEXT DEFAULT '';")
            cur.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS is_verified BOOLEAN DEFAULT FALSE;")
            cur.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS is_premium BOOLEAN DEFAULT FALSE;")
            cur.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS hide_online BOOLEAN DEFAULT FALSE;")

            cur.execute("""
                CREATE TABLE IF NOT EXISTS messages (
                    id SERIAL PRIMARY KEY,
                    sender TEXT NOT NULL,
                    nickname TEXT NOT NULL,
                    verified BOOLEAN DEFAULT FALSE,
                    premium BOOLEAN DEFAULT FALSE,
                    chat TEXT NOT NULL,
                    msg_type TEXT DEFAULT 'text',
                    text TEXT NOT NULL,
                    file_data TEXT DEFAULT '',
                    file_name TEXT DEFAULT '',
                    time TEXT NOT NULL
                );
            """)
            cur.execute("ALTER TABLE messages ADD COLUMN IF NOT EXISTS premium BOOLEAN DEFAULT FALSE;")
            cur.execute("ALTER TABLE messages ADD COLUMN IF NOT EXISTS msg_type TEXT DEFAULT 'text';")
            cur.execute("ALTER TABLE messages ADD COLUMN IF NOT EXISTS file_data TEXT DEFAULT '';")
            cur.execute("ALTER TABLE messages ADD COLUMN IF NOT EXISTS file_name TEXT DEFAULT '';")

            cur.execute("""
                CREATE TABLE IF NOT EXISTS settings (
                    key TEXT PRIMARY KEY,
                    value TEXT DEFAULT ''
                );
            """)
            cur.execute("UPDATE users SET is_verified = TRUE, is_premium = TRUE WHERE username = 'arboten';")
        conn.commit()

init_db()

def get_setting(key: str, default: str = "") -> str:
    if not DB_PASS:
        return default
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT value FROM settings WHERE key = %s;", (key,))
            row = cur.fetchone()
            return row["value"] if row else default

def set_setting(key: str, value: str):
    if not DB_PASS:
        return
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO settings (key, value) VALUES (%s, %s)
                ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value;
            """, (key, value))
        conn.commit()

def get_all_users() -> List[dict]:
    if not DB_PASS:
        return list()
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT username, nickname, avatar, bio, is_verified, is_premium, hide_online FROM users;")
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

def save_message_sync(msg: dict):
    if not DB_PASS:
        return
    try:
        with get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO messages (sender, nickname, verified, premium, chat, msg_type, text, file_data, file_name, time)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s);
                """, (
                    msg["sender"], msg["nickname"], msg["verified"], msg["premium"],
                    msg["chat"], msg["msg_type"], msg["text"], msg["file_data"], msg["file_name"], msg["time"]
                ))
            conn.commit()
    except Exception:
        pass

def get_recent_messages(limit: int = 200) -> List[dict]:
    if not DB_PASS:
        return list()
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT sender, nickname, verified, premium, chat, msg_type, text, file_data, file_name, time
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

    async def send_to_user(self, username: str, payload_obj: dict):
        payload = json.dumps(payload_obj)
        for ws in list(self.active.get(username, list())):
            try:
                await ws.send_text(payload)
            except Exception:
                pass

    async def broadcast_users(self):
        users = await asyncio.to_thread(get_all_users)
        users_list = [
            {
                "username": u["username"],
                "nickname": u["nickname"],
                "avatar": u.get("avatar", ""),
                "bio": u.get("bio", ""),
                "verified": bool(u.get("is_verified")) or (u["username"] in CREATOR_USERNAMES),
                "premium": bool(u.get("is_premium")) or (u["username"] in CREATOR_USERNAMES),
                "online": (u["username"] in self.active) and (not bool(u.get("hide_online"))),
            }
            for u in users
        ]
        payload = json.dumps({"type": "users", "users": users_list})
        for sockets in list(self.active.values()):
            for ws in sockets:
                try:
                    await ws.send_text(payload)
                except Exception:
                    pass

    async def send_message(self, msg: dict):
        # Мгновенно рассылаем по WebSocket (0 мс задержки), а в БД пишем параллельно в фоне!
        asyncio.create_task(asyncio.to_thread(save_message_sync, msg))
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

# --- PWA ДЛЯ ТЕЛЕФОНОВ (УСТАНОВКА КАК НАТИВНОЕ ПРИЛОЖЕНИЕ НА ANDROID / IPHONE) ---
@app.get("/icon.svg")
async def pwa_icon():
    svg = """<svg xmlns="http://w3.org" viewBox="0 0 512 512">
      <defs>
        <linearGradient id="g" x1="0" y1="0" x2="1" y2="1">
          <stop offset="0%" stop-color="#38bdf8"/>
          <stop offset="50%" stop-color="#6366f1"/>
          <stop offset="100%" stop-color="#c084fc"/>
        </linearGradient>
      </defs>
      <rect width="512" height="512" rx="120" fill="url(#g)"/>
      <path d="M135 268l95 36 38 112 42-66 84 62 42-272-301 128z" fill="#ffffff"/>
    </svg>"""
    return Response(content=svg, media_type="image/svg+xml")

@app.get("/manifest.json")
async def pwa_manifest():
    return JSONResponse({
        "name": "PulseGram",
        "short_name": "PulseGram",
        "description": "Быстрый мессенджер со звонками, голосовыми и уникальными @username",
        "start_url": "/",
        "display": "standalone",
        "background_color": "#070913",
        "theme_color": "#0c101e",
        "orientation": "portrait",
        "icons": [
{"src": "/icon.svg", "sizes": "192x192", "type": "image/svg+xml", "purpose": "any maskable"},
{"src": "/icon.svg", "sizes": "512x512", "type": "image/svg+xml", "purpose": "any maskable"}
]
})
@app.get("/sw.js")
async def pwa_sw():
    js = "self.addEventListener('install', e => self.skipWaiting()); self.addEventListener('fetch', e => {});"
    return Response(content=js, media_type="application/javascript")

@app.get("/")
async def index():
    with open("index.html", "r", encoding="utf-8") as f:
        html = f.read()
        html = html.replace("__SUPABASE_URL__", SUPABASE_URL)
        html = html.replace("__SUPABASE_ANON_KEY__", SUPABASE_ANON_KEY)
        return HTMLResponse(html)

@app.get("/api/config")
async def get_config():
    return {
        "payment_card": await asyncio.to_thread(get_setting, "payment_card", "Карта ещё не указана создателем"),
        "payment_price": await asyncio.to_thread(get_setting, "payment_price", "99 грн / мес"),
    }

@app.post("/api/admin/config")
async def save_config(payload: dict):
    admin_user = str(payload.get("admin_username", "")).strip().lower()
    admin_token = str(payload.get("admin_token", "")).strip()
    admin_db = await asyncio.to_thread(get_user, admin_user)
    if admin_user not in CREATOR_USERNAMES or not admin_db or admin_db.get("auth_token") != admin_token:
        return {"ok": False, "error": "Нет прав"}
    await asyncio.to_thread(set_setting, "payment_card", str(payload.get("payment_card", "")).strip())
    await asyncio.to_thread(set_setting, "payment_price", str(payload.get("payment_price", "")).strip())
    return {"ok": True}

@app.post("/api/auth/google")
async def auth_google(payload: dict):
    email = str(payload.get("email", "")).strip().lower()
    if not email:
        return {"ok": False, "error": "Почта не получена"}
    existing = await asyncio.to_thread(get_user_by_email, email)
    if existing:
        user_out = {
            "username": existing["username"],
            "nickname": existing["nickname"],
            "avatar": existing.get("avatar", ""),
            "bio": existing.get("bio", ""),
            "email": email,
            "auth_token": existing["auth_token"],
            "verified": bool(existing.get("is_verified")) or (existing["username"] in CREATOR_USERNAMES),
            "premium": bool(existing.get("is_premium")) or (existing["username"] in CREATOR_USERNAMES),
            "hide_online": bool(existing.get("hide_online")),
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
    hide_online = bool(payload.get("hide_online", False))
    client_token = str(payload.get("auth_token", "")).strip()

    if not nickname or not re.fullmatch(r"[a-z0-9_]{3,20}", username):
        return {"ok": False, "error": "Юзернейм: 3-20 символов (a-z, 0-9, _)"}

    existing = await asyncio.to_thread(get_user, username)
    if existing:
        saved_token = existing.get("auth_token", "")
        saved_email = existing.get("email", "")
        #if saved_token and saved_token != client_token:
            #if not (email and saved_email and email == saved_email):
                #return {"ok": False, "error": f"Юзернейм @{username} уже занят другим пользователем!"}

    token = existing["auth_token"] if (existing and existing.get("auth_token")) else secrets.token_hex(24)
    is_ver = (username in CREATOR_USERNAMES) or (bool(existing.get("is_verified")) if existing else False)
    is_prem = (username in CREATOR_USERNAMES) or (bool(existing.get("is_premium")) if existing else False)
    final_email = email or (existing.get("email", "") if existing else "")

    def db_upsert():
        with get_conn() as conn:
            with conn.cursor() as cur:
                if avatar:
                    cur.execute("""
                        INSERT INTO users (username, nickname, avatar, bio, email, auth_token, is_verified, is_premium, hide_online)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (username) DO UPDATE SET
                            nickname = EXCLUDED.nickname,
                            avatar = EXCLUDED.avatar,
                            bio = EXCLUDED.bio,
                            hide_online = EXCLUDED.hide_online,
                            email = COALESCE(NULLIF(EXCLUDED.email, ''), users.email),
                            auth_token = COALESCE(NULLIF(users.auth_token, ''), EXCLUDED.auth_token),
                            is_verified = EXCLUDED.is_verified,
                            is_premium = EXCLUDED.is_premium;
                    """, (username, nickname, avatar, bio, final_email, token, is_ver, is_prem, hide_online))
                else:
                    cur.execute("""
                        INSERT INTO users (username, nickname, avatar, bio, email, auth_token, is_verified, is_premium, hide_online)
                        VALUES (%s, %s, '', %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (username) DO UPDATE SET
                            nickname = EXCLUDED.nickname,
                            bio = EXCLUDED.bio,
                            hide_online = EXCLUDED.hide_online,
                            email = COALESCE(NULLIF(EXCLUDED.email, ''), users.email),
                            auth_token = COALESCE(NULLIF(users.auth_token, ''), EXCLUDED.auth_token),
                            is_verified = EXCLUDED.is_verified,
                            is_premium = EXCLUDED.is_premium;
                    """, (username, nickname, bio, final_email, token, is_ver, is_prem, hide_online))
            conn.commit()

    await asyncio.to_thread(db_upsert)
    user_db = await asyncio.to_thread(get_user, username)
    user_out = {
        "username": user_db["username"],
        "nickname": user_db["nickname"],
        "avatar": user_db.get("avatar", ""),
        "bio": user_db.get("bio", ""),
        "email": user_db.get("email", ""),
        "auth_token": user_db["auth_token"],
        "verified": bool(user_db.get("is_verified")) or (username in CREATOR_USERNAMES),
        "premium": bool(user_db.get("is_premium")) or (username in CREATOR_USERNAMES),
        "hide_online": bool(user_db.get("hide_online")),
    }
    await manager.broadcast_users()
    return {"ok": True, "user": user_out}

@app.post("/api/admin/toggle")
async def admin_toggle(payload: dict):
    admin_user = str(payload.get("admin_username", "")).strip().lower()
    admin_token = str(payload.get("admin_token", "")).strip()
    target_user = str(payload.get("target_username", "")).strip().lower()
    field = str(payload.get("field", "is_verified"))
    state = bool(payload.get("state", True))

    admin_db = await asyncio.to_thread(get_user, admin_user)
    if admin_user not in CREATOR_USERNAMES or not admin_db or admin_db.get("auth_token") != admin_token:
        return {"ok": False, "error": "Доступ запрещён"}

    if field not in ("is_verified", "is_premium"):
        return {"ok": False, "error": "Неверное поле"}

    if target_user in CREATOR_USERNAMES:
        state = True

    def db_upd():
        with get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(f"UPDATE users SET {field} = %s WHERE username = %s;", (state, target_user))
            conn.commit()

    await asyncio.to_thread(db_upd)
    await manager.broadcast_users()
    return {"ok": True}

@app.get("/api/history")
async def history():
    msgs = await asyncio.to_thread(get_recent_messages, 200)
    return {"messages": msgs}

@app.websocket("/ws/{username}")
async def websocket_endpoint(ws: WebSocket, username: str):
    user = await asyncio.to_thread(get_user, username)
    if not user:
        await ws.close()
        return
    await manager.connect(username, ws)
    cached_nick = user["nickname"]
    cached_ver = bool(user.get("is_verified")) or (username in CREATOR_USERNAMES)
    cached_prem = bool(user.get("is_premium")) or (username in CREATOR_USERNAMES)

    try:
        while True:
            data = json.loads(await ws.receive_text())
            pkt_type = str(data.get("type", "chat_msg"))

            if pkt_type == "ping":
                await ws.send_text('{"type":"pong"}')
                continue

            if pkt_type in ("call_offer", "call_answer", "call_ice", "call_end"):
                target = str(data.get("target", "")).strip().lower()
                if target:
                    data["from"] = username
                    data["from_nick"] = cached_nick
                    await manager.send_to_user(target, data)
                continue

            msg_type = str(data.get("msg_type", "text")).strip()
            text = str(data.get("text", "")).strip()
            file_data = str(data.get("file_data", ""))
            file_name = str(data.get("file_name", ""))[:80]
            chat = str(data.get("chat", "general")).strip()
            client_id = str(data.get("client_id", ""))

            if not text and not file_data:
                continue
            if len(file_data) > 5_000_000:
                continue

            msg = {
                "client_id": client_id,
                "sender": username,
                "nickname": cached_nick,
                "verified": cached_ver,
                "premium": cached_prem,
                "chat": chat,
                "msg_type": msg_type,
                "text": text,
                "file_data": file_data,
                "file_name": file_name,
                "time": datetime.now().strftime("%H:%M"),
            }
            await manager.send_message(msg)
    except WebSocketDisconnect:
        manager.disconnect(username, ws)
        await manager.broadcast_users()

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8000))
    uvicorn.run(app, host="0.0.0.0", port=port)
