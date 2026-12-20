import json
import os
import re
from datetime import datetime
from typing import Dict, List

import uvicorn
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse

app = FastAPI()

CREATOR_USERNAMES = {"arboten", "creator", "admin", "boss"}
DB_FILE = "messenger_data.json"

def load_db():
    if os.path.exists(DB_FILE):
        with open(DB_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    return {"users": {}, "messages": list()}

def save_db(data):
    with open(DB_FILE, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)

db = load_db()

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
                "username": uname,
                "nickname": udata["nickname"],
                "avatar": udata.get("avatar", ""),
                "verified": uname in CREATOR_USERNAMES,
                "online": uname in self.active,
            }
            for uname, udata in db["users"].items()
        ]
        payload = json.dumps({"type": "users", "users": users_list})
        for sockets in list(self.active.values()):
            for ws in sockets:
                try:
                    await ws.send_text(payload)
                except Exception:
                    pass

    async def send_message(self, msg: dict):
        db["messages"].append(msg)
        if len(db["messages"]) > 300:
            db["messages"] = db["messages"][-300:]
        save_db(db)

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

    db["users"][username] = {
        "username": username,
        "nickname": nickname,
        "avatar": avatar if avatar else db["users"].get(username, {}).get("avatar", ""),
    }
    save_db(db)
    user_out = {**db["users"][username], "verified": username in CREATOR_USERNAMES}
    await manager.broadcast_users()
    return {"ok": True, "user": user_out}

@app.get("/api/history")
async def history():
    return {"messages": db["messages"]}

@app.websocket("/ws/{username}")
async def websocket_endpoint(ws: WebSocket, username: str):
    if username not in db["users"]:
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
            user = db["users"][username]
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
