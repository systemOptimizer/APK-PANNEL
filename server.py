import json
import os
import asyncio
from typing import Dict, List

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse

app = FastAPI()

clients: Dict[str, dict] = {}
admins: List[WebSocket] = []

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DASHBOARD = os.path.join(BASE_DIR, "index.html")


@app.get("/")
async def index():
    return FileResponse(DASHBOARD)


@app.websocket("/client-ws")
async def client_ws(ws: WebSocket):
    await ws.accept()
    device_id = None
    try:
        data = await ws.receive_text()
        msg = json.loads(data)
        if msg.get("type") == "client_connected":
            device_id = msg.get("id")
            clients[device_id] = {
                "ws": ws,
                "info": msg.get("info", {}),
                "permissions": msg.get("permissions", {}),
            }
            await broadcast_admins({
                "type": "client_connected",
                "id": device_id,
                "info": msg.get("info", {}),
                "permissions": msg.get("permissions", {}),
            })

        while True:
            try:
                raw = await asyncio.wait_for(ws.receive_text(), timeout=40)
            except asyncio.TimeoutError:
                await ws.send_text(json.dumps({"type": "server_ping"}))
                continue

            msg = json.loads(raw)
            if msg.get("type") == "pong":
                continue
            if msg.get("type") == "admin_heartbeat":
                await ws.send_text(json.dumps({"type": "heartbeat_ack"}))
                continue
            if msg.get("type") == "permissions" and device_id in clients:
                clients[device_id]["permissions"] = msg.get("permissions", {})
            msg["clientId"] = device_id
            await broadcast_admins(msg)

    except WebSocketDisconnect:
        pass
    except Exception as e:
        print("client error:", e)
    finally:
        if device_id and device_id in clients:
            del clients[device_id]
            await broadcast_admins({
                "type": "client_disconnected",
                "id": device_id,
            })


@app.websocket("/admin-ws")
async def admin_ws(ws: WebSocket):
    await ws.accept()
    admins.append(ws)
    for did, c in clients.items():
        await ws.send_text(json.dumps({
            "type": "client_connected",
            "id": did,
            "info": c.get("info", {}),
            "permissions": c.get("permissions", {}),
        }))
    try:
        while True:
            raw = await ws.receive_text()
            msg = json.loads(raw)
            if msg.get("type") == "admin_heartbeat":
                continue
            target = msg.get("targetId")
            if target and target in clients:
                await clients[target]["ws"].send_text(json.dumps(msg))
    except WebSocketDisconnect:
        pass
    finally:
        if ws in admins:
            admins.remove(ws)


async def broadcast_admins(payload: dict):
    dead = []
    for ws in admins:
        try:
            await ws.send_text(json.dumps(payload))
        except Exception:
            dead.append(ws)
    for ws in dead:
        if ws in admins:
            admins.remove(ws)


if __name__ == "__main__":
    import uvicorn
    port = int(os.environ.get("PORT", 8000))
    uvicorn.run(app, host="0.0.0.0", port=port)
