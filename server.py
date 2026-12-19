import json
import os
from typing import Dict, List

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

app = FastAPI()

# active clients: device_id -> WebSocket
clients: Dict[str, WebSocket] = {}
# active dashboards
admins: List[WebSocket] = []

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DASHBOARD = os.path.join(BASE_DIR, "dashboard.html")


@app.get("/")
async def index():
    return FileResponse(DASHBOARD)


@app.websocket("/client-ws")
async def client_ws(ws: WebSocket):
    await ws.accept()
    device_id = None
    try:
        # pehla message: client_connected (id, info, permissions)
        data = await ws.receive_text()
        msg = json.loads(data)
        if msg.get("type") == "client_connected":
            device_id = msg.get("id") or msg.get("device_id")
            clients[device_id] = ws
            # dashboards ko broadcast
            payload = {
                "type": "client_connected",
                "id": device_id,
                "info": msg.get("info", {}),
                "permissions": msg.get("permissions", {}),
            }
            await broadcast_admins(payload)

        # loop: heartbeat / response
        while True:
            raw = await ws.receive_text()
            msg = json.loads(raw)
            if msg.get("type") == "admin_heartbeat":
                await ws.send_text(json.dumps({"type": "heartbeat_ack"}))
                continue
            # client ka response dashboard ko bhejo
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
    # current clients list bhejo
    for did in clients:
        await ws.send_text(json.dumps({
            "type": "client_connected",
            "id": did,
            "info": {},
            "permissions": {},
        }))
    try:
        while True:
            raw = await ws.receive_text()
            msg = json.loads(raw)
            if msg.get("type") == "admin_heartbeat":
                continue
            # dashboard se command -> client ko forward
            target = msg.get("targetId")
            if target and target in clients:
                await clients[target].send_text(json.dumps(msg))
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
