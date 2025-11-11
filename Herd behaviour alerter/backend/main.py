from fastapi import FastAPI, WebSocket
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
import asyncio
import json

app = FastAPI()

# Allow frontend to connect
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# --- Models ---
class Alert(BaseModel):
    user_id: str
    message: str

# --- Global state ---
clients = set()

# --- Routes ---
@app.get("/status")
async def status():
    return {"status": "ok"}

@app.websocket("/ws/alerts")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    clients.add(websocket)
    try:
        while True:
            await asyncio.sleep(1)
    except:
        clients.remove(websocket)

@app.post("/send_alert")
async def send_alert(alert: Alert):
    data = alert.dict()
    json_data = json.dumps(data)
    dead_clients = []
    for ws in clients:
        try:
            await ws.send_text(json_data)
        except:
            dead_clients.append(ws)
    for ws in dead_clients:
        clients.remove(ws)
    return {"status": "alert sent"}

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=8000, reload=True)
