import asyncio
import json
import os
from http import HTTPStatus
import websockets

PORT = int(os.environ.get("PORT", "8765"))
rooms = {}  # code -> {"host": ws, "guest": ws | None}


def health_check(connection, request):
    if request.headers.get("Upgrade", "").lower() == "websocket":
        return None
    if request.path in ("/health", "/ping"):
        return connection.respond(HTTPStatus.OK, "Kariyer FC Relay OK\n")
    return None



async def safe_send(ws, payload: str):
    try:
        await ws.send(payload)
    except Exception:
        pass


async def handler(ws):
    my_code = None
    my_role = None
    try:
        async for message in ws:
            if not isinstance(message, str):
                continue

            # Handshake phase (only when not yet joined to a room)
            if my_code is None:
                try:
                    data = json.loads(message)
                except Exception:
                    continue
                t = data.get("t", "")
                code = str(data.get("code", "")).strip().upper()[:12]
                if not code:
                    await safe_send(ws, json.dumps({"t": "err", "msg": "Oda kodu boş olamaz."}))
                    continue

                if t == "host":
                    if code in rooms:
                        await safe_send(ws, json.dumps({"t": "err", "msg": f"{code} kodu zaten kullanımda. Başka kod seçin."}))
                        continue
                    rooms[code] = {"host": ws, "guest": None}
                    my_code = code
                    my_role = "host"
                    await safe_send(ws, json.dumps({"t": "hosted", "code": code}))
                elif t == "join":
                    room = rooms.get(code)
                    if room is None:
                        await safe_send(ws, json.dumps({"t": "err", "msg": f"{code} numaralı oda bulunamadı."}))
                        continue
                    if room["guest"] is not None:
                        await safe_send(ws, json.dumps({"t": "err", "msg": f"{code} odası dolu."}))
                        continue
                    room["guest"] = ws
                    my_code = code
                    my_role = "guest"
                    await safe_send(ws, json.dumps({"t": "joined", "code": code}))
                    await safe_send(room["host"], json.dumps({"t": "guest_joined", "code": code}))
                continue

            # Relay phase: forward verbatim to the other player in the room
            room = rooms.get(my_code)
            if not room:
                continue
            target = room["guest"] if my_role == "host" else room["host"]
            if target is not None:
                await safe_send(target, message)
    except websockets.ConnectionClosed:
        pass
    finally:
        if my_code is not None and my_code in rooms:
            room = rooms[my_code]
            other = room["guest"] if my_role == "host" else room["host"]
            if other is not None:
                await safe_send(other, json.dumps({"t": "peer_left"}))
            del rooms[my_code]


async def main():
    print(f"Kariyer FC WebSocket Relay listening on 0.0.0.0:{PORT}", flush=True)
    async with websockets.serve(
        handler,
        "0.0.0.0",
        PORT,
        max_size=2**20,
        ping_interval=20,
        ping_timeout=20,
        process_request=health_check,
    ):
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
