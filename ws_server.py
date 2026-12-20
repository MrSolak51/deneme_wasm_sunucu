import asyncio
import json
import os
import websockets

# Aktif istemciler: websocket -> kullanıcı adı
clients = {}

async def handler(websocket):
    name = None
    try:
        # İlk mesaj kullanıcı adı olmalı
        hello_raw = await websocket.recv()
        hello = json.loads(hello_raw)
        name = hello.get("name", "Anonim").strip() or "Anonim"
        clients[websocket] = name
        print(f"[+] {name} bağlandı (toplam: {len(clients)})")

        # Diğerlerine duyuru
        await broadcast(
            {"type": "system", "message": f"{name} sohbete katıldı"},
            exclude=websocket
        )

        # Mesaj döngüsü
        async for raw in websocket:
            try:
                data = json.loads(raw)
                text = data.get("message", "").strip()
                if not text:
                    continue
                print(f"{name}: {text}")
                await broadcast(
                    {"type": "chat", "sender": name, "message": text},
                    exclude=websocket   # gönderen kendi mesajını yerel olarak ekler
                )
            except json.JSONDecodeError:
                print(f"[!] Geçersiz JSON ({name}): {raw}")

    except websockets.ConnectionClosed:
        pass
    finally:
        if websocket in clients:
            clients.pop(websocket)
            print(f"[-] {name} ayrıldı (toplam: {len(clients)})")
            await broadcast({"type": "system", "message": f"{name} sohbetten ayrıldı"})

async def broadcast(data, exclude=None):
    """data dict'ini tüm bağlı istemcilere (exclude hariç) JSON olarak gönder."""
    if not clients:
        return
    msg = json.dumps(data, ensure_ascii=False)
    dead = []
    for ws in list(clients.keys()):
        if ws is exclude:
            continue
        try:
            await ws.send(msg)
        except websockets.ConnectionClosed:
            dead.append(ws)
    for ws in dead:
        clients.pop(ws, None)

async def main():
    port = int(os.environ.get("PORT", 12345))
    async with websockets.serve(handler, "0.0.0.0", port):
        print(f"WebSocket sunucusu 0.0.0.0:{port} adresinde dinliyor")
        await asyncio.Future()

asyncio.run(main())
