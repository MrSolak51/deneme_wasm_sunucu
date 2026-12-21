import asyncio
import json
import os
import websockets

# websocket -> kullanıcı adı
clients = {}


async def broadcast_users():
    """Aktif kullanıcı listesini tüm istemcilere gönder."""
    users = sorted(clients.values())
    print(f"[users] broadcasting: {users}")
    msg = json.dumps({"type": "users", "users": users}, ensure_ascii=False)
    for ws in list(clients.keys()):
        try:
            await ws.send(msg)
        except websockets.ConnectionClosed:
            pass


async def broadcast_chat(data, exclude=None):
    """Mesajı belirtilen istemci hariç herkese gönder."""
    msg = json.dumps(data, ensure_ascii=False)
    for ws in list(clients.keys()):
        if ws is exclude:
            continue
        try:
            await ws.send(msg)
        except websockets.ConnectionClosed:
            pass


async def send_private(sender_ws, sender_name, recipient_name, message):
    """Belirli bir kullanıcıya özel mesaj gönder."""
    target_ws = None
    for ws, name in clients.items():
        if name == recipient_name:
            target_ws = ws
            break
    if target_ws is None:
        await sender_ws.send(json.dumps({
            "type": "system",
            "message": f"Kullanıcı bulunamadı: {recipient_name}"
        }, ensure_ascii=False))
        return
    await target_ws.send(json.dumps({
        "type": "private",
        "sender": sender_name,
        "recipient": recipient_name,
        "message": message
    }, ensure_ascii=False))


async def handler(websocket):
    name = None
    try:
        # İlk mesaj kullanıcı adı olmalı
        hello_raw = await websocket.recv()
        try:
            hello = json.loads(hello_raw)
            name = (hello.get("name") or "Anonim").strip() or "Anonim"
        except (json.JSONDecodeError, AttributeError):
            print(f"[!] Geçersiz ilk mesaj: {hello_raw!r}")
            await websocket.close(code=1008, reason="Invalid hello")
            return

        # Aynı isimde başka kullanıcı varsa reddet
        if name in clients.values():
            await websocket.send(json.dumps({
                "type": "error",
                "message": f"'{name}' ismi zaten kullanılıyor. Farklı bir isim seçin."
            }, ensure_ascii=False))
            await websocket.close(code=1008, reason="Duplicate name")
            return

        clients[websocket] = name
        print(f"[+] {name} bağlandı (toplam: {len(clients)})")

        # Hoş geldin mesajı (sadece yeni istemciye)
        await websocket.send(json.dumps({
            "type": "welcome",
            "name": name
        }, ensure_ascii=False))

        # Güncel kullanıcı listesini herkese gönder
        await broadcast_users()

        # Diğerlerine duyuru
        await broadcast_chat(
            {"type": "system", "message": f"{name} sohbete katıldı"},
            exclude=websocket
        )

        # Mesaj döngüsü
        async for raw in websocket:
            try:
                data = json.loads(raw)
                mtype = data.get("type", "chat")

                if mtype == "private":
                    target = (data.get("to") or "").strip()
                    text = (data.get("message") or "").strip()
                    if not text or not target:
                        continue
                    if target == name:
                        await websocket.send(json.dumps({
                            "type": "system",
                            "message": "Kendinize özel mesaj gönderemezsiniz."
                        }, ensure_ascii=False))
                        continue
                    print(f"{name} -> {target} (özel): {text}")
                    await send_private(websocket, name, target, text)
                else:
                    text = (data.get("message") or "").strip()
                    if not text:
                        continue
                    print(f"{name}: {text}")
                    await broadcast_chat(
                        {"type": "chat", "sender": name, "message": text},
                        exclude=websocket
                    )
            except json.JSONDecodeError:
                print(f"[!] Geçersiz JSON ({name}): {raw}")

    except websockets.ConnectionClosed:
        pass
    finally:
        if websocket in clients:
            clients.pop(websocket)
            print(f"[-] {name} ayrıldı (toplam: {len(clients)})")
            await broadcast_users()
            await broadcast_chat(
                {"type": "system", "message": f"{name} sohbetten ayrıldı"}
            )


async def main():
    port = int(os.environ.get("PORT", 12345))
    async with websockets.serve(handler, "0.0.0.0", port):
        print(f"WebSocket sunucusu 0.0.0.0:{port} adresinde dinliyor")
        await asyncio.Future()


asyncio.run(main())
