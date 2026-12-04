import asyncio
import json
import os
import queue
import threading
import time
from flask import Flask, Response, request, send_file

try:
    from TikTokLive import TikTokLiveClient
    from TikTokLive.events import ConnectEvent, CommentEvent, LikeEvent, GiftEvent, DisconnectEvent
except ImportError:
    raise RuntimeError("TikTokLive kütüphanesi kurulu değil. Kurmak için: pip install -r requirements.txt")

app = Flask(__name__)

# Aktif oda yöneticileri (aynı yayıncıya birden fazla sekme bağlanırsa tek TikTokLive bağlantısını paylaşır)
rooms = {}
rooms_lock = threading.Lock()


class LiveRoomWorker:
    def __init__(self, username: str):
        self.username = username.lstrip("@").strip()
        self.subscribers = set()
        self.sub_lock = threading.Lock()
        self.running = True
        self.thread = threading.Thread(target=self._run_loop, daemon=True)
        self.thread.start()

    def add_subscriber(self) -> queue.Queue:
        q = queue.Queue(maxsize=200)
        with self.sub_lock:
            self.subscribers.add(q)
        return q

    def remove_subscriber(self, q: queue.Queue):
        with self.sub_lock:
            self.subscribers.discard(q)
            empty = len(self.subscribers) == 0
        if empty:
            self.running = False
            with rooms_lock:
                if rooms.get(self.username.lower()) is self:
                    rooms.pop(self.username.lower(), None)

    def broadcast(self, payload: dict):
        msg = f"data: {json.dumps(payload, ensure_ascii=False)}\n\n"
        with self.sub_lock:
            dead = []
            for q in self.subscribers:
                try:
                    q.put_nowait(msg)
                except queue.Full:
                    dead.append(q)
            for q in dead:
                self.subscribers.discard(q)

    def _run_loop(self):
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)

        while self.running:
            client = TikTokLiveClient(unique_id=self.username)

            @client.on(ConnectEvent)
            async def on_connect(event: ConnectEvent):
                self.broadcast({"event": "connected", "username": self.username})

            @client.on(CommentEvent)
            async def on_comment(event: CommentEvent):
                user = event.user
                avatar = ""
                try:
                    if user and user.avatar_thumb and user.avatar_thumb.urls:
                        avatar = user.avatar_thumb.urls[0]
                except Exception:
                    pass

                self.broadcast({
                    "event": "chat",
                    "data": {
                        "uniqueId": getattr(user, "unique_id", "") or getattr(user, "nickname", "Izleyici"),
                        "nickname": getattr(user, "nickname", ""),
                        "comment": getattr(event, "comment", ""),
                        "profilePictureUrl": avatar
                    }
                })

            @client.on(LikeEvent)
            async def on_like(event: LikeEvent):
                user = event.user
                self.broadcast({
                    "event": "like",
                    "data": {
                        "uniqueId": getattr(user, "unique_id", "") or getattr(user, "nickname", "Izleyici"),
                        "likeCount": getattr(event, "count", 1)
                    }
                })

            @client.on(GiftEvent)
            async def on_gift(event: GiftEvent):
                user = event.user
                gift = event.gift
                streakable = getattr(gift, "streakable", False)
                streaking = getattr(event, "streaking", False)
                if streakable and streaking:
                    return

                self.broadcast({
                    "event": "gift",
                    "data": {
                        "uniqueId": getattr(user, "unique_id", "") or getattr(user, "nickname", "Izleyici"),
                        "giftId": getattr(gift, "id", 0),
                        "giftName": getattr(gift, "name", ""),
                        "repeatCount": getattr(event, "repeat_count", 1),
                        "giftType": 1 if streakable else 0,
                        "repeatEnd": not streaking
                    }
                })

            @client.on(DisconnectEvent)
            async def on_disconnect(event: DisconnectEvent):
                self.broadcast({"event": "error", "message": "Canlı yayın bağlantısı sonlandı."})

            try:
                loop.run_until_complete(client.start())
            except Exception as e:
                self.broadcast({
                    "event": "error",
                    "message": f"@{self.username} yayınına bağlanılamadı (Yayın açık olmayabilir): {str(e)[:120]}"
                })
                if self.running:
                    time.sleep(6)


@app.after_request
def add_cors_headers(response):
    response.headers["Access-Control-Allow-Origin"] = "*"
    response.headers["Access-Control-Allow-Headers"] = "Content-Type"
    response.headers["Access-Control-Allow-Methods"] = "GET, OPTIONS"
    return response


@app.route("/")
def index():
    html_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "yarisma_mobil.html")
    return send_file(html_path, mimetype="text/html")


@app.route("/api/events")
def sse_events():
    username = (request.args.get("username") or "").lstrip("@").strip()
    if not username:
        return Response('data: {"event":"error","message":"Kullanıcı adı boş olamaz."}\n\n', mimetype="text/event-stream")

    key = username.lower()
    with rooms_lock:
        worker = rooms.get(key)
        if not worker or not worker.running:
            worker = LiveRoomWorker(username)
            rooms[key] = worker

    q = worker.add_subscriber()

    def stream():
        try:
            yield 'data: {"event":"connecting"}\n\n'
            while True:
                try:
                    msg = q.get(timeout=15)
                    yield msg
                except queue.Empty:
                    yield ": keepalive\n\n"
        finally:
            worker.remove_subscriber(q)

    res = Response(stream(), mimetype="text/event-stream")
    res.headers["Cache-Control"] = "no-cache"
    res.headers["X-Accel-Buffering"] = "no"
    return res


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8080))
    app.run(host="0.0.0.0", port=port, threaded=True)
