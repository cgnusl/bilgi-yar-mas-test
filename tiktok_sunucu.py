import asyncio
import json
import logging
import os
import queue
import threading
import time
from flask import Flask, Response, jsonify, request, send_from_directory
from TikTokLive import TikTokLiveClient
from TikTokLive.events import (
    CommentEvent,
    ConnectEvent,
    DisconnectEvent,
    FollowEvent,
    GiftEvent,
    JoinEvent,
    LikeEvent,
    ShareEvent,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("tiktok_sunucu")

app = Flask(__name__, static_folder=".")

rooms = {}
rooms_lock = threading.Lock()


def normalize_username(raw: str) -> str:
    if not raw:
        return ""
    return raw.strip().lstrip("@").lower()


class LiveRoomWorker:
    def __init__(self, unique_id: str):
        self.unique_id = unique_id
        self.listeners = set()
        self.listeners_lock = threading.Lock()
        self.running = True
        self.connected = False
        self.last_active = time.time()
        self.status_msg = "Bağlanıyor..."
        self.thread = threading.Thread(target=self._run_loop, daemon=True)
        self.thread.start()

    def add_listener(self) -> queue.Queue:
        q = queue.Queue(maxsize=200)
        with self.listeners_lock:
            self.listeners.add(q)
            self.last_active = time.time()
        # Mevcut durumu yeni bağlanan ekrana hemen bildir
        q.put({
            "type": "status",
            "connected": self.connected,
            "username": self.unique_id,
            "message": self.status_msg,
        })
        return q

    def remove_listener(self, q: queue.Queue):
        with self.listeners_lock:
            self.listeners.discard(q)
            if not self.listeners:
                self.last_active = time.time()

    def listener_count(self) -> int:
        with self.listeners_lock:
            return len(self.listeners)

    def broadcast(self, payload: dict):
        with self.listeners_lock:
            dead_queues = []
            for q in self.listeners:
                try:
                    q.put_nowait(payload)
                except queue.Full:
                    dead_queues.append(q)
            for dq in dead_queues:
                self.listeners.discard(dq)

    def _run_loop(self):
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)

        client = TikTokLiveClient(unique_id=f"@{self.unique_id}")

        @client.on(ConnectEvent)
        async def on_connect(event: ConnectEvent):
            self.connected = True
            self.status_msg = f"@{self.unique_id} yayınına bağlandı"
            logger.info(f"[SESSION AKTİF] @{self.unique_id} (Room ID: {event.room_id})")
            self.broadcast({
                "type": "status",
                "connected": True,
                "username": self.unique_id,
                "message": self.status_msg,
            })

        @client.on(DisconnectEvent)
        async def on_disconnect(event: DisconnectEvent):
            self.connected = False
            self.status_msg = "Yayın bağlantısı kesildi"
            logger.warning(f"[SESSION KOPTU] @{self.unique_id}")
            self.broadcast({
                "type": "status",
                "connected": False,
                "username": self.unique_id,
                "message": self.status_msg,
            })

        @client.on(CommentEvent)
        async def on_comment(event: CommentEvent):
            user = event.user
            self.broadcast({
                "type": "comment",
                "uniqueId": getattr(user, "unique_id", ""),
                "nickname": getattr(user, "nickname", "İzleyici"),
                "profilePictureUrl": getattr(user.avatar_thumb, "url_list", [""])[0] if getattr(user, "avatar_thumb", None) else "",
                "comment": event.comment,
            })

        @client.on(GiftEvent)
        async def on_gift(event: GiftEvent):
            # Kombo (streak) hediyelerde sadece bitişte tek sefer say
            if event.gift.streakable and event.streaking:
                return
            user = event.user
            repeat_count = getattr(event, "repeat_count", 1) or 1
            diamond_count = getattr(event.gift, "diamond_count", 1) or 1
            self.broadcast({
                "type": "gift",
                "uniqueId": getattr(user, "unique_id", ""),
                "nickname": getattr(user, "nickname", "İzleyici"),
                "profilePictureUrl": getattr(user.avatar_thumb, "url_list", [""])[0] if getattr(user, "avatar_thumb", None) else "",
                "giftName": getattr(event.gift, "name", "Hediye"),
                "giftId": getattr(event.gift, "id", 0),
                "repeatCount": repeat_count,
                "diamondCount": diamond_count,
                "totalDiamonds": diamond_count * repeat_count,
            })

        @client.on(LikeEvent)
        async def on_like(event: LikeEvent):
            user = event.user
            self.broadcast({
                "type": "like",
                "uniqueId": getattr(user, "unique_id", ""),
                "nickname": getattr(user, "nickname", "İzleyici"),
                "likeCount": getattr(event, "count", 1),
                "totalLikes": getattr(event, "total", 0),
            })

        @client.on(JoinEvent)
        async def on_join(event: JoinEvent):
            user = event.user
            self.broadcast({
                "type": "join",
                "uniqueId": getattr(user, "unique_id", ""),
                "nickname": getattr(user, "nickname", "İzleyici"),
            })

        @client.on(FollowEvent)
        async def on_follow(event: FollowEvent):
            user = event.user
            self.broadcast({
                "type": "follow",
                "uniqueId": getattr(user, "unique_id", ""),
                "nickname": getattr(user, "nickname", "İzleyici"),
            })

        @client.on(ShareEvent)
        async def on_share(event: ShareEvent):
            user = event.user
            self.broadcast({
                "type": "share",
                "uniqueId": getattr(user, "unique_id", ""),
                "nickname": getattr(user, "nickname", "İzleyici"),
            })

        async def runner():
            while self.running:
                # 30 saniye boyunca hiç dinleyici kalmazsa oturumu kapat
                if self.listener_count() == 0 and (time.time() - self.last_active > 30):
                    logger.info(f"[SESSION KAPATILDI - BOŞTA] @{self.unique_id}")
                    self.running = False
                    break

                if not self.connected:
                    try:
                        await client.start()
                    except Exception as e:
                        self.connected = False
                        self.status_msg = f"Bağlantı bekleniyor: {str(e)}"
                        logger.error(f"@{self.unique_id} bağlantı hatası: {e}")
                        self.broadcast({
                            "type": "status",
                            "connected": False,
                            "username": self.unique_id,
                            "message": self.status_msg,
                        })
                await asyncio.sleep(3)

            try:
                await client.disconnect()
            except Exception:
                pass

            with rooms_lock:
                if rooms.get(self.unique_id) is self:
                    del rooms[self.unique_id]

        loop.run_until_complete(runner())
        loop.close()


def get_or_create_room(unique_id: str) -> LiveRoomWorker:
    with rooms_lock:
        worker = rooms.get(unique_id)
        if worker is None or not worker.running:
            logger.info(f"[YENİ SESSION OLUŞTURULDU] @{unique_id}")
            worker = LiveRoomWorker(unique_id)
            rooms[unique_id] = worker
        else:
            logger.info(f"[MEVCUT SESSION KULLANILIYOR] @{unique_id}")
        return worker


@app.after_request
def add_cors_headers(response):
    response.headers["Access-Control-Allow-Origin"] = "*"
    response.headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
    response.headers["Access-Control-Allow-Headers"] = "Content-Type"
    return response


@app.route("/")
def index():
    return send_from_directory(".", "yarisma_mobil.html")


@app.route("/events")
@app.route("/stream")
def sse_stream():
    raw_user = request.args.get("username") or request.args.get("unique_id") or ""
    unique_id = normalize_username(raw_user)
    if not unique_id:
        return jsonify({"error": "Kullanıcı adı gerekli"}), 400

    worker = get_or_create_room(unique_id)
    q = worker.add_listener()

    def event_generator():
        try:
            while True:
                try:
                    data = q.get(timeout=15)
                    yield f"data: {json.dumps(data, ensure_ascii=False)}\n\n"
                except queue.Empty:
                    # Bağlantıyı canlı tutmak için heartbeat gönder
                    yield ": ping\n\n"
        except GeneratorExit:
            pass
        finally:
            worker.remove_listener(q)

    return Response(
        event_generator(),
        mimetype="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@app.route("/status")
def status():
    with rooms_lock:
        active = {
            uid: {
                "connected": w.connected,
                "listeners": w.listener_count(),
                "status": w.status_msg,
            }
            for uid, w in rooms.items()
        }
    return jsonify({"active_sessions": active})


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    app.run(host="0.0.0.0", port=port, threaded=True)
