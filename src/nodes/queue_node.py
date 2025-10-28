import asyncio
import json
import traceback # Import traceback
from aiohttp import web
import aiohttp
import redis.asyncio as redis # Gunakan versi async

from nodes.base_node import BaseNode
from utils.consistent_hasher import ConsistentHasher
from utils.config import NODE_LIST # Kita masih butuh daftar lengkap

print("=========================================================")
print("=== KODE QUEUE_NODE.PY VERSI 2.0 (FIX HASHER RING) ===")
print("=========================================================")

class QueueNode(BaseNode):
    """
    Node yang mengimplementasikan Distributed Queue dengan Consistent Hashing.
    Menggunakan Redis sebagai backend penyimpanan antrean.
    """
    def __init__(self, node_id, host, port, peers, redis_url="redis://redis:6379"): # Pastikan ini 'redis' bukan 'localhost'
        super().__init__(node_id, host, port, peers)
        
        # === PERBAIKAN: Filter node HANYA untuk "queue_" ===
        queue_node_ids = {nid: {} for nid in NODE_LIST.keys() if nid.startswith("queue_")}
        self.hasher = ConsistentHasher(nodes=queue_node_ids)
        # ===================================================
        
        # Koneksi ke Redis (Async)
        self.redis_url = redis_url
        self.redis_client = None # Akan dibuat saat start
        
        print(f"[{self.node_id}] Dibuat sebagai QueueNode.")
        print(f"[{self.node_id}] Hasher ring (HANYA QUEUE): {self.hasher.get_nodes()}") # Log baru


    async def start(self):
        """ Override start() untuk menambahkan koneksi Redis. """
        await super().start() # Jalankan start dari BaseNode (server web)
        try:
            self.redis_client = redis.from_url(self.redis_url, decode_responses=True)
            await self.redis_client.ping() # Cek koneksi
            print(f"[{self.node_id}] Terhubung ke Redis di {self.redis_url}")
        except Exception as e:
            print(f"[{self.node_id}] GAGAL terhubung ke Redis: {e}")
            raise

    async def stop(self):
        """ Override stop() untuk menutup koneksi Redis. """
        if self.redis_client:
            await self.redis_client.close()
            print(f"[{self.node_id}] Koneksi Redis ditutup.")
        await super().stop()


    def setup_routes(self):
        """ Menambahkan endpoint Queue. """
        super().setup_routes() # /ping
        self.app.router.add_post('/enqueue', self.handle_enqueue)
        self.app.router.add_get('/dequeue', self.handle_dequeue)
        print(f"[{self.node_id}] Endpoint Queue (/enqueue, /dequeue) disiapkan.")

    # --- Handler untuk Enqueue (Menambah Pesan) ---

    async def handle_enqueue(self, request):
        """ Menerima pesan baru dari klien. """
        try:
            data = await request.json()
            topic = data.get("topic")
            message = data.get("message")

            if not topic or not message:
                return aiohttp.web.json_response({"status": "error", "message": "topic dan message wajib ada"}, status=400)

            responsible_node_id = self.hasher.get_node(topic)

            if not responsible_node_id:
                 return aiohttp.web.json_response({"status": "error", "message": "Hasher ring kosong?"}, status=500)

            print(f"[{self.node_id}] Menerima enqueue untuk topik '{topic}'. Node bertanggung jawab: {responsible_node_id}")

            if responsible_node_id == self.node_id:
                try:
                    redis_key = f"queue:{topic}"
                    await self.redis_client.lpush(redis_key, json.dumps(message))
                    print(f"[{self.node_id}] Pesan untuk '{topic}' disimpan ke Redis (Key: {redis_key}).")
                    return aiohttp.web.json_response({"status": "ok", "message": f"Pesan di-enqueue ke {self.node_id}"})
                except Exception as e:
                    print(f"[{self.node_id}] Error saat menyimpan ke Redis: {e}")
                    return aiohttp.web.json_response({"status": "error", "message": "Gagal menyimpan ke Redis"}, status=500)

            else:
                # === PERBAIKAN: Gunakan NODE_LIST untuk mencari URL ===
                target_url = NODE_LIST.get(responsible_node_id) # Cari di list global
                if not target_url:
                    print(f"[{self.node_id}] Error: Tidak bisa menemukan URL untuk node {responsible_node_id} di NODE_LIST.")
                    return aiohttp.web.json_response({"status": "error", "message": f"URL untuk node {responsible_node_id} tidak ditemukan"}, status=500)
                
                forward_url = f"{target_url}/enqueue"
                print(f"[{self.node_id}] Meneruskan enqueue '{topic}' ke {responsible_node_id} ({forward_url})...")
                try:
                    async with self.client_session.post(forward_url, json=data, timeout=2.0) as response:
                        resp_data = await response.json()
                        return aiohttp.web.json_response(resp_data, status=response.status)
                except (aiohttp.ClientConnectorError, asyncio.TimeoutError):
                    print(f"[{self.node_id}] Gagal meneruskan enqueue ke {responsible_node_id}.")
                    return aiohttp.web.json_response({"status": "error", "message": f"Gagal menghubungi node {responsible_node_id}"}, status=503)
                except Exception as e:
                    print(f"[{self.node_id}] Error saat meneruskan enqueue: {e}")
                    return aiohttp.web.json_response({"status": "error", "message": "Error saat forwarding"}, status=500)

        except json.JSONDecodeError:
            return aiohttp.web.json_response({"status": "error", "message": "Format JSON tidak valid"}, status=400)
        except Exception as e:
            print(f"[{self.node_id}] Error tidak terduga di handle_enqueue: {traceback.format_exc()}")
            return aiohttp.web.json_response({"status": "error", "message": "Internal server error"}, status=500)


    # --- Handler untuk Dequeue (Mengambil Pesan) ---

    async def handle_dequeue(self, request):
        """ Mengambil pesan dari antrean. """
        topic = request.query.get("topic")
        if not topic:
            return aiohttp.web.json_response({"status": "error", "message": "Parameter 'topic' wajib ada"}, status=400)

        responsible_node_id = self.hasher.get_node(topic)
        if not responsible_node_id:
             return aiohttp.web.json_response({"status": "error", "message": "Hasher ring kosong?"}, status=500)

        print(f"[{self.node_id}] Menerima dequeue untuk topik '{topic}'. Node bertanggung jawab: {responsible_node_id}")

        if responsible_node_id == self.node_id:
            try:
                redis_key = f"queue:{topic}"
                result = await self.redis_client.brpop(redis_key, timeout=1)
                if result:
                    message_json = result[1]
                    message = json.loads(message_json)
                    print(f"[{self.node_id}] Pesan dari '{topic}' diambil dari Redis.")
                    return aiohttp.web.json_response({"status": "ok", "message": message})
                else:
                    print(f"[{self.node_id}] Antrean '{topic}' kosong.")
                    return aiohttp.web.json_response({"status": "empty", "message": "Antrean kosong"}, status=404)
            except Exception as e:
                print(f"[{self.node_id}] Error saat mengambil dari Redis: {e}")
                return aiohttp.web.json_response({"status": "error", "message": "Gagal mengambil dari Redis"}, status=500)

        else:
            # === PERBAIKAN: Gunakan NODE_LIST untuk mencari URL ===
            target_url = NODE_LIST.get(responsible_node_id) # Cari di list global
            if not target_url:
                print(f"[{self.node_id}] Error: Tidak bisa menemukan URL untuk node {responsible_node_id} di NODE_LIST.")
                return aiohttp.web.json_response({"status": "error", "message": f"URL untuk node {responsible_node_id} tidak ditemukan"}, status=500)

            forward_url = f"{target_url}/dequeue?topic={topic}"
            print(f"[{self.node_id}] Meneruskan dequeue '{topic}' ke {responsible_node_id} ({forward_url})...")
            try:
                async with self.client_session.get(forward_url, timeout=2.0) as response:
                    resp_data = await response.json()
                    return aiohttp.web.json_response(resp_data, status=response.status)
            except (aiohttp.ClientConnectorError, asyncio.TimeoutError):
                print(f"[{self.node_id}] Gagal meneruskan dequeue ke {responsible_node_id}.")
                return aiohttp.web.json_response({"status": "error", "message": f"Gagal menghubungi node {responsible_node_id}"}, status=503)
            except Exception as e:
                print(f"[{self.node_id}] Error saat meneruskan dequeue: {e}")
                return aiohttp.web.json_response({"status": "error", "message": "Error saat forwarding"}, status=500)