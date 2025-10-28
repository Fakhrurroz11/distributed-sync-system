import asyncio
import random # Untuk simulasi delay
from enum import Enum
from aiohttp import web
import aiohttp

from nodes.base_node import BaseNode
from utils.config import NODE_LIST

print("==================================================")
print("=== KODE CACHE_NODE.PY VERSI 3.0 (LOGIKA WRITE) ===")
print("==================================================")

class MESIState(Enum):
    MODIFIED = 'M'
    EXCLUSIVE = 'E'
    SHARED = 'S'
    INVALID = 'I'

class CacheNode(BaseNode):
    def __init__(self, node_id, host, port, peers):
        super().__init__(node_id, host, port, peers)
        self.cache = {}
        self.main_memory = {} if self.node_id == "cache_1" else None
        self.memory_node_id = "cache_1"

        print(f"[{self.node_id}] Dibuat sebagai CacheNode.")
        if self.main_memory is not None:
            print(f"[{self.node_id}] Bertindak sebagai Memori Utama.")

    async def start(self):
        await super().start()
        print(f"[{self.node_id}] CacheNode dimulai.")
        if self.main_memory is not None:
             self.main_memory['item1'] = "data_awal_v1"
             self.main_memory['item2'] = "shared_data_v1"
             print(f"[{self.node_id}] Memori Utama diinisialisasi: {self.main_memory}")

    def setup_routes(self):
        super().setup_routes()
        self.app.router.add_get('/cache/{key}', self.handle_client_read)
        self.app.router.add_post('/cache/{key}', self.handle_client_write)
        self.app.router.add_post('/invalidate/{key}', self.handle_invalidate)
        self.app.router.add_post('/request_read/{key}', self.handle_request_read)
        self.app.router.add_post('/supply_data/{key}', self.handle_supply_data)
        print(f"[{self.node_id}] Endpoint Cache disiapkan.")

    # --- Handler Klien Read (Sama seperti Versi 2) ---
    async def handle_client_read(self, request):
        key = request.match_info['key']
        print(f"[{self.node_id}] CLIENT READ for key: {key}")
        cache_entry = self.cache.get(key)
        if cache_entry and cache_entry['state'] != MESIState.INVALID:
            print(f"[{self.node_id}] Cache Hit! Key: {key}, State: {cache_entry['state'].name}, Value: {cache_entry['value']}")
            return web.json_response({"key": key, "value": cache_entry['value'], "source": self.node_id})

        print(f"[{self.node_id}] Cache Miss/Invalid for key: {key}. Broadcasting read request...")
        self.data_received_event = asyncio.Event()
        self.received_data = {}

        tasks = []
        for peer_id, peer_url in self.peers.items():
            url = f"{peer_url}/request_read/{key}?originator={self.node_id}"
            tasks.append(asyncio.create_task(self.send_read_request_rpc(url, key)))

        # Jangan tunggu gather selesai di sini, langsung tunggu event atau timeout
        try:
            await asyncio.wait_for(self.data_received_event.wait(), timeout=1.0) # Kurangi timeout
            if 'value' in self.received_data:
                new_state = MESIState.SHARED
                self.cache[key] = {'value': self.received_data['value'], 'state': new_state}
                print(f"[{self.node_id}] Data '{key}' diterima dari peer {self.received_data.get('source_node')}. Cache diupdate. State: {new_state.name}")
                return web.json_response({"key": key, "value": self.received_data['value'], "source": self.received_data.get('source_node', 'peer')})
            else:
                 print(f"[{self.node_id}] Event ter-set tapi tidak ada value, fallback ke memori.")
                 pass

        except asyncio.TimeoutError:
            print(f"[{self.node_id}] Timeout menunggu peer. Mengambil '{key}' dari Memori Utama ({self.memory_node_id})...")
            if self.node_id == self.memory_node_id:
                 value = self.main_memory.get(key)
                 source = self.node_id
            else:
                memory_url = NODE_LIST[self.memory_node_id]
                url = f"{memory_url}/request_read/{key}?originator={self.node_id}&from_memory=true"
                mem_data = await self.fetch_from_memory(url)
                value = mem_data.get('value') if mem_data else None
                source = self.memory_node_id if value is not None else "memory_failed"

            if value is not None:
                new_state = MESIState.EXCLUSIVE
                self.cache[key] = {'value': value, 'state': new_state}
                print(f"[{self.node_id}] Data '{key}' didapat dari memori. Cache diupdate. State: {new_state.name}")
                return web.json_response({"key": key, "value": value, "source": source})
            else:
                print(f"[{self.node_id}] Gagal mendapatkan '{key}' dari memori utama.")
                return web.json_response({"status": "error", "message": f"Key '{key}' tidak ditemukan"}, status=404)

        return web.json_response({"status": "error", "message": "Gagal memproses read"}, status=500)

    async def send_read_request_rpc(self, url, key):
        try:
            async with self.client_session.post(url, timeout=0.5) as response: pass
        except Exception: pass

    async def fetch_from_memory(self, url):
         try:
            async with self.client_session.post(url, timeout=1.0) as response:
                if response.status == 200: return await response.json()
                else: return None
         except Exception: return None


    # --- Handler Klien Write (Implementasi BARU) ---
    async def handle_client_write(self, request):
        key = request.match_info['key']
        try:
            data = await request.json()
            value = data.get('value')
            if value is None: raise ValueError("'value' tidak ditemukan.")
            print(f"[{self.node_id}] CLIENT WRITE for key: {key}, value: {value}")

            # === MULAI LOGIKA WRITE MESI ===
            cache_entry = self.cache.get(key)
            current_state = cache_entry['state'] if cache_entry else MESIState.INVALID

            if current_state == MESIState.INVALID:
                 # Jika Invalid, kita anggap perlu ambil dari memori dulu
                 # lalu langsung broadcast invalidate (simplifikasi)
                 print(f"[{self.node_id}] State Invalid untuk '{key}'. Broadcast invalidate...")
                 await self.broadcast_invalidate(key)
                 # Idealnya ambil data dulu, tapi untuk demo kita langsung set M
                 self.cache[key] = {'value': value, 'state': MESIState.MODIFIED}
                 print(f"[{self.node_id}] Cache '{key}' diupdate. State: MODIFIED")
                 # TODO: Tulis balik ke memori jika diperlukan

            elif current_state == MESIState.SHARED:
                 # Jika Shared, kirim invalidate ke peers
                 print(f"[{self.node_id}] State Shared untuk '{key}'. Broadcast invalidate...")
                 await self.broadcast_invalidate(key)
                 # Update lokal
                 self.cache[key]['value'] = value
                 self.cache[key]['state'] = MESIState.MODIFIED
                 print(f"[{self.node_id}] Cache '{key}' diupdate. State: MODIFIED")

            elif current_state == MESIState.EXCLUSIVE:
                 # Jika Exclusive, langsung update
                 print(f"[{self.node_id}] State Exclusive untuk '{key}'. Update lokal.")
                 self.cache[key]['value'] = value
                 self.cache[key]['state'] = MESIState.MODIFIED
                 print(f"[{self.node_id}] Cache '{key}' diupdate. State: MODIFIED")

            elif current_state == MESIState.MODIFIED:
                 # Jika sudah Modified, langsung update
                 print(f"[{self.node_id}] State Modified untuk '{key}'. Update lokal.")
                 self.cache[key]['value'] = value
                 # State tetap Modified

            return web.json_response({"status": "ok", "message": f"Key '{key}' ditulis."})

        except ValueError as e: return web.json_response({"status": "error", "message": str(e)}, status=400)
        except Exception as e:
            print(f"Error di handle_client_write: {e}")
            return web.json_response({"status": "error", "message": f"Internal error: {e}"}, status=500)

    async def broadcast_invalidate(self, key):
        """ Helper mengirim POST /invalidate ke semua peers. """
        tasks = []
        print(f"[{self.node_id}] Mengirim invalidate '{key}' ke peers: {list(self.peers.keys())}")
        for peer_id, peer_url in self.peers.items():
            url = f"{peer_url}/invalidate/{key}"
            tasks.append(asyncio.create_task(self.send_invalidate_rpc(url)))
        if tasks:
             await asyncio.gather(*tasks) # Tunggu semua pengiriman (atau timeout)

    async def send_invalidate_rpc(self, url):
        """ Helper mengirim POST /invalidate ke satu peer. """
        try:
            # Tidak perlu tunggu lama atau cek response detail
            async with self.client_session.post(url, timeout=0.2):
                 pass
        except Exception:
             pass # Abaikan jika gagal menghubungi peer

    # --- Handler Internal (Sama seperti Versi 2, kecuali handle_request_read) ---
    async def handle_invalidate(self, request):
        key = request.match_info['key']
        print(f"[{self.node_id}] Menerima INVALIDATE for key: {key}")
        if key in self.cache:
            if self.cache[key]['state'] != MESIState.INVALID:
                 print(f"[{self.node_id}] Mengubah state '{key}' menjadi INVALID.")
                 self.cache[key]['state'] = MESIState.INVALID
        return web.json_response({"status": "ok"})

    async def handle_request_read(self, request):
        key = request.match_info['key']
        originator_id = request.query.get('originator')
        from_memory_flag = request.query.get('from_memory', 'false').lower() == 'true'

        print(f"[{self.node_id}] Menerima REQUEST READ for key: {key} from {originator_id} (Mem flag: {from_memory_flag})")

        if from_memory_flag:
            if self.main_memory is not None:
                value = self.main_memory.get(key)
                if value is not None:
                     print(f"[{self.node_id}] (Memori) Mengirim '{key}' ke {originator_id}")
                     return web.json_response({'value': value})
                else:
                     return web.json_response({'status': 'not found in memory'}, status=404)
            else:
                 return web.json_response({'status': 'error', 'message': 'Bukan node memori'}, status=400)

        cache_entry = self.cache.get(key)
        if cache_entry and cache_entry['state'] in [MESIState.MODIFIED, MESIState.EXCLUSIVE, MESIState.SHARED]:
            value = cache_entry['value']
            current_state = cache_entry['state']
            print(f"[{self.node_id}] Punya data '{key}' (State: {current_state.name}). Mengirim ke {originator_id} via /supply_data...")

            originator_url = NODE_LIST[originator_id]
            supply_url = f"{originator_url}/supply_data/{key}"
            payload = {'value': value, 'source_node': self.node_id}
            asyncio.create_task(self.send_supply_data_rpc(supply_url, payload))

            # === PENTING: Perubahan state saat mensuplai data ===
            if current_state == MESIState.MODIFIED:
                print(f"[{self.node_id}] WARNING: Mensuplai data dari state MODIFIED tanpa write-back (simplifikasi demo).")
                # TODO: Idealnya write-back ke memori utama dulu di sini
                print(f"[{self.node_id}] Mengubah state '{key}' dari MODIFIED menjadi SHARED.")
                cache_entry['state'] = MESIState.SHARED
            elif current_state == MESIState.EXCLUSIVE:
                 print(f"[{self.node_id}] Mengubah state '{key}' dari EXCLUSIVE menjadi SHARED.")
                 cache_entry['state'] = MESIState.SHARED
            # Jika SHARED, state tetap SHARED

            return web.json_response({"status": "ok", "message": "Data akan dikirim"})
        else:
            print(f"[{self.node_id}] Tidak punya data valid untuk '{key}'.")
            return web.json_response({"status": "not found in cache"}, status=404)

    async def send_supply_data_rpc(self, url, payload):
         try: await self.client_session.post(url, json=payload, timeout=0.5)
         except Exception: pass

    async def handle_supply_data(self, request):
        key = request.match_info['key']
        try:
            data = await request.json()
            value = data.get('value')
            source_node = data.get('source_node')
            if value is None: raise ValueError("Value tidak ada")

            print(f"[{self.node_id}] Menerima SUPPLY DATA untuk '{key}' dari {source_node}. Value: {value}")

            # Gunakan getattr untuk menghindari error jika atribut belum ada
            _current_received_data = getattr(self, 'received_data', None)
            _current_data_event = getattr(self, 'data_received_event', None)

            if _current_received_data is not None and _current_data_event is not None and not _current_data_event.is_set():
                 _current_received_data['value'] = value
                 _current_received_data['source_node'] = source_node
                 _current_data_event.set()
                 print(f"[{self.node_id}] Event data_received di-trigger untuk '{key}'.")

            return web.json_response({"status": "ok"})
        except Exception as e:
            print(f"[{self.node_id}] Error di handle_supply_data: {e}")
            return web.json_response({"status": "error"}, status=500)