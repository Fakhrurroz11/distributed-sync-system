import asyncio
import hashlib
import json
import traceback
from enum import Enum
from collections import defaultdict, namedtuple, Counter
import time
import aiohttp # Import the main library

from nodes.base_node import BaseNode
from utils.config import get_node_config

print("=========================================================")
print("=== KODE PBFT.PY VERSI 0.6 (VIEW CHANGE DIMATIKAN) ===") # Versi baru
print("=========================================================")

PendingRequest = namedtuple('PendingRequest', [
    'client_request', 'status', 'pre_prepare_digest',
    'prepare_messages', 'commit_messages', 'client_addr', 'result'
])
class RequestStatus(Enum):
    UNKNOWN = 0; PRE_PREPARED = 1; PREPARED = 2; COMMITTED_LOCAL = 3; EXECUTED = 4

class PBFTNode(BaseNode):
    def __init__(self, node_id, host, port, peers):
        super().__init__(node_id, host, port, peers)
        self.total_nodes = len(peers) + 1
        self.f = (self.total_nodes - 1) // 3
        print(f"[{self.node_id}] PBFTNode. N={self.total_nodes}, f={self.f}")
        if self.total_nodes < 3*self.f + 1: print(f"[{self.node_id}] WARNING: N < 3f+1.")
        self.view = 0; self.sequence_number = 0; self.request_log = {}
        self.state_machine = {}; self.last_executed_seq = 0
        self.checkpoint_interval = 100; self.low_water_mark = 0
        self.high_water_mark = self.low_water_mark + 2 * self.checkpoint_interval
        self.stable_checkpoint_proof = None
        self.client_last_reply = {}
        # View Change State (Timer dinonaktifkan)
        self.view_change_timeout_duration = 99999.0 # Set timer sangat tinggi
        self.view_change_timer = None
        self.active_view_change = False; self.view_change_messages = defaultdict(set)
        self.received_view_change_data = defaultdict(dict)
        self.initial_timer_started = False

    def sign(self, message_bytes): return f"_sig_{self.node_id}".encode('utf-8')
    def verify(self, mb, sig, sid): return sig == f"_sig_{sid}".encode('utf-8')
    def generate_digest(self, md): return hashlib.sha256(json.dumps(md, sort_keys=True).encode('utf-8')).hexdigest()
    
    def get_primary_id(self, view):
        # === DEBUGGING DITAMBAHKAN ===
        print(f"[{self.node_id}] DEBUG get_primary_id: Memeriksa view {view}.")
        print(f"[{self.node_id}] DEBUG get_primary_id: self.node_id = {repr(self.node_id)}")
        print(f"[{self.node_id}] DEBUG get_primary_id: self.peers = {repr(self.peers)}")
        
        peer_keys = []
        if self.peers:
            peer_keys = list(self.peers.keys())
        node_id_list = [self.node_id] if self.node_id else []
        pbft_node_ids = sorted(peer_keys + node_id_list)
        n = len(pbft_node_ids)
        
        print(f"[{self.node_id}] DEBUG get_primary_id: List node terhitung = {pbft_node_ids} (n={n})")

        if n == 0:
            print(f"[{self.node_id}] DEBUG get_primary_id: n=0, mengembalikan None.")
            return None
        
        primary = pbft_node_ids[view % n]
        print(f"[{self.node_id}] DEBUG get_primary_id: Primary untuk view {view} adalah {primary}.")
        return primary

    def is_primary(self, view=None): v = view if view is not None else self.view; return self.node_id == self.get_primary_id(v)

    # --- Routes ---
    def setup_routes(self):
        super().setup_routes()
        self.app.router.add_post('/client_request_pbft', self.handle_client_request)
        self.app.router.add_post('/pre_prepare', self.handle_pre_prepare)
        self.app.router.add_post('/prepare', self.handle_prepare)
        self.app.router.add_post('/commit', self.handle_commit)
        self.app.router.add_post('/view_change', self.handle_view_change)
        self.app.router.add_post('/new_view', self.handle_new_view)
        print(f"[{self.node_id}] Endpoint PBFT (inc. View Change) disiapkan.")

    # --- Client Handler ---
    async def handle_client_request(self, request):
        current_view = self.view
        expected_primary = self.get_primary_id(current_view)
        am_i_primary = self.node_id == expected_primary
        print(f"[{self.node_id}] DEBUG handle_client_request: View={current_view}, ExpectedPrimary={expected_primary}, AmIPrimary? {am_i_primary}, ActiveVC={self.active_view_change}")

        if not am_i_primary or self.active_view_change:
             hint = f" Coba node {expected_primary}" if expected_primary else ""
             reason = "Sedang View Change" if self.active_view_change else "Bukan Primary"
             print(f"[{self.node_id}] Menolak client request: {reason} (View {current_view}). Primary={expected_primary}")
             return aiohttp.web.json_response({"status": "error", "message": f"{reason}.{hint}"}, status=400 if not self.active_view_change else 503)
        try:
            client_req = await request.json()
            client_id = client_req.get("client_id"); timestamp = client_req.get("timestamp")
            print(f"[{self.node_id}] (Primary) Menerima request: {client_req}")

            last_ts, last_res = self.client_last_reply.get(client_id, (None, None))
            if last_ts is not None and timestamp <= last_ts:
                print(f"[{self.node_id}] Request duplikat/lama dari {client_id}. Mengirim ulang balasan.")
                return aiohttp.web.json_response(last_res if last_res else {"status": "ok_duplicate"})

            self.sequence_number += 1
            seq_num = self.sequence_number; view = self.view; digest = self.generate_digest(client_req)
            log_key = (view, seq_num); client_addr = request.remote
            self.request_log[log_key] = PendingRequest(client_req, RequestStatus.PRE_PREPARED, digest, {self.node_id}, set(), client_addr, None)
            pre_prepare_message = {"type": "PRE-PREPARE", "view": view, "seq_num": seq_num, "digest": digest, "sender_id": self.node_id, 'client_message': client_req}

            print(f"[{self.node_id}] (Primary) Mengirim PRE-PREPARE v={view}, n={seq_num}, d={digest[:6]}...")
            tasks = [asyncio.create_task(self.send_pbft_message(self.peers[pid], "/pre_prepare", pre_prepare_message)) for pid in self.peers]
            if tasks: await asyncio.gather(*tasks)
            await self.check_prepared_status(log_key)
            
            self.start_view_change_timer() # <-- TIMER DIMATIKAN
            
            await self.check_prepared_status(log_key)

            return aiohttp.web.json_response({"status": "processing", "message": "Request diterima Primary"})
        except Exception as e:
            print(f"[{self.node_id}] Error handle_client_request: {traceback.format_exc()}")
            return aiohttp.web.json_response({"status": "error", "message": "Internal error"}, status=500)

    # --- Internal Handlers ---
    async def handle_pre_prepare(self, request):
        if self.is_primary(): return aiohttp.web.json_response({"status": "ignored_by_primary"})
        try:
            message = await request.json()
            view = message.get("view"); seq_num = message.get("seq_num"); digest = message.get("digest")
            primary_id = message.get("sender_id"); client_req = message.get("client_message")
            print(f"[{self.node_id}] Menerima PRE-PREPARE v={view}, n={seq_num}, d={digest[:6]}... dari {primary_id}")

            if self.active_view_change: return aiohttp.web.json_response({"status": "ignoring_view_change"}, status=503)
            if view < self.view: return aiohttp.web.json_response({"status": "error", "message": "Stale view"}, status=400)
            elif view > self.view: return aiohttp.web.json_response({"status": "error", "message": "Future view"}, status=400)
            expected_primary = self.get_primary_id(view)
            if primary_id != expected_primary: return aiohttp.web.json_response({"status": "error", "message": "Invalid sender"}, status=400)
            if not (self.low_water_mark < seq_num <= self.high_water_mark): return aiohttp.web.json_response({"status": "error", "message": "Seq num out of window"}, status=400)
            if not client_req: return aiohttp.web.json_response({"status": "error", "message": "Missing client message"}, status=400)
            recalculated_digest = self.generate_digest(client_req)
            if digest != recalculated_digest: return aiohttp.web.json_response({"status": "error", "message": "Digest mismatch"}, status=400)

            log_key = (view, seq_num); existing_req = self.request_log.get(log_key)
            if existing_req and existing_req.pre_prepare_digest != digest:
                print(f"[{self.node_id}] Abaikan PRE-PREPARE: Konflik digest {log_key}!")
                return aiohttp.web.json_response({"status": "error", "message": "Conflicting pre-prepare"}, status=409)

            print(f"[{self.node_id}] PRE-PREPARE valid.")
            if not existing_req:
                self.request_log[log_key] = PendingRequest(client_req, RequestStatus.PRE_PREPARED, digest, set(), set(), None, None)

            self.start_view_change_timer() # <-- TIMER DIMATIKAN

            prepare_message = {"type": "PREPARE", "view": view, "seq_num": seq_num, "digest": digest, "sender_id": self.node_id}
            print(f"[{self.node_id}] Mengirim PREPARE v={view}, n={seq_num}, d={digest[:6]}...")
            tasks = []
            if log_key not in self.request_log:
                 print(f"[{self.node_id}] ERROR: log_key {log_key} hilang setelah validasi!")
                 return aiohttp.web.json_response({"status": "error", "message": "Internal error"}, status=500)
            self.request_log[log_key].prepare_messages.add(self.node_id)
            target_urls = set(self.peers.values())
            from utils.config import NODE_LIST as GLOBAL_NODE_LIST
            primary_url = GLOBAL_NODE_LIST.get(expected_primary)
            if expected_primary != self.node_id and primary_url: target_urls.add(primary_url)
            elif expected_primary != self.node_id: print(f"[{self.node_id}] WARNING: URL primary {expected_primary} tidak ditemukan.")

            for node_url in target_urls:
                 target_node_id = next((nid for nid, url in GLOBAL_NODE_LIST.items() if url == node_url), None)
                 if target_node_id == self.node_id: continue
                 tasks.append(asyncio.create_task(self.send_pbft_message(node_url, "/prepare", prepare_message)))
            if tasks: await asyncio.gather(*tasks)

            await self.check_prepared_status(log_key)
            return aiohttp.web.json_response({"status": "ok_prepare_sent"})
        except Exception as e:
            print(f"[{self.node_id}] Error handle_pre_prepare: {traceback.format_exc()}")
            return aiohttp.web.json_response({"status": "error", "message": "Internal error"}, status=500)

    async def handle_prepare(self, request):
        try:
            message = await request.json()
            view = message.get("view"); seq_num = message.get("seq_num"); digest = message.get("digest"); sender_id = message.get("sender_id")
            if self.active_view_change: return aiohttp.web.json_response({"status": "ignoring_view_change"}, status=503)
            # print(f"[{self.node_id}] Menerima PREPARE v={view}, n={seq_num}, d={digest[:6]}... dari {sender_id}")
            if view < self.view: return aiohttp.web.json_response({"status": "view_mismatch"}, status=400)
            elif view > self.view: return aiohttp.web.json_response({"status": "future_view"}, status=400)
            if not (self.low_water_mark < seq_num <= self.high_water_mark): return aiohttp.web.json_response({"status": "seq_num_oow"}, status=400)

            log_key = (view, seq_num); req_data = self.request_log.get(log_key)
            status_ok = req_data and req_data.status.value >= RequestStatus.PRE_PREPARED.value

            if status_ok and req_data.pre_prepare_digest == digest:
                prep_count_before = len(req_data.prepare_messages); req_data.prepare_messages.add(sender_id); prep_count_after = len(req_data.prepare_messages)
                if prep_count_after > prep_count_before:
                    print(f"[{self.node_id}] PREPARE valid {log_key}. Total: {prep_count_after}/{2*self.f + 1}")
                    await self.check_prepared_status(log_key)
                return aiohttp.web.json_response({"status": "ok_prepare_accepted"})
            else:
                if not req_data: print(f"[{self.node_id}] Abaikan PREPARE: request {log_key} tidak ditemukan.")
                elif req_data.pre_prepare_digest != digest: print(f"[{self.node_id}] Abaikan PREPARE: digest tidak cocok.")
                elif not status_ok: print(f"[{self.node_id}] Abaikan PREPARE: request {log_key} statusnya {req_data.status.name} (< PRE_PREPARED).")
                return aiohttp.web.json_response({"status": "prepare_rejected"}, status=400)
        except Exception as e:
            print(f"[{self.node_id}] Error handle_prepare: {traceback.format_exc()}")
            return aiohttp.web.json_response({"status": "error", "message": "Internal error"}, status=500)

    async def check_prepared_status(self, log_key):
        req_data = self.request_log.get(log_key)
        if not req_data: return
        is_prepared = (len(req_data.prepare_messages) >= 2 * self.f + 1)
        if is_prepared and req_data.status.value < RequestStatus.PREPARED.value:
            print(f"[{self.node_id}] Request {log_key} PREPARED.")
            req_data = req_data._replace(status=RequestStatus.PREPARED); self.request_log[log_key] = req_data
            view, seq_num = log_key
            commit_message = {"type": "COMMIT", "view": view, "seq_num": seq_num, "digest": req_data.pre_prepare_digest, "sender_id": self.node_id}
            print(f"[{self.node_id}] Mengirim COMMIT v={view}, n={seq_num}, d={req_data.pre_prepare_digest[:6]}...")
            tasks = []
            req_data.commit_messages.add(self.node_id)
            target_urls = set(self.peers.values())
            primary_id = self.get_primary_id(view);
            from utils.config import NODE_LIST as GLOBAL_NODE_LIST
            primary_url = GLOBAL_NODE_LIST.get(primary_id)
            if primary_id != self.node_id and primary_url: target_urls.add(primary_url)
            elif primary_id != self.node_id: print(f"[{self.node_id}] WARNING: URL primary {primary_id} tidak ditemukan.")
            for node_url in target_urls:
                 target_node_id = next((nid for nid, url in GLOBAL_NODE_LIST.items() if url == node_url), None)
                 if target_node_id == self.node_id: continue
                 tasks.append(asyncio.create_task(self.send_pbft_message(node_url, "/commit", commit_message)))
            if tasks: await asyncio.gather(*tasks)
            await self.check_committed_local_status(log_key)


    async def handle_commit(self, request):
        try:
            message = await request.json()
            view = message.get("view"); seq_num = message.get("seq_num"); digest = message.get("digest"); sender_id = message.get("sender_id")
            if self.active_view_change: return aiohttp.web.json_response({"status": "ignoring_view_change"}, status=503)
            # print(f"[{self.node_id}] Menerima COMMIT v={view}, n={seq_num}, d={digest[:6]}... dari {sender_id}")
            if view < self.view: return aiohttp.web.json_response({"status": "view_mismatch"}, status=400)
            elif view > self.view: return aiohttp.web.json_response({"status": "future_view"}, status=400)
            if not (self.low_water_mark < seq_num <= self.high_water_mark): return aiohttp.web.json_response({"status": "seq_num_oow"}, status=400)
            log_key = (view, seq_num); req_data = self.request_log.get(log_key)
            status_ok = req_data and req_data.status.value >= RequestStatus.PREPARED.value
            if status_ok and req_data.pre_prepare_digest == digest:
                commit_count_before = len(req_data.commit_messages); req_data.commit_messages.add(sender_id); commit_count_after = len(req_data.commit_messages)
                if commit_count_after > commit_count_before:
                    print(f"[{self.node_id}] COMMIT valid {log_key}. Total: {commit_count_after}/{2*self.f + 1}")
                    await self.check_committed_local_status(log_key)
                return aiohttp.web.json_response({"status": "ok_commit_accepted"})
            else:
                print(f"[{self.node_id}] Abaikan COMMIT: request {log_key} tidak ditemukan / status < PREPARED / digest mismatch.")
                return aiohttp.web.json_response({"status": "commit_rejected"}, status=400)
        except Exception as e:
            print(f"[{self.node_id}] Error handle_commit: {traceback.format_exc()}")
            return aiohttp.web.json_response({"status": "error", "message": "Internal error"}, status=500)

    async def check_committed_local_status(self, log_key):
        req_data = self.request_log.get(log_key)
        if not req_data: return
        is_committed_local = (len(req_data.commit_messages) >= 2 * self.f + 1)
        if is_committed_local and req_data.status.value < RequestStatus.COMMITTED_LOCAL.value:
            print(f"[{self.node_id}] Request {log_key} COMMITTED-LOCAL.")
            req_data = req_data._replace(status=RequestStatus.COMMITTED_LOCAL); self.request_log[log_key] = req_data
            await self.try_execute_requests()


    # --- Message Sender ---
    async def send_pbft_message(self, target_url, endpoint, message_dict):
         url = f"{target_url}{endpoint}"
         try:
             async with self.client_session.post(url, json=message_dict, timeout=0.5) as response:
                 if not (200 <= response.status < 300):
                     try: error_detail = await response.text()
                     except: error_detail = "(gagal baca body)"
                     # print(f"[{self.node_id}] Gagal kirim {message_dict.get('type','?')} ke {url}, status: {response.status}. Detail: {error_detail}")
         except (aiohttp.ClientConnectorError, asyncio.TimeoutError): pass
         except Exception as e: print(f"[{self.node_id}] Error saat kirim {message_dict.get('type','?')} ke {url}: {traceback.format_exc()}")

    # --- Execution Logic ---
    async def try_execute_requests(self):
         executed_something = False
         while True:
             next_seq_to_execute = self.last_executed_seq + 1; log_key = (self.view, next_seq_to_execute)
             req_data = self.request_log.get(log_key)
             if req_data and req_data.status == RequestStatus.COMMITTED_LOCAL:
                 executed_something = True
                 print(f"[{self.node_id}] Mengeksekusi request {log_key}...")
                 command = req_data.client_request.get("operation", ""); result = {"status": "failed", "output": "Unknown command"}
                 try:
                     parts = command.split(maxsplit=3);
                     if len(parts)>=4 and parts[0]=='set' and parts[2]=='=':
                         key=parts[1]; value=parts[3]; self.state_machine[key] = value
                         result = {"status": "ok", "output": self.state_machine}
                         print(f"[{self.node_id}] State machine diupdate: {self.state_machine}")
                     else: result = {"status": "failed", "output": f"Format command tidak dikenal: {command}"}
                 except Exception as e: result = {"status": "failed", "output": f"Error eksekusi: {e}"}
                 req_data = req_data._replace(status=RequestStatus.EXECUTED, result=result)
                 self.request_log[log_key] = req_data; self.last_executed_seq = next_seq_to_execute
                 client_id = req_data.client_request.get("client_id"); timestamp = req_data.client_request.get("timestamp")
                 if client_id and timestamp:
                      reply = {"view": self.view, "timestamp": timestamp, "client_id": client_id, "node_id": self.node_id, "result": result}
                      self.client_last_reply[client_id] = (timestamp, reply)
                 print(f"[{self.node_id}] HASIL EKSEKUSI {log_key}: {result}")
                 
                 # self.stop_view_change_timer() # <-- TIMER DIMATIKAN
             else: break
         # if not executed_something: self.start_view_change_timer_if_needed() # <-- TIMER DIMATIKAN

    # --- VIEW CHANGE RELATED (NONAKTIF) ---
    def start_view_change_timer(self, timeout=None):
        # print(f"[{self.node_id}] DEBUG: View change timer DINONAKTIFKAN.")
        pass # <-- TIMER DIMATIKAN
    def stop_view_change_timer(self):
        # print(f"[{self.node_id}] DEBUG: View change timer DIHENTIKAN (nonaktif).")
        pass # <-- TIMER DIMATIKAN
    def start_view_change_timer_if_needed(self):
        pass # <-- TIMER DIMATIKAN
    async def view_change_timeout_handler(self, timeout):
        print(f"[{self.node_id}] DEBUG: view_change_timeout_handler dipanggil, tapi DINONAKTIFKAN.")
        pass # <-- TIMER DIMATIKAN
    async def start_view_change(self, new_view):
        print(f"[{self.node_id}] DEBUG: start_view_change dipanggil, tapi DINONAKTIFKAN.")
        pass # <-- TIMER DIMATIKAN
    def handle_view_change_message(self, message, source="peer"):
         print(f"[{self.node_id}] Menerima VIEW-CHANGE, tapi logika DINONAKTIFKAN.")
         pass # <-- TIMER DIMATIKAN
    async def process_and_send_new_view(self, new_view):
        print(f"[{self.node_id}] DEBUG: process_and_send_new_view dipanggil, tapi DINONAKTIFKAN.")
        pass # <-- TIMER DIMATIKAN
    async def handle_view_change(self, request):
        return aiohttp.web.json_response({"status": "ok", "message": "View change dinonaktifkan"}, status=501)
    async def handle_new_view(self, request):
        return aiohttp.web.json_response({"status": "ok", "message": "View change dinonaktifkan"}, status=501)