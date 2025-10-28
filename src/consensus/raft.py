import asyncio
import random
from enum import Enum
from aiohttp import web
import aiohttp
import contextlib

from nodes.base_node import BaseNode

print("=================================================")
print("=== KODE RAFT.PY VERSI 5.0 (LOG COMMITMENT) ===")
print("=================================================")


class RaftState(Enum):
    FOLLOWER = 1
    CANDIDATE = 2
    LEADER = 3

class RaftNode(BaseNode):
    def __init__(self, node_id, host, port, peers):
        super().__init__(node_id, host, port, peers)
        
        # State Persisten Raft
        self.current_term = 0
        self.voted_for = None
        self.log = [] # Format: [{'term': <term>, 'command': <command>}]

        # State Volatile Raft
        self.state = RaftState.FOLLOWER
        self.commit_index = 0
        self.last_applied = 0
        
        self.election_timeout_base = 3.0 
        self.election_timeout = self._get_random_timeout()
        self.election_timer = None
        self.heartbeat_interval = 1.0 
        
        # State Volatile (Leader)
        self.heartbeat_task = None
        self.next_index = {} 
        self.match_index = {} 

        # State Volatile (Candidate)
        self.election_votes_received = 0
        
        self.majority_count = (len(self.peers) + 1) // 2 + 1
        
        # === BARU: State Machine Sederhana (Hanya Dictionary) ===
        self.state_machine = {}
        
        print(f"[{self.node_id}] Dibuat sebagai RaftNode. Mayoritas: {self.majority_count} node.")

    def _get_random_timeout(self):
        return self.election_timeout_base + random.uniform(0, self.election_timeout_base / 2) 

    def setup_routes(self):
        super().setup_routes()
        self.app.router.add_post('/request_vote', self.handle_request_vote)
        self.app.router.add_post('/append_entries', self.handle_append_entries)
        self.app.router.add_post('/client_request', self.handle_client_request)
        print(f"[{self.node_id}] Endpoint Raft & Klien disiapkan.")

    # -----------------------------------------------------------------
    # LOGIKA UTAMA ELECTION
    # -----------------------------------------------------------------

    async def run(self):
        await self.start()
        self.reset_election_timer() 
        try:
            while True:
                await asyncio.sleep(3600)
        except asyncio.CancelledError:
            print(f"[{self.node_id}] Dibatalkan.")
        finally:
            await self.shutdown()

    async def shutdown(self):
        print(f"[{self.node_id}] Memulai shutdown...")
        if self.election_timer: self.election_timer.cancel()
        if self.heartbeat_task: self.heartbeat_task.cancel()
        await self.stop()
        print(f"[{self.node_id}] Shutdown selesai.")

    def reset_election_timer(self):
        if self.election_timer:
            self.election_timer.cancel()
        self.election_timeout = self._get_random_timeout()
        self.election_timer = asyncio.create_task(self.election_timeout_handler())

    async def election_timeout_handler(self):
        await asyncio.sleep(self.election_timeout)
        if self.state in [RaftState.FOLLOWER, RaftState.CANDIDATE]:
            print(f"\n[{self.node_id}] Waktu tunggu habis! (Term {self.current_term}). Memulai pemilihan...")
            asyncio.create_task(self.start_election())

    async def start_election(self):
        self.state = RaftState.CANDIDATE
        self.current_term += 1
        self.voted_for = self.node_id 
        self.election_votes_received = 1
        print(f"[{self.node_id}] Menjadi CANDIDATE untuk Term {self.current_term}. Meminta suara.")
        
        self.reset_election_timer() 
        
        payload = {
            "term": self.current_term,
            "candidate_id": self.node_id,
            "last_log_index": self.get_last_log_index(),
            "last_log_term": self.get_last_log_term()
        }

        tasks = []
        for peer_id in self.peers:
            task = asyncio.create_task(self.send_request_vote_rpc(peer_id, payload))
            tasks.append(task)
        await asyncio.gather(*tasks)

    async def send_request_vote_rpc(self, peer_id, payload):
        peer_url = self.peers[peer_id]
        url = f"{peer_url}/request_vote"
        try:
            async with self.client_session.post(url, json=payload, timeout=0.5) as response:
                if response.status == 200:
                    response_data = await response.json()
                    if response_data.get("vote_granted"):
                        print(f"[{self.node_id}] Mendapat suara dari {peer_id} untuk Term {self.current_term}.")
                        self.election_votes_received += 1
                        if self.election_votes_received >= self.majority_count and self.state == RaftState.CANDIDATE:
                            await self.become_leader()
                    elif response_data.get("term", 0) > self.current_term:
                        print(f"[{self.node_id}] Ditolak {peer_id}, menemukan term {response_data['term']}. Mundur.")
                        await self.become_follower(response_data["term"])
                
        except (aiohttp.ClientConnectorError, asyncio.TimeoutError):
            print(f"[{self.node_id}] Gagal menghubungi peer {peer_id} ({peer_url}) untuk vote.")
        except Exception as e:
            print(f"[{self.node_id}] Error saat RequestVote ke {peer_id}: {e}")

    # -----------------------------------------------------------------
    # LOGIKA TRANSISI STATUS
    # -----------------------------------------------------------------

    async def become_leader(self):
        if self.state != RaftState.CANDIDATE:
            return 
        self.state = RaftState.LEADER
        print(f"\n[{self.node_id}] +++++ MENJADI LEADER UNTUK TERM {self.current_term} +++++\n")
        
        if self.election_timer: self.election_timer.cancel()
            
        last_log_idx = self.get_last_log_index()
        self.next_index = {peer_id: last_log_idx + 1 for peer_id in self.peers}
        self.match_index = {peer_id: 0 for peer_id in self.peers}
        
        self.heartbeat_task = asyncio.create_task(self.heartbeat_loop())

    async def become_follower(self, new_term):
        if self.state != RaftState.FOLLOWER:
            print(f"[{self.node_id}] Mundur, menjadi FOLLOWER untuk term {new_term}.")
        
        self.state = RaftState.FOLLOWER
        self.current_term = new_term
        self.voted_for = None
        self.election_votes_received = 0
        
        if self.heartbeat_task: 
            self.heartbeat_task.cancel()
            self.heartbeat_task = None
            
        self.reset_election_timer()

    # -----------------------------------------------------------------
    # LOGIKA LEADER (REPLIKASI LOG & COMMITMENT)
    # -----------------------------------------------------------------
    
    async def heartbeat_loop(self):
        while self.state == RaftState.LEADER:
            await self.replicate_log_entries()
            await asyncio.sleep(self.heartbeat_interval)

    async def replicate_log_entries(self):
        tasks = []
        for peer_id in self.peers:
            task = asyncio.create_task(self.send_append_entries_rpc(peer_id))
            tasks.append(task)
        await asyncio.gather(*tasks)
        
        # === BARU: Cek commit setelah mengirim RPC ===
        await self.update_commit_index()

    async def send_append_entries_rpc(self, peer_id):
        if self.state != RaftState.LEADER: return

        peer_url = self.peers[peer_id]
        url = f"{peer_url}/append_entries"

        next_idx = self.next_index[peer_id]
        prev_log_idx = next_idx - 1
        prev_log_term = self.get_term_at_index(prev_log_idx)
        
        entries_to_send = self.log[next_idx-1:] 

        payload = {
            "term": self.current_term,
            "leader_id": self.node_id,
            "prev_log_index": prev_log_idx,
            "prev_log_term": prev_log_term,
            "entries": entries_to_send, 
            "leader_commit": self.commit_index # Kirim commit_index kita
        }
        
        try:
            async with self.client_session.post(url, json=payload, timeout=0.5) as response:
                if response.status == 200:
                    response_data = await response.json()
                    
                    if response_data.get("term", 0) > self.current_term:
                        print(f"[{self.node_id}] (Leader) Ditolak {peer_id}, menemukan term {response_data['term']}. Mundur.")
                        await self.become_follower(response_data["term"])
                        return

                    if response_data.get("success"):
                        # === BARU: Logika update index setelah sukses ===
                        self.match_index[peer_id] = prev_log_idx + len(entries_to_send)
                        self.next_index[peer_id] = self.match_index[peer_id] + 1
                    else:
                        # Log mismatch, mundur 1 langkah
                        self.next_index[peer_id] = max(1, self.next_index[peer_id] - 1)
                
        except (aiohttp.ClientConnectorError, asyncio.TimeoutError):
            pass 
        except Exception as e:
            print(f"[{self.node_id}] Error saat AppendEntries ke {peer_id}: {e}")

    async def update_commit_index(self):
        """
        === BARU: Logika utama Leader untuk meng-commit log. ===
        """
        if self.state != RaftState.LEADER:
            return

        # Cari index N tertinggi yang telah direplikasi di mayoritas node
        # Kita mulai cek dari log terakhir, mundur ke commit_index
        for N in range(self.get_last_log_index(), self.commit_index, -1):
            
            # Cek Aturan Raft: Hanya commit log dari TERM SAAT INI
            if self.get_term_at_index(N) != self.current_term:
                continue # Lewati log dari term sebelumnya

            # Hitung berapa node yang punya log sampai index N
            match_count = 1 # 1 untuk diri sendiri (Leader)
            for peer_id in self.peers:
                if self.match_index.get(peer_id, 0) >= N:
                    match_count += 1
            
            # Jika mayoritas, kita bisa commit index ini
            if match_count >= self.majority_count:
                if N > self.commit_index:
                    print(f"[{self.node_id}] (Leader) Mayoritas tercapai. Memajukan commit_index ke {N}")
                    self.commit_index = N
                    await self.apply_logs_to_statemachine()
                break # Kita hanya cari N tertinggi, jadi bisa stop

    async def apply_logs_to_statemachine(self):
        """
        === BARU: Terapkan log yang sudah commit ke state machine. ===
        """
        # Terapkan semua log dari last_applied sampai commit_index
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            entry = self.log[self.last_applied - 1] # log 0-indexed
            command = entry['command']
            
            # Eksekusi perintah (ini state machine kita yang sederhana)
            try:
                # Contoh: "set x = 10"
                parts = command.split()
                if parts[0] == 'set' and parts[2] == '=':
                    key = parts[1]
                    value = " ".join(parts[3:]) # Ambil sisa string
                    self.state_machine[key] = value
                    print(f"[{self.node_id}] APPLY: Menjalankan '{command}'. State: {self.state_machine}")
            except Exception as e:
                print(f"[{self.node_id}] APPLY GAGAL: Perintah '{command}' error: {e}")


    # -----------------------------------------------------------------
    # HANDLER RPC (SISI PENERIMA)
    # -----------------------------------------------------------------

    async def handle_request_vote(self, request):
        data = await request.json()
        candidate_term = data.get("term", 0)
        candidate_id = data.get("candidate_id")
        
        vote_granted = False
        
        if candidate_term < self.current_term:
            vote_granted = False
        elif candidate_term > self.current_term:
            await self.become_follower(candidate_term)
        
        if candidate_term == self.current_term and (self.voted_for is None or self.voted_for == candidate_id):
            if self.is_candidate_log_up_to_date(data.get("last_log_term", 0), data.get("last_log_index", 0)):
                vote_granted = True
                self.voted_for = candidate_id
                self.reset_election_timer()
        
        return web.json_response({"term": self.current_term, "vote_granted": vote_granted})

    async def handle_append_entries(self, request):
        data = await request.json()
        leader_term = data.get("term", 0)
        leader_id = data.get("leader_id", "Unknown")

        if leader_term < self.current_term:
            return web.json_response({"term": self.current_term, "success": False})
        
        if self.state == RaftState.CANDIDATE and leader_term >= self.current_term:
            await self.become_follower(leader_term)
        elif leader_term > self.current_term:
            await self.become_follower(leader_term)
        elif self.state == RaftState.LEADER and leader_term > self.current_term:
             await self.become_follower(leader_term)
        
        self.state = RaftState.FOLLOWER
        self.reset_election_timer() 
        
        prev_log_idx = data.get("prev_log_index", 0)
        prev_log_term = data.get("prev_log_term", 0)
        entries = data.get("entries", [])

        my_prev_log_term = self.get_term_at_index(prev_log_idx)
        
        if prev_log_idx > 0 and my_prev_log_term != prev_log_term:
            print(f"[{self.node_id}] Gagal AppendEntries. Log mismatch di index {prev_log_idx}.")
            return web.json_response({"term": self.current_term, "success": False})

        if entries:
            print(f"[{self.node_id}] Menerima {len(entries)} entri baru dari Leader.")
            self.log = self.log[:prev_log_idx]
            self.log.extend(entries)
            print(f"[{self.node_id}] Log di-update. Total log: {len(self.log)}")
        
        # === BARU: Follower meng-commit log ===
        leader_commit = data.get("leader_commit", 0)
        if leader_commit > self.commit_index:
            self.commit_index = min(leader_commit, self.get_last_log_index())
            print(f"[{self.node_id}] (Follower) Memajukan commit_index ke {self.commit_index}")
            await self.apply_logs_to_statemachine() # Follower juga apply
        
        return web.json_response({"term": self.current_term, "success": True})

    # -----------------------------------------------------------------
    # HANDLER KLIEN
    # -----------------------------------------------------------------

    async def handle_client_request(self, request):
        if self.state != RaftState.LEADER:
            return web.json_response({"status": "error", "message": "Bukan Leader"}, status=400)

        data = await request.json()
        command = data.get("command")
        if not command:
            return web.json_response({"status": "error", "message": "Perintah tidak ada"}, status=400)

        new_entry = { "term": self.current_term, "command": command }
        self.log.append(new_entry)
        new_log_index = len(self.log)
        print(f"[{self.node_id}] (Leader) Menerima perintah: '{command}'. Ditambahkan ke log di index {new_log_index}")

        # === BARU: Menunggu commit (dengan timeout) ===
        # Kita akan tunggu sampai log ini ter-commit
        wait_event = asyncio.Event()
        
        async def wait_for_commit(target_index, event):
            try:
                # Cek setiap 0.1 detik selama 2 detik
                for _ in range(20): 
                    if self.commit_index >= target_index:
                        event.set() # Tandai "sukses"
                        return
                    await asyncio.sleep(0.1)
                print(f"[{self.node_id}] Gagal commit index {target_index} (timeout).")
            except Exception as e:
                print(f"Error di wait_for_commit: {e}")
            finally:
                event.set() # Selalu bebaskan wait, walau gagal

        # Jalankan task pengecek commit
        asyncio.create_task(wait_for_commit(new_log_index, wait_event))
        
        # Picu replikasi instan (tidak perlu tunggu heartbeat)
        asyncio.create_task(self.replicate_log_entries())
        
        # Tunggu event selesai (atau timeout)
        await wait_event.wait()
        
        # Cek apakah berhasil di-commit
        if self.commit_index >= new_log_index:
            return web.json_response({"status": "ok", "message": "Perintah berhasil di-commit."})
        else:
            return web.json_response({"status": "error", "message": "Perintah diterima, tapi gagal di-commit (timeout)."}, status=500)


    # -----------------------------------------------------------------
    # HELPER UNTUK LOGIKA LOG
    # -----------------------------------------------------------------
    
    def get_last_log_index(self):
        return len(self.log) 

    def get_last_log_term(self):
        if not self.log: return 0
        return self.log[-1]["term"]
    
    def get_term_at_index(self, index):
        if index == 0:
            return 0
        if index > len(self.log):
            return -1 
        return self.log[index - 1]["term"]
    
    def is_candidate_log_up_to_date(self, candidate_last_log_term, candidate_last_log_index):
        my_last_term = self.get_last_log_term()
        my_last_index = self.get_last_log_index()
        
        if candidate_last_log_term > my_last_term:
            return True
        if candidate_last_log_term == my_last_term:
            return candidate_last_log_index >= my_last_index
        return False