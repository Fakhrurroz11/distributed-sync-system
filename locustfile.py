from locust import HttpUser, task, between
import random
import time

class RaftClusterUser(HttpUser):
    """
    Simulasi pengguna yang mengirimkan request ke cluster Raft.
    """
    # Waktu tunggu antar request (0.5 sampai 2.5 detik)
    wait_time = between(0.5, 2.5)

    # Daftar host Raft yang kita tahu (hanya port host)
    # Locust akan memilih salah satu secara acak saat 'menjalankan' user
    # Kita pakai port host 8001, 8002, 8003
    raft_hosts = [
        "http://localhost:8001",
        "http://localhost:8002",
        "http://localhost:8003"
    ]

    def on_start(self):
        """ Dipanggil saat Locust User dimulai. """
        # Pilih satu node Raft secara acak untuk user ini
        self.host = random.choice(self.raft_hosts)
        print(f"User dimulai, menargetkan: {self.host}")
        self.client_id = f"locust_user_{random.randint(1, 10000)}"

    @task
    def send_client_request(self):
        """
        Mensimulasikan pengiriman 'set' command ke endpoint /client_request.
        """
        # Buat command acak
        key = f"locust_key_{random.randint(1, 100)}"
        value = random.randint(1, 1000)
        command_string = f"set {key} = {value}"

        # Buat timestamp unik
        timestamp = int(time.time() * 1000)

        payload = {
            "command": command_string,
            "client_id": self.client_id,
            "timestamp": timestamp
        }

        # Kirim request POST
        with self.client.post("/client_request", json=payload, catch_response=True) as response:
            if response.status_code == 200:
                response.success()
            elif response.status_code == 400:
                # Ini terjadi jika kita mengirim ke node yang 'Bukan Leader'
                # Kita anggap ini sebagai kegagalan sementara
                response.failure(f"Ditolak oleh node (kemungkinan bukan Leader): {self.host}")
            else:
                response.failure(f"Gagal dengan status: {response.status_code}")