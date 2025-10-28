from aiohttp import web
import aiohttp
import asyncio

class BaseNode:
    """
    Class dasar untuk semua node.
    Mengurus server web (aiohttp) dan komunikasi dasar.
    """
    def __init__(self, node_id, host, port, peers):
        self.node_id = node_id
        self.host = host
        self.port = port
        self.peers = peers # Dictionary node lain {id: url}
        self.app = web.Application()
        self.setup_routes()
        self.client_session = None # Untuk mengirim request ke node lain

        print(f"[{self.node_id}] Dibuat di {self.host}:{self.port}")
        print(f"[{self.node_id}] Peers: {list(self.peers.keys())}")

    def setup_routes(self):
        """
        Mendaftarkan endpoint API untuk server web.
        """
        self.app.router.add_get('/ping', self.handle_ping)
        # Kita akan tambahkan rute Raft (request_vote, append_entries) di sini nanti

    async def handle_ping(self, request):
        """
        Endpoint sederhana untuk cek apakah node hidup.
        """
        return web.json_response({"status": "pong", "node_id": self.node_id})

    async def start(self):
        """
        Memulai server web aiohttp dan membuat client session.
        """
        self.client_session = aiohttp.ClientSession()
        runner = web.AppRunner(self.app)
        await runner.setup()
        site = web.TCPSite(runner, self.host, self.port)
        await site.start()
        print(f"[{self.node_id}] Server berjalan di http://{self.host}:{self.port}")

    async def stop(self):
        """
        Menghentikan server dan client session.
        """
        await self.client_session.close()
        # Logika shutdown lainnya jika perlu

    async def run(self):
        """
        Menjalankan server selamanya (atau sampai diinterupsi).
        """
        await self.start()
        # Loop tak terbatas agar server tetap berjalan
        try:
            while True:
                await asyncio.sleep(3600) # Tidur untuk waktu yang lama
        except asyncio.CancelledError:
            print(f"[{self.node_id}] Server dihentikan.")
            await self.stop()