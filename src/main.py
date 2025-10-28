import asyncio
import os
from utils.config import get_node_config
from consensus.raft import RaftNode
from nodes.queue_node import QueueNode
from nodes.cache_node import CacheNode # <-- Impor CacheNode
from consensus.pbft import PBFTNode # <-- Impor PBFTNode

async def main():
    try:
        node_id, host, port, peers = get_node_config()
        node_type = os.environ.get("NODE_TYPE", "raft").lower()

        if node_type == "queue":
            print(f"== Memulai sebagai QueueNode: {node_id} ==")
            node = QueueNode(node_id, host, port, peers)
        elif node_type == "cache":
            print(f"== Memulai sebagai CacheNode: {node_id} ==")
            node = CacheNode(node_id, host, port, peers)
        elif node_type == "pbft": # <-- Tambahkan ini
            print(f"== Memulai sebagai PBFTNode: {node_id} ==")
            node = PBFTNode(node_id, host, port, peers) # <-- Gunakan PBFTNode
        elif node_type == "raft":
            print(f"== Memulai sebagai RaftNode: {node_id} ==")
            node = RaftNode(node_id, host, port, peers)
        else:
             raise ValueError(f"NODE_TYPE tidak dikenal: {node_type}. Pilih 'raft', 'queue', 'cache', atau 'pbft'.")

        await node.run()
        
    except ValueError as e:
        print(f"Error konfigurasi: {e}")
    # Tangkap error Redis jika menjalankan QueueNode
    except ImportError:
         pass # Abaikan jika redis tidak diinstall & tidak menjalankan QueueNode
    except Exception as e: # Tangkap error umum lainnya
         if "redis" in str(e).lower(): # Cek apakah error terkait Redis
             print(f"Error terkait Redis: {e}")
         else:
             print(f"Error saat startup: {e}")
             raise # Lempar lagi error yang tidak dikenal

    finally:
         # Cleanup jika perlu
         pass


if __name__ == "__main__":
    try:
        # Pindahkan import redis ke dalam try-except agar tidak error jika tidak ada
        try:
            import redis.asyncio as redis
        except ImportError:
            redis = None # Tandai redis tidak tersedia

        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n(Main) Proses dihentikan.")