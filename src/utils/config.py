# src/utils/config.py

import os

# Gunakan ID unik dan nama service yang sesuai
NODE_LIST = {
    # Raft Nodes (Internal Port 800x)
    "raft_1": "http://raft_node_1:8001",
    "raft_2": "http://raft_node_2:8002",
    "raft_3": "http://raft_node_3:8003",

    # PBFT Nodes (Internal Port 900x)
    "pbft_1": "http://pbft_node_1:9001",
    "pbft_2": "http://pbft_node_2:9002",
    "pbft_3": "http://pbft_node_3:9003",
    "pbft_4": "http://pbft_node_4:9004",

    # Queue Nodes (Contoh Internal Port 801x)
    "queue_1": "http://queue_node_1:8011",
    "queue_2": "http://queue_node_2:8012",
    "queue_3": "http://queue_node_3:8013",

    # Cache Nodes (Contoh Internal Port 802x)
    "cache_1": "http://cache_node_1:8021",
    "cache_2": "http://cache_node_2:8022",
    "cache_3": "http://cache_node_3:8023",
}

def get_node_config():
    """
    Memuat konfigurasi node (ID unik, host, port internal) dari env vars.
    Mencari peers HANYA dari node dengan tipe yang sama.
    """
    node_id = os.environ.get("NODE_ID") # Misal: "pbft_1"
    node_type = os.environ.get("NODE_TYPE") # Misal: "pbft"

    if not node_id:
        raise ValueError("NODE_ID environment variable tidak di-set.")
    if not node_type:
         raise ValueError("NODE_TYPE environment variable tidak di-set.")

    url = NODE_LIST.get(node_id)
    if not url:
        raise ValueError(f"NODE_ID: {node_id} tidak ditemukan di NODE_LIST.")

    # Ambil port internal dari URL
    try:
        port_str = url.split(':')[-1]
        internal_port = int(port_str)
    except (IndexError, ValueError):
        raise ValueError(f"Format URL tidak valid atau port tidak ditemukan di URL: {url}")

    # Server harus listen di 0.0.0.0 di dalam container pada port internalnya
    host_for_server = "0.0.0.0"

    # Cari peers HANYA yang memiliki tipe node yang sama
    # (Asumsi ID diawali dengan tipe node, misal "raft_", "pbft_")
    peers = {}
    for pid, addr in NODE_LIST.items():
        # Cek apakah ID peer dimulai dengan prefix tipe yang sama DAN bukan diri sendiri
        if pid.startswith(node_type + "_") and pid != node_id:
            peers[pid] = addr

    return node_id, host_for_server, internal_port, peers