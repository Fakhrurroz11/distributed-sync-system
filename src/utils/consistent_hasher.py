import uhashring
import hashlib 

class ConsistentHasher:
    """
    Wrapper sederhana di sekitar library uhashring untuk consistent hashing.
    """
    def __init__(self, nodes=None):
        """
        Inisialisasi ring hash.

        Args:
            nodes (dict): Dictionary node awal, format {node_id: options}.
                           options bisa berisi 'vnodes' atau 'weight'.
                           Contoh: {"node_1": {}, "node_2": {}}
        """
        # nodes = kamus node awal, cth: {"node_1": {}, "node_2": {}}
        # conf = konfigurasi tambahan (jarang dipakai)
        self._ring = uhashring.HashRing(nodes=nodes, hash_fn=lambda key: int(hashlib.sha1(key.encode('utf-8')).hexdigest(), 16))
        if nodes:
             print(f"[Hasher] Ring dibuat dengan node: {list(nodes.keys())}")


    def add_node(self, node_id):
        """ Menambahkan node ke ring. """
        self._ring.add_node(node_id)
        print(f"[Hasher] Node '{node_id}' ditambahkan ke ring.")

    def remove_node(self, node_id):
        """ Menghapus node dari ring. """
        self._ring.remove_node(node_id)
        print(f"[Hasher] Node '{node_id}' dihapus dari ring.")

    def get_node(self, key):
        """
        Mendapatkan node_id yang bertanggung jawab untuk key ini.

        Args:
            key (str): Kunci (misal: nama topik) yang ingin dicari nodenya.

        Returns:
            str: node_id yang bertanggung jawab, atau None jika ring kosong.
        """
        if not self._ring.nodes:
            return None
        responsible_node = self._ring.get_node(key)
        # print(f"[Hasher] Kunci '{key}' dipetakan ke node '{responsible_node}'")
        return responsible_node

    def get_nodes(self):
         """ Mengembalikan daftar node_id yang ada di ring. """
         return list(self._ring.nodes.keys())

# Contoh penggunaan (bisa dihapus nanti)
if __name__ == '__main__':
    # Inisialisasi dengan 3 node
    initial_nodes = {f"node_{i}": {} for i in range(1, 4)}
    hasher = ConsistentHasher(nodes=initial_nodes)

    print("-" * 20)
    topic1 = "pesanan_baru"
    node1 = hasher.get_node(topic1)
    print(f"Topik '{topic1}' ditangani oleh: {node1}")

    topic2 = "pembayaran_gagal"
    node2 = hasher.get_node(topic2)
    print(f"Topik '{topic2}' ditangani oleh: {node2}")

    print("-" * 20)
    print("Menambah node_4...")
    hasher.add_node("node_4")
    print(f"Node di ring: {hasher.get_nodes()}")

    # Cek lagi siapa yang menangani topik setelah node baru masuk
    node1_new = hasher.get_node(topic1)
    node2_new = hasher.get_node(topic2)
    print(f"Topik '{topic1}' sekarang ditangani oleh: {node1_new} (Sebelumnya: {node1})")
    print(f"Topik '{topic2}' sekarang ditangani oleh: {node2_new} (Sebelumnya: {node2})")

    print("-" * 20)
    print("Menghapus node_1...")
    hasher.remove_node("node_1")
    print(f"Node di ring: {hasher.get_nodes()}")

    node1_final = hasher.get_node(topic1)
    print(f"Topik '{topic1}' sekarang ditangani oleh: {node1_final} (Setelah node_1 dihapus)")