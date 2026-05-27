import socket
import os
import time
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed, Future

ALL_NODES = [
    {"name": "B", "host": "192.168.110.6", "port": 6001},
    {"name": "C", "host": "192.168.110.6", "port": 6002},
    {"name": "D", "host": "192.168.110.6", "port": 6003},
]

BUFFER_SIZE  = 4096
TIMEOUT      = 30
SENDER_NAME  = "A"

CONTOH_KATA     = "Broadcast Ke Semua Node"
CONTOH_KALIMAT  = ("Broadcast mengirimkan data yang sama ke seluruh node "
                   "dalam jaringan secara serentak tanpa pengecualian.")
CONTOH_PARAGRAF = (
    "Broadcast adalah metode pengiriman data di mana sebuah paket dikirimkan "
    "dari satu sumber ke SEMUA perangkat yang terhubung dalam jaringan atau subnet. "
    "Dalam model TCP/IP, broadcast address biasanya berakhiran .255 pada subnet tertentu. "
    "Meskipun mudah diimplementasikan, broadcast dapat menyebabkan broadcast storm "
    "jika tidak dikelola dengan baik, sehingga penggunaannya perlu dibatasi pada "
    "jaringan skala besar. Contoh penggunaan broadcast adalah ARP request, DHCP "
    "discovery, dan berbagai protokol routing seperti RIP versi 1."
)

# Lock untuk output terminal thread-safe
_print_lock = threading.Lock()

def safe_print(*args, **kwargs):
    with _print_lock:
        print(*args, **kwargs)


def format_size(size_bytes: int) -> str:
    if size_bytes < 1024:
        return f"{size_bytes} B"
    elif size_bytes < 1024 ** 2:
        return f"{size_bytes / 1024:.2f} KB"
    elif size_bytes < 1024 ** 3:
        return f"{size_bytes / 1024 ** 2:.2f} MB"
    else:
        return f"{size_bytes / 1024 ** 3:.2f} GB"


#  Kirim ke satu node
def send_to_node(node: dict, data_type: str, raw_bytes: bytes,
                 label: str, filename: str, broadcast_id: str) -> dict:
    # Kirim data ke satu node penerima.
    # Dipanggil secara paralel oleh broadcast_send().
    node_name = node["name"]
    host      = node["host"]
    port      = node["port"]

    # Format Header: type | size | label | broadcast_id | sender | filename
    header_str = f"{data_type}|{len(raw_bytes)}|{label}|{broadcast_id}|{SENDER_NAME}|{filename}"
    header_bytes = header_str.ljust(1024).encode('utf-8')

    safe_print(f" [Node {node_name}] Mengirim ke {host}:{port} "
               f"| {format_size(len(raw_bytes))}")
    start_time = time.time()

    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.settimeout(TIMEOUT)
            sock.connect((host, port))

            # Kirim header
            sock.sendall(header_bytes)

            # Kirim payload (Animasi progress bar dihapus agar terminal rapi saat paralel)
            if data_type == 'file':
                total_size = len(raw_bytes)
                for i in range(0, total_size, BUFFER_SIZE):
                    chunk = raw_bytes[i:i + BUFFER_SIZE]
                    sock.sendall(chunk)
            else:
                sock.sendall(raw_bytes)

            elapsed = time.time() - start_time

            # Terima ACK dari server
            ack_data = b''
            while b'\n' not in ack_data:
                chunk = sock.recv(256)
                if not chunk:
                    break
                ack_data += chunk

            ack_str = ack_data.decode('utf-8').strip()
            speed = int(len(raw_bytes) / elapsed) if elapsed > 0 else 0

            # Evaluasi balasan (Plain Text)
            if ack_str.startswith('OK'):
                safe_print(
                    f"  [Node {node_name}] Berhasil | "
                    f"{elapsed:.3f}s | {format_size(speed)}/s"
                )
                return {
                    "node"   : node_name,
                    "host"   : host,
                    "port"   : port,
                    "success": True,
                    "elapsed": elapsed,
                    "speed"  : speed,
                    "error"  : None,
                }
            else:
                # Ambil pesan error jika formatnya ERROR|Pesan...
                err = ack_str.split('|')[1] if '|' in ack_str else ack_str
                safe_print(f"  [Node {node_name}] Server error: {err}")
                return {
                    "node"   : node_name,
                    "host"   : host,
                    "port"   : port,
                    "success": False,
                    "elapsed": elapsed,
                    "speed"  : 0,
                    "error"  : err,
                }

    except socket.timeout:
        err = f"Timeout ({TIMEOUT}s) - node mungkin offline"
        safe_print(f"  [Node {node_name}] {err}")
        return {"node": node_name, "host": host, "port": port,
                "success": False, "elapsed": 0, "speed": 0, "error": err}

    except ConnectionRefusedError:
        err = f"Koneksi ditolak - periksa apakah server berjalan di {host}:{port}"
        safe_print(f"  [Node {node_name}] {err}")
        return {"node": node_name, "host": host, "port": port,
                "success": False, "elapsed": 0, "speed": 0, "error": err}

    except Exception as e:
        safe_print(f"  [Node {node_name}] Error tak terduga: {e}")
        return {"node": node_name, "host": host, "port": port,
                "success": False, "elapsed": 0, "speed": 0, "error": str(e)}


#  Broadcast ke semua node sekaligus
def broadcast_send(data_type: str, payload, label: str,
                   filename: str = "") -> list:
    # Kirim data yang SAMA ke SEMUA node di ALL_NODES secara paralel
    if not ALL_NODES:
        print("\n  [ERROR] Tidak ada node terdaftar di ALL_NODES!")
        return []

    if data_type == 'text':
        raw_bytes = payload.encode('utf-8')
    else:
        raw_bytes = payload  # sudah bytes

    # ID unik untuk satu sesi broadcast
    bc_id = str(uuid.uuid4())[:8].upper()

    # Tampilkan header broadcast
    print("\n" + "=" * 62)
    print(f"  BROADCAST - ID: {bc_id}")
    print("=" * 62)
    print(f"  Pengirim : Node {SENDER_NAME}")
    print(f"  Label    : {label}")
    print(f"  Tipe     : {data_type.upper()}")
    print(f"  Ukuran   : {format_size(len(raw_bytes))}")
    if filename:
        print(f"  File     : {filename}")
    semua_node = ", ".join([f"Node {n['name']}" for n in ALL_NODES])
    print(f"  Penerima : {semua_node}")
    print("-" * 62)

    start_all = time.time()
    results   = []

    # Kirim ke semua node secara paralel
    with ThreadPoolExecutor(max_workers=len(ALL_NODES)) as executor:
        futures: dict[Future, str] = {
            executor.submit(
                send_to_node,
                node, data_type, raw_bytes, label, filename, bc_id
            ): node["name"]
            for node in ALL_NODES
        }
        for future in as_completed(futures):
            try:
                results.append(future.result())
            except Exception as e:
                node_name = futures[future]
                results.append({
                    "node": node_name, "success": False,
                    "elapsed": 0, "speed": 0, "error": str(e)
                })

    elapsed_total = time.time() - start_all

#  Helper function
def broadcast_text(text: str, label: str) -> list:
    return broadcast_send('text', text, label)


def broadcast_file(filepath: str, label: str = "") -> list:
    if not os.path.isfile(filepath):
        print(f"\n  [ERROR] File tidak ditemukan: '{filepath}'")
        return []
    filename = os.path.basename(filepath)
    with open(filepath, 'rb') as f:
        raw = f.read()
    lbl = label if label else f"File: {filename}"
    return broadcast_send('file', raw, lbl, filename)

def minta_path_file(ekstensi_list: list) -> str:
    ext_str = " / ".join(ekstensi_list)
    while True:
        path = input(f"  Path file ({ext_str}): ").strip()
        if not path:
            print("  Path tidak boleh kosong.")
            continue
        if not os.path.isfile(path):
            print(f"  File tidak ditemukan: '{path}'")
            continue
        ext = os.path.splitext(path)[1].lower().lstrip('.')
        if ext not in [e.lower() for e in ekstensi_list]:
            print(f"  Ekstensi .{ext} tidak sesuai.")
            continue
        return path

#  Lihat node yang terdaftar di ALL_NODES
def tampilkan_semua_node():
    print(" Daftar Semua Node (Penerima Broadcast):")
    print("  " + "-" * 44)
    if not ALL_NODES:
        print("  (Tidak ada node terdaftar)")
    for i, n in enumerate(ALL_NODES, 1):
        print(f"  {i:2d}. Node {n['name']}  →  {n['host']}:{n['port']}")
    print("  " + "-" * 44)
    print(f"  Total : {len(ALL_NODES)} node")

#  Menu utama
def tampilkan_menu():
    node_str = ", ".join([f"Node {n['name']}" for n in ALL_NODES]) if ALL_NODES else "(kosong)"
    print("=" * 62)
    print("  1. Kirim 1-5 kata")
    print("  2. Kirim 1 kalimat panjang")
    print("  3. Kirim 1 paragraf")
    print("  4. Kirim dokumen (txt / docx / pdf)")
    print("  5. Kirim gambar (JPG / PNG)")
    print("  6. Kirim suara (MP3)")
    print("  7. Kirim video (MP4)")
    print("  8. Broadcast semua teks sekaligus (Pakai Contoh)")
    print("  0. Keluar")
    print("-" * 62)


def main():
    print(f"\n Pengirim : Node {SENDER_NAME}")
    tampilkan_semua_node()

    while True:
        tampilkan_menu()
        pilihan = input("  Pilihan [0-8]: ").strip()

        if pilihan == '1':
            # Kirim 1-5 kata
            print(f"\n  Contoh: \"{CONTOH_KATA}\"")
            teks = input("  Masukkan 1-5 kata (Enter=contoh): ").strip()
            if not teks:
                teks = CONTOH_KATA
            kata = ' '.join(teks.split()[:5])
            broadcast_text(kata, label=f"1-5 Kata ({len(kata.split())} kata)")

        elif pilihan == '2':
            # Kirim kalimat panjang
            print(f"\n  Contoh: \"{CONTOH_KALIMAT[:60]}...\"")
            teks = input("  Masukkan kalimat (Enter=contoh): ").strip()
            if not teks:
                teks = CONTOH_KALIMAT
            broadcast_text(teks, label="Kalimat Panjang")

        elif pilihan == '3':
            # Kirim paragraf
            print(f"\n  Contoh paragraf siap ({len(CONTOH_PARAGRAF)} karakter)")
            teks = input("  Masukkan paragraf (Enter=contoh): ").strip()
            if not teks:
                teks = CONTOH_PARAGRAF
            broadcast_text(teks, label="Paragraf")

        elif pilihan == '4':
            # Kirim dokumen
            path = minta_path_file(['txt', 'docx', 'pdf'])
            broadcast_file(path, label="Dokumen")

        elif pilihan == '5':
            # Kirim gambar
            path = minta_path_file(['jpg', 'jpeg', 'png'])
            broadcast_file(path, label="Gambar")

        elif pilihan == '6':
            # Kirim audio
            path = minta_path_file(['mp3'])
            broadcast_file(path, label="Audio MP3")

        elif pilihan == '7':
            # Kirim video
            path = minta_path_file(['mp4'])
            broadcast_file(path, label="Video MP4")

        elif pilihan == '8':
            # Broadcast semua teks
            print("\n  Broadcast kata, kalimat, dan paragraf...")
            items = [
                (CONTOH_KATA,     "1-5 Kata"),
                (CONTOH_KALIMAT,  "Kalimat Panjang"),
                (CONTOH_PARAGRAF, "Paragraf"),
            ]
            total_ok = total_fail = 0
            for teks, label in items:
                results = broadcast_text(teks, label)
                total_ok   += sum(1 for r in results if r['success'])
                total_fail += sum(1 for r in results if not r['success'])
                time.sleep(0.2)

            print(f"\n  [SELESAI]")
            print(f"  Total pengiriman : {total_ok + total_fail}")
            print(f"  Berhasil       : {total_ok}")
            print(f"  Gagal          : {total_fail}")

        elif pilihan == '0':
            print("\n  Broadcast client dihentikan. Sampai jumpa!\n")
            break

        else:
            print("\n  Pilihan tidak valid. Masukkan angka 0-8.")


if __name__ == '__main__':
    main()