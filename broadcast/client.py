import socket
import os
import time
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed, Future

# Daftar penerima akan diisi secara dinamis saat program jalan
ALL_NODES = []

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
    "Contoh penggunaan broadcast adalah ARP request dan DHCP discovery."
)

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

def send_to_node(node: dict, data_type: str, raw_bytes: bytes,
                 label: str, filename: str, broadcast_id: str) -> dict:
    node_name = node["name"]
    host      = node["host"]
    port      = node["port"]

    header_str = f"{data_type}|{len(raw_bytes)}|{label}|{broadcast_id}|{SENDER_NAME}|{filename}"
    header_bytes = header_str.ljust(1024).encode('utf-8')

    safe_print(f"  → [Node {node_name}] Mengirim ke {host}:{port} | {format_size(len(raw_bytes))}")
    start_time = time.time()

    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.settimeout(TIMEOUT)
            sock.connect((host, port))
            sock.sendall(header_bytes)

            if data_type == 'file':
                total_size = len(raw_bytes)
                for i in range(0, total_size, BUFFER_SIZE):
                    chunk = raw_bytes[i:i + BUFFER_SIZE]
                    sock.sendall(chunk)
            else:
                sock.sendall(raw_bytes)

            elapsed = time.time() - start_time

            ack_data = b''
            while b'\n' not in ack_data:
                chunk = sock.recv(256)
                if not chunk:
                    break
                ack_data += chunk

            ack_str = ack_data.decode('utf-8').strip()
            speed = int(len(raw_bytes) / elapsed) if elapsed > 0 else 0

            if ack_str.startswith('OK'):
                safe_print(f"  [OK] [Node {node_name}] Berhasil | {elapsed:.3f}s | {format_size(speed)}/s")
                return {"node": node_name, "host": host, "port": port, "success": True, "elapsed": elapsed, "speed": speed, "error": None}
            else:
                err = ack_str.split('|')[1] if '|' in ack_str else ack_str
                safe_print(f"  [X] [Node {node_name}] Server error: {err}")
                return {"node": node_name, "host": host, "port": port, "success": False, "elapsed": elapsed, "speed": 0, "error": err}

    except socket.timeout:
        err = f"Timeout ({TIMEOUT}s) — pastikan IP/Firewall benar"
        safe_print(f"  [X] [Node {node_name}] {err}")
        return {"node": node_name, "host": host, "port": port, "success": False, "elapsed": 0, "speed": 0, "error": err}

    except ConnectionRefusedError:
        err = f"Koneksi ditolak — periksa apakah server berjalan di {host}:{port}"
        safe_print(f"  [X] [Node {node_name}] {err}")
        return {"node": node_name, "host": host, "port": port, "success": False, "elapsed": 0, "speed": 0, "error": err}

    except Exception as e:
        safe_print(f"  [X] [Node {node_name}] Error tak terduga: {e}")
        return {"node": node_name, "host": host, "port": port, "success": False, "elapsed": 0, "speed": 0, "error": str(e)}

def broadcast_send(data_type: str, payload, label: str, filename: str = "") -> list:
    if not ALL_NODES:
        print("\n  [ERROR] Tidak ada node terdaftar di ALL_NODES!")
        return []

    if data_type == 'text':
        raw_bytes = payload.encode('utf-8')
    else:
        raw_bytes = payload

    bc_id = str(uuid.uuid4())[:8].upper()

    print("\n" + "═" * 62)
    print(f"  BROADCAST (LINTAS LAPTOP) — ID: {bc_id}")
    print("═" * 62)
    print(f"  Pengirim : Node {SENDER_NAME}")
    print(f"  Tipe     : {data_type.upper()}")
    print(f"  Ukuran   : {format_size(len(raw_bytes))}")
    if filename:
        print(f"  File     : {filename}")
    semua_node = ", ".join([f"Node {n['name']}" for n in ALL_NODES])
    print(f"  Penerima : {semua_node}  ← SEMUA NODE")
    print("─" * 62)

    start_all = time.time()
    results   = []

    with ThreadPoolExecutor(max_workers=len(ALL_NODES)) as executor:
        futures: dict[Future, str] = {
            executor.submit(
                send_to_node, node, data_type, raw_bytes, label, filename, bc_id
            ): node["name"]
            for node in ALL_NODES
        }
        for future in as_completed(futures):
            try:
                results.append(future.result())
            except Exception as e:
                node_name = futures[future]
                results.append({"node": node_name, "success": False, "elapsed": 0, "speed": 0, "error": str(e)})

    elapsed_total = time.time() - start_all
    ok          = [r for r in results if r['success']]
    fail        = [r for r in results if not r['success']]
    avg_speed   = sum(r['speed'] for r in ok) // len(ok) if ok else 0

    print("─" * 62)
    print(f"  RINGKASAN BROADCAST")
    print(f"  {'─' * 40}")
    print(f"  Total node   : {len(results)}")
    print(f"  Berhasil   : {len(ok)} node")
    if fail:
        print(f"  Gagal      : {len(fail)} node")
    print(f"  Waktu paralel: {elapsed_total:.3f} detik")
    print("═" * 62)

    return results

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
            continue
        if not os.path.isfile(path):
            print(f"  File tidak ditemukan: '{path}'")
            continue
        ext = os.path.splitext(path)[1].lower().lstrip('.')
        if ext not in [e.lower() for e in ekstensi_list]:
            print(f"  Ekstensi .{ext} tidak sesuai.")
            continue
        return path

def tampilkan_semua_node():
    print("\n  Daftar Semua Node (Penerima Broadcast):")
    print("  " + "─" * 44)
    if not ALL_NODES:
        print("  (Tidak ada node terdaftar)")
    for i, n in enumerate(ALL_NODES, 1):
        print(f"  {i:2d}. Node {n['name']}  →  {n['host']}:{n['port']}")
    print("  " + "─" * 44)
    print(f"  Total : {len(ALL_NODES)} node\n")

def ping_node(node: dict) -> dict:
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.settimeout(3)
            s.connect((node["host"], node["port"]))
        return {"name": node["name"], "online": True,  "error": None}
    except Exception as e:
        return {"name": node["name"], "online": False, "error": str(e)}

def cek_semua_node():
    print("\n  Mengecek status jaringan semua node...")
    print("  " + "─" * 44)

    with ThreadPoolExecutor(max_workers=len(ALL_NODES)) as executor:
        results = list(executor.map(ping_node, ALL_NODES))

    online = [r for r in results if r['online']]
    offline = [r for r in results if not r['online']]

    for r in results:
        status = "ONLINE " if r['online'] else "OFFLINE"
        print(f"  Node {r['name']}  {status}")

    print("  " + "─" * 44)
    if offline:
        print(f"\n  [!] MATIKAN FIREWALL di laptop yang Offline!")

def tampilkan_menu():
    print("=" * 62)
    print("  1. Kirim kata singkat")
    print("  2. Kirim dokumen (txt / docx / pdf)")
    print("  3. Kirim gambar (JPG / PNG)")
    print("  4. Kirim video (MP4)")
    print("  8. Demo: Broadcast semua tipe teks sekaligus")
    print("  9. Cek status semua laptop (ping)")
    print("  0. Keluar")
    print("-" * 62)

def main():
    print("=" * 62)
    print("  PERSIAPAN CLIENT BROADCAST LINTAS LAPTOP")
    print("=" * 62)
    print("  Masukkan IP Address dari laptop teman Anda.")
    print("  Kosongkan lalu Enter jika Node tersebut tidak digunakan.\n")
    
    ip_b = input("  IP Laptop Node B (Port 6001) : ").strip()
    if ip_b:
        ALL_NODES.append({"name": "B", "host": ip_b, "port": 6001})
        
    ip_c = input("  IP Laptop Node C (Port 6002) : ").strip()
    if ip_c:
        ALL_NODES.append({"name": "C", "host": ip_c, "port": 6002})
        
    ip_d = input("  IP Laptop Node D (Port 6003) : ").strip()
    if ip_d:
        ALL_NODES.append({"name": "D", "host": ip_d, "port": 6003})

    tampilkan_semua_node()

    while True:
        tampilkan_menu()
        pilihan = input("  Pilihan [0-9]: ").strip()

        if pilihan == '1':
            teks = input("  Masukkan 1-5 kata: ").strip() or CONTOH_KATA
            kata = ' '.join(teks.split()[:5])
            broadcast_text(kata, label=f"1-5 Kata")

        elif pilihan == '2':
            path = minta_path_file(['txt', 'docx', 'pdf'])
            broadcast_file(path, label="Dokumen")

        elif pilihan == '3':
            path = minta_path_file(['jpg', 'jpeg', 'png'])
            broadcast_file(path, label="Gambar")

        elif pilihan == '4':
            path = minta_path_file(['mp4'])
            broadcast_file(path, label="Video MP4")

        elif pilihan == '8':
            print("\n  Broadcast kata, kalimat, dan paragraf...")
            items = [
                (CONTOH_KATA,     "1-5 Kata"),
                (CONTOH_KALIMAT,  "Kalimat Panjang"),
                (CONTOH_PARAGRAF, "Paragraf"),
            ]
            for teks, label in items:
                broadcast_text(teks, label)
                time.sleep(0.3)

        elif pilihan == '9':
            cek_semua_node()

        elif pilihan == '0':
            print("\n  Broadcast client dihentikan. Sampai jumpa!\n")
            break

        else:
            print("\n  Pilihan tidak valid.")

if __name__ == '__main__':
    main()