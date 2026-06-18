import socket
import os
import time
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed, Future

# Variabel dinamis, akan diisi di fungsi main() berdasarkan input user di awal
TARGETS = []

BUFFER_SIZE  = 4096
TIMEOUT      = 30
SENDER_NAME  = "A"

CONTOH_KATA     = "Multicast Lintas Laptop"
CONTOH_KALIMAT  = "Pengiriman data paralel ke beberapa IP laptop berbeda dalam jaringan."
CONTOH_PARAGRAF = (
    "Multicast dalam praktik ini dilakukan dengan menembakkan paket data TCP "
    "secara paralel (multithreading) ke IP Address spesifik dari masing-masing node "
    "penerima yang terhubung di dalam jaringan lokal (Wi-Fi/LAN) yang sama."
)

# mencegah output yang saling tumpang tindih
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

# Fungsi untuk mengirim data ke satu node
def send_to_node(node: dict, data_type: str, raw_bytes: bytes,
                 label: str, filename: str, multicast_id: str) -> dict:
    node_name = node["name"]
    host      = node["host"]
    port      = node["port"]

    # Format Header: type | size | label | multicast_id | filename
    header_str = f"{data_type}|{len(raw_bytes)}|{label}|{multicast_id}|{filename}"
    header_bytes = header_str.ljust(1024).encode('utf-8')

    safe_print(f"  -> [Node {node_name}] Mengirim ke {host}:{port} | {format_size(len(raw_bytes))}")
    start_time = time.time()
    
    # membuka koneksi TCP ke node penerima
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.settimeout(TIMEOUT)
            sock.connect((host, port))
            sock.sendall(header_bytes)

            # file akan dikirim dalam potongan-potongan sebesar BUFFER_SIZE, agar tidak membebani memori
            if data_type == 'file':
                total_size = len(raw_bytes)
                for i in range(0, total_size, BUFFER_SIZE):
                    chunk = raw_bytes[i:i + BUFFER_SIZE]
                    sock.sendall(chunk)
            else:
                sock.sendall(raw_bytes)

            elapsed = time.time() - start_time

            # Menunggu ACK dari server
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
        err = f"Timeout ({TIMEOUT}s) - pastikan IP {host} benar"
        safe_print(f"  [X] [Node {node_name}] {err}")
        return {"node": node_name, "host": host, "port": port, "success": False, "elapsed": 0, "speed": 0, "error": err}

    except ConnectionRefusedError:
        err = f"Koneksi ditolak oleh {host}:{port} (Cek Firewall/Server)"
        safe_print(f"  [X] [Node {node_name}] {err}")
        return {"node": node_name, "host": host, "port": port, "success": False, "elapsed": 0, "speed": 0, "error": err}

    except Exception as e:
        safe_print(f"  [X] [Node {node_name}] Error tak terduga: {e}")
        return {"node": node_name, "host": host, "port": port, "success": False, "elapsed": 0, "speed": 0, "error": str(e)}

# mengirim data ke beberapa node secara bersamaan
def multicast_send(data_type: str, payload, label: str, filename: str = "", targets: list = None) -> list:
    if targets is None:
        targets = TARGETS

    if not targets:
        print("\n  [ERROR] Tidak ada node penerima terdaftar. Silakan restart program dan masukkan IP.")
        return []

    if data_type == 'text':
        raw_bytes = payload.encode('utf-8')
    else:
        raw_bytes = payload 

    mc_id = str(uuid.uuid4())[:8].upper()

    print("\n" + "=" * 62)
    print(f"  MULTICAST (LINTAS LAPTOP) - ID: {mc_id}")
    print("=" * 62)
    print(f"  Tipe     : {data_type.upper()}")
    print(f"  Ukuran   : {format_size(len(raw_bytes))}")
    if filename:
        print(f"  File     : {filename}")
    semua_node = ", ".join([f"Node {t['name']}" for t in targets])
    print(f"  Penerima : {semua_node}")
    print("-" * 62)

    start_all = time.time()
    results   = []

    # Menggunakan ThreadPoolExecutor untuk mengirim data ke semua node secara paralel
    with ThreadPoolExecutor(max_workers=len(targets)) as executor:
        futures: dict[Future, str] = {
            executor.submit(
                send_to_node, node, data_type, raw_bytes, label, filename, mc_id
            ): node["name"]
            for node in targets
        }
        # Mengumpulkan hasil dari semua thread
        for future in as_completed(futures):
            try:
                results.append(future.result())
            except Exception as e:
                node_name = futures[future]
                results.append({"node": node_name, "success": False, "elapsed": 0, "speed": 0, "error": str(e)})

    elapsed_total = time.time() - start_all
    ok   = sum(1 for r in results if r['success'])
    fail = len(results) - ok

    print("-" * 62)
    print(f"  Berhasil : {ok}/{len(results)} node")
    if fail > 0:
        failed_nodes = [r['node'] for r in results if not r['success']]
        print(f"  Gagal    : Node {', '.join(failed_nodes)}")
    print(f"  Waktu    : {elapsed_total:.3f} detik (paralel)")

    return results

def multicast_text(text: str, label: str) -> list:
    return multicast_send('text', text, label)

def multicast_file(filepath: str, label: str = "") -> list:
    if not os.path.isfile(filepath):
        print(f"\n  [ERROR] File tidak ditemukan: '{filepath}'")
        return []
    filename = os.path.basename(filepath)
    with open(filepath, 'rb') as f:
        raw = f.read()
    lbl = label if label else f"File: {filename}"
    return multicast_send('file', raw, lbl, filename)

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
    print("\n  Daftar Semua Node Penerima:")
    print("  " + "-" * 44)
    if not TARGETS:
        print("  (Tidak ada node terdaftar)")
    for i, n in enumerate(TARGETS, 1):
        print(f"  {i}. Node {n['name']}  ->  {n['host']}:{n['port']}")
    print("  " + "-" * 44)

def tampilkan_menu():
    print("=" * 62)
    print("  1. Kirim 1 - 5 kata")
    print("  2. Kirim 1 kalimat panjang")
    print("  3. Kirim 1 paragraf")
    print("  4. Kirim dokumen (txt / docx / pdf)")
    print("  5. Kirim gambar (jpg / png)")
    print("  6. Kirim suara (mp3)")
    print("  7. Kirim video (mp4)")
    print("  8. Demo: Kirim semua tipe teks sekaligus")
    print("  0. Keluar")
    print("-" * 62)

def main():
    print("=" * 62)
    print("  PERSIAPAN CLIENT MULTICAST LINTAS LAPTOP")
    print("=" * 62)
    print("  Masukkan IP Address dari laptop yang menjadi Node B dan C.")
    print("  (Dapatkan angka IP tersebut dari layar terminal server)")
    print("  (Tekan Enter jika ingin melewati / tidak digunakan)\n")
    
    ip_b = input("  IP Laptop Node B (Port 5001) : ").strip()
    if ip_b:
        TARGETS.append({"name": "B", "host": ip_b, "port": 5001})
        
    ip_c = input("  IP Laptop Node C (Port 5002) : ").strip()
    if ip_c:
        TARGETS.append({"name": "C", "host": ip_c, "port": 5002})
        
    print(f"\n  [INFO] Siap melakukan multicast ke {len(TARGETS)} node.")

    while True:
        tampilkan_semua_node()
        tampilkan_menu()
        pilihan = input("  Pilihan [0-8]: ").strip()

        if pilihan == '1':
            teks = input("  Ketik 1 hingga 5 kata (Enter = teks contoh): ").strip()
            if not teks:
                teks = CONTOH_KATA
            
            jumlah_kata = len(teks.split())
            if jumlah_kata > 5:
                print("  [!] Input lebih dari 5 kata. Memotong jadi 5 kata pertama.")
                teks = ' '.join(teks.split()[:5])
                jumlah_kata = 5
                
            multicast_text(teks, label=f"Teks Kata ({jumlah_kata} kata)")

        elif pilihan == '2':
            teks = input("  Ketik 1 kalimat panjang (Enter = teks contoh): ").strip()
            if not teks:
                teks = CONTOH_KALIMAT
            multicast_text(teks, label="Teks Kalimat Panjang")

        elif pilihan == '3':
            teks = input("  Ketik 1 paragraf (Enter = teks contoh): ").strip()
            if not teks:
                teks = CONTOH_PARAGRAF
            multicast_text(teks, label="Teks Paragraf Utuh")

        elif pilihan == '4':
            path = minta_path_file(['txt', 'docx', 'pdf'])
            multicast_file(path, label="Dokumen Multicast")

        elif pilihan == '5':
            path = minta_path_file(['jpg', 'jpeg', 'png'])
            multicast_file(path, label="Gambar Multicast")

        elif pilihan == '6':
            path = minta_path_file(['mp3'])
            multicast_file(path, label="Audio Multicast")

        elif pilihan == '7':
            path = minta_path_file(['mp4'])
            multicast_file(path, label="Video Multicast")

        elif pilihan == '8':
            items = [
                (CONTOH_KATA,     "Contoh Kata"),
                (CONTOH_KALIMAT,  "Contoh Kalimat"),
                (CONTOH_PARAGRAF, "Contoh Paragraf"),
            ]
            for teks, label in items:
                multicast_text(teks, label)
                time.sleep(0.3)

        elif pilihan == '0':
            print("\n  Client dihentikan. Sampai jumpa!\n")
            break

        else:
            print("\n  Pilihan tidak valid. Silakan pilih 0 - 8.")

if __name__ == '__main__':
    main()