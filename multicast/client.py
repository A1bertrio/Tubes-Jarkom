import socket
import os
import time
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed

TARGETS = [
    {"name": "B", "host": "192.168.110.6", "port": 5001},
    {"name": "C", "host": "192.168.110.6", "port": 5002},
]

BUFFER_SIZE = 4096
TIMEOUT     = 30

CONTOH_KATA     = "Halo Semua Node Multicast"
CONTOH_KALIMAT  = ("Multicast memungkinkan pengiriman data yang sama "
                   "ke beberapa penerima sekaligus secara efisien dalam jaringan komputer.")
CONTOH_PARAGRAF = (
    "Dalam arsitektur jaringan modern, multicast adalah metode pengiriman paket "
    "data dari satu sumber ke sejumlah penerima yang terdaftar dalam grup multicast. "
    "Berbeda dengan unicast yang hanya mengirim ke satu tujuan, atau broadcast yang "
    "mengirim ke semua perangkat, multicast lebih efisien karena hanya menduplikasi "
    "data di titik percabangan jaringan yang diperlukan. Protokol seperti IGMP dan PIM "
    "digunakan untuk mengelola keanggotaan grup dan jalur distribusi multicast."
)

# Lock untuk output terminal yang aman saat multithreading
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

# Kirim ke satu target
def send_to_target(target: dict, data_type: str, raw_bytes: bytes,
                   label: str, filename: str, multicast_id: str) -> dict:
    node_name = target["name"]
    host      = target["host"]
    port      = target["port"]

    # Format Header: type | size | label | multicast_id | filename
    header_str = f"{data_type}|{len(raw_bytes)}|{label}|{multicast_id}|{filename}"
    header_bytes = header_str.ljust(1024).encode('utf-8')

    safe_print(f"  -> [Node {node_name}] Mengirim: {label} ({format_size(len(raw_bytes))})")
    start_time = time.time()

    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.settimeout(TIMEOUT)
            sock.connect((host, port))

            # Kirim header
            sock.sendall(header_bytes)

            # Kirim payload
            if data_type == 'file':
                total_size = len(raw_bytes)
                for i in range(0, total_size, BUFFER_SIZE):
                    chunk = raw_bytes[i:i + BUFFER_SIZE]
                    sock.sendall(chunk)
            else:
                sock.sendall(raw_bytes)

            elapsed = time.time() - start_time

            # Terima ACK
            ack_data = b''
            while b'\n' not in ack_data:
                chunk = sock.recv(256)
                if not chunk:
                    break
                ack_data += chunk

            ack_str = ack_data.decode('utf-8').strip()
            speed = (len(raw_bytes) / elapsed) if elapsed > 0 else 0

            # Cek respon dari server
            if ack_str.startswith('OK'):
                safe_print(
                    f"  [Node {node_name}] Berhasil | "
                    f"{elapsed:.3f}s | {format_size(int(speed))}/s"
                )
                return {
                    "target" : node_name,
                    "success": True,
                    "elapsed": elapsed,
                    "error"  : None
                }
            else:
                # Ambil pesan error jika ada setelah simbol |
                err = ack_str.split('|')[1] if '|' in ack_str else ack_str
                safe_print(f"  [Node {node_name}] Server error: {err}")
                return {"target": node_name, "success": False, "elapsed": elapsed, "error": err}

    except socket.timeout:
        err = f"Timeout ({TIMEOUT}s)"
        safe_print(f"  [Node {node_name}] {err}")
        return {"target": node_name, "success": False, "elapsed": 0, "error": err}

    except ConnectionRefusedError:
        err = f"Koneksi ditolak ({host}:{port})"
        safe_print(f"  [Node {node_name}] {err}")
        return {"target": node_name, "success": False, "elapsed": 0, "error": err}

    except Exception as e:
        safe_print(f"  [Node {node_name}] Error: {e}")
        return {"target": node_name, "success": False, "elapsed": 0, "error": str(e)}

# Multicast ke semua target sekaligus
def multicast_send(data_type: str, payload, label: str, filename: str = "",
                   targets: list = None) -> list:
    if targets is None:
        targets = TARGETS

    if data_type == 'text':
        raw_bytes = payload.encode('utf-8')
    else:
        raw_bytes = payload

    # ID unik untuk satu sesi multicast (untuk tracking di server)
    mc_id = str(uuid.uuid4())[:8].upper()

    print("\n" + "=" * 58)
    print(f"  MULTICAST - ID: {mc_id}")
    print("=" * 58)
    print(f"  Label    : {label}")
    print(f"  Tipe     : {data_type.upper()}")
    print(f"  Ukuran   : {format_size(len(raw_bytes))}")
    if filename:
        print(f"  File     : {filename}")
    print(f"  Penerima : {', '.join([f'Node {t["name"]}' for t in targets])}")
    print("-" * 58)

    start_all = time.time()
    results   = []

    # Kirim ke semua target secara paralel
    with ThreadPoolExecutor(max_workers=len(targets)) as executor:
        futures = {
            executor.submit(
                send_to_target,
                t, data_type, raw_bytes, label, filename, mc_id
            ): t["name"]
            for t in targets
        }
        for future in as_completed(futures):
            results.append(future.result())

    elapsed_total = time.time() - start_all
    ok   = sum(1 for r in results if r['success'])
    fail = len(results) - ok

    print("-" * 58)
    print(f"  Berhasil : {ok}/{len(results)} node")
    if fail > 0:
        failed_nodes = [r['target'] for r in results if not r['success']]
        print(f"  Gagal    : Node {', '.join(failed_nodes)}")
    print(f"  Waktu    : {elapsed_total:.3f} detik (paralel)")

    return results

# Helper untuk multicast teks atau file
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

# Menu utama
def tampilkan_menu():
    print("=" * 58)
    print("  1. Kirim 1-5 kata")
    print("  2. Kirim 1 kalimat panjang")
    print("  3. Kirim 1 paragraf")
    print("  4. Kirim dokumen (txt / docx / pdf)")
    print("  5. Kirim gambar (JPG / PNG)")
    print("  6. Kirim suara (MP3)")
    print("  7. Kirim video (MP4)")
    print("  8. Kirim semua teks sekaligus (Pakai contoh)")
    print("  0. Keluar")
    print("-" * 58)

def main():
    print("=" * 58)
    print("  MULTICAST (A -> B dan C bersamaan)")
    print("  Data yang sama dikirim ke semua penerima")

    while True:
        tampilkan_menu()
        pilihan = input("  Pilihan [0-8]: ").strip()

        if pilihan == '1':
            print(f"\n  Contoh: \"{CONTOH_KATA}\"")
            teks = input("  Masukkan 1-5 kata (Enter=contoh): ").strip()
            if not teks:
                teks = CONTOH_KATA
            kata = ' '.join(teks.split()[:5])
            multicast_text(kata, label=f"1-5 Kata ({len(kata.split())} kata)")

        elif pilihan == '2':
            print(f"\n  Contoh: \"{CONTOH_KALIMAT[:60]}...\"")
            teks = input("  Masukkan kalimat (Enter=contoh): ").strip()
            if not teks:
                teks = CONTOH_KALIMAT
            multicast_text(teks, label="Kalimat Panjang")

        elif pilihan == '3':
            print(f"\n  Contoh paragraf siap ({len(CONTOH_PARAGRAF)} karakter)")
            teks = input("  Masukkan paragraf (Enter=contoh): ").strip()
            if not teks:
                teks = CONTOH_PARAGRAF
            multicast_text(teks, label="Paragraf")

        elif pilihan == '4':
            path = minta_path_file(['txt', 'docx', 'pdf'])
            multicast_file(path, label="Dokumen")

        elif pilihan == '5':
            path = minta_path_file(['jpg', 'jpeg', 'png'])
            multicast_file(path, label="Gambar")

        elif pilihan == '6':
            path = minta_path_file(['mp3'])
            multicast_file(path, label="Audio MP3")

        elif pilihan == '7':
            path = minta_path_file(['mp4'])
            multicast_file(path, label="Video MP4")

        elif pilihan == '8':
            print("\n  Kirim kata, kalimat, paragraf secara multicast...")
            items = [
                (CONTOH_KATA,     "1-5 Kata"),
                (CONTOH_KALIMAT,  "Kalimat Panjang"),
                (CONTOH_PARAGRAF, "Paragraf"),
            ]
            total_ok = total_fail = 0
            for teks, label in items:
                results = multicast_text(teks, label)
                total_ok   += sum(1 for r in results if r['success'])
                total_fail += sum(1 for r in results if not r['success'])
                time.sleep(0.2)

            print(f"\n  [SELESAI] Total: {total_ok+total_fail} pengiriman | "
                  f"{total_ok} berhasil | {total_fail} gagal")

        elif pilihan == '0':
            print("\n  Client multicast dihentikan. Sampai jumpa!\n")
            break

        else:
            print("\n  Pilihan tidak valid. Masukkan angka 0-8.")

if __name__ == '__main__':
    main()