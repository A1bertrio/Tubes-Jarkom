import socket
import os
import threading
import time

SERVER_HOST  = '192.168.110.6'
SERVER_PORT  = 5000
BUFFER_SIZE  = 4096
TIMEOUT      = 30

CONTOH_KATA       = "Halo Dunia Socket"
CONTOH_KALIMAT    = ("Transfer data melalui socket programming memungkinkan "
                     "komunikasi antar proses secara real-time melalui jaringan komputer.")
CONTOH_PARAGRAF   = (
    "Jaringan komputer adalah kumpulan perangkat yang saling terhubung untuk berbagi "
    "sumber daya dan informasi. Protokol komunikasi seperti TCP/IP menjadi tulang punggung "
    "internet modern. Dengan socket programming, pengembang dapat membangun aplikasi "
    "client-server yang handal dan efisien. Pemahaman mendalam tentang layer transport "
    "sangat penting untuk merancang sistem terdistribusi yang skalabel dan tahan gangguan."
)

# Lock untuk sinkronisasi output ke terminal
_print_lock = threading.Lock()

def safe_print(*args, **kwargs):
    # Print yang thread-safe agar output tidak tercampur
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

def send_data(data_type: str, payload, label: str = "", filename: str = "", thread_id: int = 0, results_list: list = None):
    # Kirim data ke server dalam satu thread.
    thread_name = f"T{thread_id:02d}"

    if data_type == 'text':
        raw_bytes = payload.encode('utf-8')
    else:
        raw_bytes = payload

    # Buat header tanpa JSON
    header_str = f"{data_type}|{len(raw_bytes)}|multi|{label}|{filename}"
    header_bytes = header_str.ljust(1024).encode('utf-8')

    safe_print(f"  [{thread_name}] Mulai: {label} ({format_size(len(raw_bytes))})")
    
    # Mulai catat waktu
    start_time = time.time()

    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.settimeout(TIMEOUT)
            sock.connect((SERVER_HOST, SERVER_PORT))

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

            # Terima ACK
            ack_data = b''
            while b'\n' not in ack_data:
                chunk = sock.recv(256)
                if not chunk:
                    break
                ack_data += chunk

            ack = ack_data.decode('utf-8').strip()

            # Kalkulasi waktu dan kecepatan
            elapsed = time.time() - start_time
            speed = (len(raw_bytes) / elapsed) if elapsed > 0 else 0

            if ack.startswith('OK'):
                safe_print(f"  [{thread_name}] Selesai: {label} | {elapsed:.3f}s | {format_size(int(speed))}/s")
                if results_list is not None:
                    results_list.append(True)
            else:
                safe_print(f"  [{thread_name}] Gagal: {label} | Server error: {ack}")
                if results_list is not None:
                    results_list.append(False)

    except socket.timeout:
        elapsed = time.time() - start_time
        safe_print(f"  [{thread_name}] Gagal: {label} | Timeout setelah {elapsed:.1f}s")
        if results_list is not None:
            results_list.append(False)

    except ConnectionRefusedError:
        safe_print(f"  [{thread_name}] Gagal: {label} | Koneksi ditolak ({SERVER_HOST}:{SERVER_PORT})")
        if results_list is not None:
            results_list.append(False)

    except Exception as e:
        safe_print(f"  [{thread_name}] Error: {label} | {e}")
        if results_list is not None:
            results_list.append(False)

def kirim_teks_paralel(items: list):
    # Kirim beberapa teks secara paralel menggunakan threading biasa
    print(f"\n Mengirim {len(items)} teks secara paralel...")
    print("-" * 55)

    start_all = time.time()
    threads = []
    results = []

    for tid, (text, label) in enumerate(items, start=1):
        t = threading.Thread(target=send_data, args=('text', text, label, "", tid, results))
        threads.append(t)
        t.start()

    # Tunggu semua thread selesai
    for t in threads:
        t.join()

    elapsed_total = time.time() - start_all
    ok = results.count(True)
    fail = results.count(False)
    print("-" * 55)
    print(f" Total: {len(results)} | Berhasil: {ok} | Gagal: {fail} | Waktu Paralel: {elapsed_total:.3f}s")

def kirim_file_paralel(file_paths: list[str]):
    # Kirim beberapa file secara paralel menggunakan threading biasa
    valid_items = []
    for path in file_paths:
        if not os.path.isfile(path):
            print(f" File tidak ditemukan: '{path}'")
            continue
        filename = os.path.basename(path)
        with open(path, 'rb') as f:
            raw = f.read()
        valid_items.append((raw, filename, f"File: {filename}"))

    if not valid_items:
        print(" Tidak ada file valid untuk dikirim.")
        return

    print(f"\n Mengirim {len(valid_items)} file secara paralel...")
    print("-" * 55)

    start_all = time.time()
    threads = []
    results = []

    for tid, (raw, fname, label) in enumerate(valid_items, start=1):
        t = threading.Thread(target=send_data, args=('file', raw, label, fname, tid, results))
        threads.append(t)
        t.start()

    # Tunggu semua thread selesai
    for t in threads:
        t.join()

    elapsed_total = time.time() - start_all
    ok = results.count(True)
    fail = results.count(False)
    print("-" * 55)
    print(f" Total: {len(results)} | Berhasil: {ok} | Gagal: {fail} | Waktu Paralel: {elapsed_total:.3f}s")

def kirim_semua_paralel(teks_items: list, file_paths: list[str]):
    # Kirim semua (teks + file) secara paralel dalam satu gelombang
    tasks = []

    # Task teks
    for i, (text, label) in enumerate(teks_items, start=1):
        tasks.append(('text', text, label, '', i))

    # Task file
    tid_offset = len(teks_items) + 1
    for j, path in enumerate(file_paths, start=0):
        if not os.path.isfile(path):
            print(f" File tidak ditemukan: '{path}'")
            continue
        filename = os.path.basename(path)
        with open(path, 'rb') as f:
            raw = f.read()
        tasks.append(('file', raw, f"File: {filename}", filename, tid_offset + j))

    if not tasks:
        print(" Tidak ada data untuk dikirim.")
        return

    print(f"\n Mengirim {len(tasks)} item secara paralel...")
    print("=" * 55)

    start_all = time.time()
    threads = []
    results = []

    for (dtype, payload, label, fname, tid) in tasks:
        t = threading.Thread(target=send_data, args=(dtype, payload, label, fname, tid, results))
        threads.append(t)
        t.start()

    # Tunggu semua thread selesai
    for t in threads:
        t.join()

    elapsed_total = time.time() - start_all
    ok = results.count(True)
    fail = results.count(False)
    print("=" * 55)
    print(f"  [SELESAI] Total: {len(results)} | Berhasil: {ok} | Gagal: {fail} | Waktu Paralel: {elapsed_total:.3f}s")

def tampilkan_menu():
    print("\n" + "=" * 55)
    print("  UNICAST - MULTITHREAD")
    print(f"  Server  : {SERVER_HOST}:{SERVER_PORT}")
    print("=" * 55)
    print("  1. Kirim kata + kalimat + paragraf (3 thread bersamaan)")
    print("  2. Kirim beberapa file sekaligus (multi-file paralel)")
    print("  3. Kirim 1-5 kata (1 thread)")
    print("  4. Kirim kalimat panjang (1 thread)")
    print("  5. Kirim paragraf (1 thread)")
    print("  6. Kirim dokumen (txt/docx/pdf)")
    print("  7. Kirim gambar (JPG/PNG)")
    print("  8. Kirim suara (MP3)")
    print("  9. Kirim video (MP4)")
    print(" 10. Kirim semua teks + minta file")
    print("  0. Keluar")
    print("-" * 55)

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

def minta_beberapa_file() -> list[str]:
    print("  Masukkan path file, pisahkan dengan koma.")
    print("  Contoh: foto.jpg, dokumen.pdf, audio.mp3")
    raw = input("  File-file: ").strip()
    paths = [p.strip() for p in raw.split(',') if p.strip()]
    return paths

def main():
    while True:
        tampilkan_menu()
        pilihan = input("  Pilihan [0-10]: ").strip()

        if pilihan == '1':
            teks_items = [
                (CONTOH_KATA,     "1-5 Kata"),
                (CONTOH_KALIMAT,  "Kalimat Panjang"),
                (CONTOH_PARAGRAF, "Paragraf"),
            ]
            kirim_teks_paralel(teks_items)

        elif pilihan == '2':
            paths = minta_beberapa_file()
            kirim_file_paralel(paths)

        elif pilihan == '3':
            teks = input("  Masukkan 1-5 kata: ").strip() or CONTOH_KATA
            kata = ' '.join(teks.split()[:5])
            t = threading.Thread(target=send_data, args=('text', kata, "1-5 Kata", '', 1))
            t.start()
            t.join() # Tunggu selesai agar menu tidak bertumpuk

        elif pilihan == '4':
            teks = input("  Masukkan kalimat: ").strip() or CONTOH_KALIMAT
            t = threading.Thread(target=send_data, args=('text', teks, "Kalimat Panjang", '', 1))
            t.start()
            t.join()

        elif pilihan == '5':
            teks = input("  Masukkan paragraf (Enter=contoh): ").strip() or CONTOH_PARAGRAF
            t = threading.Thread(target=send_data, args=('text', teks, "Paragraf", '', 1))
            t.start()
            t.join()

        elif pilihan == '6':
            path = minta_path_file(['txt', 'docx', 'pdf'])
            filename = os.path.basename(path)
            with open(path, 'rb') as f:
                raw = f.read()
            t = threading.Thread(target=send_data, args=('file', raw, f"Dokumen: {filename}", filename, 1))
            t.start()
            t.join()

        elif pilihan == '7':
            path = minta_path_file(['jpg', 'jpeg', 'png'])
            filename = os.path.basename(path)
            with open(path, 'rb') as f:
                raw = f.read()
            t = threading.Thread(target=send_data, args=('file', raw, f"Gambar: {filename}", filename, 1))
            t.start()
            t.join()

        elif pilihan == '8':
            path = minta_path_file(['mp3'])
            filename = os.path.basename(path)
            with open(path, 'rb') as f:
                raw = f.read()
            t = threading.Thread(target=send_data, args=('file', raw, f"Audio: {filename}", filename, 1))
            t.start()
            t.join()

        elif pilihan == '9':
            path = minta_path_file(['mp4'])
            filename = os.path.basename(path)
            with open(path, 'rb') as f:
                raw = f.read()
            t = threading.Thread(target=send_data, args=('file', raw, f"Video: {filename}", filename, 1))
            t.start()
            t.join()

        elif pilihan == '10':
            print("\n Mengirim semua teks secara paralel...")
            print(" Masukkan file opsional (kosongkan jika tidak ada):")
            paths = minta_beberapa_file()
            teks_items = [
                (CONTOH_KATA,     "1-5 Kata"),
                (CONTOH_KALIMAT,  "Kalimat Panjang"),
                (CONTOH_PARAGRAF, "Paragraf"),
            ]
            kirim_semua_paralel(teks_items, paths)

        elif pilihan == '0':
            print("\n Client dihentikan. Sampai jumpa!\n")
            break

        else:
            print("\n Pilihan tidak valid.")

if __name__ == '__main__':
    main()