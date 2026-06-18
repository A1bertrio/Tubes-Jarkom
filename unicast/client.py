import socket
import os
import threading
import time

SERVER_HOST  = ''  
SERVER_PORT  = 5000
BUFFER_SIZE  = 4096
TIMEOUT      = 30

# output print dari thread tidak saling tumpang tindih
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

def send_data(data_type: str, payload, label: str = "", filename: str = "", thread_id: int = 0, results_list: list = None):
    thread_name = f"T{thread_id:02d}"

    if data_type == 'text':
        raw_bytes = payload.encode('utf-8')
    else:
        raw_bytes = payload
   
    header_str = f"{data_type}|{len(raw_bytes)}|multi|{label}|{filename}"
    header_bytes = header_str.ljust(1024).encode('utf-8')

    safe_print(f"  [{thread_name}] Mulai: {label} ({format_size(len(raw_bytes))})")
    start_time = time.time()

    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.settimeout(TIMEOUT)
            sock.connect((SERVER_HOST, SERVER_PORT))
            sock.sendall(header_bytes)

            if data_type == 'file':
                total_size = len(raw_bytes)
                for i in range(0, total_size, BUFFER_SIZE):
                    chunk = raw_bytes[i:i + BUFFER_SIZE]
                    sock.sendall(chunk)
            else:
                sock.sendall(raw_bytes)

            ack_data = b''
            while b'\n' not in ack_data:
                chunk = sock.recv(256)
                if not chunk:
                    break
                ack_data += chunk

            ack = ack_data.decode('utf-8').strip()

            elapsed = time.time() - start_time
            speed = (len(raw_bytes) / elapsed) if elapsed > 0 else 0

            if ack.startswith('OK'):
                safe_print(f"  [{thread_name}] Selesai: {label} | {elapsed:.3f}s | {format_size(int(speed))}/s")
                if results_list is not None:
                    results_list.append(True)
            else:
                err = ack.split('|')[1] if '|' in ack else ack
                safe_print(f"  [{thread_name}] Gagal: {label} | Server error: {err}")
                if results_list is not None:
                    results_list.append(False)

    except socket.timeout:
        elapsed = time.time() - start_time
        safe_print(f"  [{thread_name}] Gagal: {label} | Timeout setelah {elapsed:.1f}s")
        if results_list is not None:
            results_list.append(False)
    except ConnectionRefusedError:
        safe_print(f"  [{thread_name}] Gagal: {label} | Koneksi ditolak oleh {SERVER_HOST}:{SERVER_PORT}")
        if results_list is not None:
            results_list.append(False)
    except Exception as e:
        safe_print(f"  [{thread_name}] Error: {label} | {e}")
        if results_list is not None:
            results_list.append(False)

def minta_path_file(ekstensi_list: list) -> str:
    ext_str = " / ".join(ekstensi_list)
    while True:
        path = input(f"  Path file ({ext_str}): ").strip()
        if not path:
            continue
        if not os.path.isfile(path):
            print(f"  File tidak ada: '{path}'")
            continue
        ext = os.path.splitext(path)[1].lower().lstrip('.')
        if ext not in [e.lower() for e in ekstensi_list]:
            print(f"  Ekstensi .{ext} tidak sesuai.")
            continue
        return path

def minta_beberapa_file() -> list:
    print("  Masukkan path file fisik, pisahkan dengan koma (kosongkan jika tidak ada file).")
    raw = input("  File-file: ").strip()
    return [p.strip() for p in raw.split(',') if p.strip()]

def kirim_semua_paralel(teks_items: list, file_paths: list):
    # Mengumpulkan semua tugas ke dalam list sebelum dieksekusi
    tasks = []
    for i, (text, label) in enumerate(teks_items, start=1):
        tasks.append(('text', text, label, '', i))

    tid_offset = len(teks_items) + 1
    for j, path in enumerate(file_paths, start=0):
        if not os.path.isfile(path):
            continue
        filename = os.path.basename(path)
        with open(path, 'rb') as f:
            raw = f.read()
        tasks.append(('file', raw, f"File: {filename}", filename, tid_offset + j))

    if not tasks:
        print("  Tidak ada data untuk dikirim.")
        return

    print(f"\n  Mengirim {len(tasks)} item secara MULTI-THREAD ke {SERVER_HOST}...")
    start_all = time.time()
    threads = []
    results = []

    # MULTI-THREADING IN ACTION: Semua thread di-start serentak
    for (dtype, payload, label, fname, tid) in tasks:
        t = threading.Thread(target=send_data, args=(dtype, payload, label, fname, tid, results))
        threads.append(t)
        t.start()

    # Mencegah program lanjut sebelum semua thread selesai
    for t in threads:
        t.join()

    elapsed_total = time.time() - start_all
    ok = results.count(True)
    fail = results.count(False)
    print("=" * 55)
    print(f"  [SELESAI] Berhasil: {ok} | Gagal: {fail} | Waktu Paralel: {elapsed_total:.3f}s")

def tampilkan_menu():
    print("\n" + "=" * 55)
    print("  UNICAST CLIENT - LINTAS LAPTOP")
    print(f"  Tujuan  : {SERVER_HOST}:{SERVER_PORT}")
    print("=" * 55)
    print("  --- SINGLE-THREAD ---")
    print("  1. Kirim 1 - 5 kata")
    print("  2. Kirim 1 kalimat panjang")
    print("  3. Kirim 1 paragraf")
    print("  4. Kirim dokumen (txt/docx/pdf)")
    print("  5. Kirim gambar (JPG/PNG)")
    print("  6. Kirim suara (MP3)")
    print("  7. Kirim video (MP4)")
    print("  --- MULTI-THREAD ---")
    print("  8. Demo Multi-Thread (Kirim teks & file serentak)")
    print("  0. Keluar")
    print("-" * 55)

def main():
    global SERVER_HOST
    print("=" * 55)
    print("  PERSIAPAN CLIENT LINTAS LAPTOP")
    print("=" * 55)
    
    while not SERVER_HOST:
        SERVER_HOST = input("  Masukkan IP Address Laptop Server: ").strip()
        
    print(f"  [INFO] Siap mengirim data ke {SERVER_HOST}")

    while True:
        tampilkan_menu()
        pilihan = input("  Pilihan [0-8]: ").strip()

        if pilihan == '1':
            teks = input("  Ketik 1 hingga 5 kata (Enter = teks contoh): ").strip()
            if not teks:
                teks = "Halo Jaringan Komputer Unicast"
            
            jumlah_kata = len(teks.split())
            if jumlah_kata > 5:
                print("  [!] Otomatis memotong jadi 5 kata pertama.")
                teks = ' '.join(teks.split()[:5])
                jumlah_kata = 5
            
            t = threading.Thread(target=send_data, args=('text', teks, f"Teks Kata ({jumlah_kata} kata)", '', 1))
            t.start()
            t.join() # SINGLE THREAD: Menunggu sampai selesai

        elif pilihan == '2':
            teks = input("  Ketik 1 kalimat panjang (Enter = teks contoh): ").strip()
            if not teks:
                teks = ("Pengiriman satu kalimat panjang melalui TCP unicast ini dijamin "
                        "sampai utuh tanpa ada byte data yang hilang.")

            t = threading.Thread(target=send_data, args=('text', teks, "Teks Kalimat Panjang", '', 1))
            t.start()
            t.join() # SINGLE THREAD: Menunggu sampai selesai

        elif pilihan == '3':
            teks = input("  Ketik 1 paragraf (Enter = teks contoh): ").strip()
            if not teks:
                teks = (
                    "Ini adalah contoh sebuah paragraf lengkap. Paragraf ini terdiri dari beberapa "
                    "kalimat yang saling terhubung satu sama lain untuk menjelaskan sebuah ide pokok. "
                    "Dalam tugas pemrograman soket, mengirim paragraf sangat berguna untuk menguji "
                    "kapasitas buffer pada saat melakukan proses encode string menjadi kumpulan byte."
                )

            t = threading.Thread(target=send_data, args=('text', teks, "Teks Paragraf Utuh", '', 1))
            t.start()
            t.join() # SINGLE THREAD: Menunggu sampai selesai

        elif pilihan == '4':
            path = minta_path_file(['txt', 'docx', 'pdf'])
            filename = os.path.basename(path)
            with open(path, 'rb') as f:
                raw = f.read()
            t = threading.Thread(target=send_data, args=('file', raw, f"Dokumen ({filename})", filename, 1))
            t.start()
            t.join() # SINGLE THREAD

        elif pilihan == '5':
            path = minta_path_file(['jpg', 'jpeg', 'png'])
            filename = os.path.basename(path)
            with open(path, 'rb') as f:
                raw = f.read()
            t = threading.Thread(target=send_data, args=('file', raw, f"Gambar ({filename})", filename, 1))
            t.start()
            t.join() # SINGLE THREAD

        elif pilihan == '6':
            path = minta_path_file(['mp3'])
            filename = os.path.basename(path)
            with open(path, 'rb') as f:
                raw = f.read()
            t = threading.Thread(target=send_data, args=('file', raw, f"Audio ({filename})", filename, 1))
            t.start()
            t.join() # SINGLE THREAD

        elif pilihan == '7':
            path = minta_path_file(['mp4'])
            filename = os.path.basename(path)
            with open(path, 'rb') as f:
                raw = f.read()
            t = threading.Thread(target=send_data, args=('file', raw, f"Video ({filename})", filename, 1))
            t.start()
            t.join() # SINGLE THREAD

        elif pilihan == '8':
            paths = minta_beberapa_file()
            teks_items = [
                ("Teks Pertama Multi-Thread", "Kata Pendek"),
                ("Ini adalah kalimat panjang yang dikirim bersamaan dengan file lainnya dalam simulasi multi-thread.", "Kalimat Panjang"),
            ]
            kirim_semua_paralel(teks_items, paths)

        elif pilihan == '0':
            print("\n  Client dihentikan. Sampai jumpa!\n")
            break

        else:
            print("\n  Pilihan tidak valid.")

if __name__ == '__main__':
    main()