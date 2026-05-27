import socket
import os
import time

SERVER_HOST = '192.168.110.6'
SERVER_PORT = 5000
BUFFER_SIZE = 4096
TIMEOUT     = 30

def format_size(size_bytes: int) -> str:
    if size_bytes < 1024:
        return f"{size_bytes} B"
    elif size_bytes < 1024 ** 2:
        return f"{size_bytes / 1024:.2f} KB"
    elif size_bytes < 1024 ** 3:
        return f"{size_bytes / 1024 ** 2:.2f} MB"
    else:
        return f"{size_bytes / 1024 ** 3:.2f} GB"

def send_data(data_type: str, payload, label: str = "", filename: str = "") -> bool:
    # Kirim data ke server menggunakan satu koneksi TCP.
    if data_type == 'text':
        raw_bytes = payload.encode('utf-8')
    else:
        raw_bytes = payload

    # Buat header
    header_str = f"{data_type}|{len(raw_bytes)}|single|{label}|{filename}"
    header_bytes = header_str.ljust(1024).encode('utf-8')

    print(f"\n  Mengirim: {label}")
    print(f"  |  Tipe   : {data_type.upper()}")
    print(f"  |  Ukuran : {format_size(len(raw_bytes))}")
    if filename:
        print(f"  |  File   : {filename}")

    # Catat waktu mulai sebelum membuka koneksi
    start_time = time.time()

    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.settimeout(TIMEOUT)
            sock.connect((SERVER_HOST, SERVER_PORT))

            # Kirim header
            sock.sendall(header_bytes)

            # Kirim data / file
            if data_type == 'file':
                total_sent = 0
                total_size = len(raw_bytes)
                for i in range(0, total_size, BUFFER_SIZE):
                    chunk = raw_bytes[i:i + BUFFER_SIZE]
                    sock.sendall(chunk)
                    total_sent += len(chunk)
                print()
            else:
                sock.sendall(raw_bytes)

            # Tunggu ACK dari server
            ack_data = b''
            while b'\n' not in ack_data:
                chunk = sock.recv(256)
                if not chunk:
                    break
                ack_data += chunk

            ack = ack_data.decode('utf-8').strip()

            # Kalkulasi waktu dan kecepatan setelah mendapat respon
            elapsed = time.time() - start_time
            speed = (len(raw_bytes) / elapsed) if elapsed > 0 else 0

            if ack.startswith('OK'):
                print(f"  Berhasil! Server: {ack}")
                print(f"  |  Waktu  : {elapsed:.3f} detik")
                print(f"  |  Speed  : {format_size(int(speed))}/s")
                return True
            else:
                print(f"  Server merespons dengan error: {ack}")
                return False

    except socket.timeout:
        print(f"  Timeout: Server tidak merespons dalam {TIMEOUT} detik.")
        return False
    except ConnectionRefusedError:
        print(f"  Koneksi ditolak. Pastikan server berjalan di {SERVER_HOST}:{SERVER_PORT}")
        return False
    except Exception as e:
        print(f"  Error: {e}")
        return False

def send_text(text: str, label: str) -> bool:
    # Kirim data teks
    return send_data('text', text, label=label)

def send_file(filepath: str, label: str = "") -> bool:
    # Kirim file (dokumen, gambar, audio, video)
    if not os.path.isfile(filepath):
        print(f"\n  [ERROR] File tidak ditemukan: '{filepath}'")
        return False

    filename = os.path.basename(filepath)
    with open(filepath, 'rb') as f:
        raw_bytes = f.read()

    lbl = label if label else f"File: {filename}"
    return send_data('file', raw_bytes, label=lbl, filename=filename)

def tampilkan_menu():
    print("\n" + "=" * 55)
    print("  UNICAST - SINGLE THREAD")
    print(f"  Server  : {SERVER_HOST}:{SERVER_PORT}")
    print("=" * 55)
    print("  1. Kirim 1-5 kata")
    print("  2. Kirim 1 kalimat panjang")
    print("  3. Kirim 1 paragraf")
    print("  4. Kirim dokumen (txt / docx / pdf)")
    print("  5. Kirim gambar (JPG / PNG)")
    print("  6. Kirim suara (MP3)")
    print("  7. Kirim video (MP4)")
    print("  0. Keluar")
    print("-" * 55)

def minta_path_file(ekstensi_list: list) -> str:
    # Minta input path file dari user dengan validasi ekstensi
    ext_str = " / ".join(ekstensi_list)
    while True:
        path = input(f"  Masukkan path file ({ext_str}): ").strip()
        if not path:
            print("  Path tidak boleh kosong.")
            continue
        if not os.path.isfile(path):
            print(f"  File tidak ditemukan: '{path}'")
            continue
        ext = os.path.splitext(path)[1].lower().lstrip('.')
        if ext not in [e.lower() for e in ekstensi_list]:
            print(f"  Ekstensi .{ext} tidak sesuai. Harap kirim file {ext_str}.")
            continue
        return path

def main():
    while True:
        tampilkan_menu()
        pilihan = input("  Pilihan [0-7]: ").strip()

        if pilihan == '1':
            teks = input("  Masukkan 1-5 kata: ").strip()
            kata = teks.split()
            if len(kata) > 5:
                print("  Maksimal 5 kata. Diambil 5 kata pertama.")
                teks = ' '.join(kata[:5])
                kata = teks.split() # Memastikan perhitungan len(kata) di label akurat
            send_text(teks, label=f"1-5 Kata ({len(kata)} kata)")

        elif pilihan == '2':
            teks = input("  Masukkan kalimat: ").strip()
            send_text(teks, label="Kalimat Panjang")

        elif pilihan == '3':
            teks = input("  Masukkan paragraf: ").strip()
            send_text(teks, label="Paragraf")

        elif pilihan == '4':
            path = minta_path_file(['txt', 'docx', 'pdf'])
            send_file(path, label="Dokumen")

        elif pilihan == '5':
            path = minta_path_file(['jpg', 'jpeg', 'png'])
            send_file(path, label="Gambar")

        elif pilihan == '6':
            path = minta_path_file(['mp3'])
            send_file(path, label="Audio MP3")

        elif pilihan == '7':
            path = minta_path_file(['mp4'])
            send_file(path, label="Video MP4")

        elif pilihan == '0':
            print("\n  Client dihentikan. Sampai jumpa!\n")
            break

        else:
            print("\n  Pilihan tidak valid. Masukkan angka 0-7.")

if __name__ == '__main__':
    main()