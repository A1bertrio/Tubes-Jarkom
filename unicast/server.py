import socket
import os
import threading
import time

HOST        = '0.0.0.0'
PORT        = 5000
BUFFER_SIZE = 4096
SAVE_DIR    = 'received'

def format_size(size_bytes: int) -> str:
    if size_bytes < 1024:
        return f"{size_bytes} B"
    elif size_bytes < 1024 ** 2:
        return f"{size_bytes / 1024:.2f} KB"
    elif size_bytes < 1024 ** 3:
        return f"{size_bytes / 1024 ** 2:.2f} MB"
    else:
        return f"{size_bytes / 1024 ** 3:.2f} GB"

def receive_all(conn: socket.socket, size: int) -> bytes:
    data = b''
    while len(data) < size:
        chunk = conn.recv(min(BUFFER_SIZE, size - len(data)))
        if not chunk:
            raise ConnectionError("Koneksi terputus sebelum data selesai diterima.")
        data += chunk
    return data

def handle_client(conn: socket.socket, addr: tuple, conn_name: str):
    print(f"\n[{conn_name}] Koneksi masuk dari IP Laptop Client: {addr[0]}:{addr[1]}")
    
    start_time = time.time()

    try:
        raw_header = receive_all(conn, 1024)
        if not raw_header:
            print(f"[{conn_name}] Header kosong, koneksi ditutup.")
            return

        header_str = raw_header.decode('utf-8').strip()
        
        parts = header_str.split('|')
        
        if len(parts) < 4:
            raise ValueError("Format header tidak valid")

        data_type   = parts[0]
        data_size   = int(parts[1])
        send_mode   = parts[2]
        label       = parts[3]
        filename    = parts[4] if len(parts) > 4 else 'unknown_file'

        print(f"  |  Tipe     : {data_type.upper()}")
        print(f"  |  Label    : {label}")
        print(f"  |  Ukuran   : {format_size(data_size)}")

        if data_type == 'text':
            raw_data = receive_all(conn, data_size)
            text     = raw_data.decode('utf-8')
            elapsed  = time.time() - start_time
            preview  = text if len(text) <= 80 else text[:77] + "..."
            
            print(f"  |  Konten   : \"{preview}\"")
            print(f"  Teks berhasil diterima dalam {elapsed:.3f} detik")

        elif data_type == 'file':
            os.makedirs(SAVE_DIR, exist_ok=True)
            save_path = os.path.join(SAVE_DIR, filename)
            
            # Hindari overwrite menggunakan time stamp
            if os.path.exists(save_path):
                name, ext = os.path.splitext(filename)
                save_path = os.path.join(SAVE_DIR, f"{name}_{int(time.time())}{ext}")

            received_bytes = 0
            with open(save_path, 'wb') as f:
                while received_bytes < data_size:
                    chunk = conn.recv(min(BUFFER_SIZE, data_size - received_bytes))
                    if not chunk:
                        raise ConnectionError("Transfer file terhenti di tengah jalan.")
                    f.write(chunk)
                    received_bytes += len(chunk)

            elapsed = time.time() - start_time
            speed   = (data_size / elapsed) if elapsed > 0 else 0
            
            print(f"\n  |  Disimpan : {save_path}")
            print(f" File berhasil diterima sepenuhnya dalam {elapsed:.3f}s ({format_size(int(speed))}/s)")

        else:
            print(f" Tipe data tidak dikenal: '{data_type}'")
            return

        # Kirim ACK kembali ke client
        ack_msg = f"OK|Data berhasil diterima oleh Server\n"
        conn.sendall(ack_msg.encode('utf-8'))

    except ValueError as e:
        print(f" [ERROR] Parsing Header: {e}")
        try:
            conn.sendall(b"ERROR|Format header salah\n")
        except Exception:
            pass
    except ConnectionError as e:
        print(f" [ERROR] Koneksi: {e}")
    except Exception as e:
        print(f" [ERROR] Tidak terduga: {e}")
    finally:
        conn.close()

def start_server():
    os.makedirs(SAVE_DIR, exist_ok=True)

    print("=" * 60)
    print("  PERSIAPAN UNICAST SERVER - LINTAS LAPTOP")
    print("=" * 60)
    print("  Pilih Mode Operasi Server:")
    print("  1. Mode Single-Thread (Hanya melayani 1 pengirim/antrean)")
    print("  2. Mode Multi-Thread  (Melayani banyak pengirim serentak)")
    print("-" * 60)

    # Meminta input mode sebelum server menyala
    while True:
        pilihan_mode = input("  Masukkan pilihan [1/2]: ").strip()
        if pilihan_mode in ['1', '2']:
            is_multithread = (pilihan_mode == '2')
            nama_mode = "MULTI-THREAD" if is_multithread else "SINGLE-THREAD"
            break
        print("  [!] Pilihan tidak valid.")

    print("\n" + "=" * 60)
    print(f"  UNICAST SERVER BERJALAN - MODE: {nama_mode}")
    print("=" * 60)
    print(f"  Host (Listen) : {HOST} (Menerima dari semua IP)")
    print(f"  Port          : {PORT}")
    print(f"  Simpan ke     : ./{SAVE_DIR}/")
    print("=" * 60)
    
    # Menampilkan IP lokal laptop ini untuk disalin ke laptop Client
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(('8.8.8.8', 80))
        ip_lokal = s.getsockname()[0]
    except Exception:
        ip_lokal = '127.0.0.1'
    finally:
        s.close()
        
    print(f"  [INFO] Beritahu Client untuk menggunakan IP Server: {ip_lokal}")
    print("  Menunggu koneksi dari laptop client...")
    print("  (Tekan Ctrl+C untuk berhenti)\n")

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server_sock:
        server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server_sock.bind((HOST, PORT))
        server_sock.listen(20)

        conn_count = 0
        while True:
            try:
                # Server menunggu klien terhubung
                conn, addr = server_sock.accept()
                conn_count += 1
                conn_name = f"Conn-{conn_count:03d}"
                
                # --- LOGIKA PEMISAH MODE ---
                if is_multithread:
                    # MULTI-THREAD: Buat pekerja baru, main program bebas menerima klien lain
                    t = threading.Thread(
                        target=handle_client,
                        args=(conn, addr, conn_name),
                        daemon=True
                    )
                    t.start()
                else:
                    # SINGLE-THREAD: Kerjakan langsung di antrean utama
                    # Ini akan mengunci program (blocking) sampai file selesai didownload
                    handle_client(conn, addr, conn_name)
                    
            except KeyboardInterrupt:
                print("\n\nServer dihentikan.")
                break

if __name__ == '__main__':
    start_server()