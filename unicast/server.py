import socket
import os
import threading
import time

HOST        = '192.168.110.6'
PORT        = 5000
BUFFER_SIZE = 4096
SAVE_DIR    = 'received'

def format_size(size_bytes: int) -> str:
    # Format ukuran bytes ke satuan yang mudah dibaca
    if size_bytes < 1024:
        return f"{size_bytes} B"
    elif size_bytes < 1024 ** 2:
        return f"{size_bytes / 1024:.2f} KB"
    elif size_bytes < 1024 ** 3:
        return f"{size_bytes / 1024 ** 2:.2f} MB"
    else:
        return f"{size_bytes / 1024 ** 3:.2f} GB"

def receive_all(conn: socket.socket, size: int) -> bytes:
    # Terima data sejumlah `size` bytes secara lengkap
    data = b''
    while len(data) < size:
        chunk = conn.recv(min(BUFFER_SIZE, size - len(data)))
        if not chunk:
            raise ConnectionError("Koneksi terputus sebelum data selesai diterima.")
        data += chunk
    return data

def handle_client(conn: socket.socket, addr: tuple):
    # Handler untuk setiap koneksi masuk.
    # Dipanggil di thread terpisah untuk setiap client.
    thread_name = threading.current_thread().name
    print(f"\n[{thread_name}] Koneksi diterima dari {addr[0]}:{addr[1]}")
    
    # Memulai pencatatan waktu
    start_time = time.time()

    try:
        # Terima header 1024 byte
        raw_header = receive_all(conn, 1024)
        if not raw_header:
            print(f"[{thread_name}] Header kosong, koneksi ditutup.")
            return

        header_str = raw_header.decode('utf-8').strip()
        
        # Format Client: data_type | size | mode | label | filename
        parts = header_str.split('|')
        
        if len(parts) < 4:
            raise ValueError("Format header tidak valid")

        data_type   = parts[0]
        data_size   = int(parts[1])
        send_mode   = parts[2]
        label       = parts[3]
        filename    = parts[4] if len(parts) > 4 else 'unknown_file'

        print(f"  |  Tipe     : {data_type.upper()}")
        print(f"  |  Mode     : {send_mode.upper()}THREAD")
        print(f"  |  Label    : {label}")
        print(f"  |  Ukuran   : {format_size(data_size)}")

        # Proses berdasarkan tipe
        if data_type == 'text':
            raw_data = receive_all(conn, data_size)
            text     = raw_data.decode('utf-8')
            
            # Kalkulasi waktu
            elapsed  = time.time() - start_time
            preview  = text if len(text) <= 80 else text[:77] + "..."
            
            print(f"  |  Konten   : \"{preview}\"")
            print(f"  Teks berhasil diterima dalam {elapsed:.3f} detik")

        elif data_type == 'file':
            os.makedirs(SAVE_DIR, exist_ok=True)

            # Hindari overwrite menggunakan time stamp
            save_path = os.path.join(SAVE_DIR, filename)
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

            # Kalkulasi waktu dan kecepatan
            elapsed = time.time() - start_time
            speed   = (data_size / elapsed) if elapsed > 0 else 0
            
            print(f"\n  |  Disimpan : {save_path}")
            print(f" File berhasil diterima sepenuhnya dalam {elapsed:.3f}s ({format_size(int(speed))}/s)")

        else:
            print(f" Tipe data tidak dikenal: '{data_type}'")
            return

        # Kirim ACK ke client
        conn.sendall(b"OK Data berhasil diterima\n")

    except ValueError as e:
        print(f" [ERROR] Parsing Header: {e}")
        try:
            conn.sendall(b"ERROR Format header salah\n")
        except Exception:
            pass

    except ConnectionError as e:
        print(f" [ERROR] Koneksi: {e}")

    except Exception as e:
        print(f" [ERROR] Tidak terduga: {e}")

    finally:
        conn.close()

def start_server():
    # Jalankan server TCP dan dengarkan koneksi masuk
    os.makedirs(SAVE_DIR, exist_ok=True)

    print("=" * 60)
    print("  UNICAST SERVER - Socket Programming")
    print("=" * 60)
    print(f"  Host       : {HOST}")
    print(f"  Port       : {PORT}")
    print(f"  Buffer     : {format_size(BUFFER_SIZE)}")
    print(f"  Simpan ke  : ./{SAVE_DIR}/")
    print("=" * 60)
    print("  Menunggu koneksi dari client...")
    print("  (Tekan Ctrl+C untuk berhenti)\n")

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server_sock:
        server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server_sock.bind((HOST, PORT))
        server_sock.listen(20)  # Antrian koneksi hingga 20

        conn_count = 0
        while True:
            try:
                conn, addr = server_sock.accept()
                conn_count += 1
                t = threading.Thread(
                    target=handle_client,
                    args=(conn, addr),
                    name=f"Conn-{conn_count:03d}",
                    daemon=True
                )
                t.start()
            except KeyboardInterrupt:
                print("\n\nServer dihentikan.")
                break

if __name__ == '__main__':
    start_server()