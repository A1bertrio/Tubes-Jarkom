# Usage:
# Node B: python server.py --name B --port 5001
# Node C: python server.py --name C --port 5002

import socket
import os
import threading
import time
import argparse

DEFAULT_HOST = '192.168.110.6'
DEFAULT_PORT = 5001 
DEFAULT_NAME = 'B'
BUFFER_SIZE  = 4096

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

def handle_client(conn: socket.socket, addr: tuple, save_dir: str, node_name: str):
    # Handler setiap koneksi masuk dalam thread terpisah
    thread_name = threading.current_thread().name
    print(f"\n [Node {node_name}][{thread_name}] Koneksi dari {addr[0]}:{addr[1]}")
    start_time = time.time()

    try:
        # Terima header
        raw_header = receive_all(conn, 1024)
        if not raw_header:
            print(f" [Node {node_name}] Header kosong, abaikan.")
            return

        header_str = raw_header.decode('utf-8').strip()
        
        # Format Client: type | size | label | multicast_id | filename
        parts = header_str.split('|')
        
        if len(parts) < 4:
            raise ValueError("Format header tidak valid")

        data_type    = parts[0]
        data_size    = int(parts[1])
        label        = parts[2]
        multicast_id = parts[3]
        filename     = parts[4] if len(parts) > 4 else 'unknown_file'

        print(f"  |  Multicast ID : {multicast_id}")
        print(f"  |  Tipe         : {data_type.upper()}")
        print(f"  |  Label        : {label}")
        print(f"  |  Ukuran       : {format_size(data_size)}")

        # Proses data
        if data_type == 'text':
            raw_data = receive_all(conn, data_size)
            text     = raw_data.decode('utf-8')
            elapsed  = time.time() - start_time
            preview  = text if len(text) <= 80 else text[:77] + "..."
            print(f"  |  Konten       : \"{preview}\"")
            print(f" [Node {node_name}] [OK] Teks diterima dalam {elapsed:.3f} detik")

        elif data_type == 'file':
            os.makedirs(save_dir, exist_ok=True)

            save_path = os.path.join(save_dir, filename)
            # Hindari overwrite menggunakan time stamp
            if os.path.exists(save_path):
                name, ext = os.path.splitext(filename)
                save_path = os.path.join(save_dir, f"{name}_{int(time.time())}{ext}")

            received_bytes = 0
            with open(save_path, 'wb') as f:
                while received_bytes < data_size:
                    chunk = conn.recv(min(BUFFER_SIZE, data_size - received_bytes))
                    if not chunk:
                        raise ConnectionError("Transfer terhenti di tengah jalan.")
                    f.write(chunk)
                    received_bytes += len(chunk)

            elapsed = time.time() - start_time
            speed   = (data_size / elapsed) if elapsed > 0 else 0
            print(f"\n  |  Disimpan ke  : {save_path}")
            print(f" [Node {node_name}] [OK] File diterima {elapsed:.3f}s "
                  f"({format_size(int(speed))}/s)")
        else:
            print(f" [Node {node_name}] [ERROR] Tipe tidak dikenal: '{data_type}'")
            return

        # Kirim ACK
        ack_msg = f"OK | Node {node_name} berhasil menerima data\n"
        conn.sendall(ack_msg.encode('utf-8'))

    except ValueError as e:
        print(f" [ERROR] Header tidak valid: {e}")
        try:
            conn.sendall(f"ERROR | Format header salah\n".encode('utf-8'))
        except Exception:
            pass
    except ConnectionError as e:
        print(f" [ERROR] Koneksi: {e}")
    except Exception as e:
        print(f" [ERROR] Tidak terduga: {e}")
    finally:
        conn.close()

def start_server(host: str, port: int, node_name: str):
    save_dir  = f"received_node{node_name}"
    os.makedirs(save_dir, exist_ok=True)

    print("=" * 60)
    print(f"  MULTICAST SERVER — Node {node_name}")
    print("=" * 60)
    print(f"  Host         : {host}")
    print(f"  Port         : {port}")
    print(f"  Simpan ke    : ./{save_dir}/")
    print(f"  Buffer       : {format_size(BUFFER_SIZE)}")
    print("=" * 60)
    print(f"  Node {node_name} siap menerima multicast...")
    print("  (Tekan Ctrl+C untuk berhenti)\n")

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as srv:
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((host, port))
        srv.listen(20)

        conn_count = 0
        while True:
            try:
                conn, addr = srv.accept()
                conn_count += 1
                t = threading.Thread(
                    target=handle_client,
                    args=(conn, addr, save_dir, node_name),
                    name=f"Conn-{conn_count:03d}",
                    daemon=True
                )
                t.start()
            except KeyboardInterrupt:
                print(f"\n\n[Node {node_name}] Server dihentikan.")
                break

if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Multicast Server Node')
    parser.add_argument('--name', type=str,  default=DEFAULT_NAME,
                        help='Nama node, contoh: B atau C')
    parser.add_argument('--port', type=int,  default=DEFAULT_PORT,
                        help='Port server (default: 5001)')
    parser.add_argument('--host', type=str,  default=DEFAULT_HOST,
                        help='Host bind (default: 192.168.110.6)')
    args = parser.parse_args()

    start_server(args.host, args.port, args.name)