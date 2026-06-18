# Receiver:
# Node B: python server.py --name B --port 6001
# Node C: python server.py --name C --port 6002
# Node D: python server.py --name D --port 6003

import socket
import os
import threading
import time 
import argparse

DEFAULT_HOST = '0.0.0.0'
DEFAULT_PORT = 6001
DEFAULT_NAME = 'B'
BUFFER_SIZE  = 4096


def format_size(size_bytes: int) -> str:
    # Fungsi pembantu untuk mengubah ukuran byte mentah menjadi format yang mudah dibaca (B/KB/MB/GB)
    if size_bytes < 1024:
        return f"{size_bytes} B"
    elif size_bytes < 1024 ** 2:
        return f"{size_bytes / 1024:.2f} KB"
    elif size_bytes < 1024 ** 3:
        return f"{size_bytes / 1024 ** 2:.2f} MB"
    else:
        return f"{size_bytes / 1024 ** 3:.2f} GB"


def receive_all(conn: socket.socket, size: int) -> bytes:
    # Fungsi khusus untuk memastikan data yang ditarik dari soket benar-benar utuh sesuai `size`
    data = b''
    while len(data) < size:
        # Tarik data dari soket, ambil sebesar sisa byte yang kurang, dengan batas maksimal BUFFER_SIZE
        chunk = conn.recv(min(BUFFER_SIZE, size - len(data)))
        if not chunk:
            raise ConnectionError("Koneksi terputus sebelum data selesai diterima.")
        data += chunk
    return data


def handle_client(conn: socket.socket, addr: tuple, save_dir: str, node_name: str):
    # Fungsi pekerja yang dieksekusi di dalam thread terpisah untuk setiap koneksi klien yang masuk
    thread_name = threading.current_thread().name
    print(f"\n  ┌─ [Node {node_name}][{thread_name}] Koneksi lintas laptop dari {addr[0]}:{addr[1]}")
    start_time = time.time()

    try:
        # Terima header metadata terlebih dahulu
        raw_header = receive_all(conn, 1024)
        if not raw_header:
            print(f"  [Node {node_name}] Header kosong, abaikan.")
            return

        header_str = raw_header.decode('utf-8').strip()
        
        parts = header_str.split('|')
        
        if len(parts) < 5:
            raise ValueError("Format header tidak valid")

        data_type    = parts[0]
        data_size    = int(parts[1])
        label        = parts[2]
        broadcast_id = parts[3]
        sender       = parts[4]
        
        # Ekstensi seperti .mp3 atau .mp4 otomatis terbaca di sini
        filename     = parts[5] if len(parts) > 5 else 'unknown_file' 

        # Cetak isi header ke terminal server
        print(f"  |  Broadcast ID : {broadcast_id}")
        print(f"  |  Pengirim     : Node {sender}")
        print(f"  |  Tipe         : {data_type.upper()}")
        print(f"  |  Label        : {label}")
        print(f"  |  Ukuran       : {format_size(data_size)}")

        # Proses berdasarkan tipe data
        if data_type == 'text':                         
            # BLOK TEKS: Menangani otomatis 1-5 kata, kalimat, maupun paragraf berdasarkan data_size
            raw_data = receive_all(conn, data_size)     
            text     = raw_data.decode('utf-8')         
            elapsed  = time.time() - start_time         
            preview  = text if len(text) <= 80 else text[:77] + "..." 
            
            print(f"  |  Konten       : \"{preview}\"")
            print(f"  [Node {node_name}] [OK] Teks diterima dalam {elapsed:.3f} detik")

        elif data_type == 'file':                       
            # BLOK FILE: Menangani otomatis ekstensi txt, docx, pdf, jpg, mp3, mp4
            os.makedirs(save_dir, exist_ok=True)        

            # Hindari overwrite menggunakan timestamp
            save_path = os.path.join(save_dir, filename) 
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
            print(f"  |  Disimpan ke  : {save_path}")
            print(f"  [Node {node_name}] [OK] File diterima {elapsed:.3f}s "
                  f"({format_size(int(speed))}/s)")

        else:                                           
            print(f"  [Node {node_name}] [ERROR] Tipe tidak dikenal: '{data_type}'")
            return

        # Kirim balasan tanda terima (ACK) menggunakan plain text ke pengirim
        ack_msg = f"OK | Node {node_name} berhasil menerima broadcast\n"
        conn.sendall(ack_msg.encode('utf-8'))           

    # Tangkap error jika format string header kacau/tidak sesuai ekspektasi
    except ValueError as e:
        print(f"  [ERROR] Header tidak valid: {e}")
        try:
            conn.sendall(f"ERROR | Format header salah\n".encode('utf-8')) 
        except Exception:
            pass                                        
            
    # Tangkap error terkait jaringan
    except ConnectionError as e:
        print(f"  [ERROR] Koneksi: {e}")
        
    # Tangkap error tak terduga lainnya
    except Exception as e:
        print(f"  [ERROR] Tidak terduga: {e}")
        
    finally:
        conn.close()                                    


def start_server(host: str, port: int, node_name: str):
    # Fungsi utama yang bertugas menghidupkan dan menjaga server tetap berjalan
    save_dir = f"received_node{node_name}"              
    os.makedirs(save_dir, exist_ok=True) 

    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(('8.8.8.8', 80))
        ip_lokal = s.getsockname()[0]
    except Exception:
        ip_lokal = '127.0.0.1'
    finally:
        s.close()               

    # Cetak banner dan konfigurasi server ke layar terminal
    print("=" * 62)
    print(f"  BROADCAST SERVER - Node {node_name}")
    print("=" * 62)
    print(f"  Host         : {host}")
    print(f"  Port         : {port}")
    print(f"  Simpan ke    : ./{save_dir}/")
    print(f"  Buffer       : {format_size(BUFFER_SIZE)}")
    print("=" * 62)
    print(f"  Node {node_name} siap menerima broadcast dari pengirim...")
    print("  (Tekan Ctrl+C untuk berhenti)\n")

    # Inisialisasi soket TCP IPv4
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
    parser = argparse.ArgumentParser(description='Broadcast Server Node')
    
    parser.add_argument('--name', type=str, default=DEFAULT_NAME,
                        help='Nama node, contoh: B / C / D')
                        
    parser.add_argument('--port', type=int, default=DEFAULT_PORT,
                        help='Port server (default: 6001)')
                        
    parser.add_argument('--host', type=str, default=DEFAULT_HOST,
                        help='Host bind (default: 0.0.0.0)')
                        
    args = parser.parse_args()  

    start_server(args.host, args.port, args.name)