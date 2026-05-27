# Cara Run Program
---

## A. Unicast
1. Buka **Terminal 1** → jalankan `server.py`
2. Buka **Terminal 2** → jalankan `singleThread.py` atau `multiThreadi.py`

## B. Multicast
1. Buka **Terminal 1** → jalankan `python server.py --name B --port 5001`
2. Buka **Terminal 2** → jalankan `python server.py --name C --port 5002`
3. Buka **Terminal 3** → jalankan `python client.py`

## C. Broadcast
1. Buka **Terminal 1** → jalankan `python server.py --name B --port 6001`
2. Buka **Terminal 2** → jalankan `python server.py --name C --port 6002`
3. Buka **Terminal 3** → jalankan `python server.py --name D --port 6003`
4. Buka **Terminal 4** → jalankan `python client_broadcast.py`
