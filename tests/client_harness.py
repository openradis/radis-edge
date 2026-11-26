"""Healthy replacement, slow reader and reset fixtures; all sockets are local."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import socket, struct, threading, subprocess, signal, http.client, time, json, concurrent.futures, hashlib
import os
root = Path(os.environ['RADIS_PROBE_LOG_DIR'])
binary = Path(os.environ['RADIS_EDGE_BIN'])
BIG = b'N' * (8 * 1024 * 1024)

def freeport():
    with socket.socket() as s:
        s.bind(('127.0.0.1', 0))
        return s.getsockname()[1]

def request(port, path='/x'):
    c = http.client.HTTPConnection('127.0.0.1', port, timeout=8)
    try:
        c.request('GET', path, headers={'Host': 'example.test'})
        r = c.getresponse()
        b = r.read()
        return {'status': r.status, 'length': len(b), 'old': b == b'OLD', 'new': b == BIG, 'cache_status': r.getheader('cache-status')}
    except Exception as e:
        return {'error': repr(e)}
    finally:
        c.close()

class Origin(ThreadingHTTPServer):
    daemon_threads = True

class Test:

    def __init__(self, mode, collapse=1000):
        self.mode = mode
        self.count = 0
        self.lock = threading.Lock()
        self.gate = threading.Event()
        self.started = threading.Event()
        self.observed = []
        self.resets = 0
        outer = self

        class Handler(BaseHTTPRequestHandler):

            def log_message(self, *a):
                pass

            def do_GET(self):
                with outer.lock:
                    outer.count += 1
                    n = outer.count
                if n > 1:
                    outer.started.set()
                    outer.gate.wait(5)
                status = 503 if n > 1 and mode == 'error' else 200
                body = b'OLD' if n == 1 else b'FAIL' if status == 503 else BIG
                outer.observed.append({'request': n, 'status': status, 'bytes': len(body)})
                try:
                    self.send_response(status)
                    self.send_header('Content-Length', str(len(body)))
                    self.send_header('Cache-Control', 'public, max-age=0, stale-if-error=300' if n == 1 else 'public, max-age=300')
                    self.send_header('ETag', '"old"' if n == 1 else '"new"')
                    self.end_headers()
                    self.wfile.write(body)
                except (BrokenPipeError, ConnectionResetError):
                    pass
        self.origin = Origin(('127.0.0.1', 0), Handler)
        threading.Thread(target=self.origin.serve_forever, daemon=True).start()
        self.port = freeport()
        self.log = (root / f'edge-client-{mode}.log').open('w')
        cmd = [str(binary), '--listen', f'127.0.0.1:{self.port}', '--origin', f'127.0.0.1:{self.origin.server_port}', '--collapse-wait-ms', str(collapse), '--origin-io-timeout-ms', '5000', '--threads', '4', '--origin-max-inflight', '1', '--origin-max-queued', '100', '--origin-queue-wait-ms', '700']
        self.proc = subprocess.Popen(cmd, stdout=self.log, stderr=self.log)
        for i in range(150):
            try:
                c = socket.create_connection(('127.0.0.1', self.port), timeout=0.1)
                c.close()
                break
            except OSError:
                time.sleep(0.02)
        warm = request(self.port)
        assert warm.get('old'), warm

    def raw(self, reset=False):
        s = socket.socket()
        s.settimeout(6)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        s.connect(('127.0.0.1', self.port))
        s.sendall(b'GET /x HTTP/1.1\r\nHost: example.test\r\nConnection: close\r\n\r\n')
        data = b''
        try:
            while not data.endswith(b'\r\n\r\n'):
                x = s.recv(1)
                if not x:
                    break
                data += x
            if reset:
                s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack('ii', 1, 0))
                s.close()
                with self.lock:
                    self.resets += 1
                return {'header': data.decode('latin1')}
            return (s, data)
        except Exception:
            s.close()
            raise

    def close(self):
        self.gate.set()
        self.proc.send_signal(signal.SIGINT)
        try:
            self.proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait()
        self.origin.shutdown()
        self.origin.server_close()
        self.log.close()
