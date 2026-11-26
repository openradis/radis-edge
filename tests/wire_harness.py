"""Local raw-origin fixture for asynchronous edge regressions; no external traffic."""
import socket, threading, subprocess, time, signal, json, http.client, contextlib
from pathlib import Path
import os
ROOT = Path(os.environ['RADIS_PROBE_LOG_DIR'])
BIN = os.environ['RADIS_EDGE_BIN']

def freeport():
    with socket.socket() as s:
        s.bind(('127.0.0.1', 0))
        return s.getsockname()[1]

def response(body=b'hello', headers=b'', chunked=False):
    framing = b'Transfer-Encoding: chunked\r\n' if chunked else f'Content-Length: {len(body)}\r\n'.encode()
    data = f'{len(body):x}\r\n'.encode() + body + b'\r\n0\r\n\r\n' if chunked else body
    return b'HTTP/1.1 200 OK\r\nConnection: close\r\n' + framing + headers + b'\r\n' + data

class Origin:

    def __init__(self, handler):
        self.s = socket.socket()
        self.s.bind(('127.0.0.1', 0))
        self.s.listen()
        self.port = self.s.getsockname()[1]
        self.requests = []
        self.handler = handler
        self.closed = False
        threading.Thread(target=self.loop, daemon=True).start()

    def loop(self):
        while not self.closed:
            try:
                c, _ = self.s.accept()
            except OSError:
                return
            threading.Thread(target=self.handle, args=(c,), daemon=True).start()

    def handle(self, c):
        with c:
            c.settimeout(5)
            data = b''
            try:
                while b'\r\n\r\n' not in data:
                    b = c.recv(1)
                    if not b:
                        return
                    data += b
                self.requests.append(data.decode('latin1'))
                n = len(self.requests)
                c.sendall(self.handler(data, n))
            except (OSError, TimeoutError):
                pass

    def close(self):
        self.closed = True
        self.s.close()

@contextlib.contextmanager
def edge(origin, extra=()):
    port = freeport()
    log = open(ROOT / 'parent-edge.log', 'ab')
    p = subprocess.Popen([BIN, '--listen', f'127.0.0.1:{port}', '--origin', f'127.0.0.1:{origin.port}', '--auth-token', 'audit-local-token', '--invalidate-origin', 'http://example.test', *extra], stdout=log, stderr=log, env={**os.environ, 'RUST_LOG': 'radis_edge=debug'})
    try:
        for _ in range(200):
            if p.poll() is not None:
                raise RuntimeError('edge startup failed')
            try:
                with socket.create_connection(('127.0.0.1', port), 0.2):
                    break
            except OSError:
                time.sleep(0.025)
        else:
            raise RuntimeError('edge readiness timeout')
        yield port
    finally:
        p.send_signal(signal.SIGINT)
        try:
            p.wait(5)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait()
        log.close()
        origin.close()

def raw(port, payload):
    with socket.create_connection(('127.0.0.1', port), 2) as s:
        s.settimeout(5)
        s.sendall(payload)
        data = b''
        try:
            while True:
                b = s.recv(65536)
                if not b:
                    break
                data += b
        except (TimeoutError, ConnectionResetError):
            pass
        return data.decode('latin1')

def req(port, path='/r', method='GET', headers={}):
    c = http.client.HTTPConnection('127.0.0.1', port, timeout=5)
    try:
        c.request(method, path, headers={'Host': 'example.test', 'Connection': 'close', **headers})
        r = c.getresponse()
        return {'status': r.status, 'headers': dict(r.getheaders()), 'body': r.read().decode('latin1')}
    finally:
        c.close()
