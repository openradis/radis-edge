"""Exercise DEPLOYMENT.md's HAProxy recipe with the existing demo origin."""
import argparse
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import shutil
import socket
import ssl
import subprocess
import time

SOURCE = Path(__file__).resolve().parent
OUT = None
PROXY = None
TOKEN = 'disposable-loopback-deployment-token'
INVALIDATE = '/.well-known/radis/invalidate'

def free_port():
    with socket.socket() as s:
        s.bind(('127.0.0.1', 0))
        return s.getsockname()[1]

def request(port, path, *, tls=False, host='a.example', method='GET', body=None, headers=None):
    fields = {'Host': host, **(headers or {})}
    if tls:
        conn = http.client.HTTPSConnection('127.0.0.1', port, timeout=5,
            context=ssl.create_default_context(cafile=str(OUT / 'cert.pem')))
    else:
        conn = http.client.HTTPConnection('127.0.0.1', port, timeout=5)
    try:
        conn.request(method, path, body=body, headers=fields)
        response = conn.getresponse()
        return response.status, dict(response.getheaders()), response.read()
    finally:
        conn.close()

def ready(port, proc):
    end = time.monotonic() + 10
    while time.monotonic() < end:
        assert proc.poll() is None, 'process exited before readiness'
        try:
            with socket.create_connection(('127.0.0.1', port), timeout=.1):
                return
        except OSError:
            time.sleep(.03)
    raise AssertionError('listener did not start')

def raw_tls(port, data):
    ctx = ssl.create_default_context(cafile=str(OUT / 'cert.pem'))
    with socket.create_connection(('127.0.0.1', port), timeout=5) as raw:
        with ctx.wrap_socket(raw, server_hostname='127.0.0.1') as stream:
            stream.settimeout(15)
            stream.sendall(data)
            result = b''
            while b'\r\n' not in result:
                part = stream.recv(4096)
                if not part:
                    break
                result += part
    line = result.split(b'\r\n')[0]
    assert line.startswith(b'HTTP/'), line
    return int(line.split()[1])

def run_case(edge_bin, origin_bin, scheme):
    name = 'matching-https' if scheme == 'https' else 'mismatched-http'
    ports = set()
    while len(ports) < 3:
        ports.add(free_port())
    origin_port, edge_port, tls_port = sorted(ports)
    commands = []
    procs, logs = [], []
    def start(cmd, filename, env=None):
        log = (OUT / filename).open('wb')
        logs.append(log)
        commands.append(cmd)
        p = subprocess.Popen(cmd, stdout=log, stderr=log, env=env)
        procs.append(p)
        return p
    try:
        origin = start([str(origin_bin), '--listen', f'127.0.0.1:{origin_port}', '--delay-ms', '0'], name+'-origin.log')
        ready(origin_port, origin)
        edge = start([str(edge_bin), '--listen', f'127.0.0.1:{edge_port}', '--origin', f'127.0.0.1:{origin_port}',
            '--external-scheme', scheme, '--invalidate-origin', 'https://a.example',
            '--invalidate-origin', 'https://b.example:8443'], name+'-edge.log',
            env={**os.environ, 'RADIS_EDGE_AUTH_TOKEN': TOKEN})
        ready(edge_port, edge)
        doc = (SOURCE / 'DEPLOYMENT.md').read_text()
        recipe = re.search(r'```haproxy\n(.*?)\n```', doc, re.S).group(1)
        config = recipe.replace('bind :443 ssl crt /etc/ssl/example.pem',
            f'bind 127.0.0.1:{tls_port} ssl crt {OUT / "localhost.pem"}')
        config = config.replace('server edge1 127.0.0.1:8080', f'server edge1 127.0.0.1:{edge_port}')
        cfg = OUT / (name+'.cfg')
        cfg.write_text(config+'\n')
        syntax = subprocess.run([str(PROXY), '-c', '-f', str(cfg)], text=True, capture_output=True)
        (OUT / (name+'-syntax.log')).write_text(syntax.stdout+syntax.stderr)
        assert syntax.returncode == 0, syntax.stderr
        proxy = start([str(PROXY), '-db', '-f', str(cfg)], name+'-proxy.log')
        ready(tls_port, proxy)
        checks = {}
        if Path('/proc').is_dir():
            assert TOKEN.encode() not in Path(f'/proc/{edge.pid}/cmdline').read_bytes()
            checks['credential_absent_from_process_arguments'] = True
        def get(host='a.example', headers=None):
            status, fields, body = request(tls_port, '/article/7', tls=True, host=host, headers=headers)
            assert status == 200, (status, body)
            return body
        def hits():
            return json.loads(request(origin_port, '/counters')[2])['requests_by_path'].get('/article/7', 0)
        def invalidate(auth=TOKEN, origin='https://a.example'):
            headers = {'Cache-Group-Invalidation': '"article:7"', 'RADIS-Invalidation-Origin': json.dumps(origin)}
            if auth is not None:
                headers['Authorization'] = 'Bearer '+auth
            return request(tls_port, INVALIDATE, tls=True, host='relay.control.example', method='POST', headers=headers)[0]
        before = get()
        assert get() == before and hits() == 1
        checks['warm_read_one_origin_fetch'] = True
        if scheme == 'https':
            assert get('a.example:443') == before and hits() == 1
            assert get(headers={'X-Forwarded-Proto': 'http'}) == before and hits() == 1
            assert get('b.example:8443') == before and hits() == 2
            assert get('b.example:8443') == before and hits() == 2
            checks['authority_default_port_and_forwarded_proto'] = True
        status, _, _ = request(origin_port, '/article/7/edit', method='POST', body=b'changed behind the cache')
        assert status == 200 and get() == before
        assert invalidate(auth=None) == 401
        assert invalidate(auth='wrong-loopback-token') == 401
        assert invalidate(origin='https://outside.example') == 403
        assert get() == before
        checks['auth_and_allowed_origin_controls'] = True
        assert invalidate() == 204
        after = get()
        detects_current_content = after != before and b'changed behind the cache' in after
        checks['observed_post_invalidation_content_changed'] = detects_current_content
        if scheme == 'https':
            assert detects_current_content, '204 did not invalidate the intended content'
            assert get('b.example:8443') == before
            checks['other_authority_remains_warm'] = True
            status, _, _ = request(tls_port, '/article/7/edit', tls=True, host='b.example:8443', method='POST', body=b'piggyback mutation')
            assert status == 200
            assert b'piggyback mutation' in get('b.example:8443')
            assert get() == after
            checks['response_carried_invalidation_scope'] = True
            total_before = json.loads(request(origin_port, '/counters')[2])['requests_total']
            cases = {
                'duplicate_host': b'GET /article/7 HTTP/1.1\r\nHost: a.example\r\nHost: b.example\r\nConnection: close\r\n\r\n',
                'oversized_url': b'GET /'+b'x'*8500+b' HTTP/1.1\r\nHost: a.example\r\nConnection: close\r\n\r\n',
                'too_many_fields': b'GET /article/7 HTTP/1.1\r\nHost: a.example\r\n'+b'X-Local: x\r\n'*70+b'Connection: close\r\n\r\n',
                'oversized_field': b'GET /article/7 HTTP/1.1\r\nHost: a.example\r\nX-Local: '+b'x'*17000+b'\r\nConnection: close\r\n\r\n',
            }
            checks['front_rejections'] = {key: raw_tls(tls_port, data) for key, data in cases.items()}
            assert all(400 <= value < 500 for value in checks['front_rejections'].values())
            assert json.loads(request(origin_port, '/counters')[2])['requests_total'] == total_before
            checks['rejected_requests_do_not_reach_origin'] = True
            checks['incomplete_headers_status'] = raw_tls(tls_port, b'GET /article/7 HTTP/1.1\r\nHost: a.example\r\n')
            assert checks['incomplete_headers_status'] == 408
            assert get() == after
            # Reject from the headers, before accepting a body or sending it
            # downstream. The length-based recipe deliberately refuses
            # chunked uploads; buffering a prefix is not a total body limit.
            prefix = (f'POST {INVALIDATE} HTTP/1.1\r\nHost: a.example\r\n'
                      f'Authorization: Bearer {TOKEN}\r\n'
                      'Cache-Group-Invalidation: "absent-group"\r\n'
                      'RADIS-Invalidation-Origin: "https://a.example"\r\n'
                      'Connection: close\r\n').encode()
            checks['oversized_body_status'] = raw_tls(tls_port, prefix + b'Content-Length: 1048577\r\n\r\n')
            assert checks['oversized_body_status'] == 413, checks
            checks['chunked_upload_status'] = raw_tls(tls_port, prefix + b'Transfer-Encoding: chunked\r\n\r\n0\r\n\r\n')
            assert checks['chunked_upload_status'] == 411, checks
            headers = {'Authorization': 'Bearer '+TOKEN,
                       'Cache-Group-Invalidation': '"absent-group"',
                       'RADIS-Invalidation-Origin': '"https://a.example"'}
            checks['body_at_limit_status'] = request(tls_port, INVALIDATE, tls=True,
                method='POST', body=b'x' * 1048576, headers=headers)[0]
            assert checks['body_at_limit_status'] == 204, checks
        else:
            assert not detects_current_content, 'negative configuration was not discriminating'
            assert hits() == 1
            checks['recipe_verifier_rejects_false_success'] = True
        return dict(case=name, commands=commands, checks=checks, origin_hits=hits())
    finally:
        for proc in reversed(procs):
            if proc.poll() is None:
                proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
        for log in logs:
            log.close()

def main():
    global OUT, PROXY
    args = argparse.ArgumentParser()
    args.add_argument('--edge-bin', type=Path, required=True)
    args.add_argument('--origin-bin', type=Path, required=True)
    args.add_argument('--haproxy', type=Path, default=shutil.which('haproxy'))
    args.add_argument('--output-dir', type=Path, required=True, help='New directory for configs, local certificate, logs and results')
    options = args.parse_args()
    if options.haproxy is None:
        args.error('install HAProxy or provide --haproxy /path/to/haproxy')
    PROXY = options.haproxy.resolve()
    options.edge_bin = options.edge_bin.resolve()
    options.origin_bin = options.origin_bin.resolve()
    OUT = options.output_dir.resolve()
    OUT.mkdir(parents=True, exist_ok=False)
    if not (OUT / 'localhost.pem').exists():
        subprocess.run(['openssl', 'req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '1',
            '-subj', '/CN=127.0.0.1', '-addext', 'subjectAltName=IP:127.0.0.1',
            '-keyout', str(OUT/'key.pem'), '-out', str(OUT/'cert.pem')], check=True,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        (OUT/'localhost.pem').write_bytes((OUT/'cert.pem').read_bytes()+(OUT/'key.pem').read_bytes())
        os.chmod(OUT/'key.pem', 0o600)
        os.chmod(OUT/'localhost.pem', 0o600)
    identity = {str(p): hashlib.sha256(p.read_bytes()).hexdigest() for p in (options.edge_bin, options.origin_bin, PROXY)}
    results = [run_case(options.edge_bin, options.origin_bin, scheme) for scheme in ('https', 'http')]
    (OUT/'results.json').write_text(json.dumps(dict(identity=identity, results=results), indent=2)+'\n')
    print(json.dumps(results, indent=2))

if __name__ == '__main__':
    main()
