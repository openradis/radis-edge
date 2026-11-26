"""Discriminating wire regressions for collapse, client resets and origin permits.
Usage: python3 tests/async_hardening.py /absolute/path/to/radis-edge
"""
import os, sys, tempfile
from pathlib import Path
log_dir = tempfile.TemporaryDirectory(prefix='radis-wire-regression-')
os.environ['RADIS_PROBE_LOG_DIR'] = log_dir.name
os.environ['RADIS_EDGE_BIN'] = str(Path(sys.argv[1]).resolve())
from pathlib import Path
from wire_harness import *
import concurrent.futures, hashlib
results = []
for binary, evict in [(Path(BIN), False), (Path(BIN), True)]:
    BIN = str(binary)
    en_gate = threading.Event()
    en_started = threading.Event()
    fr_gate = threading.Event()
    counts = {'en': 0, 'fr': 0}
    lock = threading.Lock()

    def handler(head, n):
        if not head.startswith(b'GET /x '):
            return response(b'OTHER', b'Cache-Control: max-age=300\r\n')
        lang = 'fr' if b'Accept-Language: fr' in head or b'accept-language: fr' in head else 'en'
        with lock:
            counts[lang] += 1
            num = counts[lang]
        if lang == 'en':
            if num == 1:
                return response(b'EN-OLD', b'Cache-Control: max-age=0\r\nETag: "en"\r\nVary: accept-language\r\n')
            en_started.set()
            assert en_gate.wait(5)
            return response(b'EN-PRIVATE', b'Cache-Control: private\r\nVary: accept-language\r\n')
        assert fr_gate.wait(5)
        return response(b'FR-PUBLIC', b'Cache-Control: max-age=300\r\nVary: accept-language\r\n')
    o = Origin(handler)
    with edge(o, ['--max-entries', '1', '--threads', '4']) as port:
        assert req(port, '/x', headers={'Accept-Language': 'en'})['body'] == 'EN-OLD'
        with concurrent.futures.ThreadPoolExecutor(max_workers=22) as pool:
            leader = pool.submit(req, port, '/x', 'GET', {'Accept-Language': 'en'})
            assert en_started.wait(2)
            if evict:
                assert req(port, '/b')['body'] == 'OTHER'
            followers = [pool.submit(req, port, '/x', 'GET', {'Accept-Language': 'fr'}) for _ in range(20)]
            if evict:
                deadline = time.monotonic() + 4
                while (ROOT / 'parent-edge.log').read_text().count('waiting for origin flight equivalent=false') < 20:
                    assert time.monotonic() < deadline, 'all cross-kind waiters must park before origin release'
                    time.sleep(0.01)
            else:
                time.sleep(0.25)
            en_gate.set()
            assert leader.result(timeout=3)['body'] == 'EN-PRIVATE'
            time.sleep(0.5)
            held = dict(counts)
            fr_gate.set()
            replies = [f.result(timeout=5) for f in followers]
            assert all((x['status'] == 200 and x['body'] == 'FR-PUBLIC' for x in replies))
            results.append({'binary': str(binary), 'evict': evict, 'held_origin_counts': held, 'final_origin_counts': dict(counts), 'correct_bodies': len(replies)})
            print(json.dumps(results[-1]), flush=True)
            assert counts['fr'] == 1, results[-1]
(ROOT / 'CROSS-VARIANT.json').write_text(json.dumps(results, indent=2) + '\n')
from client_harness import *
results = []
for mode in ['slow', 'fast', 'error', 'reset']:
    t = Test(mode, 1000 if mode == 'slow' else 4000)
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=45)
    try:
        if mode == 'slow':
            leader = pool.submit(t.raw)
            assert t.started.wait(2)
            t.gate.set()
            slow, head = leader.result(timeout=3)
            follower = request(t.port)
            other = request(t.port, '/unrelated')
            slow.close()
            results.append({'mode': mode, 'follower': follower, 'other_key': other, 'origin': t.observed})
        elif mode in ['fast', 'error']:
            t.gate.set()
            results.append({'mode': mode, 'follower': request(t.port), 'origin': t.observed})
        else:
            leader = pool.submit(t.raw, True)
            assert t.started.wait(2)
            attackers = [pool.submit(t.raw, True) for _ in range(30)]
            victim = pool.submit(request, t.port)
            time.sleep(0.25)
            t.gate.set()
            result = victim.result(timeout=8)
            results.append({'mode': mode, 'victim': result, 'origin': t.observed, 'resets_so_far': t.resets})
        print(json.dumps(results[-1]), flush=True)
        if mode == 'slow':
            assert follower.get('status') == 200 and follower.get('length') == len(BIG) and follower.get('new'), results[-1]
            assert other.get('status') == 200 and other.get('new'), results[-1]
        elif mode == 'error':
            assert results[-1]['follower'].get('status') == 200 and results[-1]['follower'].get('old'), results[-1]
        elif mode == 'fast':
            assert results[-1]['follower'].get('status') == 200 and results[-1]['follower'].get('length') == len(BIG) and results[-1]['follower'].get('new'), results[-1]
        else:
            assert result.get('status') == 200 and result.get('new'), results[-1]
    finally:
        t.close()
        pool.shutdown(wait=True, cancel_futures=True)
(root / 'EDGE-CLIENT-PROBES.json').write_text(json.dumps({'binary_sha256': hashlib.sha256(binary.read_bytes()).hexdigest(), 'results': results}, indent=2) + '\n')
