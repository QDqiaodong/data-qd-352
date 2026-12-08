from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPConnection
import json
import socket
import threading
import time

from router import Store


def request(path, value=None):
    conn = HTTPConnection('gateway', 8080, timeout=6)
    try:
        conn.request('POST', path, body=None if value is None else json.dumps(value).encode())
        response = conn.getresponse()
        payload = response.read()
        return response.status, json.loads(payload).get('phase')
    finally:
        conn.close()


def wait_gateway():
    deadline = time.monotonic() + 8
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(('gateway', 8080), timeout=1):
                return
        except OSError:
            time.sleep(0.05)
    raise TimeoutError('gateway did not become ready')


def main():
    wait_gateway()
    source_start = threading.Barrier(5, timeout=12)
    source_seen = threading.Barrier(5, timeout=12)
    started = threading.Event()
    mirrored = threading.Event()
    dual_seen = threading.Barrier(5, timeout=12)
    promoted = threading.Event()
    events = {f'{writer}-{seq}': writer * 1000 + seq for writer in range(4) for seq in range(36)}

    def worker(writer):
        counts = Counter()
        source_start.wait()
        assert started.wait(12)
        for seq in range(36):
            identity = f'{writer}-{seq}'
            status, phase = request('/write', {'id': identity, 'reading': events[identity]})
            assert status == 200, (status, identity)
            counts[phase] += 1
            if seq == 0:
                assert phase == 'source'
                source_seen.wait()
            if seq == 2:
                assert mirrored.wait(12)
            if seq == 3:
                assert phase == 'dual'
                dual_seen.wait()
            if seq == 20:
                assert promoted.wait(12)
        return counts

    counts = Counter()
    with ThreadPoolExecutor(max_workers=4) as pool:
        writers = [pool.submit(worker, writer) for writer in range(4)]
        source_start.wait()
        assert request('/write', {'id': 'seed', 'reading': 7}) == (200, 'source')
        started.set()
        source_seen.wait()
        assert request('/mirror') == (200, 'dual')
        mirrored.set()
        dual_seen.wait()
        assert request('/promote') == (200, 'destination')
        promoted.set()
        for writer in writers:
            counts.update(writer.result(timeout=15))

    assert request('/write', {'id': '0-0', 'reading': 0}) == (200, 'destination')
    assert request('/write', {'id': '0-0', 'reading': -1}) == (409, 'destination')
    expected = {identity.encode(): str(value).encode() for identity, value in {**events, 'seed': 7}.items()}
    before = Store('source-db').receipts()
    after = Store('destination-db').receipts()
    assert len(before) == counts['source'] + counts['dual'] + 1
    assert all(expected.get(identity) == value for identity, value in before.items())
    assert counts['dual'] >= 4 and counts['destination'] > 0
    assert after == expected, (len(after), len(expected))
    print(f'writers=4 source={counts["source"]} dual={counts["dual"]} '
          f'destination={counts["destination"]} write_failures=0 '\
          f'unique_receipts={len(after)} replay=ok conflict=409', flush=True)


if __name__ == '__main__':
    main()
