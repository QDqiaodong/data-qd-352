"""Route idempotent telemetry receipts through a two-store transition."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import re
import signal
import socket
import sys
import threading


KEY = b'receipts'
INSERT = b"""
local old = redis.call('HGET', KEYS[1], ARGV[1])
if old then return old == ARGV[2] and 0 or -1 end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
return 1
"""


class Store:
    def __init__(self, host):
        self.host = host

    def command(self, *parts):
        def reply(stream):
            line = stream.readline(8192)
            if not line.endswith(b'\r\n'):
                raise OSError('incomplete Redis reply')
            kind, body = line[:1], line[1:-2]
            if kind == b':':
                return int(body)
            if kind == b'+':
                return body
            if kind == b'$':
                size = int(body)
                if not 0 <= size <= 4096:
                    raise OSError('invalid receipt length')
                value = stream.read(size + 2)
                if len(value) != size + 2 or not value.endswith(b'\r\n'):
                    raise OSError('incomplete receipt')
                return value[:-2]
            if kind == b'*':
                return [reply(stream) for _ in range(int(body))]
            raise OSError('Redis rejected the receipt operation')

        body = b''.join(b'$%d\r\n%s\r\n' % (len(part), part) for part in parts)
        with socket.create_connection((self.host, 6379), timeout=2) as conn:
            conn.sendall(b'*%d\r\n%s' % (len(parts), body))
            with conn.makefile('rb') as stream:
                return reply(stream)

    def put(self, identity, reading):
        return self.command(b'EVAL', INSERT, b'1', KEY, identity, reading)

    def receipts(self):
        values = self.command(b'HGETALL', KEY)
        return dict(zip(values[::2], values[1::2]))


class Router:
    def __init__(self, source, destination):
        self.source, self.destination = source, destination
        self.phase = 'source'
        self.lock = threading.Lock()

    def write(self, identity, value):
        with self.lock:
            if self.phase != 'destination' and self.source.put(identity, value) == -1:
                return 409, self.phase
            if self.phase != 'source' and self.destination.put(identity, value) == -1:
                return 409, self.phase
            return 200, self.phase

    def switch(self, operation):
        with self.lock:
            if operation == 'mirror' and self.phase == 'source':
                for identity, value in self.source.receipts().items():
                    if self.destination.put(identity, value) == -1:
                        return 409, self.phase
                self.phase = 'dual'
            elif operation == 'promote' and self.phase == 'dual':
                if self.source.receipts() != self.destination.receipts():
                    return 409, self.phase
                self.phase = 'destination'
            else:
                return 409, self.phase
            return 200, self.phase


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        try:
            if self.path == '/write':
                size = int(self.headers.get('Content-Length', '-1'))
                if not 0 < size <= 256:
                    raise ValueError('invalid request length')
                event = json.loads(self.rfile.read(size))
                identity, reading = event['id'], event['reading']
                if not re.fullmatch(r'[a-z0-9-]{1,64}', identity) or type(reading) is not int or not -10**9 <= reading <= 10**9:
                    raise ValueError('invalid receipt')
                status, phase = self.server.router.write(identity.encode(), str(reading).encode())
            elif self.path in ('/mirror', '/promote'):
                status, phase = self.server.router.switch(self.path[1:])
            else:
                self.send_error(404)
                return
        except (ValueError, TypeError, KeyError):
            self.send_error(400)
            return
        except OSError:
            self.send_error(503)
            return
        body = json.dumps({'phase': phase}).encode()
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_):
        pass


if __name__ == '__main__':
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    with ThreadingHTTPServer(('0.0.0.0', 8080), Handler) as server:
        server.router = Router(Store(os.environ['SOURCE_HOST']), Store(os.environ['DESTINATION_HOST']))
        server.serve_forever()
