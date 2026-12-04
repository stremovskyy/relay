#!/usr/bin/env python3
"""Loopback-only demo launcher. Docker access stays on the developer's host."""
import json
import mimetypes
import os
import subprocess
import threading
import time
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


def compose(*args):
    return subprocess.check_output(['docker', 'compose', '--progress', 'quiet', *args],
                                   text=True, timeout=45).strip()


class Cluster:
    def __init__(self, roles):
        self.roles = roles
        self.lock = threading.Lock()
        self.scaling = threading.Lock()
        self.expires = 0

    def discover(self):
        with self.lock:
            if time.monotonic() >= self.expires:
                instances = {role: [] for role in self.roles}
                ports = []
                lines = compose('ps', '--status', 'running', '--format', 'json', *self.roles)
                rows = json.loads(lines) if lines.startswith('[') else map(json.loads, lines.splitlines())
                for row in rows:
                    instances[row['Service']].append(row['ID'][:12])
                    for binding in row.get('Publishers') or []:
                        if binding['URL'] == '127.0.0.1' and binding['TargetPort'] == 8080:
                            ports.append(binding['PublishedPort'])
                self.instances, self.ports = instances, ports
                self.expires = time.monotonic() + 2
            return self.instances, self.ports

    def scale(self, role, count):
        if role not in self.roles or type(count) is not int or not 1 <= count <= 8:
            raise ValueError('expected a demo service and 1–8 replicas')
        with self.scaling:
            compose('scale', '--no-deps', f'{role}={count}')
            self.expires = 0
            return self.discover()[0]


class Handler(BaseHTTPRequestHandler):
    def handle(self):
        try:
            super().handle()
        except (BrokenPipeError, ConnectionResetError):
            # A closed tab can interrupt a frame download.
            return

    def send(self, status, data=b'', mime='application/json'):
        self.send_response(status)
        self.send_header('Content-Type', mime)
        self.send_header('Content-Length', str(len(data)))
        self.send_header('Cache-Control', 'no-store')
        self.send_header('Content-Security-Policy', "default-src 'self'; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'")
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.headers.get('Host') != self.server.authority:
            return self.send_error(403)
        if self.path in self.server.assets:
            asset = Path('web') / self.server.assets[self.path]
            return self.send(200, asset.read_bytes(), mimetypes.guess_type(asset)[0] + '; charset=utf-8')
        if self.path.partition('?')[0] == '/api/frame':
            return self.proxy(None)
        if self.path == '/api/cluster':
            return self.send(200, json.dumps(self.server.cluster.discover()[0]).encode())
        self.send_error(404)

    def do_POST(self):
        if (self.headers.get('Host') != self.server.authority or
                self.headers.get('Origin') != 'http://' + self.server.authority or
                self.headers.get('Content-Type') != 'application/json'):
            return self.send_error(403)
        try:
            size = int(self.headers.get('Content-Length', -1))
            if not 0 <= size <= 512:
                return self.send_error(413)
            data = self.rfile.read(size)
            if self.path == '/api/scale':
                args = json.loads(data)
                result = self.server.cluster.scale(args['role'], args['count'])
                return self.send(200, json.dumps(result).encode())
            if self.path in self.server.actions:
                return self.proxy(data)
            self.send_error(404)
        except (ValueError, KeyError, TypeError):
            self.send_error(400)
        except subprocess.SubprocessError:
            self.send_error(503)

    def proxy(self, data):
        for port in self.server.cluster.discover()[1]:
            conn = HTTPConnection('127.0.0.1', port, timeout=30 if self.path in ('/api/reset', '/api/probe') else 4)
            try:
                conn.request(self.command, self.path, data)
                response = conn.getresponse()
                body = response.read()
            except (OSError, HTTPException):
                if data is not None:
                    break  # A lost POST reply is ambiguous. Never replay a reset.
            else:
                return self.send(response.status, body)
            finally:
                conn.close()
        self.send_error(503)

    def log_request(self, *args):
        pass

    def log_error(self, *args):
        # Validation failures are returned directly to the dashboard.
        pass


def gateway(port, project, roles, assets, actions):
    if not os.environ.get('COMPOSE_PROJECT_NAME', '').startswith(f'relay-{project}-'):
        raise SystemExit(f'Run make {project} from the repository root.')
    server = ThreadingHTTPServer(('127.0.0.1', port), Handler)
    server.authority = f'127.0.0.1:{server.server_port}'
    server.cluster = Cluster(roles)
    server.assets = {'/': 'index.html', **{'/' + name: name for name in assets}}
    server.actions = {'/api/' + name for name in actions}
    return server


def serve(name, port, create):
    with create(int(os.environ.get(name.upper() + '_PORT', port))) as httpd:
        print(f'{name} is available at http://{httpd.authority}   •   Ctrl+C to remove the demo', flush=True)
        try:
            httpd.serve_forever()
        except KeyboardInterrupt:
            pass
