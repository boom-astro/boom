"""Lease registry for HTTPS inference providers."""

import argparse
import hmac
import json
import os
import re
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock
from time import time
from urllib.parse import urlsplit

MODELS = {"applecider", "btsbot"}


class Registry:
    def __init__(self):
        self.leases = {}
        self.lock = Lock()

    def prune(self, now):
        for key in [
            key for key, lease in self.leases.items() if lease["expires_at"] <= now
        ]:
            del self.leases[key]

    def write(self, name, provider):
        ttl = provider.get("ttl")
        endpoint = provider.get("endpoint")
        models = provider.get("models")
        queued = provider.get("queued", False)
        if (
            type(ttl) is not int
            or not 5 <= ttl <= 3600
            or not isinstance(endpoint, str)
            or len(endpoint) > 1024
            or not isinstance(models, dict)
            or not models
            or models.keys() - MODELS
            or any(
                not isinstance(sha, str) or not re.fullmatch(r"[0-9a-f]{64}", sha)
                for sha in models.values()
            )
            or type(queued) is not bool
        ):
            raise ValueError("Invalid lease")
        url = urlsplit(endpoint)
        if (
            url.scheme != "https"
            or not url.hostname
            or url.username
            or url.password
            or url.query
            or url.fragment
        ):
            raise ValueError("Invalid provider endpoint")
        now = int(time())
        with self.lock:
            self.prune(now)
            if name not in self.leases and len(self.leases) >= 32:
                return False
            self.leases[name] = {
                "endpoint": endpoint,
                "models": models,
                "queued": queued,
                "expires_at": now + ttl,
            }
        return True

    def read(self):
        with self.lock:
            self.prune(int(time()))
            return list(self.leases.values())


class Handler(BaseHTTPRequestHandler):
    def setup(self):
        super().setup()
        self.connection.settimeout(5)

    def log_message(self, *_):
        pass

    def authorized(self, key):
        return hmac.compare_digest(self.headers.get("Authorization", "").encode(), key)

    def reply(self, status, value=None):
        body = json.dumps(value if value is not None else {}).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path != "/v1/providers":
            return self.reply(404)
        if not self.authorized(self.server.read_key):
            return self.reply(401)
        self.reply(200, self.server.registry.read())

    def do_PUT(self):
        name = self.path.removeprefix("/v1/providers/")
        if not self.path.startswith("/v1/providers/") or not re.fullmatch(
            r"[a-z0-9-]{1,48}", name
        ):
            return self.reply(404)
        if not self.authorized(self.server.write_key):
            return self.reply(401)
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 1 <= size <= 4096:
                return self.reply(413)
            data = json.loads(self.rfile.read(size))
            if not isinstance(data, dict):
                raise TypeError("Expected a lease")
            accepted = self.server.registry.write(name, data)
        except (OSError, TypeError, ValueError):
            return self.reply(400)
        self.reply(200 if accepted else 429)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--listen", default="127.0.0.1:8081")
    args = parser.parse_args()
    read = os.environ.get("BOOM_ZTF_INFERENCE_TOKEN", "")
    write = os.environ.get("BOOM_INFERENCE_REGISTRY_WRITE_TOKEN", "")
    if min(len(read), len(write)) < 32 or read == write:
        parser.error(
            "Set distinct registry read and write tokens of at least 32 characters"
        )
    host, port = args.listen.rsplit(":", 1)
    with ThreadingHTTPServer((host, int(port)), Handler) as server:
        server.read_key = ("Bearer " + read).encode()
        server.write_key = ("Bearer " + write).encode()
        server.registry = Registry()
        server.serve_forever()


if __name__ == "__main__":
    main()
