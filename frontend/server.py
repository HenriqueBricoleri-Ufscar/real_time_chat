#!/usr/bin/env python3

import http.client
import json
import mimetypes
import os
import posixpath
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import unquote, urlsplit

ROOT = Path(__file__).resolve().parent
FRONT_PORT = int(os.environ.get("FRONT_PORT", "3000"))
BACKEND_URL = os.environ.get("BACKEND_URL", "http://127.0.0.1:5001")
CHUNK_SIZE = 64 * 1024

backend = urlsplit(BACKEND_URL)

if backend.scheme not in ("http", "https") or not backend.hostname:
    raise SystemExit("BACKEND_URL inválida. Utilize uma URL HTTP ou HTTPS.")

BACKEND_HOST = backend.hostname
BACKEND_PORT = backend.port or (443 if backend.scheme == "https" else 80)
BACKEND_PREFIX = backend.path.rstrip("/")


class ChatHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        sys.stderr.write(
            "[frontend] %s - %s\n"
            % (self.address_string(), fmt % args)
        )

    def send_json_error(self, status, message):
        body = json.dumps(
            {"error": message},
            ensure_ascii=False
        ).encode("utf-8")

        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)
        self.close_connection = True

    def get_connection(self):
        if backend.scheme == "https":
            return http.client.HTTPSConnection(
                BACKEND_HOST,
                BACKEND_PORT,
                timeout=60
            )

        return http.client.HTTPConnection(
            BACKEND_HOST,
            BACKEND_PORT,
            timeout=60
        )

    def proxy_request(self):
        parsed = urlsplit(self.path)

        upstream_path = (
            BACKEND_PREFIX
            + parsed.path[4:]
            + (("?" + parsed.query) if parsed.query else "")
        )

        headers = {}

        allowed_headers = {
            "accept",
            "content-type",
            "content-length",
            "idempotency-key",
            "last-event-id",
        }

        for name, value in self.headers.items():
            if name.lower() in allowed_headers:
                headers[name] = value

        headers["Connection"] = "close"

        body = None
        length = self.headers.get("Content-Length")

        if length:
            try:
                body = self.rfile.read(int(length))
            except (ValueError, OSError):
                self.send_json_error(400, "Corpo HTTP inválido.")
                return

        connection = self.get_connection()

        try:
            connection.request(
                self.command,
                upstream_path,
                body=body,
                headers=headers
            )

            response = connection.getresponse()

        except (OSError, http.client.HTTPException) as exc:
            connection.close()
            self.send_json_error(
                502,
                "Back-end indisponível: " + str(exc)
            )
            return

        is_sse = (
            "text/event-stream"
            in response.getheader("Content-Type", "").lower()
        )

        self.send_response(response.status, response.reason)

        excluded = {
            "connection",
            "keep-alive",
            "transfer-encoding",
            "content-length",
            "proxy-connection",
        }

        for name, value in response.getheaders():
            if name.lower() not in excluded:
                self.send_header(name, value)

        if is_sse:
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("X-Accel-Buffering", "no")
        else:
            response_length = response.getheader("Content-Length")
            if response_length is not None:
                self.send_header("Content-Length", response_length)

        self.send_header("Connection", "close")
        self.end_headers()

        self.close_connection = True

        try:
            while True:
                chunk = response.read1(CHUNK_SIZE)

                if not chunk:
                    break

                self.wfile.write(chunk)
                self.wfile.flush()

        except (BrokenPipeError, ConnectionResetError, OSError):
            # O navegador pode fechar o EventSource ao trocar de sala.
            pass

        finally:
            response.close()
            connection.close()

    def serve_static(self):
        parsed = urlsplit(self.path)
        requested = unquote(parsed.path)

        if requested == "/":
            requested = "/index.html"

        normalized = posixpath.normpath(requested)

        if normalized.startswith("/../") or normalized == "/..":
            self.send_json_error(403, "Caminho inválido.")
            return

        target = (ROOT / normalized.lstrip("/")).resolve()

        try:
            target.relative_to(ROOT.resolve())
        except ValueError:
            self.send_json_error(403, "Acesso negado.")
            return

        if not target.is_file():
            self.send_json_error(404, "Arquivo não encontrado.")
            return

        content_type, _ = mimetypes.guess_type(str(target))

        if target.suffix == ".js":
            content_type = "text/javascript"

        if target.suffix == ".css":
            content_type = "text/css"

        if target.suffix == ".html":
            content_type = "text/html"

        data = target.read_bytes()

        self.send_response(200)
        self.send_header(
            "Content-Type",
            (content_type or "application/octet-stream") + "; charset=utf-8"
        )
        self.send_header("Content-Length", str(len(data)))
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Connection", "close")
        self.end_headers()

        try:
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def do_GET(self):
        if urlsplit(self.path).path.startswith("/api/"):
            self.proxy_request()
        else:
            self.serve_static()

    def do_POST(self):
        if urlsplit(self.path).path.startswith("/api/"):
            self.proxy_request()
        else:
            self.send_json_error(404, "Rota não encontrada.")

    def do_DELETE(self):
        if urlsplit(self.path).path.startswith("/api/"):
            self.proxy_request()
        else:
            self.send_json_error(404, "Rota não encontrada.")

    def do_OPTIONS(self):
        self.send_json_error(405, "Método não permitido.")


def main():
    server = ThreadingHTTPServer(
        ("0.0.0.0", FRONT_PORT),
        ChatHandler
    )

    server.daemon_threads = True

    print(
        f"Frontend disponível em http://localhost:{FRONT_PORT}",
        flush=True
    )
    print(f"Proxy de API: {BACKEND_URL}", flush=True)

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nEncerrando frontend...", flush=True)
    finally:
        server.server_close()


if __name__ == "__main__":
    main()