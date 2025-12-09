#
# Copyright (C) 2025 pdnguyen
# All rights reserved.
# This file is part of the CO3093/CO3094 course.
#
# WeApRous release
#

"""
daemon.proxy
~~~~~~~~~~~~~~~~~

Implements a simple multi-threaded HTTP proxy server.
It routes requests to backend daemons based on hostname mappings.
"""

import socket
import threading
from .response import *
from .httpadapter import HttpAdapter
from .dictionary import CaseInsensitiveDict

# ---------------------------------------------------------------------------
#  DEFAULT ROUTING MAP
# ---------------------------------------------------------------------------
PROXY_PASS = {
    "192.168.1.7:8080": ('192.168.1.7', 9000),
    "app1.local": ('192.168.1.7', 9001),
    "app2.local": ('192.168.1.7', 9002),
}


# ---------------------------------------------------------------------------
#  FORWARD REQUEST TO BACKEND (KHÔNG phá cấu trúc request)
# ---------------------------------------------------------------------------
def forward_request(host, port, request, client_ip):
    """
    Forwards an HTTP request to a backend server and injects client IP headers properly.
    `request` may be bytes (raw) or str.
    We insert headers BEFORE the final CRLFCRLF that separates headers and body.
    """
    try:
        # normalize to str
        if isinstance(request, bytes):
            req_str = request.decode("utf-8", errors="ignore")
        else:
            req_str = request

        sep = "\r\n\r\n"
        if sep in req_str:
            headers_part, body_part = req_str.split(sep, 1)
        else:
            # fallback: try LF-LF or treat entire as headers
            if "\n\n" in req_str:
                headers_part, body_part = req_str.split("\n\n", 1)
                sep = "\n\n"
            else:
                headers_part = req_str
                body_part = ""

        # Inject headers (before the blank line). Do NOT change or recalc Content-Length.
        # We add Remote-Addr (so your sampleApp headers.get("Remote-Addr") works),
        # and X-Forwarded-For / X-Real-IP for compatibility.
        injected = (
            f"\r\nRemote-Addr: {client_ip}\r\n"
            f"X-Forwarded-For: {client_ip}\r\n"
            f"X-Real-IP: {client_ip}"
        )

        new_request = headers_part + injected + sep + body_part

        backend = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        backend.settimeout(5)
        backend.connect((host, port))
        backend.sendall(new_request.encode())

        response = b""
        while True:
            chunk = backend.recv(4096)
            if not chunk:
                break
            response += chunk
        backend.close()
        return response

    except Exception as e:
        print(f"[Proxy] Socket error forwarding to backend {host}:{port} → {e}")
        return (
            "HTTP/1.1 502 Bad Gateway\r\n"
            "Content-Type: text/plain\r\n"
            "Content-Length: 15\r\n"
            "Connection: close\r\n\r\n"
            "502 Bad Gateway"
        ).encode("utf-8")



# ---------------------------------------------------------------------------
#  ROUTING POLICY RESOLVER
# ---------------------------------------------------------------------------
def resolve_routing_policy(hostname, routes):
    """
    Resolve hostname → backend IP:port mapping.
    Supports basic error handling and can be extended with load balancing.
    """

    print(f"[Proxy] Resolving routing for host: {hostname}")

    proxy_map, policy = routes.get(hostname, ("127.0.0.1:9000", "round-robin"))
    print(f"[Proxy] Mapping: {proxy_map}, Policy: {policy}")

    proxy_host = ""
    proxy_port = "9000"

    # Trường hợp routes chứa danh sách backend (ví dụ load balancing)
    if isinstance(proxy_map, list):
        if len(proxy_map) == 0:
            proxy_host, proxy_port = "127.0.0.1", "9000"
        elif len(proxy_map) == 1:
            proxy_host, proxy_port = proxy_map[0].split(":", 1)
        else:
            import random
            chosen = random.choice(proxy_map)
            proxy_host, proxy_port = chosen.split(":", 1)
    else:
        # proxy_map là string dạng "host:port"
        print(f"[Proxy] Using single backend mapping for {hostname}")
        try:
            proxy_host, proxy_port = proxy_map.split(":", 1)
        except Exception:
            proxy_host, proxy_port = "127.0.0.1", "9000"

    return proxy_host, proxy_port


# ---------------------------------------------------------------------------
#  CLIENT HANDLER
# ---------------------------------------------------------------------------
def handle_client(ip, port, conn, addr, routes):
    """
    Handles one client connection:
      - parse HTTP request
      - determine target backend via Host header
      - forward request and relay response
    """

    try:
        request = conn.recv(4096)
        if not request:
            conn.close()
            return

        # Extract hostname
        hostname = None
        for line in request.decode(errors="ignore").splitlines():
            if line.lower().startswith("host:"):
                hostname = line.split(":", 1)[1].strip().split(":")[0]
                break

        if not hostname:
            print(f"[Proxy] No Host header found from {addr}, sending 400")
            response = (
                "HTTP/1.1 400 Bad Request\r\n"
                "Content-Type: text/plain\r\n"
                "Content-Length: 11\r\n"
                "Connection: close\r\n\r\n"
                "Bad Request"
            ).encode("utf-8")
            conn.sendall(response)
            conn.close()
            return
        
        # Logic “smart hostname”
        if hostname not in routes:
            full_host_key = f"{hostname}:{port}"
            if full_host_key in routes:
                print(f"[Proxy] Host '{hostname}' not found, upgrading to '{full_host_key}'")
                hostname = full_host_key

        print(f"[Proxy] {addr} requested Host: {hostname}")

        # Resolve backend
        resolved_host, resolved_port = resolve_routing_policy(hostname, routes)
        try:
            resolved_port = int(resolved_port)
        except ValueError:
            resolved_port = 9000

        # Forward (include client IP safely)
        client_ip = addr[0]
        print(f"[Proxy] Forwarding {hostname} → {resolved_host}:{resolved_port}")
        response = forward_request(resolved_host, resolved_port, request, client_ip)

        conn.sendall(response)

    except Exception as e:
        print(f"[Proxy] Error handling client {addr}: {e}")
        err_msg = f"Proxy error: {e}"
        conn.sendall((
            "HTTP/1.1 500 Internal Server Error\r\n"
            "Content-Type: text/plain\r\n"
            f"Content-Length: {len(err_msg)}\r\n"
            "Connection: close\r\n\r\n"
            f"{err_msg}"
        ).encode("utf-8"))

    finally:
        conn.close()


# ---------------------------------------------------------------------------
#  MAIN PROXY SERVER
# ---------------------------------------------------------------------------
def run_proxy(ip, port, routes):
    proxy = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    proxy.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

    try:
        proxy.bind((ip, port))
        proxy.listen(50)
        print(f"[Proxy] Listening on {ip}:{port}")

        while True:
            conn, addr = proxy.accept()
            print(f"[Proxy] Accepted connection from {addr}")
            threading.Thread(
                target=handle_client, args=(ip, port, conn, addr, routes), daemon=True
            ).start()
    except socket.error as e:
        print(f"[Proxy] Socket error: {e}")
    finally:
        proxy.close()


# ---------------------------------------------------------------------------
#  ENTRY POINT
# ---------------------------------------------------------------------------
def create_proxy(ip, port, routes):
    """
    Entry point for launching the proxy server.
    """
    run_proxy(ip, port, routes)
