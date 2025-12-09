import socket
import threading
import argparse
import re
import sys
import time
from urllib.parse import urlparse
from collections import defaultdict

from daemon import create_proxy

PROXY_PORT = 8080


def parse_virtual_hosts(config_file):
    """Parses virtual host blocks from a config file."""
    with open(config_file, 'r') as f:
        config_text = f.read()

    host_blocks = re.findall(r'host\s+"([^"]+)"\s*\{(.*?)\}', config_text, re.DOTALL)
    routes = {}
    dist_policy_map = ""

    for host, block in host_blocks:
        proxy_passes = re.findall(r'proxy_pass\s+http://([^\s;]+);', block)
        policy_match = re.search(r'dist_policy\s+(\w+)', block)
        dist_policy_map = policy_match.group(1) if policy_match else 'round-robin'

        if len(proxy_passes) == 1:
            routes[host] = (proxy_passes[0], dist_policy_map)
        else:
            routes[host] = (proxy_passes, dist_policy_map)

    for key, value in routes.items():
        print(key, value)
    return routes


def run_proxy(ip, port, routes):
    """Chạy proxy trong thread riêng."""
    try:
        create_proxy(ip, port, routes)
    except Exception as e:
        print(f"[Proxy] ⚠️ Exception in proxy: {e}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(prog='Proxy', description='', epilog='Proxy daemon')
    parser.add_argument('--server-ip', default='0.0.0.0')
    parser.add_argument('--server-port', type=int, default=PROXY_PORT)
    args = parser.parse_args()

    ip = args.server_ip
    port = args.server_port
    routes = parse_virtual_hosts("config/proxy.conf")

    print(f"\n--- Starting Reverse Proxy on {ip}:{port} ---")

    server_thread = threading.Thread(target=run_proxy, args=(ip, port, routes), daemon=True)
    server_thread.start()

    try:
        while True:
            time.sleep(0.5)
    except KeyboardInterrupt:
        print("\n[Proxy] Stopped by user (Ctrl+C). Goodbye!")
        sys.exit(0)
