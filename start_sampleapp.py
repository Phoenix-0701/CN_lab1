import argparse
import sys
import threading
import time
from daemon import create_backend
from apps.sampleApp import create_sampleapp

DEFAULT_PORT = 9001


def run_backend(ip, port, routes):
    """Chạy backend trong thread riêng."""
    try:
        create_backend(ip, port, routes=routes)
    except Exception as e:
        print(f"[Backend] ⚠️ Exception in backend: {e}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        prog='SampleApp',
        description='Run RESTful WebApp using WeApRous framework'
    )
    parser.add_argument('--server-ip', default='0.0.0.0', help='IP to bind')
    parser.add_argument('--server-port', type=int, default=DEFAULT_PORT, help='Port number')
    args = parser.parse_args()

    ip, port = args.server_ip, args.server_port
    app = create_sampleapp()
    routes = app.routes

    print(f"\n--- Starting SampleApp Backend on {ip}:{port} ---")
    print(f"[Registered routes] {list(routes.keys())}\n")

    server_thread = threading.Thread(target=run_backend, args=(ip, port, routes), daemon=True)
    server_thread.start()

    try:
        while True:
            time.sleep(0.5)
    except KeyboardInterrupt:
        print("\n[Backend] Stopped by user (Ctrl+C). Goodbye!")
        sys.exit(0)
