# tracker.py
import json
import os

PEER_DB = "db/peers.json"

def extract_session(cookie_str):
    if not cookie_str:
        return None
    for cookie in cookie_str.split(";"):
        if "sessionid=" in cookie:
            return cookie.split("=", 1)[1].strip()
    return None

def load_peers():
    if not os.path.exists(PEER_DB):
        return {}
    try:
        with open(PEER_DB, "r", encoding="utf-8") as f:
            return json.load(f)
    except json.JSONDecodeError:
        return {}

def save_peers(peers):
    with open(PEER_DB, "w", encoding="utf-8") as f:
        json.dump(peers, f, indent=2)

def add_peer(username, ip, port):
    peers = load_peers()
    peers[username] = {"ip": ip, "port": port}
    save_peers(peers)
    print(f"[Tracker] Added {username} ({ip}:{port})")

def remove_peer(username):
    peers = load_peers()
    if username in peers:
        del peers[username]
        save_peers(peers)
        print(f"[Tracker] Removed {username}")
