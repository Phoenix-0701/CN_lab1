#!/usr/bin/env python3
"""
p2p_client.py — LAN P2P client for SampleApp backend (refactored)
 - Channel chat is P2P: when user posts in a channel, this client will
   broadcast the message TCP->peers_in_tracker who are members of that channel.
 - Messages stored locally at db/messages/<channel>.json
 - Keeps compatibility with previous endpoints used by your frontend/tracker.
Usage:
    python p2p_client.py --port 6000
"""
import http.server
import socketserver
import argparse
import json
import socket
import threading
import requests
import os
import time
from datetime import datetime
import urllib.parse
from typing import Dict, Any

BASE_DIR = os.path.dirname(__file__)
DB_DIR = os.path.join(BASE_DIR, "db")
MSG_DIR = os.path.join(DB_DIR, "messages")
WWW_DIR = os.path.join(BASE_DIR, "www")
os.makedirs(MSG_DIR, exist_ok=True)
os.makedirs(DB_DIR, exist_ok=True)

# file paths
PEERS_FILE = os.path.join(DB_DIR, "peers_in_tracker.json")
CHANNELS_FILE = os.path.join(DB_DIR, "channels.json")
PENDING_INVITES_FILE = os.path.join(DB_DIR, "pending_invites.json")
CURRENT_USER_FILE = os.path.join(DB_DIR, "current_user.json")

# global defaults (may be replaced by /register)
DEFAULT_TRACKER = None
# set by run_server
ACTIVE_SERVER = None

# ANSI colors for logs
ANSI_RESET = "\033[0m"
ANSI_BLUE = "\033[94m"
ANSI_GREEN = "\033[92m"
ANSI_YELLOW = "\033[93m"
ANSI_RED = "\033[91m"
ANSI_CYAN = "\033[96m"
ANSI_MAGENTA = "\033[95m"

def log(prefix: str, msg: str, color: str = ANSI_RESET):
    """Pretty print colored logs with prefix."""
    try:
        print(f"{color}{prefix}{ANSI_RESET} {msg}")
    except Exception:
        print(f"{prefix} {msg}")

# ------------ Utilities ------------
def now_ts() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")

def get_local_ip() -> str:
    """Attempt to get LAN IP, fallback to 127.0.0.1"""
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "127.0.0.1"

def read_json_file(fn: str, default=None):
    try:
        if not os.path.exists(fn):
            return default if default is not None else {}
        with open(fn, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception as e:
        log("[FS]", f"⚠️ Read error {fn}: {e}", ANSI_YELLOW)
        return default if default is not None else {}

def write_json_file(fn: str, data):
    try:
        # ensure dir exists
        d = os.path.dirname(fn)
        if d and not os.path.exists(d):
            os.makedirs(d, exist_ok=True)
        with open(fn, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, ensure_ascii=False)
        return True
    except Exception as e:
        log("[FS]", f"⚠️ Write error {fn}: {e}", ANSI_YELLOW)
        return False

# ------------ Peer / username helpers ------------
def load_peers_local() -> Dict[str, Any]:
    return read_json_file(PEERS_FILE, {})

def save_peers_local(peers: Dict[str, Any]):
    write_json_file(PEERS_FILE, peers)


def get_username_by_ip(ip: str, port: int = None) -> str:
    """
    Map (ip, port) to a username using peers_in_tracker.json where keys are usernames.
    If not found, return ip (fallback).
    """
    peers = load_peers_local()
    if not peers:
        return ip
    try:
        for uname, info in peers.items():
            # info expected: {"ip": "...", "port": <int>}
            try:
                info_ip = info.get("ip")
                info_port = int(info.get("port", -1))
                if info_ip == ip and (port is None or info_port == int(port)):
                    return str(uname)
            except Exception:
                continue
    except Exception as e:
        log("[get_username_by_ip]", f"⚠️ {e}", ANSI_YELLOW)
    return ip



# ------------ Channels / Messages (local) ------------
def load_channels_local() -> Dict[str, Any]:
    return read_json_file(CHANNELS_FILE, {})

def save_channels_local(channels: Dict[str, Any]):
    write_json_file(CHANNELS_FILE, channels)

def append_channel_message_local(channel: str, sender: str, receiver: str, content: str):
    """Lưu tin nhắn vào file db/messages/<channel>.json.
    sender and receiver must be usernames (or '@all' for broadcasts).
    """
    os.makedirs(MSG_DIR, exist_ok=True)
    fn = os.path.join(MSG_DIR, f"{channel}.json")
    msgs = read_json_file(fn, [])
    if not isinstance(msgs, list):
        msgs = []

    # Normalize fields to strings
    sender = sender if sender is not None else ""
    receiver = receiver if receiver is not None else ""

    record = {
        "sender": sender,
        "receiver": receiver,
        "content": content,
        "timestamp": now_ts()
    }
    msgs.append(record)
    write_json_file(fn, msgs)

    # Ghi log tổng
    try:
        with open(os.path.join(MSG_DIR, "history.log"), "a", encoding="utf-8") as f:
            f.write(f"[{now_ts()}] ({channel}) {sender} -> {receiver}: {content}\n")
    except Exception as e:
        log("[History]", f"⚠️ {e}", ANSI_YELLOW)

def read_channel_messages_local(channel: str):
    fn = os.path.join(MSG_DIR, f"{channel}.json")
    return read_json_file(fn, [])

# ------------ P2P send/receive protocol ------------
def build_message_payload(channel: str, sender: str, content: str, to: str = None) -> Dict[str, Any]:
    """Build message payload. 'to' is optional (used for direct messages)."""
    payload = {
        "type": "message",
        "channel": channel,
        "from": sender,
        "content": content,
        "timestamp": now_ts()
    }
    if to is not None:
        payload["to"] = to
    return payload

def send_tcp_json(ip: str, port: int, payload: Dict[str, Any], timeout: float = 5.0):
    """
    Gửi payload JSON qua TCP đến ip:port. 
    Nếu peer trả về JSON có kiểu 'sync_data', tự động ghi lịch sử vào MSG_DIR/<channel>.json
    Trả về dict với status và (nếu có) parsed_reply.
    """
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.settimeout(timeout)
    try:
        s.connect((ip, int(port)))
        raw = json.dumps(payload).encode("utf-8")
        s.sendall(raw)
        reply = ""
        try:
            s.settimeout(2)
            data = s.recv(65536)
            if data:
                reply = data.decode("utf-8", errors="ignore")
        except Exception:
            reply = ""
        try:
            s.close()
        except Exception:
            pass

        # try parse reply as JSON
        parsed = None
        try:
            if reply:
                parsed = json.loads(reply)
        except Exception:
            parsed = None

        # If reply is sync_data, persist messages to local file
        if isinstance(parsed, dict) and parsed.get("type") == "sync_data":
            ch = parsed.get("channel")
            msgs = parsed.get("messages", [])
            if ch:
                fn = os.path.join(MSG_DIR, f"{ch}.json")
                # merge or overwrite? here we overwrite with received history (keeping simple)
                # if you prefer merge, you can read existing and merge unique entries.
                write_json_file(fn, msgs)
                log("[SYNC_RECV]", f"📥 (via TCP) Saved {len(msgs)} messages for #{ch} from {ip}:{port}", ANSI_GREEN)

        return {"status": "ok", "reply_raw": reply, "reply_json": parsed}
    except Exception as e:
        try:
            s.close()
        except:
            pass
        return {"status": "error", "error": str(e)}

    

def safe_tracker_post(url, json=None, cookies=None, timeout=6, retries=3, delay=0.5):
    import time, requests
    for i in range(retries):
        try:
            r = requests.post(url, json=json, cookies=cookies, timeout=timeout)
            return r
        except requests.exceptions.RequestException as e:
            if i < retries - 1:
                log("[Retry]", f"⚠️ Tracker request failed, retry {i+1}/{retries}: {e}", ANSI_YELLOW)
                time.sleep(delay)
            else:
                raise e

# ------------ Auto-sync peers from tracker ------------
def auto_update_peers_periodic(interval: int = 60):
    def _job():
        tracker = ACTIVE_SERVER.tracker_url if ACTIVE_SERVER and getattr(ACTIVE_SERVER, "tracker_url", None) else globals().get("DEFAULT_TRACKER")
        if not tracker:
            # schedule again
            threading.Timer(interval, _job).start()
            return
        # try sessionid from current_user
        sessionid = None
        if os.path.exists(CURRENT_USER_FILE):
            try:
                ud = read_json_file(CURRENT_USER_FILE, {})
                sessionid = ud.get("sessionid")
            except Exception:
                sessionid = None
        cookies = {}
        if sessionid:
            cookies = {"sessionid": sessionid}
        try:
            r = requests.get(tracker.rstrip("/") + "/get-list", cookies=cookies, timeout=6)
            if r.status_code == 200:
                peers = r.json()
                save_peers_local(peers)
                # debug
                log("[AutoSync]", f"🔄 peers updated ({len(peers)} peers)", ANSI_CYAN)
        except Exception as e:
            # no big deal
            log("[AutoSync]", f"⚠️ tracker unreachable: {e}", ANSI_YELLOW)
        threading.Timer(interval, _job).start()
    threading.Timer(interval, _job).start()

# ------------ P2P listener (TCP) ------------
def p2p_tcp_listener(bind_ip: str, bind_port: int, stop_event: threading.Event):
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        sock.bind((bind_ip, bind_port))
        sock.listen(10)
        log("[P2P]", f"Listening on {bind_ip}:{bind_port}", ANSI_GREEN)
    except Exception as e:
        log("[P2P]", f"❌ Cannot bind {bind_ip}:{bind_port} -> {e}", ANSI_RED)
        return

    sock.settimeout(1.0)
    while not stop_event.is_set():
        try:
            conn, addr = sock.accept()
        except socket.timeout:
            continue
        except Exception as e:
            log("[P2P]", f"Listener accept error: {e}", ANSI_RED)
            break

        # handle in thread
        threading.Thread(target=_handle_p2p_connection, args=(conn, addr), daemon=True).start()

    try:
        sock.close()
    except:
        pass
    log("[P2P]", "Listener stopped", ANSI_YELLOW)

def _handle_p2p_connection(conn: socket.socket, addr):
    """Xử lý khi có peer khác gửi TCP đến."""
    try:
        raw = conn.recv(8192)
        if not raw:
            conn.close()
            return

        # Giải mã payload
        try:
            payload = json.loads(raw.decode("utf-8", errors="ignore"))
        except Exception:
            text = raw.decode(errors="ignore")
            log("[P2P]", f"Raw message from {addr}: {text}", ANSI_YELLOW)
            try:
                conn.sendall(b"OK")
            except Exception:
                pass
            conn.close()
            return

        typ = payload.get("type")

        # ---------------------------------------------------
        # 📨 Nhận tin nhắn
        # ---------------------------------------------------
        if typ == "message":
            ch = payload.get("channel", "_direct") or "_direct"

            # Lấy tên người gửi (map IP -> username nếu cần)
            sender_field = payload.get("from")
            sender = sender_field
            if not sender or _looks_like_ip_port(sender_field):
                sender = get_username_by_ip(addr[0], addr[1]) or sender_field or addr[0]

            receiver = payload.get("to")
            if not receiver:
                if ch == "_direct":
                    receiver = getattr(ACTIVE_SERVER, "username", "me")
                else:
                    receiver = "@all"

            content = payload.get("content") or ""
            ts = payload.get("timestamp") or now_ts()

            log(
                "[CHANNEL_RECV]" if ch != "_direct" else "[DIRECT_RECV]",
                f"[{ch}] {sender} -> {receiver} | {content}",
                ANSI_MAGENTA if ch != "_direct" else ANSI_CYAN
            )

            append_channel_message_local(ch, sender, receiver, content)

            try:
                conn.sendall(b"OK: message received")
            except Exception:
                pass
            conn.close()
            return

        # ---------------------------------------------------
        # 🎉 Nhận lời mời tham gia kênh
        # ---------------------------------------------------
        if typ == "invite":
            ch = payload.get("channel")
            owner = payload.get("owner") or payload.get("from") or get_username_by_ip(addr[0])
            ts = payload.get("timestamp") or now_ts()

            log("[P2P]", f"🎉 Invite received for #{ch} from {owner}", ANSI_GREEN)

            # ✅ Cập nhật channels.json local
            ch_local = load_channels_local()
            if ch not in ch_local:
                ch_local[ch] = {"owner": owner, "members": [owner]}
            else:
                if owner and owner not in ch_local[ch].get("members", []):
                    ch_local[ch]["members"].append(owner)
            save_channels_local(ch_local)

            # ✅ Lưu pending_invites.json (hiển thị popup)
            invites = read_json_file(PENDING_INVITES_FILE, [])
            if not isinstance(invites, list):
                invites = []
            exists = any((p.get("channel") == ch and p.get("owner") == owner) for p in invites)
            if not exists:
                invites.append({"channel": ch, "owner": owner, "timestamp": ts})
                write_json_file(PENDING_INVITES_FILE, invites)
                log("[P2P]", f"✅ Pending invite saved: #{ch} from {owner}", ANSI_CYAN)
            else:
                log("[P2P]", f"⚠️ Duplicate invite ignored for #{ch} from {owner}", ANSI_YELLOW)

            # ✅ Ping HTTP local để frontend cập nhật popup
            try:
                url = f"http://127.0.0.1:{getattr(ACTIVE_SERVER,'http_port',None)}/pending-invites"
                requests.get(url, timeout=1)
            except Exception:
                pass

            try:
                conn.sendall(b"OK: invite received")
            except Exception:
                pass
            conn.close()
            return

        # ---------------------------------------------------
        # 🔄 Đồng bộ tin nhắn giữa các peer (P2P sync)
        # ---------------------------------------------------
        if typ == "sync_request":
            ch = payload.get("channel")
            if not ch:
                try:
                    conn.sendall(b"ERROR: missing channel")
                except Exception:
                    pass
                conn.close()
                return

            msgs = read_channel_messages_local(ch)
            reply = {
                "type": "sync_data",
                "channel": ch,
                "messages": msgs,
                "timestamp": now_ts()
            }

            try:
                conn.sendall(json.dumps(reply).encode("utf-8"))
                log("[SYNC_SEND]", f"📤 Sent {len(msgs)} messages for #{ch} to {addr}", ANSI_CYAN)
            except Exception as e:
                log("[SYNC_SEND]", f"⚠️ send error: {e}", ANSI_YELLOW)
            conn.close()
            return

        if typ == "sync_data":
            ch = payload.get("channel")
            msgs = payload.get("messages", [])
            if not ch or not isinstance(msgs, list):
                conn.close()
                return

            fn = os.path.join(MSG_DIR, f"{ch}.json")
            write_json_file(fn, msgs)
            log("[SYNC_RECV]", f"📥 Received {len(msgs)} messages for #{ch} from {addr}", ANSI_GREEN)
            conn.close()
            return

        # ---------------------------------------------------
        # Mặc định
        # ---------------------------------------------------
        try:
            conn.sendall(b"OK")
        except Exception:
            pass
        conn.close()

    except Exception as e:
        try:
            conn.close()
        except Exception:
            pass
        log("[P2P]", f"❌ Error handling connection {addr}: {e}", ANSI_RED)



def _looks_like_ip_port(s):
    if not s:
        return False
    # naive check: contains digits and dots or colon
    return isinstance(s, str) and (s.count(".") >= 1 or ":" in s)

# ------------ HTTP API Handler ------------
class ClientHandler(http.server.BaseHTTPRequestHandler):
    server_version = "P2PClient/1.0"
    def _load_channels(self):
        import json, os
        try:
            with open("channels.json", "r", encoding="utf-8") as f:
                return json.load(f)
        except FileNotFoundError:
            return {}
        except Exception as e:
            print(f"[Error] Failed to load channels.json: {e}")
            return {}

    def _save_channels(self, data):
        import json
        try:
            with open("channels.json", "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False, indent=2)
        except Exception as e:
            print(f"[Error] Failed to save channels.json: {e}")
    # CORS
    def _set_cors(self):
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, Cookie")

    def do_OPTIONS(self):
        self.send_response(200)
        self._set_cors()
        self.end_headers()

    def _read_json(self):
        length = int(self.headers.get("Content-Length", 0) or 0)
        raw = self.rfile.read(length) if length > 0 else b"{}"
        try:
            return json.loads(raw.decode("utf-8"))
        except Exception:
            return {}

    def _json(self, code: int, data):
        body = json.dumps(data, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self._set_cors()
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        try:
            self.wfile.write(body)
        except ConnectionAbortedError:
            print("[WARN] Client aborted connection while sending JSON response.")

    # ---------------------------
    # GET
    # ---------------------------
    def do_GET(self):
        path = urllib.parse.urlparse(self.path).path
        if path in ("/", "/status"):
            resp = {
                "status": "ok",
                "local_ip": getattr(self.server, "local_ip", None),
                "http_port": getattr(self.server, "http_port", None),
                "p2p_port": getattr(self.server, "p2p_port", None),
                "username": getattr(self.server, "username", None),
                "tracker": getattr(self.server, "tracker_url", None) or globals().get("DEFAULT_TRACKER")
            }
            return self._json(200, resp)

        if path == "/pending-invites":
            invites = read_json_file(PENDING_INVITES_FILE, [])
            # ensure list
            if not isinstance(invites, list):
                invites = []
            return self._json(200, invites)
        
        if path == "/get-list":
            return self._handle_get_list()
        
        if path.startswith("/messages"):
            # Support both:
            #  - /messages?channel=general
            #  - /messages?user=alice   (private chat with alice)
            parsed = urllib.parse.urlparse(self.path)
            q = urllib.parse.parse_qs(parsed.query)
            channel = q.get("channel", [None])[0] or q.get("chan", [None])[0]
            user = q.get("user", [None])[0] or q.get("peer", [None])[0]

            if channel:
                msgs = read_channel_messages_local(channel)
                return self._json(200, msgs)

            if user:
                # return direct messages (_direct) filtered for this user and current username
                all_msgs = read_channel_messages_local("_direct")
                username_local = getattr(self.server, "username", None) or ""
                filtered = []
                for m in all_msgs:
                    # m has sender/receiver fields (both usernames or ip fallback)
                    s = m.get("sender")
                    r = m.get("receiver")
                    # include messages where user is sender or receiver and the other side is local user
                    if (s == user and (r == username_local or r == f"{user}" or r == username_local)) or (r == user and (s == username_local or s == user)):
                        filtered.append(m)
                    else:
                        # also include messages between local and user even if receiver stored as ip:port or vice versa
                        if (s == user or r == user):
                            filtered.append(m)
                return self._json(200, filtered)

            return self._json(400, {"error": "missing channel or user param"})

        # serve static chat pages from client www (if exist)
        if path == "/chat" or path.startswith("/chat"):
            fn = os.path.join(WWW_DIR, "chat.html")
            if os.path.exists(fn):
                with open(fn, "r", encoding="utf-8") as f:
                    content = f.read().encode("utf-8")
                self.send_response(200)
                self._set_cors()
                self.send_header("Content-Type", "text/html")
                self.send_header("Content-Length", str(len(content)))
                self.end_headers()
                self.wfile.write(content)
                return
            else:
                return self._json(404, {"error": "chat.html not found"})
        # serve channel_chat.html page
        if path == "/channel_chat.html" or path.startswith("/channel_chat"):
            fn = os.path.join(WWW_DIR, "channel_chat.html")
            if os.path.exists(fn):
                with open(fn, "r", encoding="utf-8") as f:
                    content = f.read().encode("utf-8")
                self.send_response(200)
                self._set_cors()
                self.send_header("Content-Type", "text/html; charset=utf-8")
                # ✅ set cookie để JS biết port client đang chạy
                self.send_header("Set-Cookie", f"client_port={self.server.http_port}")
                self.send_header("Content-Length", str(len(content)))
                self.end_headers()
                self.wfile.write(content)
                return
            else:
                return self._json(404, {"error": "channel_chat.html not found"})

        # some proxy endpoints: if browser wants to talk to tracker through client
        if path in ("/get-list", "/get-channels"):
            return self._proxy_to_tracker(self.path, method="GET")

        return self._json(404, {"error": "Not Found"})

    # ---------------------------
    # POST
    # ---------------------------
    def do_POST(self):
        path = urllib.parse.urlparse(self.path).path

        # main internal endpoints
        if path == "/register":
            return self._handle_register()
        if path == "/force-update":
            return self._handle_force_update()
        if path == "/clear-session":
            return self._handle_clear_session()
        if path == "/connect-peer":
            return self._handle_connect_peer()
        if path == "/send-peer":
            return self._handle_send_peer()
        if path == "/broadcast-channel" or path == "/post-channel-message":
            # both endpoints do the same: broadcast P2P to members of channel
            return self._handle_broadcast_channel()
        if path == "/join-channel":
            return self._handle_join_channel()
        if path == "/leave-channel":
            return self._handle_leave_channel()
        if path == "/create-channel":
            return self._handle_create_channel()
        if path == "/delete-channel":
            length = int(self.headers.get("Content-Length", 0))
            body = self.rfile.read(length).decode("utf-8")
            return self._handle_delete_channel(body)

        if path == "/invite-to-channel":
            return self._handle_invite_to_channel()
        if path == "/receive-invite":
            return self._handle_receive_invite()
        if path == "/accept-invite":
            return self._handle_accept_invite()
        if path == "/decline-invite":
            return self._handle_decline_invite()
        if path == "/submit-info":
            return self._handle_submit_info()
        if path == "/sync-request":
            return self._handle_sync_request()
        if path == "/sync-data":
            return self._handle_sync_data()

        # proxy POSTs to tracker (optional convenience)
        if path in ("/get-list", "/join-channel", "/post-channel-message", "/get-channels"):
            return self._proxy_to_tracker(self.path, method="POST")

        return self._json(404, {"error": "Not Found"})

    # ---------------------------
    # Handlers
    # ---------------------------
    def _handle_register(self):
        """Called by tracker when user logs in and instructs client to register."""
        data = self._read_json()
        username = data.get("username")
        sessionid = data.get("sessionid")
        tracker = data.get("tracker")

        if not tracker:
            return self._json(400, {"error": "tracker missing"})

        # --- Fix localhost tracker IP ---
        try:
            if tracker.startswith("http://127.0.0.1") or tracker.startswith("http://localhost"):
                tracker_ip = getattr(self.server, "local_ip", None)
                if tracker_ip:
                    tracker = tracker.replace("127.0.0.1", tracker_ip).replace("localhost", tracker_ip)
        except Exception:
            pass

        # --- Save runtime info ---
        self.server.username = username
        self.server.sessionid = sessionid
        self.server.tracker_url = tracker
        globals()["DEFAULT_TRACKER"] = tracker
        globals()["USERNAME"] = username

        log("[REGISTER]", f"username={username}, tracker={tracker}, sessionid={sessionid}", ANSI_GREEN)

        # --- Save local current_user ---
        write_json_file(CURRENT_USER_FILE, {"username": username, "sessionid": sessionid})

        # --- Submit info to tracker (include local channels) ---
        try:
            ip = getattr(self.server, "local_ip", None)
            p2p_port = getattr(self.server, "p2p_port", None)
            local_channels = load_channels_local()
            payload = {
                "username": username,
                "ip": ip,
                "port": p2p_port,
                "channels": local_channels
            }
            log("[Client]", f"🔁 Submitting info to tracker {tracker} -> {payload}", ANSI_CYAN)
            r = requests.post(
                tracker.rstrip("/") + "/submit-info",
                json=payload,
                cookies={"sessionid": sessionid} if sessionid else {},
                timeout=5
            )
            if r.status_code == 200:
                log("[Client]", f"✅ /submit-info success: {r.json()}", ANSI_GREEN)
                time.sleep(0.6)
            else:
                log("[Client]", f"⚠️ /submit-info failed: {r.status_code} {r.text[:120]!s}", ANSI_YELLOW)
        except Exception as e:
            log("[Client]", f"❌ Error during submit-info: {e}", ANSI_RED)

        # --- Fetch peers list ---
        try:
            cookies = {"sessionid": sessionid} if sessionid else {}
            r = requests.get(tracker.rstrip("/") + "/get-list", cookies=cookies, timeout=6)
            if r.status_code == 200:
                peers = r.json()
                save_peers_local(peers)
                log("[Client]", f"✅ peers saved ({len(peers)})", ANSI_GREEN)
        except Exception as e:
            log("[Client]", f"⚠️ Could not fetch peers: {e}", ANSI_YELLOW)

        # --- Load channels from tracker (for first-time sync) ---
        try:
            time.sleep(0.8)
            r = requests.get(tracker.rstrip("/") + "/get-channels", cookies={"sessionid": sessionid}, timeout=5)
            if r.status_code == 200:
                chs = r.json()
                save_channels_local(chs)
                log("[Register]", f"✅ Loaded {len(chs)} channels from tracker", ANSI_CYAN)
        except Exception as e:
            log("[Register]", f"⚠️ Could not load channels: {e}", ANSI_YELLOW)



        # =========================
        # AUTO-CREATE DEFAULT CHANNEL (#general)
        # =========================
        try:
            from pathlib import Path
            import json, time

            channels = load_channels_local()
            if "general" not in channels:
                print("[Auto] 🌐 Creating default channel #general")

                # Gửi yêu cầu tạo channel lên tracker
                tracker_url = getattr(self.server, "tracker_url", None)
                if tracker_url:
                    cookies = {
                        "sessionid": getattr(self.server, "sessionid", ""),
                        "auth": "true",
                        "username": getattr(self.server, "username", "")
                    }
                    payload = {"channel": "general"}
                    try:
                        resp = requests.post(
                            tracker_url.rstrip("/") + "/create-channel",
                            json=payload,
                            cookies=cookies,
                            headers={"Content-Type": "application/json"},
                            timeout=5
                        )
                        print(f"[Auto] Tracker create #general → {resp.status_code}")
                    except Exception as e:
                        print(f"[Auto] ⚠️ Failed to create #general on tracker: {e}")

                # Lưu vào local channels
                channels["general"] = {"owner": getattr(self.server, "username", ""), "members": []}
                save_channels_local(channels)

                # Tạo file tin nhắn mặc định
                chat_dir = Path("chats")
                chat_dir.mkdir(exist_ok=True)
                general_path = chat_dir / "general.json"
                if not general_path.exists():
                    with open(general_path, "w", encoding="utf-8") as f:
                        json.dump([
                            {
                                "sender": "System",
                                "content": "👋 Welcome to #general — your default chat room!",
                                "timestamp": time.strftime("%Y-%m-%d %H:%M:%S")
                            }
                        ], f, indent=2, ensure_ascii=False)
                print("[Auto] ✅ Default channel #general initialized")

        except Exception as e:
            print(f"[Auto] ⚠️ Failed to ensure default channel: {e}")



        time.sleep(1.0)
        
        self._auto_sync_all_channels()

        return self._json(200, {"status": "register_received"})

    def _handle_force_update(self):
        """Called by tracker to force peer list refresh"""
        sessionid = None
        if os.path.exists(CURRENT_USER_FILE):
            ud = read_json_file(CURRENT_USER_FILE, {})
            sessionid = ud.get("sessionid")
        cookies = {}
        if sessionid:
            cookies = {"sessionid": sessionid}
        tracker = getattr(self.server, "tracker_url", None) or globals().get("DEFAULT_TRACKER")
        if not tracker:
            return self._json(400, {"error": "no tracker configured"})
        try:
            r = requests.get(tracker.rstrip("/") + "/get-list", cookies=cookies, timeout=6)
            if r.status_code == 200:
                peers = r.json()
                save_peers_local(peers)
                return self._json(200, {"status": "peers_updated", "count": len(peers)})
            return self._json(r.status_code, {"error": r.text})
        except Exception as e:
            return self._json(500, {"error": str(e)})

    def _handle_clear_session(self):
        # remove local files
        for fn in (CURRENT_USER_FILE, PEERS_FILE):
            try:
                if os.path.exists(fn):
                    os.remove(fn)
            except Exception:
                pass
        self.server.username = None
        self.server.sessionid = None
        self.server.tracker_url = None
        return self._json(200, {"status": "session_cleared"})

    def _handle_connect_peer(self):
        data = self._read_json()
        ip = data.get("ip")
        port = int(data.get("port", 0))
        message = data.get("message", "Hello")
        if not ip or not port:
            return self._json(400, {"error": "missing ip/port"})
        res = send_tcp_json(ip, port, {"type": "message", "channel": "_direct", "from": getattr(self.server, "username", "me"), "content": message})
        return self._json(200, res)

    def _handle_send_peer(self):
        """Gửi tin nhắn riêng giữa 2 peer (private chat P2P).
        Lookup peer ip/port from tracker first, fallback to local cache.
        """
        data = self._read_json()
        ip = data.get("ip")
        port = int(data.get("port", 0))
        msg = data.get("message", "")
        sender = getattr(self.server, "username", "me")

        # If ip/port not provided, try to resolve username provided as 'username' field
        if (not ip or not port) and data.get("username"):
            target_user = data.get("username")
            # try tracker
            tracker = getattr(self.server, "tracker_url", None) or globals().get("DEFAULT_TRACKER")
            sessionid = getattr(self.server, "sessionid", None)
            peers = None
            cookies = {"sessionid": sessionid} if sessionid else {}
            if tracker:
                try:
                    r = requests.get(tracker.rstrip("/") + "/get-list", cookies=cookies, timeout=4)
                    if r.status_code == 200:
                        peers = r.json()
                except Exception:
                    pass
            if peers is None:
                peers = load_peers_local()
            info = peers.get(target_user)
            if info:
                ip = ip or info.get("ip")
                try:
                    port = port or int(info.get("port", 0))
                except Exception:
                    port = port or 0

        # identify receiver username (if possible)
        receiver = None
        if ip and port:
            peers_lookup = None
            # try tracker for mapping
            tracker = getattr(self.server, "tracker_url", None) or globals().get("DEFAULT_TRACKER")
            sessionid = getattr(self.server, "sessionid", None)
            cookies = {"sessionid": sessionid} if sessionid else {}
            if tracker:
                try:
                    r = requests.get(tracker.rstrip("/") + "/get-list", cookies=cookies, timeout=4)
                    if r.status_code == 200:
                        peers_lookup = r.json()
                except Exception:
                    peers_lookup = None
            if peers_lookup is None:
                peers_lookup = load_peers_local()

            for uname, info in peers_lookup.items():
                try:
                    if info.get("ip") == ip and int(info.get("port")) == int(port):
                        receiver = uname
                        break
                except Exception:
                    continue

        receiver = receiver or f"{ip}:{port}"

        if not ip or not port or not msg:
            return self._json(400, {"error": "missing ip/port/message"})

        payload = {
            "type": "message",
            "channel": "_direct",
            "from": sender,
            "to": receiver,
            "content": msg,
            "timestamp": now_ts()
        }

        log("[DIRECT_SEND]", f"{sender} -> {receiver} ({ip}:{port}) | {msg}", ANSI_CYAN)
        res = send_tcp_json(ip, port, payload, timeout=5)

        # --- Lưu local ---
        append_channel_message_local("_direct", sender, receiver, msg)

        return self._json(200, {"status": "sent", "peer": f"{ip}:{port}", "result": res})



    # -----------------------------
    # 🔄 SYNC REQUEST HANDLER (Peer -> Peer)
    # -----------------------------
    def _handle_sync_request(self):
        """Peer (HTTP) yêu cầu lịch sử channel; trả về messages JSON.
        NOTE: nếu peer dùng TCP, họ sẽ nhận sync_data qua TCP. Đây là handler cho HTTP-based sync.
        """
        try:
            length = int(self.headers.get("Content-Length", 0) or 0)
            body = self.rfile.read(length).decode("utf-8") if length else "{}"
            data = json.loads(body)
            channel = data.get("channel")

            if not channel:
                return self._json(400, {"error": "missing channel"})

            # Lấy lịch sử từ file local
            messages = read_channel_messages_local(channel)

            log("[SYNC_SEND]", f"📤 (HTTP) Sent {len(messages)} messages for #{channel} to {self.client_address}", ANSI_CYAN)
            return self._json(200, {"status": "ok", "channel": channel, "messages": messages})
        except Exception as e:
            log("[SYNC_SEND]", f"❌ Error: {e}", ANSI_RED)
            return self._json(500, {"error": str(e)})


    # -----------------------------
    # 📥 SYNC DATA HANDLER (Peer nhận dữ liệu)
    # -----------------------------
    def _handle_sync_data(self):
        """Peer gửi dữ liệu lịch sử (HTTP POST) — lưu/merge vào local file."""
        try:
            length = int(self.headers.get("Content-Length", 0) or 0)
            body = self.rfile.read(length).decode("utf-8") if length else "{}"
            data = json.loads(body)
            channel = data.get("channel")
            messages = data.get("messages", [])

            if not channel:
                return self._json(400, {"error": "Missing channel"})

            fn = os.path.join(MSG_DIR, f"{channel}.json")
            # Merge: đọc hiện tại, thêm những message chưa có (so sánh full dict)
            existing = read_json_file(fn, [])
            if not isinstance(existing, list):
                existing = []

            before = len(existing)
            for m in messages:
                if m not in existing:
                    existing.append(m)
            write_json_file(fn, existing)
            after = len(existing)

            log("[SYNC_RECV]", f"📥 (HTTP) Received {len(messages)} messages for #{channel} from {self.client_address} (added {after - before})", ANSI_GREEN)
            return self._json(200, {"status": "ok", "added": after - before})
        except Exception as e:
            log("[SYNC_RECV]", f"❌ Error: {e}", ANSI_RED)
            return self._json(500, {"error": str(e)})



    def _handle_broadcast_channel(self):
        """Broadcast message to all peers in channel (P2P).
        Now prefers to fetch channel & peer info from tracker (fresh), falling back to local files.
        """
        data = self._read_json()
        channel = data.get("channel")
        message = data.get("message") or data.get("content")
        sender = getattr(self.server, "username", None)

        if not channel or message is None:
            return self._json(400, {"error": "missing channel or message"})

        sender_name = str(sender or "unknown")

        # Try to get channels + peers from tracker first
        tracker = getattr(self.server, "tracker_url", None) or globals().get("DEFAULT_TRACKER")
        sessionid = getattr(self.server, "sessionid", None)

        channels = None
        peers = None
        cookies = {"sessionid": sessionid} if sessionid else {}

        if tracker:
            try:
                # get channels
                rch = requests.get(tracker.rstrip("/") + "/get-channels", cookies=cookies, timeout=4)
                if rch.status_code == 200:
                    channels = rch.json()
                # get peers
                rpe = requests.get(tracker.rstrip("/") + "/get-list", cookies=cookies, timeout=4)
                if rpe.status_code == 200:
                    peers = rpe.json()
            except Exception as e:
                log("[Broadcast->Tracker]", f"⚠️ tracker unreachable: {e}", ANSI_YELLOW)

        # Fallback to local files if tracker failed/unavailable
        if channels is None:
            channels = load_channels_local()
        if peers is None:
            peers = load_peers_local()

        if channel not in channels:
            return self._json(404, {"error": f"channel '{channel}' not found"})

        members = channels[channel].get("members", [])

        payload = build_message_payload(channel, sender_name, message)
        results = []
        log("[DEBUG]", f"Broadcast channel={channel} (use_tracker={'yes' if tracker else 'no'}) members={members} peers_keys={list(peers.keys())}")

        for member in members:
            member = str(member)
            if member == sender_name:
                continue

            info = peers.get(member)
            if not info:
                results.append({"member": member, "status": "missing_peer_info"})
                continue

            ip = info.get("ip")
            try:
                port = int(info.get("port", 0))
            except Exception:
                port = 0

            if not ip or not port:
                results.append({"member": member, "status": "invalid_ip_port"})
                continue

            # skip self
            if ip == getattr(self.server, "local_ip", None) and port == getattr(self.server, "p2p_port", None):
                continue

            res = send_tcp_json(ip, port, payload, timeout=5)
            results.append({"member": member, "ip": ip, "port": port, "result": res})
            log("[CHANNEL_SEND]", f"To {member} @ {ip}:{port} | #{channel} | {message[:80]}", ANSI_MAGENTA)

        # save locally
        append_channel_message_local(channel, sender_name, "@all", message)
        return self._json(200, {"status": "broadcasted", "channel": channel, "sent_to": results})




    def _handle_create_channel(self):
        data = self._read_json()
        channel = (data.get("channel") or "").strip()
        username = getattr(self.server, "username", None)
        if not channel or not username:
            return self._json(400, {"error": "missing channel or username"})
        channels = load_channels_local()
        if channel in channels:
            return self._json(200, {"status": "exists"})
        channels[channel] = {"owner": username, "members": [username]}
        save_channels_local(channels)
        log("[Channel]", f"➕ {username} created channel '{channel}'", ANSI_GREEN)
        return self._json(200, {"status": "created", "channel": channel, "owner": username})

    def _handle_join_channel(self):
        """Join channel locally, update tracker, then request sync from peers."""
        data = self._read_json()
        channel = (data.get("channel") or "").strip()
        if not channel:
            return self._json(400, {"error": "missing channel"})
        username = getattr(self.server, "username", None)
        if not username:
            return self._json(401, {"error": "unauthorized"})

        # --- Join locally ---
        channels = load_channels_local()
        if channel not in channels:
            channels[channel] = {"owner": None, "members": []}
        members = channels[channel].get("members", [])
        if username not in members:
            members.append(username)
            channels[channel]["members"] = members
            save_channels_local(channels)
            log("[Channel]", f"✅ {username} joined locally #{channel}", ANSI_GREEN)

        # --- Notify tracker ---
        tracker = getattr(self.server, "tracker_url", None) or globals().get("DEFAULT_TRACKER")
        sessionid = getattr(self.server, "sessionid", None)
        if tracker and sessionid:
            try:
                time.sleep(0.4)
                r = requests.post(
                    tracker.rstrip("/") + "/join-channel",
                    json={"channel": channel},
                    cookies={"sessionid": sessionid},
                    timeout=5
                )
                log("[Join->Tracker]", f"{r.status_code} {r.text[:120]!s}", ANSI_CYAN)
            except Exception as e:
                log("[Join->Tracker]", f"⚠️ {e}", ANSI_YELLOW)

        # --- Retry load peers before sync ---
        peers = load_peers_local()
        if not peers:
            time.sleep(1)
            peers = load_peers_local()

        # --- Sync messages from peers ---
        time.sleep(0.5)
        channels_local = load_channels_local()
        members = channels_local.get(channel, {}).get("members", [])

        if not members or len(members) <= 1:
            log("[SYNC_REQ]", f"⚠️ Không có peers khác trong #{channel} để sync.", ANSI_YELLOW)
            return self._json(200, {"status": "joined", "channel": channel, "user": username})

        log("[SYNC_REQ]", f"📡 Thử sync với {len(members)-1} peers trong #{channel}", ANSI_BLUE)
        for attempt in range(3):
            for member in members:
                if member == username:
                    continue
                info = peers.get(member)
                if not info:
                    continue
                ip = info.get("ip")
                port = int(info.get("port", 0))
                if not ip or not port:
                    continue
                if ip == getattr(self.server, "local_ip", None) and port == getattr(self.server, "p2p_port", None):
                    continue
                payload = {"type": "sync_request", "channel": channel}
                log("[SYNC_REQ]", f"📨 Requesting sync #{channel} from {member} ({ip}:{port}) [try {attempt+1}/3]", ANSI_BLUE)
                send_tcp_json(ip, port, payload, timeout=5)

            fn = os.path.join(MSG_DIR, f"{channel}.json")
            if os.path.exists(fn):
                log("[SYNC_REQ]", f"✅ Sync success: loaded {channel}.json", ANSI_GREEN)
                break
            time.sleep(1.5)

        if not os.path.exists(os.path.join(MSG_DIR, f"{channel}.json")):
            log("[SYNC_REQ]", f"⚠️ Sync failed, chưa có file tin nhắn cho #{channel}", ANSI_YELLOW)

        return self._json(200, {"status": "joined", "channel": channel, "user": username})



    def _auto_sync_all_channels(self):
        """Tự động sync tin nhắn cho tất cả các channel hiện có."""
        channels = load_channels_local()
        peers = load_peers_local()
        username = getattr(self.server, "username", None)

        if not channels or not peers:
            log("[AutoSync]", "⚠️ No channels or peers to sync", ANSI_YELLOW)
            return

        for ch, meta in channels.items():
            members = meta.get("members", [])
            if not members or len(members) <= 1:
                continue
            log("[AutoSync]", f"🔄 Syncing channel #{ch} ({len(members)} members)", ANSI_CYAN)
            for member in members:
                if member == username:
                    continue
                info = peers.get(member)
                if not info:
                    continue
                ip = info.get("ip")
                port = int(info.get("port", 0))
                if not ip or not port:
                    continue
                payload = {"type": "sync_request", "channel": ch}
                log("[AutoSync]", f"📨 Sending sync request for #{ch} to {member} ({ip}:{port})", ANSI_BLUE)
                send_tcp_json(ip, port, payload, timeout=5)
                time.sleep(0.3)




    def _handle_leave_channel(self):
        """
        Xử lý khi user rời khỏi channel.
        Thêm delay và retry để tránh xung đột khi gửi tới tracker.
        """
        data = self._read_json()
        channel = (data.get("channel") or "").strip()
        username = getattr(self.server, "username", None)

        if not channel or not username:
            return self._json(400, {"error": "missing channel or username"})

        channels = load_channels_local()
        if channel not in channels:
            return self._json(404, {"error": "channel not found"})

        members = channels[channel].get("members", [])
        if username in members:
            members = [m for m in members if m != username]
            channels[channel]["members"] = members
            save_channels_local(channels)
            log("[Channel]", f"🚪 {username} left #{channel}", ANSI_YELLOW)

        tracker = getattr(self.server, "tracker_url", None) or globals().get("DEFAULT_TRACKER")
        sessionid = getattr(self.server, "sessionid", None)
        cookies = {"sessionid": sessionid} if sessionid else {}

        if tracker and sessionid:
            try:
                time.sleep(0.6)
                r = safe_tracker_post(tracker.rstrip("/") + "/leave-channel",
                                      json={"channel": channel},
                                      cookies=cookies,
                                      timeout=6,
                                      retries=3,
                                      delay=0.5)
                if r.status_code == 200:
                    log("[Leave->Tracker]", f"✅ left #{channel}", ANSI_GREEN)
                else:
                    log("[Leave->Tracker]", f"⚠️ tracker response {r.status_code}", ANSI_YELLOW)
            except Exception as e:
                log("[Leave->Tracker]", f"⚠️ {e}", ANSI_RED)

        return self._json(200, {"status": "left", "channel": channel})
    

    def _handle_delete_channel(self, body):
        try:
            data = json.loads(body)
            channel = data.get("channel")
            if not channel:
                return self._json(400, {"error": "missing channel"})

            # --- Load local channels ---
            channels = load_channels_local()
            if channel in channels:
                del channels[channel]
                save_channels_local(channels)
                print(f"[Channel] 🗑 Local channel '{channel}' deleted")
            else:
                print(f"[Channel] ⚠️ Local channel '{channel}' not found (still deleting on tracker)")

            # --- 🧹 Delete local message history file ---
            try:
                msg_dir = os.path.join(DB_DIR, "messages")
                msg_file = os.path.join(msg_dir, f"{channel}.json")
                if os.path.exists(msg_file):
                    os.remove(msg_file)
                    print(f"[Channel] 🗑 Deleted message history file: {msg_file}")
                else:
                    print(f"[Channel] ℹ️ No message history found for '{channel}'")
            except Exception as e:
                print(f"[Channel] ⚠️ Could not delete message file for '{channel}': {e}")

            # --- Forward to tracker ---
            tracker_url = getattr(self.server, "tracker_url", None)
            if not tracker_url:
                return self._json(500, {"error": "no tracker url"})

            cookies = {
                "sessionid": getattr(self.server, "sessionid", ""),
                "auth": "true",
                "username": getattr(self.server, "username", "")
            }
            payload = {"channel": channel}

            print(f"[Delete->Tracker] 🔁 POST {tracker_url}/delete-channel with {payload}")
            resp = requests.post(
                tracker_url.rstrip("/") + "/delete-channel",
                json=payload,
                cookies=cookies,
                headers={"Content-Type": "application/json"},
                timeout=5
            )
            print(f"[Delete->Tracker] ✅ {resp.status_code}: {resp.text}")
            return self._json(200, {"status": "deleted", "channel": channel})

        except Exception as e:
            print(f"[Error] delete-channel handler failed: {e}")
            return self._json(500, {"error": str(e)})





    def _handle_invite_to_channel(self):
        """Gửi lời mời tham gia channel qua P2P + đồng bộ tracker."""
        data = self._read_json()
        channel = (data.get("channel") or "").strip()
        target_user = (data.get("username") or "").strip()
        inviter = getattr(self.server, "username", None)

        if not channel or not target_user or not inviter:
            return self._json(400, {"error": "missing fields"})

        tracker = getattr(self.server, "tracker_url", None) or globals().get("DEFAULT_TRACKER")
        sessionid = getattr(self.server, "sessionid", None)
        peers = None
        cookies = {"sessionid": sessionid} if sessionid else {}

        # --- Lấy danh sách peers (GET, không POST) ---
        if tracker:
            try:
                r = requests.get(tracker.rstrip("/") + "/get-list", cookies=cookies, timeout=6)
                if r and r.status_code == 200:
                    peers = r.json()
                    log("[Invite->Tracker]", f"✅ Loaded peers ({len(peers)})", ANSI_CYAN)
            except Exception as e:
                log("[Invite->Tracker]", f"⚠️ tracker unreachable: {e}", ANSI_YELLOW)

        if peers is None:
            peers = load_peers_local()

        peer_info = peers.get(target_user)
        if not peer_info:
            return self._json(404, {"error": f"user '{target_user}' not found (offline?)"})

        ip = peer_info.get("ip")
        port = int(peer_info.get("port", 0)) if peer_info.get("port") else 0

        if not ip or not port:
            return self._json(400, {"error": "invalid target peer info"})
        if target_user == inviter:
            return self._json(400, {"error": "cannot invite yourself"})

        payload = {"type": "invite", "channel": channel, "owner": inviter, "timestamp": now_ts()}

        time.sleep(0.5)
        res = send_tcp_json(ip, port, payload, timeout=4)
        log("[Invite]", f"📨 Sent invite {inviter} -> {target_user} ({ip}:{port}) | {res}", ANSI_CYAN)

        # --- Đồng bộ tracker ---
        try:
            local_channels = load_channels_local()
            payload_sync = {
                "username": inviter,
                "ip": getattr(self.server, "local_ip", None),
                "port": getattr(self.server, "p2p_port", None),
                "channels": local_channels
            }
            time.sleep(0.6)
            r = safe_tracker_post(tracker.rstrip("/") + "/submit-info",
                                json=payload_sync, cookies=cookies, timeout=6, retries=3, delay=0.5)
            if r.status_code == 200:
                log("[InviteSync]", f"✅ Tracker sync ok", ANSI_GREEN)
            else:
                log("[InviteSync]", f"⚠️ Tracker sync failed {r.status_code}", ANSI_YELLOW)
        except Exception as e:
            log("[InviteSync]", f"❌ Error syncing invite info: {e}", ANSI_RED)

        # --- Reload peers sau sync ---
        try:
            r = requests.get(tracker.rstrip("/") + "/get-list", cookies=cookies, timeout=5)
            if r.status_code == 200:
                save_peers_local(r.json())
                log("[InviteSync]", f"🔄 Reloaded peers after invite", ANSI_CYAN)
        except Exception as e:
            log("[InviteSync]", f"⚠️ Reload peers failed: {e}", ANSI_YELLOW)

        return self._json(200, {"status": "invite_sent", "result": res})




    def _handle_receive_invite(self):
        data = self._read_json()
        ch = data.get("channel")
        frm = data.get("from")
        if not ch or not frm:
            return self._json(400, {"error": "missing fields"})
        pending = read_json_file(PENDING_INVITES_FILE, [])
        if not isinstance(pending, list):
            pending = []
        # dedupe
        if not any(p.get("channel") == ch and p.get("owner") == frm for p in pending):
            pending.append({"channel": ch, "owner": frm, "timestamp": now_ts()})
            write_json_file(PENDING_INVITES_FILE, pending)
            log("[Invite]", f"Received invite from {frm} to join #{ch}", ANSI_GREEN)
        else:
            log("[Invite]", f"Duplicate receive-invite ignored for #{ch} from {frm}", ANSI_YELLOW)
        return self._json(200, {"status": "received"})

    def _handle_accept_invite(self):
        """Xử lý khi user chấp nhận lời mời kênh + đồng bộ và sync tin nhắn."""
        data = self._read_json()
        channel = (data.get("channel") or "").strip()

        username = getattr(self.server, "username", None)
        if not username:
            user_info = read_json_file(CURRENT_USER_FILE, {})
            username = user_info.get("username")

        if not channel or not username:
            return self._json(400, {"error": "missing channel or username"})

        channels = load_channels_local()
        if channel not in channels:
            channels[channel] = {"owner": None, "members": []}
        members = channels[channel].get("members", [])
        added = False
        if username not in members:
            members.append(username)
            channels[channel]["members"] = members
            save_channels_local(channels)
            added = True
            log("[Invite]", f"✅ Added {username} to members of #{channel}", ANSI_GREEN)

        # Xoá pending invite
        pending = read_json_file(PENDING_INVITES_FILE, [])
        new_pending = [p for p in pending if p.get("channel") != channel]
        write_json_file(PENDING_INVITES_FILE, new_pending)

        tracker = getattr(self.server, "tracker_url", None) or globals().get("DEFAULT_TRACKER")
        sessionid = getattr(self.server, "sessionid", None)
        ip = getattr(self.server, "local_ip", None)
        p2p_port = getattr(self.server, "p2p_port", None)
        ch_local = load_channels_local()

        if not tracker:
            log("[InviteSync]", "⚠️ No tracker configured, skip sync", ANSI_YELLOW)
            return self._json(200, {"status": "joined", "channel": channel, "added": added})

        # --- Gửi cập nhật lên tracker ---
        try:
            payload = {
                "channel": channel,
                "username": username,
                "ip": ip or get_local_ip(),
                "port": p2p_port,
                "channels": ch_local
            }
            r = safe_tracker_post(tracker.rstrip("/") + "/submit-info",
                                json=payload, cookies={"sessionid": sessionid} if sessionid else {},
                                timeout=6, retries=3, delay=0.5)
            if r.status_code == 200:
                log("[InviteSync]", f"✅ Synced channels to tracker", ANSI_GREEN)
            else:
                log("[InviteSync]", f"⚠️ Tracker update failed {r.status_code}", ANSI_YELLOW)
        except Exception as e:
            log("[InviteSync]", f"❌ Tracker sync error: {e}", ANSI_RED)

        time.sleep(1.0)
        # --- Join channel trên tracker ---
        try:
            r = safe_tracker_post(tracker.rstrip("/") + "/join-channel",
                                json={"channel": channel},
                                cookies={"sessionid": sessionid} if sessionid else {},
                                timeout=6, retries=3, delay=0.5)
            log("[Accept->Tracker]", f"{r.status_code} {r.text[:200]!s}", ANSI_CYAN)
        except Exception as e:
            log("[Accept->Tracker]", f"⚠️ {e}", ANSI_YELLOW)

        # --- Đồng bộ tin nhắn từ peers ---
        time.sleep(0.8)
        peers = load_peers_local()
        channels_local = load_channels_local()
        members = channels_local.get(channel, {}).get("members", [])
        if len(members) > 1:
            for member in members:
                if member == username:
                    continue
                info = peers.get(member)
                if not info:
                    continue
                ip = info.get("ip")
                port = int(info.get("port", 0))
                if not ip or not port:
                    continue
                payload = {"type": "sync_request", "channel": channel}
                log("[InviteSync]", f"📨 Requesting sync #{channel} from {member} ({ip}:{port})", ANSI_BLUE)
                send_tcp_json(ip, port, payload, timeout=5)

        return self._json(200, {"status": "joined", "channel": channel, "added": added})




    def _handle_decline_invite(self):
        data = self._read_json()
        channel = (data.get("channel") or "").strip()
        if not channel:
            return self._json(400, {"error": "missing channel"})
        pending = read_json_file(PENDING_INVITES_FILE, [])
        pending = [p for p in pending if p.get("channel") != channel]
        write_json_file(PENDING_INVITES_FILE, pending)
        log("[Invite]", f"Declined invite to #{channel}", ANSI_YELLOW)
        return self._json(200, {"status": "declined", "channel": channel})
    
    def _handle_get_list(self):
        """
        Proxy request to tracker to get current peer list.
        """
        tracker = getattr(self.server, "tracker_url", None) or globals().get("DEFAULT_TRACKER")
        if not tracker:
            return self._json(500, {"error": "no tracker registered"})
        sessionid = getattr(self.server, "sessionid", None)
        cookies = {}
        if sessionid:
            cookies = {"sessionid": sessionid}
        try:
            url = tracker.rstrip("/") + "/get-list"
            r = requests.get(url, cookies=cookies, timeout=5)
            if r.status_code == 200:
                return self._json(200, r.json())
            else:
                return self._json(r.status_code, {"error": "tracker error"})
        except Exception as e:
            log("[GetList]", f"❌ {e}", ANSI_RED)
            return self._json(500, {"error": str(e)})


    def _handle_submit_info(self):
        """
        Save/update peer + channels.
        Expected peers format (kept): { "alice": {"ip": "192.168.x.x", "port": 6001}, ... }
        """
        data = self._read_json()
        username = data.get("username")
        ip = data.get("ip")
        port = data.get("port")

        if not username or not ip or not port:
            return self._json(400, {"error": "missing username/ip/port"})

        # --- Save peer by username (overwrite existing endpoint for that username) ---
        peers = load_peers_local()
        peers[str(username)] = {"ip": ip, "port": int(port)}
        save_peers_local(peers)

        # --- Merge channel info (unchanged) ---
        channels = data.get("channels", {})
        if channels:
            ch_local = load_channels_local()
            for ch, meta in channels.items():
                if ch not in ch_local:
                    ch_local[ch] = meta
                else:
                    local_members = set(ch_local[ch].get("members", []))
                    remote_members = set(meta.get("members", []))
                    ch_local[ch]["members"] = list(local_members | remote_members)
                    if not ch_local[ch].get("owner") and meta.get("owner"):
                        ch_local[ch]["owner"] = meta.get("owner")
            save_channels_local(ch_local)

        log("[SubmitInfo]", f"✅ Updated info for {username} ({ip}:{port})", ANSI_CYAN)
        return self._json(200, {"status": "ok", "username": username})






    def _proxy_to_tracker(self, path: str, method: str = "GET"):
        """Forward request to tracker using saved sessionid"""
        tracker = getattr(self.server, "tracker_url", None) or globals().get("DEFAULT_TRACKER")
        if not tracker:
            return self._json(400, {"error": "tracker not configured"})
        sessionid = getattr(self.server, "sessionid", None)
        cookies = {}
        if sessionid:
            cookies = {"sessionid": sessionid}
        url = tracker.rstrip("/") + path
        try:
            if method == "GET":
                r = requests.get(url, cookies=cookies, timeout=6)
            else:
                length = int(self.headers.get("Content-Length", 0) or 0)
                data = self.rfile.read(length) if length else b""
                # forward raw body for POST (tracker expects JSON)
                r = requests.post(url, cookies=cookies, data=data, timeout=8)
            # forward response
            self.send_response(r.status_code)
            self._set_cors()
            content_type = r.headers.get("Content-Type", "application/json")
            self.send_header("Content-Type", content_type)
            body = r.content
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        except Exception as e:
            return self._json(500, {"error": f"proxy failed: {e}"})

# ------------ Server bootstrap ------------
def run_server(http_port: int, p2p_port: int):
    local_ip = get_local_ip()
    log("[Client]", f"Starting HTTP API on {local_ip}:{http_port} (P2P TCP on {p2p_port})", ANSI_GREEN)

    handler = ClientHandler
    server = socketserver.ThreadingTCPServer(("0.0.0.0", http_port), handler)
    server.allow_reuse_address = True

    # attach metadata to server object (used by handlers)
    server.local_ip = local_ip
    server.http_port = http_port
    server.p2p_port = p2p_port
    server.username = None
    server.sessionid = None
    server.tracker_url = globals().get("DEFAULT_TRACKER")

    # set global active server
    global ACTIVE_SERVER
    ACTIVE_SERVER = server

    # start P2P listener thread
    stop_event = threading.Event()
    t = threading.Thread(target=p2p_tcp_listener, args=("0.0.0.0", p2p_port, stop_event), daemon=True)
    t.start()

    # start autosync peers
    auto_update_peers_periodic(60)

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        log("[Client]", "Stopping server...", ANSI_YELLOW)
        stop_event.set()
        try:
            server.shutdown()
            server.server_close()
        except Exception:
            pass

# ------------ CLI ------------
if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="P2P Chat Client (channel = P2P)")
    parser.add_argument("--port", type=int, required=True, help="HTTP API port (client local)")
    parser.add_argument("--p2p", type=int, default=None, help="P2P TCP port (default: port+1)")
    parser.add_argument("--tracker", type=str, default=None, help="Optional default tracker URL (http://ip:port)")
    args = parser.parse_args()

    http_port = args.port
    p2p_port = args.p2p or (http_port + 1)
    if args.tracker:
        globals()["DEFAULT_TRACKER"] = args.tracker

    run_server(http_port, p2p_port)
