# ==============================================
# sampleapp_fixed.py
# Hybrid Chat Backend – Phase 1 (Client-Server)
# (Refactored channel logic + small hardening)
# ==============================================

import json
import argparse
import re
import requests
import socket
import os
import urllib.parse
from datetime import datetime
from daemon import WeApRous, create_backend
from daemon.session_manager import SessionManager
from daemon.tracker import (
    load_peers, save_peers, add_peer, remove_peer, extract_session
)

DB_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "db"))

# Đảm bảo thư mục tồn tại (phòng khi chạy lần đầu)
os.makedirs(DB_DIR, exist_ok=True)
# ========================
# Helper: notify all clients
# ========================
def notify_all_clients(peers):
    """Gửi thông báo đến tất cả client khi có thay đổi peers"""
    for username, info in peers.items():
        try:
            ip = info["ip"]
            port = int(info["port"]) - 1  # HTTP port = P2P port - 1
            url = f"http://{ip}:{port}/force-update"
            requests.post(url, timeout=3)
            print(f"[Notify] 🔔 Sent /force-update to {username} ({ip}:{port})")
        except Exception as e:
            print(f"[Notify] ⚠️ Could not notify {username}: {e}")

# ========================
# GLOBALS
# ========================
try:
    hostname = socket.gethostname()
    local_ip = socket.gethostbyname(hostname)
except Exception:
    local_ip = "127.0.0.1"

DEFAULT_TRACKER = f"http://{local_ip}:9001"
print(f"[Backend] Tracker set to {DEFAULT_TRACKER}")

DEFAULT_PORT = 8888
session_mgr = SessionManager(expiry=3000)


# ========================
# Utilities for channels (file-backed)
# ========================
def _ensure_db_dirs():
    os.makedirs("db", exist_ok=True)
    os.makedirs("db/channel_messages", exist_ok=True)

def load_channels():
    _ensure_db_dirs()
    channels_file = "db/channels.json"
    try:
        if os.path.exists(channels_file):
            with open(channels_file, "r", encoding="utf-8") as f:
                content = f.read().strip()
                if content:
                    return json.loads(content)
        return {}
    except Exception as e:
        print(f"[Channel] ⚠️ load_channels error: {e}")
        return {}

def save_channels(channels):
    _ensure_db_dirs()
    channels_file = "db/channels.json"
    with open(channels_file, "w", encoding="utf-8") as f:
        json.dump(channels, f, indent=2, ensure_ascii=False)

def channel_exists(channel):
    channels = load_channels()
    return channel in channels

def get_channel_meta(channel):
    channels = load_channels()
    return channels.get(channel)

def append_channel_message(channel, sender, content):
    _ensure_db_dirs()
    fn = f"db/channel_messages/{channel}.json"
    msgs = []
    try:
        if os.path.exists(fn):
            with open(fn, "r", encoding="utf-8") as f:
                msgs = json.load(f)
    except Exception as e:
        print(f"[Channel] ⚠️ read messages failed for {channel}: {e}")
        msgs = []

    msgs.append({
        "sender": sender,
        "content": content,
        "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    })
    try:
        with open(fn, "w", encoding="utf-8") as f:
            json.dump(msgs, f, indent=2, ensure_ascii=False)
        return True
    except Exception as e:
        print(f"[Channel] ⚠️ write messages failed for {channel}: {e}")
        return False

def read_channel_messages(channel):
    fn = f"db/channel_messages/{channel}.json"
    if not os.path.exists(fn):
        return []
    try:
        with open(fn, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception as e:
        print(f"[Channel] ⚠️ read_channel_messages error: {e}")
        return []

# ========================
# APP LOGIC
# ========================
def create_sampleapp():
    app = WeApRous()

    # ======================================================
    # LOGIN – Xử lý đăng nhập và gửi lệnh /register về client LAN
    # ======================================================
    @app.route("/login", methods=["GET", "POST"])
    def login(headers, body):
        # --------------------------------------------------
        # [GET] – Hiển thị form đăng nhập
        # --------------------------------------------------
        if not body:
            try:
                with open("www/login.html", "r", encoding="utf-8") as f:
                    return (200, {"Content-Type": "text/html"}, f.read())
            except FileNotFoundError:
                html = """
                <html><body>
                    <h1>Login</h1>
                    <form method="POST" action="/login">
                        Username: <input name="username"><br>
                        Password: <input name="password" type="password"><br>
                        Port: <input name="port" placeholder="Enter client port" required><br>
                        <input type="submit" value="Login">
                    </form>
                    <a href="/register">Create account</a>
                </body></html>
                """
                return (200, {"Content-Type": "text/html"}, html)

        # --------------------------------------------------
        # [POST] – Xử lý đăng nhập
        # --------------------------------------------------
        try:
            params = dict(
                pair.split("=", 1)
                for pair in body.decode().split("&")
                if "=" in pair
            )
        except Exception:
            return (400, {"Content-Type": "text/plain"}, "Invalid form data")

        username = params.get("username", "").strip()
        password = params.get("password", "").strip()
        try:
            client_port = int(params.get("port", 0))
        except Exception:
            client_port = 0

        # --------------------------------------------------
        # Đọc danh sách user
        # --------------------------------------------------
        try:
            with open("db/users.json", "r", encoding="utf-8") as f:
                users = json.load(f)
        except FileNotFoundError:
            users = {}

        if username not in users or users[username] != password:
            return (
                401,
                {"Content-Type": "text/html"},
                "<h1>Invalid username or password</h1>"
            )

        # --------------------------------------------------
        # ✅ Lấy IP LAN thật từ header hoặc socket
        # --------------------------------------------------
        client_ip = (
            headers.get("X-Forwarded-For")
            or headers.get("X-Real-IP")
            or headers.get("Remote-Addr")
            or "127.0.0.1"
        )
        if "," in client_ip:
            client_ip = client_ip.split(",")[0].strip()

        print(f"[Backend] ✅ Detected real client LAN IP: {client_ip}")

        # --------------------------------------------------
        # Tạo session cho user
        # --------------------------------------------------
        session_id = session_mgr.create_session(username)

        # --------------------------------------------------
        # Gọi client LAN để nó tự gửi /register
        # --------------------------------------------------
        try:
            url = f"http://{client_ip}:{client_port}/register"
            payload = {
                "username": username,
                "tracker": DEFAULT_TRACKER,
                "sessionid": session_id
            }
            print(f"[Backend] → Sending /register to client {username}: {url}")
            print(f"[Backend] Payload: {payload}")
            r = requests.post(url, json=payload, timeout=5)
            print(f"[Backend] ← Client response: {r.status_code} {r.text}")
        except Exception as e:
            print(f"[Backend] ⚠️ Could not reach client {client_ip}:{client_port} – {e}")

        # --------------------------------------------------
        # ✅ Trả cookie session + auth + client_port
        # --------------------------------------------------
        headers_out = [
            ("Set-Cookie", f"sessionid={session_id}; Max-Age=1800; HttpOnly"),
            ("Set-Cookie", "auth=true; Max-Age=1800; HttpOnly"),
            ("Set-Cookie", f"client_port={client_port}; Max-Age=1800"),
            ("Set-Cookie", f"username={username}; Max-Age=1800"),
            ("Location", "/index.html"),
            ("Content-Type", "text/html"),
        ]

        html = f"<h1>Welcome, {username}</h1><p>Redirecting...</p>"
        return (302, headers_out, html)


    # ======================================================
    # INDEX – Trang chính yêu cầu xác thực
    # ======================================================
    @app.route("/", methods=["GET"])
    @app.route("/index.html", methods=["GET"])
    def index(headers, body):
        cookies = headers.get("cookie", "") or headers.get("Cookie", "")

        if "auth=true" not in cookies:
            return (
                302,
                {"Location": "/login"},
                "<h1>Redirecting to login...</h1>"
            )

        session_id = extract_session(cookies)
        if not session_id or not session_mgr.validate_session(session_id):
            headers_out = {
                "Location": "/login",
                "Set-Cookie": "auth=false; Max-Age=0; HttpOnly",
                "Set-Cookie": "sessionid=deleted; Max-Age=0; HttpOnly",
                "Content-Type": "text/html",
            }
            return (
                302,
                headers_out,
                "<h1>Session expired. Redirecting to login...</h1>"
            )

        try:
            with open("www/index.html", "r", encoding="utf-8") as f:
                return (200, {"Content-Type": "text/html"}, f.read())
        except FileNotFoundError:
            return (
                404,
                {"Content-Type": "text/plain"},
                "index.html not found"
            )

    # ======================================================
    # SUBMIT-INFO – client tự báo IP/port + channels lên tracker
    # ======================================================
    # ======================================================
    # SUBMIT-INFO – client tự báo IP/port + channels lên tracker
    # ======================================================
    @app.route("/submit-info", methods=["POST"])
    def submit_info(headers, body):
        """
        Client gửi thông tin IP/port + danh sách kênh của mình lên tracker.
        Tracker sẽ:
        1. Cập nhật peer list
        2. Ghi và đồng bộ thông tin channel (owner + members)
        """
        import json, os, traceback

        try:
            # --- Decode JSON body an toàn ---
            if isinstance(body, (bytes, bytearray)):
                body = body.decode("utf-8", errors="ignore").strip()
            else:
                body = str(body or "").strip()

            if not body:
                return (400, {"Content-Type": "application/json"},
                        json.dumps({"error": "empty body"}))

            try:
                data = json.loads(body)
            except Exception:
                print(f"[Tracker] ❌ Invalid JSON body: {body[:200]!r}")
                return (400, {"Content-Type": "application/json"},
                        json.dumps({"error": "invalid json"}))

            username = data.get("username")
            ip = data.get("ip")
            port = data.get("port")
            channels = data.get("channels", {})

            if not username or not ip or not port:
                print(f"[Tracker] ⚠️ Missing fields: {data}")
                return (400, {"Content-Type": "application/json"},
                        json.dumps({"error": "missing username/ip/port"}))

            # --- Đảm bảo DB_DIR tồn tại ---
            if not os.path.exists(DB_DIR):
                os.makedirs(DB_DIR, exist_ok=True)

            # ======================================================
            # 1️⃣  Cập nhật danh sách peer
            # ======================================================
            try:
                add_peer(username, ip, int(port))
                peers = load_peers()
                print(f"[Tracker] ✅ Registered {username} → {ip}:{port}")
                notify_all_clients(peers)
            except Exception as e:
                print(f"[Tracker] ❌ add_peer error: {e}")
                traceback.print_exc()
                peers = {}

            # ======================================================
            # 2️⃣  Ghi & đồng bộ channels.json
            # ======================================================
            try:
                ch_file = os.path.join(DB_DIR, "channels.json")
                if os.path.exists(ch_file):
                    with open(ch_file, "r", encoding="utf-8") as f:
                        ch_local = json.load(f)
                else:
                    ch_local = {}

                updated = 0
                for ch_name, meta in channels.items():
                    owner = meta.get("owner")
                    members = meta.get("members", [])
                    if not ch_name:
                        continue

                    if ch_name not in ch_local:
                        ch_local[ch_name] = {"owner": owner, "members": list(set(members))}
                        updated += 1
                        print(f"[Tracker] 🆕 New channel added: {ch_name} by {owner}")
                    else:
                        local_members = set(ch_local[ch_name].get("members", []))
                        merged = list(local_members | set(members))
                        ch_local[ch_name]["members"] = merged
                        if not ch_local[ch_name].get("owner") and owner:
                            ch_local[ch_name]["owner"] = owner
                        updated += 1

                with open(ch_file, "w", encoding="utf-8") as f:
                    json.dump(ch_local, f, indent=2, ensure_ascii=False)

                print(f"[Tracker] 🧩 Channel sync OK ({updated} entries updated)")

            except Exception as e:
                print(f"[Tracker] ⚠️ Channel sync error: {e}")
                traceback.print_exc()

            # --- Safe response ---
            resp = {"status": "ok", "peers": peers}
            return (200, {"Content-Type": "application/json"},
                    json.dumps(resp, ensure_ascii=False))

        except Exception as e:
            print(f"[Tracker] ❌ submit-info fatal error: {e}")
            traceback.print_exc()
            # tránh reset connection → luôn trả về JSON hợp lệ
            return (200, {"Content-Type": "application/json"},
                    json.dumps({"status": "error", "message": str(e)}))




    # ======================================================
    # GET-CHANNELS – trả về danh sách channel mà user có thể nhìn thấy
    # ======================================================
    @app.route("/get-channels", methods=["GET"])
    def get_channels(headers, body):
        # xác thực
        cookies = headers.get("cookie", "") or headers.get("Cookie", "")
        session_id = extract_session(cookies)
        username = session_mgr.get_username(session_id)
        if not username:
            return (401, {"Content-Type": "application/json"}, json.dumps({"error": "unauthorized"}))

        # chuẩn hoá username
        username = username.strip()

        channels = load_channels()

        # Lọc: chỉ trả channel mà user là owner hoặc là member
        visible = {}
        changed = False
        for ch, meta in channels.items():
            owner = (meta.get("owner") or "").strip()
            members = [m.strip() for m in meta.get("members", [])]

            # Nếu owner chưa có trong members thì thêm vào
            if owner and owner not in members:
                members.append(owner)
                meta["members"] = members
                channels[ch] = meta
                changed = True

            if username == owner or username in members:
                visible[ch] = meta

        if changed:
            try:
                save_channels(channels)
            except Exception:
                pass

        return (200, {"Content-Type": "application/json"}, json.dumps(visible, ensure_ascii=False))


    # ======================================================
    # GET-LIST – Xem danh sách peers đang online
    # ======================================================
    @app.route("/get-list", methods=["GET"])
    def get_list(headers, body):
        active_sessions = session_mgr.sessions
        all_peers = load_peers()
        active_users = {
            session_mgr.get_username(sid)
            for sid in active_sessions
            if session_mgr.validate_session(sid)
        }

        filtered_peers = {
            u: info for u, info in all_peers.items() if u in active_users
        }
        if filtered_peers != all_peers:
            save_peers(filtered_peers)
            print("[Cleanup] Removed expired peers")

        cookies = headers.get("cookie", "") or headers.get("Cookie", "")
        session_id = extract_session(cookies)
        if not session_id or not session_mgr.validate_session(session_id):
            return (401, {"Content-Type": "text/plain"}, "Unauthorized")

        peers = load_peers()
        return (200, {"Content-Type": "application/json"}, json.dumps(peers, indent=2))

    # ======================================================
    # LOGOUT — Xóa session và cookie an toàn
    # ======================================================
    @app.route("/logout", methods=["GET"])
    def logout(headers, body):
        cookies = headers.get("cookie", "") or headers.get("Cookie", "")
        session_id = extract_session(cookies)
        username = None

        if session_id and session_mgr.validate_session(session_id):
            username = session_mgr.get_username(session_id)
            remove_peer(username)
            session_mgr.delete_session(session_id)
            print(f"[Logout] Removed {username}")

        # ✅ Gửi yêu cầu tới client để nó dọn dẹp local (xóa sessionid)
        if username:
            try:
                peers = load_peers()
                client_info = peers.get(username)
                if client_info:
                    ip = client_info["ip"]
                    p2p_port = client_info["port"]
                    client_http_port = int(p2p_port) - 1
                    url = f"http://{ip}:{client_http_port}/clear-session"
                    print(f"[Logout] → Asking client to clear session at {url}")
                    requests.post(url, timeout=3)
            except Exception as e:
                print(f"[Logout] ⚠️ Could not reach client to clear session: {e}")

        # ✅ Xóa cookie hoàn toàn trên trình duyệt
        headers_out = [
            ("Location", "/login"),
            ("Set-Cookie", "sessionid=; Max-Age=0; Path=/; HttpOnly"),
            ("Set-Cookie", "auth=false; Max-Age=0; Path=/; HttpOnly"),
            ("Set-Cookie", "client_port=; Max-Age=0; Path=/"),
            ("Content-Type", "text/html"),
        ]
        return (302, headers_out, "<h1>Logged out. Redirecting to login...</h1>")


    # ======================================================
    # CONNECT-PEER – Gửi yêu cầu client kết nối tới peer khác
    # ======================================================
    @app.route("/connect-peer", methods=["POST"])
    def connect_peer(headers, body):
        try:
            data = json.loads(body.decode("utf-8"))
        except Exception:
            return (
                400,
                {"Content-Type": "application/json"},
                json.dumps({"error": "invalid json"})
            )

        target_ip = data.get("ip")
        target_port = data.get("port")
        if not target_ip or not target_port:
            return (
                400,
                {"Content-Type": "application/json"},
                json.dumps({"error": "missing ip or port"})
            )

        cookies = headers.get("cookie", "") or headers.get("Cookie", "")
        session_id = extract_session(cookies)
        if not session_id or not session_mgr.validate_session(session_id):
            return (
                401,
                {"Content-Type": "application/json"},
                json.dumps({"error": "unauthorized"})
            )

        username = session_mgr.get_username(session_id)
        peers = load_peers()
        client_info = peers.get(username)
        if not client_info:
            return (
                404,
                {"Content-Type": "application/json"},
                json.dumps({"error": "client not registered"})
            )

        # client_info["port"] là P2P port → HTTP port = P2P port - 1
        client_ip = client_info["ip"]
        p2p_port = int(client_info["port"])
        client_http_port = p2p_port - 1

        try:
            # Tracker yêu cầu client (qua HTTP API của client) kết nối trực tiếp tới target
            url = f"http://{client_ip}:{client_http_port}/connect-peer"
            payload = {"ip": target_ip, "port": target_port}
            print(f"[Backend] → Asking client {username} to connect {target_ip}:{target_port}")
            r = requests.post(url, json=payload, timeout=5)

            return (
                200,
                {"Content-Type": "application/json"},
                json.dumps({
                    "status": "ok",
                    "message": "client connecting directly",
                    "client_ip": client_ip,
                    "client_http_port": client_http_port,
                    "target_ip": target_ip,
                    "target_port": target_port
                })
            )

        except Exception as e:
            print(f"[Backend] ⚠️ Could not reach client {client_ip}:{client_http_port} – {e}")
            return (
                502,
                {"Content-Type": "application/json"},
                json.dumps({"error": f"client unreachable: {e}"})
            )


    # ======================================================
    # CHANNEL: Tạo, tham gia, gửi và lấy tin nhắn
    # ======================================================
    # Notes:
    # - Channels persisted in db/channels.json with structure:
    #   { channel_name: { "owner": owner, "members": [list] } }
    # - Messages persisted per-channel in db/channel_messages/{channel}.json
    # - All endpoints return JSON and validate session via cookie sessionid
    # ======================================================

    def _require_auth(headers):
        cookies = headers.get("cookie", "") or headers.get("Cookie", "")
        session_id = extract_session(cookies)
        if not session_id or not session_mgr.validate_session(session_id):
            return None
        return session_mgr.get_username(session_id)

    @app.route("/create-channel", methods=["POST"])
    def create_channel(headers, body):
        """Tạo channel mới, owner chính là người tạo"""
        username = _require_auth(headers)
        if not username:
            return (401, {"Content-Type": "application/json"}, json.dumps({"error": "unauthorized"}))

        try:
            data = json.loads(body.decode("utf-8"))
        except Exception:
            return (400, {"Content-Type": "application/json"}, json.dumps({"error": "invalid json"}))

        channel = (data.get("channel") or "").strip()
        if not channel:
            return (400, {"Content-Type": "application/json"}, json.dumps({"error": "missing channel"}))

        channels = load_channels()
        if channel in channels:
            return (200, {"Content-Type": "application/json"}, json.dumps({"status": "exists"}))

        channels[channel] = {"owner": username, "members": [username]}
        try:
            save_channels(channels)
        except Exception as e:
            print(f"[Channel] ⚠️ create_channel save failed: {e}")
            return (500, {"Content-Type": "application/json"}, json.dumps({"error": "cannot save channel"}))

        print(f"[Channel] ➕ {username} created channel '{channel}'")
        return (200, {"Content-Type": "application/json"}, json.dumps({"status": "created", "channel": channel, "owner": username}))


    @app.route("/join-channel", methods=["POST", "GET", "OPTIONS"])
    def join_channel(headers, body):
        # CORS preflight / OPTIONS
        if headers.get("method") == "OPTIONS":
            return (
                200,
                {
                    "Access-Control-Allow-Origin": "*",
                    "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
                    "Access-Control-Allow-Headers": "Content-Type",
                    "Access-Control-Allow-Credentials": "true",
                },
                ""
            )

        username = _require_auth(headers)
        if not username:
            return (401, {"Content-Type": "application/json"}, json.dumps({"error": "unauthorized"}))

        # extract channel (GET query or POST json)
        if headers.get("method") == "GET":
            parsed = urllib.parse.urlparse(headers.get("path", ""))
            query = urllib.parse.parse_qs(parsed.query)
            channel = query.get("channel", [None])[0]
        else:
            try:
                data = json.loads(body.decode("utf-8"))
                channel = data.get("channel")
            except Exception:
                channel = None

        if not channel:
            return (400, {"Content-Type": "application/json"}, json.dumps({"error": "missing channel"}))

        channel = channel.strip()
        channels = load_channels()
        if channel not in channels:
            return (404, {"Content-Type": "application/json"}, json.dumps({"error": "channel not found"}))

        members = [m.strip() for m in channels[channel].get("members", [])]
        owner = (channels[channel].get("owner") or "").strip()

        # allow join if owner OR already invited OR open channel flag (optional)
        # For now keep strict: only owner or existing member can re-join; owner automatically included
        if username == owner or username in members:
            if username not in members:
                members.append(username)
                channels[channel]["members"] = members
                try:
                    save_channels(channels)
                except Exception as e:
                    print(f"[Channel] ⚠️ join_channel save failed: {e}")
            # try to notify client's local server (force-update)
            try:
                peers = load_peers()
                client_info = peers.get(username)
                if client_info:
                    ip = client_info.get("ip")
                    p2p_port = int(client_info.get("port"))
                    client_http = p2p_port - 1
                    url = f"http://{ip}:{client_http}/force-update"
                    requests.post(url, timeout=2)
            except Exception:
                pass

            resp = {"status": "joined", "channel": channel, "user": username}
            return (200, {"Content-Type": "application/json"}, json.dumps(resp))
        else:
            return (403, {"Content-Type": "application/json"}, json.dumps({"error": "you are not invited to this channel"}))


    @app.route("/post-channel-message", methods=["POST"])
    def post_channel_message(headers, body):
        """Lưu tin nhắn của channel vào server"""
        username = _require_auth(headers)
        if not username:
            return (401, {"Content-Type": "application/json"}, json.dumps({"error": "unauthorized"}))

        try:
            data = json.loads(body.decode("utf-8"))
        except Exception:
            return (400, {"Content-Type": "application/json"}, json.dumps({"error": "invalid json"}))

        channel = (data.get("channel") or "").strip()
        message = data.get("message")
        if not channel or message is None:
            return (400, {"Content-Type": "application/json"}, json.dumps({"error": "missing fields"}))

        # validate channel exists and user is member
        channels = load_channels()
        if channel not in channels:
            return (404, {"Content-Type": "application/json"}, json.dumps({"error": "channel not found"}))

        members = [m.strip() for m in channels[channel].get("members", [])]
        owner = (channels[channel].get("owner") or "").strip()
        if username != owner and username not in members:
            return (403, {"Content-Type": "application/json"}, json.dumps({"error": "not a member"}))

        ok = append_channel_message(channel, username, message)
        if not ok:
            return (500, {"Content-Type": "application/json"}, json.dumps({"error": "cannot save message"}))

        # optional: try to notify members who are online
        try:
            peers = load_peers()
            for m in members:
                info = peers.get(m)
                if info:
                    ip = info.get("ip")
                    p2p_port = int(info.get("port"))
                    client_http = p2p_port - 1
                    try:
                        requests.post(f"http://{ip}:{client_http}/force-update", timeout=2)
                    except Exception:
                        pass
        except Exception:
            pass

        return (200, {"Content-Type": "application/json"}, json.dumps({"status": "saved"}))


    @app.route("/get-channel-messages", methods=["GET"])
    @app.route("/get-channel-messages/", methods=["GET"])
    def get_channel_messages(headers, body):
        """Trả danh sách tin nhắn của channel"""
        username = _require_auth(headers)
        if not username:
            return (401, {"Content-Type": "application/json"}, json.dumps({"error": "unauthorized"}))

        parsed = urllib.parse.urlparse(headers.get("path", ""))
        query = urllib.parse.parse_qs(parsed.query)
        channel = query.get("channel", [None])[0]

        if not channel:
            return (400, {"Content-Type": "application/json"}, json.dumps({"error": "missing channel"}))

        channel = channel.strip()
        channels = load_channels()
        if channel not in channels:
            return (404, {"Content-Type": "application/json"}, json.dumps({"error": "channel not found"}))

        members = [m.strip() for m in channels[channel].get("members", [])]
        owner = (channels[channel].get("owner") or "").strip()
        if username != owner and username not in members:
            return (403, {"Content-Type": "application/json"}, json.dumps({"error": "not a member"}))

        msgs = read_channel_messages(channel)
        return (200, {"Content-Type": "application/json"}, json.dumps(msgs, ensure_ascii=False))


    @app.route("/leave-channel", methods=["POST"])
    def leave_channel(headers, body):
        """Rời khỏi một channel"""
        username = _require_auth(headers)
        if not username:
            return (401, {"Content-Type": "application/json"}, json.dumps({"error": "unauthorized"}))

        try:
            data = json.loads(body.decode("utf-8"))
        except Exception:
            return (400, {"Content-Type": "application/json"}, json.dumps({"error": "invalid json"}))

        channel = (data.get("channel") or "").strip()
        if not channel:
            return (400, {"Content-Type": "application/json"}, json.dumps({"error": "missing channel"}))

        channels = load_channels()
        if channel not in channels:
            return (404, {"Content-Type": "application/json"}, json.dumps({"error": "channel not found"}))

        members = channels[channel].get("members", [])
        owner = (channels[channel].get("owner") or "").strip()

        if username in members:
            members = [m for m in members if m != username]
            channels[channel]["members"] = members
            try:
                save_channels(channels)
            except Exception as e:
                print(f"[Channel] ⚠️ leave_channel save failed: {e}")

        print(f"[Channel] 🚪 {username} left channel '{channel}'")
        return (200, {"Content-Type": "application/json"}, json.dumps({"status": "left", "channel": channel}))


    # ======================================================
    # DELETE-CHANNEL – Xóa channel trên Tracker (chỉ owner được phép)
    # ======================================================
    @app.route("/delete-channel", methods=["POST"])
    def delete_channel(headers, body):
        """Xóa channel nếu user là owner"""
        import json

        # --- Xác thực user ---
        username = _require_auth(headers)
        if not username:
            return (401, {"Content-Type": "application/json"},
                    json.dumps({"error": "unauthorized"}))

        # --- Đọc body ---
        try:
            if isinstance(body, (bytes, bytearray)):
                body = body.decode("utf-8")
            data = json.loads(body)
        except Exception:
            return (400, {"Content-Type": "application/json"},
                    json.dumps({"error": "invalid json"}))

        # --- Lấy tên channel ---
        channel = (data.get("channel") or "").strip()
        if not channel:
            return (400, {"Content-Type": "application/json"},
                    json.dumps({"error": "missing channel"}))

        # --- Load danh sách channel ---
        channels = load_channels()
        if channel not in channels:
            return (404, {"Content-Type": "application/json"},
                    json.dumps({"error": "channel not found"}))

        owner = (channels[channel].get("owner") or "").strip()

        # --- Kiểm tra quyền ---
        if username != owner:
            return (403, {"Content-Type": "application/json"},
                    json.dumps({"error": f"Only owner '{owner}' can delete this channel"}))

        # --- Xóa channel ---
        del channels[channel]
        try:
            save_channels(channels)
        except Exception as e:
            print(f"[Channel] ⚠️ delete_channel save failed: {e}")
            return (500, {"Content-Type": "application/json"},
                    json.dumps({"error": "failed to save changes"}))

        print(f"[Channel] ❌ {username} deleted channel '{channel}'")

        return (200, {"Content-Type": "application/json"},
                json.dumps({"status": "deleted", "channel": channel}))




    @app.route("/invite-to-channel", methods=["POST"])
    def invite_to_channel(headers, body):
        """Mời người khác vào channel — chỉ owner được phép"""
        inviter = _require_auth(headers)
        if not inviter:
            return (401, {"Content-Type": "application/json"}, json.dumps({"error": "unauthorized"}))

        try:
            data = json.loads(body.decode("utf-8"))
        except Exception:
            return (400, {"Content-Type": "application/json"}, json.dumps({"error": "invalid json"}))

        channel = (data.get("channel") or "").strip()
        invitee = (data.get("username") or "").strip()

        if not channel or not invitee:
            return (400, {"Content-Type": "application/json"}, json.dumps({"error": "missing fields"}))

        channels = load_channels()
        if channel not in channels:
            return (404, {"Content-Type": "application/json"}, json.dumps({"error": "channel not found"}))

        owner = channels[channel].get("owner")
        if owner != inviter:
            return (403, {"Content-Type": "application/json"}, json.dumps({"error": "only owner can invite"}))

        members = channels[channel].get("members", [])
        if invitee not in members:
            members.append(invitee)
            channels[channel]["members"] = members
            try:
                save_channels(channels)
            except Exception as e:
                print(f"[Channel] ⚠️ invite_to_channel save failed: {e}")

        # cố gắng thông báo invitee (nếu đang online)
        try:
            peers = load_peers()
            invitee_info = peers.get(invitee)
            if invitee_info:
                ip = invitee_info.get("ip")
                p2p_port = int(invitee_info.get("port"))
                client_http = p2p_port - 1
                url = f"http://{ip}:{client_http}/force-update"
                requests.post(url, timeout=3)
                print(f"[Channel] 🔔 Notified invitee {invitee} at {ip}:{client_http}")
        except Exception as e:
            print(f"[Channel] ⚠️ Could not notify invitee: {e}")

        print(f"[Channel] ✉️ {inviter} invited {invitee} to '{channel}'")
        return (200, {"Content-Type": "application/json"}, json.dumps({
            "status": "invited", "channel": channel, "inviter": inviter, "invitee": invitee
        }))


    # ======================================================
    # REGISTER – tạo tài khoản mới
    # ======================================================
    @app.route("/register", methods=["GET", "POST"])
    def register(headers, body):
        if not body:
            try:
                with open("www/register.html", "r", encoding="utf-8") as f:
                    return (200, {"Content-Type": "text/html"}, f.read())
            except FileNotFoundError:
                html = """
                <html><body>
                <h1>Register</h1>
                <form method="POST" action="/register">
                    Username: <input name="username"><br>
                    Password: <input name="password" type="password"><br>
                    <input type="submit" value="Create Account">
                </form>
                </body></html>
                """
                return (200, {"Content-Type": "text/html"}, html)

        params = dict(pair.split("=", 1) for pair in body.decode().split("&") if "=" in pair)
        username, password = params.get("username"), params.get("password")

        try:
            with open("db/users.json", "r", encoding="utf-8") as f:
                users = json.load(f)
        except FileNotFoundError:
            users = {}

        if username in users:
            return (409, {"Content-Type": "text/html"}, "<h1>User already exists</h1>")

        users[username] = password
        with open("db/users.json", "w", encoding="utf-8") as f:
            json.dump(users, f, indent=2)

        return (200, {"Content-Type": "text/html"}, "<h1>Registration successful! <a href='/login'>Login</a></h1>")


    # ======================================================
    # FIX: OPTIONS riêng cho /join-channel (CORS preflight)
    # (Kept for compatibility)
    # ======================================================
    @app.route("/join-channel", methods=["OPTIONS"])
    def join_channel_options(headers, body):
        return (
            200,
            {
                "Access-Control-Allow-Origin": "*",
                "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
                "Access-Control-Allow-Headers": "Content-Type",
                "Access-Control-Allow-Credentials": "true",
            },
            ""
        )


    return app

# ==============================================
# MAIN ENTRY
# ==============================================
if __name__ == "__main__":
    app = create_sampleapp()  # tạo app trước
    parser = argparse.ArgumentParser(description="Start SampleApp Backend (Task 1 + 2)")
    parser.add_argument("--server-ip", type=str, default="0.0.0.0")
    parser.add_argument("--server-port", type=int, default=9001)
    args = parser.parse_args()

    print(f"--- Starting SampleApp Backend on {args.server_ip}:{args.server_port} ---")

    # Dùng routes trực tiếp từ app (đảm bảo đã chứa tất cả route decorators)
    create_backend(args.server_ip, args.server_port, routes=app.routes)
