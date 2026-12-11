#!/usr/bin/env python3
"""
OpenAI-compatible API proxy for the iFlytek `gpt_session` gRPC service.

Endpoints:
    GET  /v1/models
    POST /v1/chat/completions   (stream=true/false)

Model selection:
    deepseek  -> default gpt_session route (no prompt label)
    chatgpt   -> ETS60_COM_COMPOSITION_COMMENT prompt label

Connection:
    Default is a direct gRPC connection to the upstream host.
    Set GPT_USE_PROXY=1 to use HTTPS_PROXY / HTTP_PROXY instead.

Note: the upstream service has no public model field. "chatgpt" is an
experimental label mapping, not an official OpenAI endpoint.
"""

import base64
import hashlib
import json
import os
import queue
import socket
import sys
import threading
import time
import urllib.parse
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import grpc

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

APP_ID = os.getenv("GPT_APP_ID", "ksyyyxx-etszx")
APP_KEY = os.getenv("GPT_APP_KEY", "KN1d8PVpUI78NJ60")
UID = os.getenv("GPT_UID", "openai-proxy")
DF = os.getenv("GPT_DF", "ets_android")
VERSION = os.getenv("GPT_VERSION", "5.0.0")

AUTH_URL = os.getenv("GPT_AUTH_URL", "http://ets.eduaiplat.com/auth/v3/token")
TARGET_HOST = os.getenv("GPT_TARGET_HOST", "ksllm-aiplat.changyan.com")
TARGET_PORT = int(os.getenv("GPT_TARGET_PORT", "8099"))

DEEPSEEK_LABEL = os.getenv("DEEPSEEK_LABEL", "")
CHATGPT_LABEL = os.getenv("CHATGPT_LABEL", "ETS60_COM_COMPOSITION_COMMENT")

LISTEN_HOST = os.getenv("GPT_LISTEN_HOST", "0.0.0.0")
LISTEN_PORT = int(os.getenv("GPT_LISTEN_PORT", "8000"))
REQUEST_TIMEOUT = float(os.getenv("GPT_TIMEOUT", "120"))
DISABLE_CONTEXT = os.getenv("GPT_DISABLE_CONTEXT", "0") == "1"

_MODEL_ALIASES = {
    "deepseek": DEEPSEEK_LABEL,
    "deepseek-chat": DEEPSEEK_LABEL,
    "deepseek-reasoner": DEEPSEEK_LABEL,
    "deepseek-v3": DEEPSEEK_LABEL,
    "chatgpt": CHATGPT_LABEL,
    "gpt": CHATGPT_LABEL,
    "gpt-3.5-turbo": CHATGPT_LABEL,
    "gpt-4": CHATGPT_LABEL,
    "gpt-4o": CHATGPT_LABEL,
    "gpt-4o-mini": CHATGPT_LABEL,
    "openai": CHATGPT_LABEL,
    CHATGPT_LABEL.lower(): CHATGPT_LABEL,
}

# ---------------------------------------------------------------------------
# Protobuf helpers (hand-rolled, matching api_gpt_session.proto)
# ---------------------------------------------------------------------------


def _varint(n):
    out = b""
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            out += bytes([b | 0x80])
        else:
            return out + bytes([b])


def _tag(field, wt):
    return _varint((field << 3) | wt)


def _s(field, val):
    if isinstance(val, str):
        val = val.encode()
    return _tag(field, 2) + _varint(len(val)) + val


def _v(field, val):
    return _tag(field, 0) + _varint(val)


def _m(field, payload):
    return _s(field, payload)


def _parse(buf):
    i = 0
    out = {}
    while i < len(buf):
        key = 0
        shift = 0
        while True:
            b = buf[i]
            i += 1
            key |= (b & 0x7F) << shift
            if not b & 0x80:
                break
            shift += 7
        field, wt = key >> 3, key & 7
        if wt == 0:
            val = 0
            shift = 0
            while True:
                b = buf[i]
                i += 1
                val |= (b & 0x7F) << shift
                if not b & 0x80:
                    break
                shift += 7
        elif wt == 2:
            ln = 0
            shift = 0
            while True:
                b = buf[i]
                i += 1
                ln |= (b & 0x7F) << shift
                if not b & 0x80:
                    break
                shift += 7
            val = buf[i:i + ln]
            i += ln
        elif wt == 5:
            val = buf[i:i + 4]
            i += 4
        elif wt == 1:
            val = buf[i:i + 8]
            i += 8
        else:
            raise ValueError("unsupported wire type %d" % wt)
        out.setdefault(field, []).append(val)
    return out


def _dec(val):
    return val.decode("utf-8", "replace") if isinstance(val, bytes) else str(val)


def _build_request(token, content, label, dialog, business_id):
    base = b""
    base += _s(1, APP_ID)
    base += _s(2, UID)
    base += _s(3, "")
    base += _s(4, VERSION)
    base += _s(5, DF)
    base += _s(6, str(int(time.time() * 1000)))
    base += _s(7, token)
    base += _s(8, business_id)

    req = b""
    req += _m(1, base)
    req += _s(2, "chat")
    if label:
        req += _m(3, _s(2, label))
    for role, text in dialog:
        req += _m(4, _s(1, role) + _s(2, text))
    req += _s(5, content)
    req += _v(6, 0)
    req += _v(7, 1)  # endFlag: ask the stream to finish
    if DISABLE_CONTEXT:
        req += _v(10, 1)
    req += _s(11, "iflytek")
    return req


# ---------------------------------------------------------------------------
# Auth token
# ---------------------------------------------------------------------------


def _jwt_exp(token):
    try:
        payload = token.split(".")[1]
        payload += "=" * (-len(payload) % 4)
        data = json.loads(base64.urlsafe_b64decode(payload))
        return float(data.get("exp") or 0)
    except Exception:
        return 0


def _proxy_enabled():
    setting = os.getenv("GPT_USE_PROXY", "0").lower()
    if setting in ("0", "false", "no", "off", ""):
        return False
    if setting in ("1", "true", "yes", "on"):
        return True
    # "auto": follow HTTPS_PROXY / HTTP_PROXY
    return bool(os.getenv("HTTPS_PROXY") or os.getenv("HTTP_PROXY"))


def _urlopen(req):
    if _proxy_enabled():
        return urllib.request.urlopen(req, timeout=20)
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    return opener.open(req, timeout=20)


class TokenManager:
    def __init__(self):
        self._lock = threading.Lock()
        self._token = None
        self._exp = 0.0

    def get(self):
        with self._lock:
            now = time.time()
            if self._token and self._exp - now > 60:
                return self._token
            try:
                token = self._fetch()
                self._token = token
                self._exp = _jwt_exp(token) or (now + 1800)
                sys.stderr.write("[auth] token refreshed, expires in %ds\n" % int(self._exp - now))
                return token
            except Exception:
                if self._token and self._exp > now:
                    return self._token
                raise

    @staticmethod
    def _fetch():
        ts = str(int(time.time() * 1000))
        body = json.dumps(
            {"base": {"appId": APP_ID, "df": DF, "timestamp": ts, "uid": UID, "version": VERSION}},
            separators=(",", ":"),
        )
        inner = hashlib.md5((APP_KEY + ts).encode()).hexdigest()
        sign = hashlib.md5((inner + body).encode()).hexdigest()
        req = urllib.request.Request(
            AUTH_URL,
            data=body.encode(),
            method="POST",
            headers={"Content-Type": "application/json; charset=UTF-8", "Authorization": sign},
        )
        with _urlopen(req) as resp:
            data = json.loads(resp.read().decode())
        if str(data.get("retCode")) != "000000":
            raise RuntimeError("auth failed: %s %s" % (data.get("retCode"), data.get("retMsg")))
        token = data.get("accessToken") or (data.get("data") or {}).get("accessToken")
        if not token:
            raise RuntimeError("auth response has no accessToken")
        return token


TOKENS = TokenManager()

# ---------------------------------------------------------------------------
# TCP tunnel through an HTTP CONNECT proxy (needed for gRPC plaintext)
# ---------------------------------------------------------------------------


class ProxyTunnel:
    def __init__(self, proxy_host, proxy_port, target_host, target_port):
        self.proxy = (proxy_host, proxy_port)
        self.target = (target_host, target_port)
        self._stop = False
        self._srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._srv.bind(("127.0.0.1", 0))
        self._srv.listen(50)
        self.port = self._srv.getsockname()[1]
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self):
        while not self._stop:
            try:
                client, _ = self._srv.accept()
            except OSError:
                break
            threading.Thread(target=self._handle, args=(client,), daemon=True).start()

    def _handle(self, client):
        upstream = None
        try:
            upstream = socket.create_connection(self.proxy, timeout=15)
            req = (
                "CONNECT %s:%d HTTP/1.1\r\nHost: %s:%d\r\n\r\n"
                % (self.target[0], self.target[1], self.target[0], self.target[1])
            )
            upstream.sendall(req.encode())
            buf = b""
            while b"\r\n\r\n" not in buf:
                chunk = upstream.recv(4096)
                if not chunk:
                    raise RuntimeError("proxy closed the connection")
                buf += chunk
            status = buf.split(b"\r\n", 1)[0]
            if b" 200 " not in status and not status.endswith(b" 200"):
                raise RuntimeError("CONNECT failed: %r" % status)
            client.settimeout(None)
            upstream.settimeout(None)
            t = threading.Thread(target=self._pipe, args=(client, upstream), daemon=True)
            t.start()
            self._pipe(upstream, client)
            t.join(timeout=5)
        except Exception as e:
            sys.stderr.write("[tunnel] %s\n" % e)
        finally:
            for sock in (client, upstream):
                if sock:
                    try:
                        sock.close()
                    except Exception:
                        pass

    @staticmethod
    def _pipe(src, dst):
        try:
            while True:
                data = src.recv(65536)
                if not data:
                    break
                dst.sendall(data)
        except Exception:
            pass
        finally:
            try:
                dst.shutdown(socket.SHUT_WR)
            except Exception:
                pass

    def close(self):
        self._stop = True
        try:
            self._srv.close()
        except Exception:
            pass


# ---------------------------------------------------------------------------
# gRPC client
# ---------------------------------------------------------------------------


class GPTError(Exception):
    def __init__(self, code, desc):
        super().__init__("gpt_session error %s: %s" % (code, desc))
        self.code = code
        self.desc = desc


class GPTClient:
    def __init__(self):
        self.tunnel = None
        proxy_host = None
        proxy_port = None
        if _proxy_enabled():
            proxy_url = os.getenv("HTTPS_PROXY") or os.getenv("HTTP_PROXY")
            if proxy_url:
                u = urllib.parse.urlparse(proxy_url)
                proxy_host, proxy_port = u.hostname, u.port or 80
        if proxy_host:
            self.tunnel = ProxyTunnel(proxy_host, proxy_port, TARGET_HOST, TARGET_PORT)
            address = "127.0.0.1:%d" % self.tunnel.port
            sys.stderr.write("[grpc] tunnel 127.0.0.1:%d -> %s:%d via %s:%d\n"
                             % (self.tunnel.port, TARGET_HOST, TARGET_PORT, proxy_host, proxy_port))
        else:
            address = "%s:%d" % (TARGET_HOST, TARGET_PORT)
            sys.stderr.write("[grpc] direct %s\n" % address)

        self.channel = grpc.insecure_channel(
            address,
            options=[
                ("grpc.default_authority", TARGET_HOST),
                ("grpc.max_receive_message_length", 16 * 1024 * 1024),
            ],
        )

    def stream(self, content, label, dialog, business_id):
        token = TOKENS.get()
        request = _build_request(token, content, label, dialog, business_id)
        done = threading.Event()
        gate = queue.Queue()

        def request_iter():
            yield request
            gate.get()
            done.wait(REQUEST_TIMEOUT)

        call = self.channel.stream_stream(
            "/api_gpt_session.GPTSessionService/Generate",
            request_serializer=lambda x: x,
            response_deserializer=lambda x: x,
        )
        responses = call(request_iter(), timeout=REQUEST_TIMEOUT)
        try:
            for raw in responses:
                top = _parse(raw)
                code = _dec(top.get(1, [b""])[0])
                desc = _dec(top.get(3, [b""])[0])
                if code != "000000":
                    raise GPTError(code, desc)
                data_list = top.get(4, [])
                if not data_list:
                    continue
                data = _parse(data_list[0])
                end = data.get(1, [b"\x00"])[0] not in (b"\x00", b"")
                text = _dec(data.get(4, [b""])[0])
                if text:
                    yield text
                if end:
                    break
        finally:
            done.set()
            try:
                responses.cancel()
            except Exception:
                pass
            try:
                gate.put_nowait(None)
            except Exception:
                pass

    def close(self):
        try:
            self.channel.close()
        except Exception:
            pass
        if self.tunnel:
            self.tunnel.close()


# ---------------------------------------------------------------------------
# OpenAI request conversion
# ---------------------------------------------------------------------------


def _content_text(content):
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts = []
        for item in content:
            if isinstance(item, dict) and item.get("type") == "text":
                parts.append(item.get("text") or "")
        return "".join(parts)
    return ""


def messages_to_prompt(messages):
    if not isinstance(messages, list) or not messages:
        raise ValueError("messages must be a non-empty array")

    last_user = None
    for i, msg in enumerate(messages):
        if isinstance(msg, dict) and msg.get("role") == "user":
            last_user = i
    if last_user is None:
        raise ValueError("messages must contain a user message")

    system_parts = []
    dialog = []
    for msg in messages[:last_user]:
        if not isinstance(msg, dict):
            continue
        role = msg.get("role")
        text = _content_text(msg.get("content"))
        if not text:
            continue
        if role == "system":
            system_parts.append(text)
        elif role == "user":
            dialog.append(("USER", text))
        elif role == "assistant":
            dialog.append(("ASSISTANT", text))

    content = _content_text(messages[last_user].get("content"))
    if system_parts:
        content = "\n\n".join(system_parts) + "\n\n" + content
    return dialog, content


def resolve_model(name):
    raw = (name or "deepseek").strip()
    label = _MODEL_ALIASES.get(raw.lower())
    if label is None:
        # Unknown names fall back to DeepSeek instead of failing.
        label = DEEPSEEK_LABEL
    return label, raw


# ---------------------------------------------------------------------------
# HTTP server
# ---------------------------------------------------------------------------


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "OpenAI-GPT-Proxy/1.0"

    def log_message(self, fmt, *args):
        sys.stderr.write("%s - %s\n" % (self.address_string(), fmt % args))

    def _send_json(self, status, obj):
        data = json.dumps(obj, ensure_ascii=False).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Connection", "close")
        self.end_headers()
        try:
            self.wfile.write(data)
        except Exception:
            pass
        self.close_connection = True

    def _error(self, status, message, err_type="invalid_request_error", code=None):
        self._send_json(status, {"error": {"message": message, "type": err_type, "code": code}})

    def do_GET(self):
        path = urllib.parse.urlparse(self.path).path.rstrip("/") or "/"
        if path == "/v1/models":
            self._send_json(
                200,
                {
                    "object": "list",
                    "data": [
                        {"id": "deepseek", "object": "model", "created": 0, "owned_by": "iflytek"},
                        {"id": "chatgpt", "object": "model", "created": 0, "owned_by": "openai"},
                    ],
                },
            )
        elif path == "/health":
            self._send_json(200, {"status": "ok"})
        else:
            self._error(404, "not found")

    def do_POST(self):
        path = urllib.parse.urlparse(self.path).path.rstrip("/") or "/"
        if path != "/v1/chat/completions":
            self._error(404, "not found")
            return

        try:
            length = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(length) or b"{}")
        except Exception as e:
            self._error(400, "invalid JSON body: %s" % e)
            return

        try:
            label, model_name = resolve_model(body.get("model"))
            dialog, content = messages_to_prompt(body.get("messages"))
        except Exception as e:
            self._error(400, str(e))
            return

        if not content.strip():
            self._error(400, "last user message is empty")
            return

        business_id = (
            self.headers.get("X-Conversation-Id")
            or body.get("user")
            or uuid.uuid4().hex
        )
        stream = bool(body.get("stream", False))

        if stream:
            self._stream_chat(model_name, content, label, dialog, business_id)
        else:
            self._complete_chat(model_name, content, label, dialog, business_id)

    def _stream_chat(self, model_name, content, label, dialog, business_id):
        completion_id = "chatcmpl-" + uuid.uuid4().hex
        created = int(time.time())

        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Connection", "close")
        self.send_header("X-Accel-Buffering", "no")
        self.end_headers()
        self.close_connection = True

        def send_chunk(delta, finish_reason=None):
            payload = {
                "id": completion_id,
                "object": "chat.completion.chunk",
                "created": created,
                "model": model_name,
                "choices": [{"index": 0, "delta": delta, "finish_reason": finish_reason}],
            }
            self.wfile.write(("data: " + json.dumps(payload, ensure_ascii=False) + "\n\n").encode())
            self.wfile.flush()

        try:
            send_chunk({"role": "assistant", "content": ""})
            for text in CLIENT.stream(content, label, dialog, business_id):
                send_chunk({"content": text})
            send_chunk({}, "stop")
            self.wfile.write(b"data: [DONE]\n\n")
            self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            pass
        except Exception as e:
            sys.stderr.write("[stream] %s\n" % e)
            try:
                err = {"error": {"message": str(e), "type": "upstream_error", "code": "gpt_session_error"}}
                self.wfile.write(("data: " + json.dumps(err, ensure_ascii=False) + "\n\n").encode())
                self.wfile.write(b"data: [DONE]\n\n")
                self.wfile.flush()
            except Exception:
                pass

    def _complete_chat(self, model_name, content, label, dialog, business_id):
        try:
            text = "".join(CLIENT.stream(content, label, dialog, business_id))
        except Exception as e:
            self._error(502, str(e), "upstream_error", "gpt_session_error")
            return

        prompt_tokens = max(1, len(content) // 4)
        completion_tokens = max(1, len(text) // 4)
        self._send_json(
            200,
            {
                "id": "chatcmpl-" + uuid.uuid4().hex,
                "object": "chat.completion",
                "created": int(time.time()),
                "model": model_name,
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": text},
                        "finish_reason": "stop",
                    }
                ],
                "usage": {
                    "prompt_tokens": prompt_tokens,
                    "completion_tokens": completion_tokens,
                    "total_tokens": prompt_tokens + completion_tokens,
                },
            },
        )


CLIENT = None


def main():
    global CLIENT
    CLIENT = GPTClient()
    server = ThreadingHTTPServer((LISTEN_HOST, LISTEN_PORT), Handler)
    sys.stderr.write("[http] listening on http://%s:%d/v1\n" % (LISTEN_HOST, LISTEN_PORT))
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        CLIENT.close()


if __name__ == "__main__":
    main()
