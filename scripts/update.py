#!/usr/bin/env python3
"""Fetch, parse, test and publish a Clash/mihomo free-node subscription."""

from __future__ import annotations

import base64
import concurrent.futures
import copy
import json
import os
import re
import socket
import subprocess
import sys
import tempfile
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[1]
SOURCES_PATH = ROOT / "scripts" / "sources.yml"
MIHOMO_BIN = os.environ.get("MIHOMO_BIN", "mihomo")
USER_AGENT = "free-nodes-updater/1.0"
FETCH_TIMEOUT = 25
DELAY_TIMEOUT_MS = 5000
TEST_CONCURRENCY = 64
MIN_NODES = 5
MAX_PER_HOST = 3
MAX_NODES = 80
TEST_PORT = 17890
CTRL_PORT = 19090
PASS1_URL = "https://www.gstatic.com/generate_204"
PASS2_URL = "https://www.google.com/generate_204"
BEIJING = timezone(timedelta(hours=8))

SHARE_RE = re.compile(
    r"(?:vmess|vless|trojan|hysteria2|hy2|tuic)://[^\s'\"<>]+",
    re.IGNORECASE,
)
URI_SAFE = "-._~!$&'()*+,;=:@"

COUNTRY_ZH = {
    "US": "美国",
    "JP": "日本",
    "KR": "韩国",
    "SG": "新加坡",
    "HK": "香港",
    "TW": "台湾",
    "GB": "英国",
    "DE": "德国",
    "FR": "法国",
    "NL": "荷兰",
    "CA": "加拿大",
    "AU": "澳大利亚",
    "IN": "印度",
    "RU": "俄罗斯",
    "BR": "巴西",
    "TR": "土耳其",
    "VN": "越南",
    "TH": "泰国",
    "MY": "马来西亚",
    "PH": "菲律宾",
    "ID": "印尼",
    "IT": "意大利",
    "ES": "西班牙",
    "SE": "瑞典",
    "CH": "瑞士",
    "PL": "波兰",
    "UA": "乌克兰",
    "AE": "阿联酋",
    "AR": "阿根廷",
    "MX": "墨西哥",
    "ZA": "南非",
    "FI": "芬兰",
    "NO": "挪威",
    "IE": "爱尔兰",
    "AT": "奥地利",
    "BE": "比利时",
    "CZ": "捷克",
    "RO": "罗马尼亚",
    "PT": "葡萄牙",
    "IL": "以色列",
    "NZ": "新西兰",
    "CN": "中国",
    "MO": "澳门",
}


def log(msg: str) -> None:
    print(msg, flush=True)


def utc_parts(day: datetime) -> dict[str, str]:
    return {
        "utc_date": day.strftime("%Y%m%d"),
        "utc_year": day.strftime("%Y"),
        "utc_month": day.strftime("%m"),
        "utc_day": day.strftime("%d"),
    }


def expand_url(template: str, day: datetime) -> str:
    out = template
    for key, value in utc_parts(day).items():
        out = out.replace("{" + key + "}", value)
    return out


def http_get(url: str, timeout: int = FETCH_TIMEOUT) -> bytes:
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read()


def load_sources() -> list[dict[str, Any]]:
    data = yaml.safe_load(SOURCES_PATH.read_text(encoding="utf-8")) or {}
    sources = data.get("sources") or []
    if not isinstance(sources, list):
        raise SystemExit("scripts/sources.yml: sources must be a list")
    return sources


def fetch_source(entry: dict[str, Any], today: datetime) -> tuple[str, str | None]:
    name = str(entry.get("name") or entry.get("url") or "source")
    template = str(entry.get("url") or "")
    if not template:
        return name, None
    days = [today]
    if entry.get("fallback_yesterday"):
        days.append(today - timedelta(days=1))
    last_err = None
    for day in days:
        url = expand_url(template, day)
        try:
            raw = http_get(url)
            if not raw:
                last_err = "empty body"
                continue
            text = raw.decode("utf-8", errors="replace")
            stripped = text.lstrip()
            if stripped.lower().startswith("error code:") or stripped.lower().startswith("<!doctype html") or stripped.lower().startswith("<html"):
                last_err = "error page"
                log(f"[fetch] {name}: skip {url} (error page)")
                continue
            log(f"[fetch] {name}: {url} ({len(raw)} bytes)")
            return name, text
        except Exception as exc:  # noqa: BLE001
            last_err = f"{type(exc).__name__}: {exc}"
            log(f"[fetch] {name}: skip {url} ({last_err})")
    if last_err:
        log(f"[fetch] {name}: giving up")
    return name, None


def try_b64decode(text: str) -> str | None:
    compact = re.sub(r"\s+", "", text)
    if len(compact) < 16:
        return None
    if not re.fullmatch(r"[A-Za-z0-9+/=_-]+", compact):
        return None
    pad = "=" * ((4 - len(compact) % 4) % 4)
    for decoder in (base64.b64decode, base64.urlsafe_b64decode):
        try:
            decoded = decoder(compact + pad)
            out = decoded.decode("utf-8", errors="replace")
        except Exception:  # noqa: BLE001
            continue
        if "://" in out or "proxies:" in out or "Proxy:" in out:
            return out
    return None


def looks_like_clash(text: str) -> bool:
    head = text.lstrip()[:4000]
    return bool(
        re.search(r"(?m)^(proxies|Proxy|mixed-port|port|allow-lan)\s*:", head)
        or "\nproxies:" in text[:8000]
    )


def parse_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    return str(value).strip().lower() in {"1", "true", "yes", "tls", "xtls", "reality"}


def as_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def first_str(*values: Any) -> str:
    for value in values:
        if value is None:
            continue
        if isinstance(value, (list, tuple)):
            if value:
                return str(value[0])
            continue
        text = str(value).strip()
        if text:
            return text
    return ""


def clean_proxy(proxy: dict[str, Any]) -> dict[str, Any] | None:
    if not isinstance(proxy, dict):
        return None
    ptype = str(proxy.get("type") or "").strip().lower()
    if ptype == "hy2":
        ptype = "hysteria2"
        proxy = dict(proxy)
        proxy["type"] = "hysteria2"
    server = first_str(proxy.get("server"))
    port = as_int(proxy.get("port"))
    if not server or port <= 0 or port > 65535:
        return None

    out = {k: v for k, v in proxy.items() if v is not None and v != ""}
    out["type"] = ptype
    out["server"] = server
    out["port"] = port
    out["name"] = first_str(proxy.get("name"), f"{ptype}-{server}-{port}")
    network = first_str(out.get("network"), "tcp").lower() or "tcp"
    if network in {"raw", "none"}:
        network = "tcp"
        out["network"] = "tcp"

    if ptype == "vless":
        uuid = first_str(proxy.get("uuid"), proxy.get("id"))
        if not uuid:
            return None
        out["uuid"] = uuid
        network = first_str(proxy.get("network"), "tcp").lower() or "tcp"
        if network in {"raw", "none"}:
            network = "tcp"
        if network not in {"ws", "grpc", "tcp"}:
            return None
        out["network"] = network
        if network == "ws" and "ws-opts" not in out:
            path = first_str(proxy.get("ws-path"), proxy.get("path"), "/")
            headers = proxy.get("ws-headers") or {}
            host = ""
            if isinstance(headers, dict):
                host = first_str(headers.get("Host"), headers.get("host"))
            out["ws-opts"] = ws_opts(path, host)
        reality = proxy.get("reality-opts") or proxy.get("reality_opts")
        tls = parse_bool(proxy.get("tls")) or bool(reality) or str(proxy.get("security") or "").lower() in {
            "tls",
            "reality",
        }
        if not tls:
            return None
        out["tls"] = True
        out["udp"] = True
        if reality:
            out["reality-opts"] = reality
        if "skip-cert-verify" not in out and not reality:
            out["skip-cert-verify"] = True
        return out

    if ptype == "vmess":
        uuid = first_str(proxy.get("uuid"), proxy.get("id"))
        if not uuid:
            return None
        if not parse_bool(proxy.get("tls")):
            return None
        out["uuid"] = uuid
        out["tls"] = True
        out["udp"] = True
        out["alterId"] = as_int(proxy.get("alterId", proxy.get("alterid", 0)))
        out["cipher"] = first_str(proxy.get("cipher"), "auto") or "auto"
        network = first_str(proxy.get("network"), "tcp").lower() or "tcp"
        if network in {"raw", "none"}:
            network = "tcp"
        out["network"] = network
        if network == "ws" and "ws-opts" not in out:
            path = first_str(proxy.get("ws-path"), proxy.get("path"), "/")
            headers = proxy.get("ws-headers") or {}
            host = ""
            if isinstance(headers, dict):
                host = first_str(headers.get("Host"), headers.get("host"))
            out["ws-opts"] = ws_opts(path, host)
        if "skip-cert-verify" not in out:
            out["skip-cert-verify"] = True
        return out

    if ptype == "trojan":
        password = first_str(proxy.get("password"), proxy.get("uuid"))
        if not password:
            return None
        out["password"] = password
        out["udp"] = True
        network = first_str(proxy.get("network"), "tcp").lower() or "tcp"
        if network in {"raw", "none"}:
            network = "tcp"
        out["network"] = network
        if network == "ws" and "ws-opts" not in out:
            path = first_str(proxy.get("ws-path"), proxy.get("path"), "/")
            headers = proxy.get("ws-headers") or {}
            host = ""
            if isinstance(headers, dict):
                host = first_str(headers.get("Host"), headers.get("host"))
            out["ws-opts"] = ws_opts(path, host)
        if "sni" not in out and proxy.get("servername"):
            out["sni"] = proxy.get("servername")
        if "skip-cert-verify" not in out:
            out["skip-cert-verify"] = True
        return out

    if ptype == "hysteria2":
        password = first_str(proxy.get("password"), proxy.get("auth"), proxy.get("auth-str"))
        if not password:
            return None
        out["password"] = password
        if "skip-cert-verify" not in out:
            out["skip-cert-verify"] = True
        return out

    if ptype == "tuic":
        uuid = first_str(proxy.get("uuid"))
        password = first_str(proxy.get("password"))
        token = first_str(proxy.get("token"))
        if not ((uuid and password) or token):
            return None
        if uuid:
            out["uuid"] = uuid
        if password:
            out["password"] = password
        if "skip-cert-verify" not in out:
            out["skip-cert-verify"] = True
        return out

    return None


def parse_query(query: str) -> dict[str, str]:
    parsed = urllib.parse.parse_qs(query, keep_blank_values=True)
    return {k: (v[-1] if v else "") for k, v in parsed.items()}


def ws_opts(path: str, host: str) -> dict[str, Any]:
    opts: dict[str, Any] = {}
    if path:
        opts["path"] = path
    if host:
        opts["headers"] = {"Host": host}
    return opts


def parse_vless(uri: str) -> dict[str, Any] | None:
    parsed = urllib.parse.urlparse(uri)
    uuid = urllib.parse.unquote(parsed.username or "")
    server = parsed.hostname or ""
    port = parsed.port or 443
    q = parse_query(parsed.query)
    network = (q.get("type") or q.get("network") or "tcp").lower()
    security = (q.get("security") or "").lower()
    proxy: dict[str, Any] = {
        "name": urllib.parse.unquote(parsed.fragment or "") or f"vless-{server}",
        "type": "vless",
        "server": server,
        "port": port,
        "uuid": uuid,
        "network": network,
        "tls": security in {"tls", "reality", "xtls"},
        "udp": True,
        "client-fingerprint": q.get("fp") or q.get("client-fingerprint") or "chrome",
    }
    if q.get("sni") or q.get("peer") or q.get("servername"):
        proxy["servername"] = q.get("sni") or q.get("peer") or q.get("servername")
    if q.get("flow"):
        proxy["flow"] = q["flow"]
    if q.get("alpn"):
        proxy["alpn"] = [x for x in q["alpn"].split(",") if x]
    if parse_bool(q.get("allowInsecure") or q.get("insecure") or q.get("skip-cert-verify")):
        proxy["skip-cert-verify"] = True
    if security == "reality" or q.get("pbk"):
        proxy["tls"] = True
        proxy["reality-opts"] = {
            "public-key": q.get("pbk") or q.get("publicKey") or "",
            "short-id": q.get("sid") or q.get("shortId") or "",
        }
    if network == "ws":
        proxy["ws-opts"] = ws_opts(urllib.parse.unquote(q.get("path") or "/"), q.get("host") or "")
    elif network == "grpc":
        proxy["grpc-opts"] = {
            "grpc-service-name": urllib.parse.unquote(q.get("serviceName") or q.get("service_name") or "")
        }
    return clean_proxy(proxy)


def parse_vmess(uri: str) -> dict[str, Any] | None:
    raw = uri[8:]
    pad = "=" * ((4 - len(raw) % 4) % 4)
    try:
        data = json.loads(base64.b64decode(raw + pad).decode("utf-8", errors="replace"))
    except Exception:  # noqa: BLE001
        try:
            data = json.loads(base64.urlsafe_b64decode(raw + pad).decode("utf-8", errors="replace"))
        except Exception:  # noqa: BLE001
            return None
    if not isinstance(data, dict):
        return None
    network = first_str(data.get("net"), data.get("network"), "tcp").lower() or "tcp"
    tls = str(data.get("tls") or "").lower() in {"tls", "reality", "xtls", "1", "true"}
    proxy: dict[str, Any] = {
        "name": first_str(data.get("ps"), data.get("name"), "vmess"),
        "type": "vmess",
        "server": first_str(data.get("add"), data.get("host")),
        "port": as_int(data.get("port")),
        "uuid": first_str(data.get("id"), data.get("uuid")),
        "alterId": as_int(data.get("aid", data.get("alterId", 0))),
        "cipher": first_str(data.get("scy"), data.get("cipher"), "auto") or "auto",
        "network": network,
        "tls": tls,
        "udp": True,
    }
    sni = first_str(data.get("sni"), data.get("servername"))
    if sni:
        proxy["servername"] = sni
    if parse_bool(data.get("skip-cert-verify") or data.get("allowInsecure")):
        proxy["skip-cert-verify"] = True
    host = first_str(data.get("host"))
    path = first_str(data.get("path"), "/")
    if network == "ws":
        proxy["ws-opts"] = ws_opts(path, host)
    elif network == "grpc":
        proxy["grpc-opts"] = {"grpc-service-name": path if path != "/" else host}
    elif network in {"h2", "http"}:
        proxy["network"] = network
        if network == "h2":
            proxy["h2-opts"] = {"path": path, "host": [host] if host else []}
    return clean_proxy(proxy)


def parse_trojan(uri: str) -> dict[str, Any] | None:
    parsed = urllib.parse.urlparse(uri)
    password = urllib.parse.unquote(parsed.username or "")
    server = parsed.hostname or ""
    port = parsed.port or 443
    q = parse_query(parsed.query)
    network = (q.get("type") or q.get("network") or "tcp").lower()
    proxy: dict[str, Any] = {
        "name": urllib.parse.unquote(parsed.fragment or "") or f"trojan-{server}",
        "type": "trojan",
        "server": server,
        "port": port,
        "password": password,
        "udp": True,
        "network": network,
        "client-fingerprint": q.get("fp") or "chrome",
    }
    sni = q.get("sni") or q.get("peer") or q.get("servername")
    if sni:
        proxy["sni"] = sni
    if parse_bool(q.get("allowInsecure") or q.get("insecure") or q.get("skip-cert-verify")):
        proxy["skip-cert-verify"] = True
    if network == "ws":
        proxy["ws-opts"] = ws_opts(urllib.parse.unquote(q.get("path") or "/"), q.get("host") or "")
    elif network == "grpc":
        proxy["grpc-opts"] = {
            "grpc-service-name": urllib.parse.unquote(q.get("serviceName") or "")
        }
    return clean_proxy(proxy)


def parse_hysteria2(uri: str) -> dict[str, Any] | None:
    parsed = urllib.parse.urlparse(uri)
    password = urllib.parse.unquote(parsed.username or "")
    if parsed.password:
        password = urllib.parse.unquote(parsed.username or "") + ":" + urllib.parse.unquote(parsed.password)
    server = parsed.hostname or ""
    port = parsed.port or 443
    q = parse_query(parsed.query)
    proxy: dict[str, Any] = {
        "name": urllib.parse.unquote(parsed.fragment or "") or f"hy2-{server}",
        "type": "hysteria2",
        "server": server,
        "port": port,
        "password": password,
    }
    sni = q.get("sni") or q.get("peer")
    if sni:
        proxy["sni"] = sni
    if parse_bool(q.get("insecure") or q.get("allowInsecure") or "1"):
        proxy["skip-cert-verify"] = True
    if q.get("obfs"):
        proxy["obfs"] = q["obfs"]
        if q.get("obfs-password"):
            proxy["obfs-password"] = q["obfs-password"]
    return clean_proxy(proxy)


def parse_tuic(uri: str) -> dict[str, Any] | None:
    parsed = urllib.parse.urlparse(uri)
    user = urllib.parse.unquote(parsed.username or "")
    password = urllib.parse.unquote(parsed.password or "")
    server = parsed.hostname or ""
    port = parsed.port or 443
    q = parse_query(parsed.query)
    proxy: dict[str, Any] = {
        "name": urllib.parse.unquote(parsed.fragment or "") or f"tuic-{server}",
        "type": "tuic",
        "server": server,
        "port": port,
        "udp": True,
    }
    if password:
        proxy["uuid"] = user
        proxy["password"] = password
    else:
        proxy["token"] = user
    sni = q.get("sni") or q.get("peer")
    if sni:
        proxy["sni"] = sni
    if q.get("congestion_control") or q.get("congestion-controller"):
        proxy["congestion-controller"] = q.get("congestion_control") or q.get("congestion-controller")
    if q.get("alpn"):
        proxy["alpn"] = [x for x in q["alpn"].split(",") if x]
    if q.get("udp_relay_mode"):
        proxy["udp-relay-mode"] = q["udp_relay_mode"]
    proxy["skip-cert-verify"] = True
    return clean_proxy(proxy)


def parse_share_uri(uri: str) -> dict[str, Any] | None:
    uri = uri.strip().rstrip(".,);]")
    lower = uri.lower()
    try:
        if lower.startswith("vless://"):
            return parse_vless(uri)
        if lower.startswith("vmess://"):
            return parse_vmess(uri)
        if lower.startswith("trojan://"):
            return parse_trojan(uri)
        if lower.startswith("hysteria2://") or lower.startswith("hy2://"):
            return parse_hysteria2(uri)
        if lower.startswith("tuic://"):
            return parse_tuic(uri)
    except Exception:  # noqa: BLE001
        return None
    return None


def parse_flow_proxy_line(line: str) -> dict[str, Any] | None:
    raw = line.strip()
    if not raw.startswith("-"):
        return None
    raw = raw[1:].strip()
    if raw.startswith("{") and raw.endswith("}"):
        raw = raw[1:-1]
    fields: dict[str, Any] = {}
    for match in re.finditer(
        r"([A-Za-z0-9_-]+)\s*:\s*(\"[^\"]*\"|'[^']*'|\{[^}]*\}|[^,}]+)",
        raw,
    ):
        key = match.group(1)
        value = match.group(2).strip().rstrip(",")
        if (value.startswith('"') and value.endswith('"')) or (value.startswith("'") and value.endswith("'")):
            value = value[1:-1]
        elif value.startswith("{") and value.endswith("}"):
            inner = {}
            for part in value[1:-1].split(","):
                if ":" not in part:
                    continue
                ik, iv = part.split(":", 1)
                inner[ik.strip()] = iv.strip().strip("'\"")
            value = inner
        elif re.fullmatch(r"-?\d+", value):
            value = int(value)
        elif value.lower() in {"true", "false"}:
            value = value.lower() == "true"
        fields[key] = value
    return fields or None


def parse_clash_loose(text: str) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    current: dict[str, Any] | None = None
    for line in text.splitlines():
        flow = parse_flow_proxy_line(line) if "{" in line and "server:" in line else None
        if flow:
            cleaned = clean_proxy(flow)
            if cleaned:
                out.append(cleaned)
            current = None
            continue
        if re.match(r"^\s*-\s+name\s*:", line) or re.match(r"^\s*-\s+\{", line):
            if current:
                cleaned = clean_proxy(current)
                if cleaned:
                    out.append(cleaned)
            current = {}
            rest = line.split(":", 1)
            if len(rest) == 2 and "name" in line:
                current["name"] = rest[1].strip().strip("'\"")
            continue
        if current is not None:
            match = re.match(r"^\s+([A-Za-z0-9_-]+)\s*:\s*(.*)$", line)
            if match:
                key, value = match.group(1), match.group(2).strip().strip("'\"")
                if re.fullmatch(r"-?\d+", value):
                    current[key] = int(value)
                elif value.lower() in {"true", "false"}:
                    current[key] = value.lower() == "true"
                else:
                    current[key] = value
            elif line.strip() and not line.startswith(" ") and not line.startswith("\t"):
                cleaned = clean_proxy(current)
                if cleaned:
                    out.append(cleaned)
                current = None
    if current:
        cleaned = clean_proxy(current)
        if cleaned:
            out.append(cleaned)
    return out


def parse_clash_text(text: str) -> list[dict[str, Any]]:
    data = None
    try:
        data = yaml.safe_load(text)
    except Exception:  # noqa: BLE001
        data = None
    proxies: list[Any] = []
    if isinstance(data, dict):
        proxies = data.get("proxies") or data.get("Proxy") or []
    elif isinstance(data, list):
        proxies = data
    out: list[dict[str, Any]] = []
    if isinstance(proxies, list) and proxies:
        for item in proxies:
            cleaned = clean_proxy(item) if isinstance(item, dict) else None
            if cleaned:
                out.append(cleaned)
        return out
    return parse_clash_loose(text)


def parse_subscription(text: str) -> list[dict[str, Any]]:
    text = text.strip()
    if not text:
        return []
    decoded = try_b64decode(text)
    if decoded:
        text = decoded.strip()
    nodes: list[dict[str, Any]] = []
    if looks_like_clash(text):
        nodes.extend(parse_clash_text(text))
    for match in SHARE_RE.findall(text):
        node = parse_share_uri(match)
        if node:
            nodes.append(node)
    return nodes


def identity_secret(proxy: dict[str, Any]) -> str:
    ptype = proxy.get("type")
    if ptype in {"vless", "vmess"}:
        return str(proxy.get("uuid") or "")
    if ptype in {"trojan", "hysteria2"}:
        return str(proxy.get("password") or "")
    if ptype == "tuic":
        return f"{proxy.get('uuid') or ''}:{proxy.get('password') or proxy.get('token') or ''}"
    return ""


def dedup_key(proxy: dict[str, Any]) -> str:
    return f"{proxy.get('server')}|{proxy.get('port')}|{identity_secret(proxy)}"


def ws_path(proxy: dict[str, Any]) -> str:
    opts = proxy.get("ws-opts") or {}
    if isinstance(opts, dict):
        return str(opts.get("path") or "")
    return ""


def with_ed2560(proxy: dict[str, Any]) -> dict[str, Any] | None:
    if proxy.get("type") != "vless":
        return None
    if str(proxy.get("network") or "").lower() != "ws":
        return None
    path = ws_path(proxy) or "/"
    if "ed=" in path:
        return None
    clone = copy.deepcopy(proxy)
    opts = dict(clone.get("ws-opts") or {})
    sep = "&" if "?" in path else "?"
    opts["path"] = f"{path}{sep}ed=2560"
    clone["ws-opts"] = opts
    clone["_ed_variant"] = True
    return clone


def protocol_label(proxy: dict[str, Any]) -> str:
    ptype = str(proxy.get("type") or "")
    network = str(proxy.get("network") or "tcp").lower()
    if ptype == "vless" and proxy.get("reality-opts"):
        return "Reality"
    if ptype == "hysteria2":
        return "Hysteria2"
    if ptype == "tuic":
        return "TUIC"
    if ptype == "trojan":
        if network == "ws":
            return "Trojan-WS"
        if network == "grpc":
            return "Trojan-gRPC"
        return "Trojan"
    if ptype == "vmess":
        if network == "ws":
            return "VMess-WS"
        if network == "grpc":
            return "VMess-gRPC"
        return "VMess-TLS"
    if ptype == "vless":
        if network == "ws":
            return "VLESS-WS"
        if network == "grpc":
            return "VLESS-gRPC"
        return "VLESS-TLS"
    return ptype or "node"


def variety_rank(proxy: dict[str, Any]) -> int:
    label = protocol_label(proxy)
    order = {
        "Reality": 0,
        "Hysteria2": 1,
        "VLESS-WS": 2,
        "TUIC": 3,
        "Trojan-WS": 4,
        "VMess-WS": 5,
        "VLESS-gRPC": 6,
        "Trojan": 7,
        "VLESS-TLS": 8,
        "VMess-gRPC": 9,
        "Trojan-gRPC": 10,
        "VMess-TLS": 11,
    }
    return order.get(label, 20)


def quote_name(name: str) -> str:
    return urllib.parse.quote(name, safe="")


def to_share_link(proxy: dict[str, Any]) -> str | None:
    ptype = proxy.get("type")
    name = quote_name(str(proxy.get("name") or "node"))
    server = proxy.get("server")
    port = proxy.get("port")
    if ptype == "vless":
        q: dict[str, str] = {
            "encryption": "none",
            "type": str(proxy.get("network") or "tcp"),
        }
        if proxy.get("reality-opts"):
            q["security"] = "reality"
            opts = proxy.get("reality-opts") or {}
            if opts.get("public-key"):
                q["pbk"] = str(opts.get("public-key"))
            if opts.get("short-id") is not None:
                q["sid"] = str(opts.get("short-id"))
        elif proxy.get("tls"):
            q["security"] = "tls"
        if proxy.get("servername"):
            q["sni"] = str(proxy.get("servername"))
        if proxy.get("flow"):
            q["flow"] = str(proxy.get("flow"))
        if proxy.get("client-fingerprint"):
            q["fp"] = str(proxy.get("client-fingerprint"))
        if proxy.get("alpn"):
            alpn = proxy.get("alpn")
            q["alpn"] = ",".join(alpn) if isinstance(alpn, list) else str(alpn)
        network = str(proxy.get("network") or "tcp")
        if network == "ws":
            opts = proxy.get("ws-opts") or {}
            q["path"] = str(opts.get("path") or "/")
            headers = opts.get("headers") or {}
            host = headers.get("Host") or headers.get("host")
            if host:
                q["host"] = str(host)
        elif network == "grpc":
            opts = proxy.get("grpc-opts") or {}
            if opts.get("grpc-service-name"):
                q["serviceName"] = str(opts.get("grpc-service-name"))
        query = urllib.parse.urlencode(q, safe=URI_SAFE)
        return f"vless://{proxy.get('uuid')}@{server}:{port}?{query}#{name}"

    if ptype == "vmess":
        network = str(proxy.get("network") or "tcp")
        payload = {
            "v": "2",
            "ps": proxy.get("name") or "node",
            "add": server,
            "port": str(port),
            "id": proxy.get("uuid"),
            "aid": str(proxy.get("alterId") or 0),
            "scy": proxy.get("cipher") or "auto",
            "net": network,
            "type": "none",
            "host": "",
            "path": "",
            "tls": "tls",
            "sni": proxy.get("servername") or "",
        }
        if network == "ws":
            opts = proxy.get("ws-opts") or {}
            payload["path"] = str(opts.get("path") or "/")
            headers = opts.get("headers") or {}
            payload["host"] = str(headers.get("Host") or headers.get("host") or "")
        elif network == "grpc":
            opts = proxy.get("grpc-opts") or {}
            payload["path"] = str(opts.get("grpc-service-name") or "")
        raw = base64.b64encode(json.dumps(payload, ensure_ascii=False).encode("utf-8")).decode("ascii")
        return f"vmess://{raw}"

    if ptype == "trojan":
        q = {"type": str(proxy.get("network") or "tcp"), "security": "tls"}
        if proxy.get("sni"):
            q["sni"] = str(proxy.get("sni"))
        if proxy.get("skip-cert-verify"):
            q["allowInsecure"] = "1"
        network = str(proxy.get("network") or "tcp")
        if network == "ws":
            opts = proxy.get("ws-opts") or {}
            q["path"] = str(opts.get("path") or "/")
            headers = opts.get("headers") or {}
            host = headers.get("Host") or headers.get("host")
            if host:
                q["host"] = str(host)
        elif network == "grpc":
            opts = proxy.get("grpc-opts") or {}
            if opts.get("grpc-service-name"):
                q["serviceName"] = str(opts.get("grpc-service-name"))
        password = urllib.parse.quote(str(proxy.get("password") or ""), safe="")
        query = urllib.parse.urlencode(q, safe=URI_SAFE)
        return f"trojan://{password}@{server}:{port}?{query}#{name}"

    if ptype == "hysteria2":
        q = {}
        if proxy.get("sni"):
            q["sni"] = str(proxy.get("sni"))
        if proxy.get("skip-cert-verify"):
            q["insecure"] = "1"
        if proxy.get("obfs"):
            q["obfs"] = str(proxy.get("obfs"))
        if proxy.get("obfs-password"):
            q["obfs-password"] = str(proxy.get("obfs-password"))
        password = urllib.parse.quote(str(proxy.get("password") or ""), safe="")
        query = urllib.parse.urlencode(q, safe=URI_SAFE)
        suffix = f"?{query}" if query else ""
        return f"hysteria2://{password}@{server}:{port}{suffix}#{name}"

    if ptype == "tuic":
        q = {}
        if proxy.get("sni"):
            q["sni"] = str(proxy.get("sni"))
        if proxy.get("congestion-controller"):
            q["congestion_control"] = str(proxy.get("congestion-controller"))
        if proxy.get("alpn"):
            alpn = proxy.get("alpn")
            q["alpn"] = ",".join(alpn) if isinstance(alpn, list) else str(alpn)
        if proxy.get("skip-cert-verify"):
            q["allow_insecure"] = "1"
        query = urllib.parse.urlencode(q, safe=URI_SAFE)
        suffix = f"?{query}" if query else ""
        if proxy.get("uuid") and proxy.get("password"):
            user = urllib.parse.quote(str(proxy.get("uuid")), safe="")
            password = urllib.parse.quote(str(proxy.get("password")), safe="")
            auth = f"{user}:{password}"
        else:
            auth = urllib.parse.quote(str(proxy.get("token") or ""), safe="")
        return f"tuic://{auth}@{server}:{port}{suffix}#{name}"
    return None


def mihomo_proxy(proxy: dict[str, Any], name: str) -> dict[str, Any]:
    out = copy.deepcopy(proxy)
    for key in list(out):
        if str(key).startswith("_"):
            out.pop(key, None)
    out["name"] = name
    return out


def write_yaml(path: Path, data: Any) -> None:
    path.write_text(
        yaml.safe_dump(data, allow_unicode=True, sort_keys=False, default_flow_style=False),
        encoding="utf-8",
    )


def wait_controller(timeout: float = 20.0) -> None:
    deadline = time.time() + timeout
    url = f"http://127.0.0.1:{CTRL_PORT}/version"
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=1) as resp:
                if resp.status == 200:
                    return
        except Exception:  # noqa: BLE001
            time.sleep(0.2)
    raise RuntimeError("mihomo external controller did not become ready")


def start_mihomo(config_path: Path, workdir: Path) -> subprocess.Popen[str]:
    log_path = workdir / "mihomo.log"
    log_file = log_path.open("w", encoding="utf-8")
    proc = subprocess.Popen(
        [MIHOMO_BIN, "-d", str(workdir), "-f", str(config_path)],
        stdout=log_file,
        stderr=subprocess.STDOUT,
        text=True,
    )
    proc._log_file = log_file  # type: ignore[attr-defined]
    try:
        wait_controller()
    except Exception:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except Exception:  # noqa: BLE001
            proc.kill()
        log_file.close()
        log(log_path.read_text(encoding="utf-8", errors="replace")[-4000:])
        raise
    return proc


def stop_mihomo(proc: subprocess.Popen[str] | None) -> None:
    if not proc:
        return
    proc.terminate()
    try:
        proc.wait(timeout=8)
    except Exception:  # noqa: BLE001
        proc.kill()
    log_file = getattr(proc, "_log_file", None)
    if log_file:
        log_file.close()


def delay_one(name: str, url: str) -> int | None:
    qs = urllib.parse.urlencode({"timeout": DELAY_TIMEOUT_MS, "url": url})
    api = f"http://127.0.0.1:{CTRL_PORT}/proxies/{urllib.parse.quote(name, safe='')}/delay?{qs}"
    try:
        with urllib.request.urlopen(api, timeout=(DELAY_TIMEOUT_MS / 1000) + 3) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        delay = data.get("delay")
        if isinstance(delay, int) and delay > 0:
            return delay
    except Exception:  # noqa: BLE001
        return None
    return None


def test_delays(names: list[str], url: str) -> dict[str, int]:
    results: dict[str, int] = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=TEST_CONCURRENCY) as pool:
        future_map = {pool.submit(delay_one, name, url): name for name in names}
        done = 0
        total = len(names)
        for fut in concurrent.futures.as_completed(future_map):
            name = future_map[fut]
            done += 1
            try:
                delay = fut.result()
            except Exception:  # noqa: BLE001
                delay = None
            if delay:
                results[name] = delay
            if done % 100 == 0 or done == total:
                log(f"[test] {url} {done}/{total}, alive {len(results)}")
    return results


def validate_batch(proxies: list[dict[str, Any]], workdir: Path) -> list[dict[str, Any]]:
    if not proxies:
        return []
    cfg = {
        "mixed-port": TEST_PORT,
        "allow-lan": False,
        "mode": "rule",
        "log-level": "error",
        "external-controller": f"127.0.0.1:{CTRL_PORT}",
        "proxies": proxies,
        "proxy-groups": [{"name": "TEST", "type": "select", "proxies": [p["name"] for p in proxies]}],
        "rules": ["MATCH,TEST"],
    }
    path = workdir / "batch.yaml"
    write_yaml(path, cfg)
    check = subprocess.run(
        [MIHOMO_BIN, "-t", "-d", str(workdir), "-f", str(path)],
        capture_output=True,
        text=True,
    )
    if check.returncode == 0:
        return proxies
    if len(proxies) == 1:
        log(f"[validate] drop invalid proxy {proxies[0].get('name')}: {check.stderr.strip() or check.stdout.strip()}")
        return []
    mid = len(proxies) // 2
    return validate_batch(proxies[:mid], workdir) + validate_batch(proxies[mid:], workdir)


def resolve_host(host: str) -> str:
    try:
        socket.inet_aton(host)
        return host
    except OSError:
        pass
    try:
        infos = socket.getaddrinfo(host, None, socket.AF_UNSPEC, socket.SOCK_STREAM)
        for info in infos:
            ip = info[4][0]
            if ip:
                return ip
    except Exception:  # noqa: BLE001
        return host
    return host


def geo_lookup(ips: list[str]) -> dict[str, dict[str, str]]:
    result: dict[str, dict[str, str]] = {}
    unique = []
    seen = set()
    for ip in ips:
        if ip and ip not in seen:
            seen.add(ip)
            unique.append(ip)
    for i in range(0, len(unique), 100):
        chunk = unique[i : i + 100]
        payload = json.dumps([{"query": ip, "fields": "status,country,countryCode,query"} for ip in chunk]).encode(
            "utf-8"
        )
        req = urllib.request.Request(
            "http://ip-api.com/batch",
            data=payload,
            headers={"User-Agent": USER_AGENT, "Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                rows = json.loads(resp.read().decode("utf-8"))
        except Exception as exc:  # noqa: BLE001
            log(f"[geo] batch failed: {exc}")
            continue
        if not isinstance(rows, list):
            continue
        for row in rows:
            if not isinstance(row, dict) or row.get("status") != "success":
                continue
            query = str(row.get("query") or "")
            code = str(row.get("countryCode") or "").upper()
            country = str(row.get("country") or "")
            if query and code:
                result[query] = {"code": code, "country": country}
        time.sleep(1.2)
    return result


def flag_emoji(code: str) -> str:
    if len(code) != 2 or not code.isalpha():
        return ""
    return chr(0x1F1E6 + ord(code[0]) - ord("A")) + chr(0x1F1E6 + ord(code[1]) - ord("A"))


def pick_diverse(nodes: list[dict[str, Any]], limit: int) -> list[dict[str, Any]]:
    remaining = sorted(nodes, key=lambda n: (n.get("_delay", 99999), variety_rank(n)))
    picked: list[dict[str, Any]] = []
    used_labels: set[str] = set()
    for node in remaining:
        if len(picked) >= limit:
            break
        label = protocol_label(node)
        if label not in used_labels:
            picked.append(node)
            used_labels.add(label)
    for node in remaining:
        if len(picked) >= limit:
            break
        if node not in picked:
            picked.append(node)
    return picked


def thin_nodes(nodes: list[dict[str, Any]]) -> list[dict[str, Any]]:
    by_host: dict[str, list[dict[str, Any]]] = {}
    for node in nodes:
        host = str(node.get("_host_key") or node.get("server"))
        by_host.setdefault(host, []).append(node)
    clustered: list[dict[str, Any]] = []
    for group in by_host.values():
        clustered.extend(pick_diverse(group, MAX_PER_HOST))

    clustered.sort(key=lambda n: (n.get("_delay", 99999), variety_rank(n)))
    preferred_labels = {"Reality", "Hysteria2", "VLESS-WS", "Trojan-WS", "VMess-WS"}
    preferred = [n for n in clustered if protocol_label(n) in preferred_labels]
    others = [n for n in clustered if protocol_label(n) not in preferred_labels]

    selected: list[dict[str, Any]] = []
    buckets: dict[str, list[dict[str, Any]]] = {}
    for node in preferred + others:
        buckets.setdefault(protocol_label(node), []).append(node)
    labels = sorted(buckets.keys(), key=lambda label: min(variety_rank(n) for n in buckets[label]))

    # First fill with preferred protocols, then keep overall variety up to MAX_NODES.
    while len(selected) < MAX_NODES and any(buckets[label] for label in labels if label in preferred_labels):
        progressed = False
        for label in labels:
            if label not in preferred_labels or len(selected) >= MAX_NODES:
                continue
            if buckets[label]:
                selected.append(buckets[label].pop(0))
                progressed = True
        if not progressed:
            break
    while len(selected) < MAX_NODES and any(buckets.values()):
        progressed = False
        for label in labels:
            if len(selected) >= MAX_NODES:
                break
            if buckets[label]:
                selected.append(buckets[label].pop(0))
                progressed = True
        if not progressed:
            break
    selected.sort(key=lambda n: (variety_rank(n), n.get("_delay", 99999)))
    return selected[:MAX_NODES]


def rename_nodes(nodes: list[dict[str, Any]]) -> list[dict[str, Any]]:
    hosts = [str(n.get("server")) for n in nodes]
    resolved = {host: resolve_host(host) for host in set(hosts)}
    geo = geo_lookup(list(resolved.values()))
    counters: dict[str, int] = {}
    used_names: set[str] = set()
    renamed: list[dict[str, Any]] = []
    for node in nodes:
        label = protocol_label(node)
        ip = resolved.get(str(node.get("server")), "")
        info = geo.get(ip) or {}
        code = info.get("code") or ""
        if code:
            country = COUNTRY_ZH.get(code, info.get("country") or code)
            prefix = f"{flag_emoji(code)}{country}"
        else:
            prefix = ""
        counters[label] = counters.get(label, 0) + 1
        idx = counters[label]
        if prefix:
            name = f"{prefix} {label} {idx:02d}"
        else:
            name = f"{label} {idx:02d}"
        base = name
        extra = 2
        while name in used_names:
            name = f"{base}-{extra}"
            extra += 1
        used_names.add(name)
        item = mihomo_proxy(node, name)
        renamed.append(item)
    return renamed


def build_subscription(nodes: list[dict[str, Any]]) -> dict[str, Any]:
    names = [n["name"] for n in nodes]
    private_cidrs = [
        "127.0.0.0/8",
        "10.0.0.0/8",
        "172.16.0.0/12",
        "192.168.0.0/16",
        "169.254.0.0/16",
        "100.64.0.0/10",
        "::1/128",
        "fc00::/7",
        "fe80::/10",
    ]
    rules = [f"IP-CIDR,{cidr},DIRECT,no-resolve" for cidr in private_cidrs[:5]]
    rules.extend(
        [
            "IP-CIDR6,::1/128,DIRECT,no-resolve",
            "IP-CIDR6,fc00::/7,DIRECT,no-resolve",
            "IP-CIDR6,fe80::/10,DIRECT,no-resolve",
            "GEOIP,LAN,DIRECT",
            "GEOIP,CN,DIRECT",
            "MATCH,节点选择",
        ]
    )
    return {
        "mixed-port": 7890,
        "allow-lan": False,
        "mode": "rule",
        "log-level": "info",
        "ipv6": False,
        "dns": {
            "enable": True,
            "ipv6": False,
            "enhanced-mode": "fake-ip",
            "fake-ip-range": "198.18.0.1/16",
            "nameserver": ["223.5.5.5", "https://doh.pub/dns-query"],
            "fallback": ["tls://1.1.1.1", "tls://8.8.8.8"],
            "fallback-filter": {"geoip": True, "geoip-code": "CN"},
        },
        "proxies": nodes,
        "proxy-groups": [
            {"name": "节点选择", "type": "select", "proxies": ["自动选择", *names]},
            {
                "name": "自动选择",
                "type": "url-test",
                "proxies": names,
                "url": "https://www.gstatic.com/generate_204",
                "interval": 300,
                "tolerance": 50,
            },
        ],
        "rules": rules,
    }


def update_readme(node_count: int) -> None:
    readme = ROOT / "README.md"
    now = datetime.now(BEIJING).strftime("%Y-%m-%d %H:%M")
    line = f"最后更新：{now}（北京时间），节点数：{node_count}"
    text = readme.read_text(encoding="utf-8") if readme.exists() else ""
    if re.search(r"(?m)^最后更新：.*$", text):
        text = re.sub(r"(?m)^最后更新：.*$", line, text)
    else:
        text = text.rstrip() + "\n\n" + line + "\n"
    readme.write_text(text, encoding="utf-8")


def write_outputs(nodes: list[dict[str, Any]], workdir: Path) -> None:
    config = build_subscription(nodes)
    yaml_path = ROOT / "sub.yaml"
    txt_path = ROOT / "sub.txt"
    b64_path = ROOT / "sub-base64.txt"
    write_yaml(yaml_path, config)
    check = subprocess.run(
        [MIHOMO_BIN, "-t", "-d", str(workdir), "-f", str(yaml_path)],
        capture_output=True,
        text=True,
    )
    if check.returncode != 0:
        raise RuntimeError(f"mihomo -t failed:\n{check.stdout}\n{check.stderr}")
    links = []
    for node in nodes:
        link = to_share_link(node)
        if link:
            links.append(link)
    plain = "\n".join(links) + ("\n" if links else "")
    txt_path.write_text(plain, encoding="utf-8")
    b64_path.write_text(base64.b64encode(plain.encode("utf-8")).decode("ascii") + "\n", encoding="utf-8")
    update_readme(len(nodes))
    log(f"[write] {len(nodes)} nodes -> sub.yaml / sub.txt / sub-base64.txt")


def collapse_ed_variants(alive: list[dict[str, Any]]) -> list[dict[str, Any]]:
    best: dict[str, dict[str, Any]] = {}
    for node in alive:
        key = dedup_key(node)
        current = best.get(key)
        if current is None:
            best[key] = node
            continue
        # Prefer a working original path; otherwise keep the lower delay.
        node_ed = bool(node.get("_ed_variant"))
        cur_ed = bool(current.get("_ed_variant"))
        if cur_ed and not node_ed:
            best[key] = node
        elif cur_ed == node_ed and node.get("_delay", 99999) < current.get("_delay", 99999):
            best[key] = node
    return list(best.values())


def main() -> int:
    today = datetime.now(timezone.utc)
    sources = load_sources()
    fetched: list[tuple[str, str]] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=12) as pool:
        futs = [pool.submit(fetch_source, entry, today) for entry in sources]
        for fut in concurrent.futures.as_completed(futs):
            name, text = fut.result()
            if text:
                fetched.append((name, text))
    log(f"[fetch] {len(fetched)}/{len(sources)} sources downloaded")

    parsed: list[dict[str, Any]] = []
    for name, text in fetched:
        nodes = parse_subscription(text)
        log(f"[parse] {name}: {len(nodes)} kept")
        parsed.extend(nodes)
    log(f"[parse] total kept before dedup: {len(parsed)}")

    unique: dict[str, dict[str, Any]] = {}
    for node in parsed:
        key = dedup_key(node) + "|" + ws_path(node)
        unique.setdefault(key, node)
    candidates = list(unique.values())
    extras = []
    for node in candidates:
        variant = with_ed2560(node)
        if variant:
            extras.append(variant)
    candidates.extend(extras)
    log(f"[parse] unique candidates including ws ed=2560 variants: {len(candidates)}")

    workdir = Path(tempfile.mkdtemp(prefix="free-nodes-"))
    named: list[dict[str, Any]] = []
    for idx, node in enumerate(candidates, start=1):
        item = mihomo_proxy(node, f"n{idx:05d}")
        item["_src"] = node
        named.append(item)

    valid_named = validate_batch([{k: v for k, v in n.items() if k != "_src"} for n in named], workdir)
    valid_names = {p["name"] for p in valid_named}
    named = [n for n in named if n["name"] in valid_names]
    log(f"[validate] {len(named)} proxies accepted by mihomo")

    proc = None
    try:
        test_cfg = {
            "mixed-port": TEST_PORT,
            "allow-lan": False,
            "mode": "rule",
            "log-level": "error",
            "external-controller": f"127.0.0.1:{CTRL_PORT}",
            "proxies": [{k: v for k, v in n.items() if k != "_src"} for n in named],
            "proxy-groups": [
                {"name": "TEST", "type": "select", "proxies": [n["name"] for n in named] or ["DIRECT"]}
            ],
            "rules": ["MATCH,TEST"],
        }
        test_path = workdir / "test.yaml"
        write_yaml(test_path, test_cfg)
        proc = start_mihomo(test_path, workdir)
        names = [n["name"] for n in named]
        pass1 = test_delays(names, PASS1_URL)
        survivors = [n for n in named if n["name"] in pass1]
        log(f"[test] pass1 survivors: {len(survivors)}")
        pass2 = test_delays([n["name"] for n in survivors], PASS2_URL)
        alive_named = [n for n in survivors if n["name"] in pass2]
        log(f"[test] pass2 survivors: {len(alive_named)}")
    finally:
        stop_mihomo(proc)

    alive: list[dict[str, Any]] = []
    by_name = {n["name"]: n for n in named}
    for item in alive_named:
        src = copy.deepcopy(by_name[item["name"]]["_src"])
        src["_delay"] = pass2[item["name"]]
        src["_host_key"] = resolve_host(str(src.get("server")))
        alive.append(src)

    collapsed = collapse_ed_variants(alive)
    log(f"[test] after collapsing ws variants: {len(collapsed)}")
    if len(collapsed) < MIN_NODES:
        log(f"[keep] only {len(collapsed)} nodes survived; keeping last good files")
        return 0

    thinned = thin_nodes(collapsed)
    log(f"[thin] selected {len(thinned)} nodes")
    renamed = rename_nodes(thinned)
    write_outputs(renamed, workdir)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception:  # noqa: BLE001
        traceback.print_exc()
        raise SystemExit(1)
