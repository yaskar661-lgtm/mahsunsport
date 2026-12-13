import concurrent.futures
import re
import threading
import time
import warnings
from flask import Flask, jsonify, redirect, request
import requests
import urllib3

warnings.filterwarnings("ignore")
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

app = Flask(__name__)

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
}

M3U8_HEADER = """#EXTM3U
#EXT-X-VERSION:3
#EXT-X-STREAM-INF:BANDWIDTH=5500000,AVERAGE-BANDWIDTH=8976000,RESOLUTION=1920x1080,CODECS="avc1.640028,mp4a.40.2",FRAME-RATE=25"""

BASE_PATTERN = "https://mahsunsports{}.xyz"
FALLBACK_PATTERN = "https://andro.evrenesoglu{}.click"
TEST_CHANNEL = "androstreamlivebs1"
CACHE_TTL_SECONDS = 120  # 2 dakika

DEFAULT_CHANNELS = [
    "androstreamlivebiraz1", "androstreamlivebs1", "androstreamlivebs2", "androstreamlivebs3",
    "androstreamlivebs4", "androstreamlivebs5", "androstreamlivebsm1", "androstreamlivebsm2",
    "androstreamlivess1", "androstreamlivess2", "androstreamlivessplus1", "androstreamliveidm",
    "androstreamlivecbcs", "androstreamlivessplus2", "androstreamlivets", "androstreamlivets1",
    "androstreamlivets2", "androstreamlivets3", "androstreamlivets4", "androstreamlivesm1",
    "androstreamlivesm2", "androstreamlivees1", "androstreamlivees2", "androstreamlivetb",
    "androstreamlivetb1", "androstreamlivetb2", "androstreamlivetb3", "androstreamlivetb4",
    "androstreamlivetb5", "androstreamlivetb6", "androstreamlivetb7", "androstreamlivetb8",
    "androstreamliveexn", "androstreamliveexn1", "androstreamliveexn2", "androstreamliveexn3",
    "androstreamliveexn4", "androstreamliveexn5", "androstreamliveexn6", "androstreamliveexn7",
    "androstreamliveexn8", "androstreamlivetrt1", "androstreamlivetrts", "androstreamlivetrtsy",
    "androstreamliveatv", "androstreamliveas", "androstreamliveht", "androstreamlivenba",
    "androstreamlivetv85", "androstreamlivefb", "androstreamlivesptstv", "androstreamlivegs",
]

BASEURLS_RE = re.compile(r"baseurls\s*=\s*\[(.*?)\]", re.DOTALL | re.IGNORECASE)
SAFE_SLUG_RE = re.compile(r"^[A-Za-z0-9._-]+$")


class StreamCache:
    """2 dakikalık TTL ile aktif kaynak/sunucu veya yedek URL'yi thread-safe tutar."""

    def __init__(self, ttl: int = CACHE_TTL_SECONDS):
        self.ttl = ttl
        self._lock = threading.Lock()
        self._active_site: str | None = None
        self._active_server: str | None = None
        self._fallback_base: str | None = None
        self._expires_at: float = 0.0

    def get(self) -> tuple[str | None, str | None, str | None, float]:
        with self._lock:
            now = time.monotonic()
            if (self._active_server or self._fallback_base) and now < self._expires_at:
                return (
                    self._active_site,
                    self._active_server,
                    self._fallback_base,
                    self._expires_at - now,
                )
            return None, None, None, 0.0

    def set_primary(self, active_site: str, active_server: str) -> None:
        with self._lock:
            self._active_site = active_site
            self._active_server = active_server
            self._fallback_base = None
            self._expires_at = time.monotonic() + self.ttl

    def set_fallback(self, fallback_base: str) -> None:
        with self._lock:
            self._active_site = fallback_base
            self._active_server = None
            self._fallback_base = fallback_base
            self._expires_at = time.monotonic() + self.ttl

    def status(self) -> dict:
        with self._lock:
            remaining = max(0.0, self._expires_at - time.monotonic())
            active = remaining > 0 and bool(self._active_server or self._fallback_base)
            mode = (
                "primary" if (active and self._active_server)
                else "fallback" if (active and self._fallback_base)
                else "none"
            )
            return {
                "cached": active,
                "mode": mode,
                "remaining_seconds": round(remaining, 1),
                "ttl_seconds": self.ttl,
                "active_site": self._active_site,
                "active_server": self._active_server,
                "fallback_base": self._fallback_base,
            }


stream_cache = StreamCache(ttl=CACHE_TTL_SECONDS)
_discovery_lock = threading.Lock()


def parse_baseurls(html_text: str) -> list[str]:
    match = BASEURLS_RE.search(html_text)
    if not match:
        return []
    cleaned = (
        match.group(1)
        .replace('"', "")
        .replace("'", "")
        .replace("\n", "")
        .replace("\r", "")
    )
    return list({
        u.strip().rstrip("/")
        for u in cleaned.split(",")
        if u.strip().startswith("http")
    })


def check_event_domain(index: int):
    base_url = BASE_PATTERN.format(index)
    event_url = f"{base_url}/event.html?id={TEST_CHANNEL}"
    try:
        resp = requests.get(event_url, headers=HEADERS, timeout=4, verify=False)
        if resp.status_code == 200:
            servers = parse_baseurls(resp.text)
            if servers:
                return base_url, servers
    except requests.RequestException:
        return None
    return None


def build_m3u8_url(server: str, channel_slug: str) -> str:
    server = server.rstrip("/")
    clean_slug = channel_slug.strip()
    if not clean_slug.endswith(".m3u8"):
        clean_slug = f"{clean_slug}.m3u8"

    if "checklist" in server:
        url = f"{server}/{clean_slug}"
    else:
        url = f"{server}/checklist/{clean_slug}"
    return url.replace("checklist//", "checklist/")


def test_server(server: str, referer: str) -> str | None:
    test_url = build_m3u8_url(server, TEST_CHANNEL)
    try:
        resp = requests.get(
            test_url,
            headers={**HEADERS, "Referer": referer},
            timeout=4,
            verify=False,
        )
        if resp.status_code == 200:
            return server.rstrip("/")
    except requests.RequestException:
        return None
    return None


def discover_primary_server() -> tuple[str | None, str | None]:
    active_site = None
    servers = []

    with concurrent.futures.ThreadPoolExecutor(max_workers=20) as executor:
        futures = [executor.submit(check_event_domain, i) for i in range(12, 100)]
        for future in concurrent.futures.as_completed(futures):
            result = future.result()
            if result:
                active_site, servers = result
                for f in futures:
                    f.cancel()
                break

    if not active_site or not servers:
        return None, None

    referer = active_site + "/"
    with concurrent.futures.ThreadPoolExecutor(max_workers=min(10, len(servers))) as executor:
        s_futures = [executor.submit(test_server, srv, referer) for srv in servers]
        for future in concurrent.futures.as_completed(s_futures):
            ok_server = future.result()
            if ok_server:
                for f in s_futures:
                    f.cancel()
                return active_site, ok_server

    return active_site, None


def _is_active_fallback_response(resp: requests.Response, expect_m3u8: bool) -> bool:
    if resp.status_code != 200:
        return False
    body = resp.text.lstrip()
    if expect_m3u8:
        return "#EXTM3U" in body or "#EXT-X-STREAM-INF" in body or ".ts" in body or ".m3u8" in body
    return len(body) > 0


def _candidate_fallback_urls(base_url: str, channel_slug: str) -> list[tuple[str, bool]]:
    base = base_url.rstrip("/")
    slug = channel_slug if channel_slug.endswith(".m3u8") else f"{channel_slug}.m3u8"
    return [
        (f"{base}/{slug}", True),
        (f"{base}/checklist/{slug}", True),
        (base, False),
    ]


def check_fallback_domain(number: int, channel_slug: str) -> tuple[str, str] | None:
    base_url = FALLBACK_PATTERN.format(number)
    for candidate_url, expect_m3u8 in _candidate_fallback_urls(base_url, channel_slug):
        try:
            resp = requests.get(
                candidate_url,
                headers={**HEADERS, "Referer": f"{base_url}/"},
                timeout=2.5,
                verify=False,
                allow_redirects=True,
            )
            if _is_active_fallback_response(resp, expect_m3u8):
                return base_url, resp.url
        except requests.RequestException:
            continue
    return None


def discover_fallback_domain(channel_slug: str) -> tuple[str | None, str | None]:
    with concurrent.futures.ThreadPoolExecutor(max_workers=25) as executor:
        futures = [
            executor.submit(check_fallback_domain, num, channel_slug)
            for num in range(100, 201)
        ]
        for future in concurrent.futures.as_completed(futures):
            result = future.result()
            if result:
                fallback_base, resolved_url = result
                for f in futures:
                    f.cancel()
                return fallback_base, resolved_url
    return None, None


def resolve_target_url(channel_slug: str, force_refresh: bool = False) -> tuple[str | None, str | None, float]:
    if not force_refresh:
        site, server, fallback_base, ttl_left = stream_cache.get()
        if server:
            return site, build_m3u8_url(server, channel_slug), ttl_left
        if fallback_base:
            for candidate_url, expect_m3u8 in _candidate_fallback_urls(fallback_base, channel_slug):
                try:
                    resp = requests.get(
                        candidate_url,
                        headers={**HEADERS, "Referer": f"{fallback_base}/"},
                        timeout=2.5,
                        verify=False,
                        allow_redirects=True,
                    )
                    if _is_active_fallback_response(resp, expect_m3u8):
                        return fallback_base, resp.url, ttl_left
                except requests.RequestException:
                    continue

    with _discovery_lock:
        if not force_refresh:
            site, server, fallback_base, ttl_left = stream_cache.get()
            if server:
                return site, build_m3u8_url(server, channel_slug), ttl_left
            if fallback_base:
                for candidate_url, expect_m3u8 in _candidate_fallback_urls(fallback_base, channel_slug):
                    try:
                        resp = requests.get(
                            candidate_url,
                            headers={**HEADERS, "Referer": f"{fallback_base}/"},
                            timeout=2.5,
                            verify=False,
                            allow_redirects=True,
                        )
                        if _is_active_fallback_response(resp, expect_m3u8):
                            return fallback_base, resp.url, ttl_left
                    except requests.RequestException:
                        continue

        site, server = discover_primary_server()
        if site and server:
            stream_cache.set_primary(site, server)
            _, _, _, ttl_left = stream_cache.get()
            return site, build_m3u8_url(server, channel_slug), ttl_left

        fallback_base, resolved_url = discover_fallback_domain(channel_slug)
        if fallback_base and resolved_url:
            stream_cache.set_fallback(fallback_base)
            _, _, _, ttl_left = stream_cache.get()
            return fallback_base, resolved_url, ttl_left

    return None, None, 0.0


def normalize_slug(raw_slug: str) -> str:
    slug = raw_slug.strip()
    if slug.endswith(".m3u8"):
        slug = slug[:-5]
    if not slug or not SAFE_SLUG_RE.match(slug):
        from flask import abort
        abort(400, description="Geçersiz kanal slug değeri.")
    return slug


@app.route("/stream/<path:slug>")
def stream_redirect(slug: str):
    """Aktif m3u8 servisini bulur; bulunamazsa 100-200 arası fallback tarayıp 302 yönlendirir."""
    channel_slug = normalize_slug(slug)
    force = request.args.get("refresh") in {"1", "true", "yes"}

    active_source, target_url, ttl_left = resolve_target_url(channel_slug, force_refresh=force)
    if not target_url:
        return jsonify({
            "error": "Aktif yayın sunucusu ve yedek adres bulunamadı.",
            "cache": stream_cache.status(),
        }), 502

    resp = redirect(target_url, code=302)
    resp.headers["Cache-Control"] = f"private, max-age={int(max(1, ttl_left))}"
    resp.headers["X-Cache-TTL-Remaining"] = f"{ttl_left:.1f}s"
    if active_source:
        resp.headers["X-Active-Site"] = active_source
    return resp


@app.route("/status")
def cache_status():
    return jsonify(stream_cache.status())


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, threaded=True)
