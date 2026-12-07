import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.error import HTTPError, URLError
from urllib.request import urlopen


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        results = []
        for symbol in ("XAUUSDT", "BTCUSDT"):
            url = (
                "https://fapi.binance.com/fapi/v1/klines"
                f"?symbol={symbol}&interval=15m&limit=2"
            )
            try:
                with urlopen(url, timeout=10) as response:
                    results.append(f"{symbol}: HTTP {response.status} OK")
            except HTTPError as error:
                results.append(f"{symbol}: HTTP {error.code}")
            except (URLError, TimeoutError):
                results.append(f"{symbol}: Connection failed")

        self.send_response(200)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.end_headers()
        self.wfile.write("\n".join(results).encode())


ThreadingHTTPServer(("0.0.0.0", int(os.environ.get("PORT", "10000"))), Handler).serve_forever()
