#!/usr/bin/env python3
from http.server import BaseHTTPRequestHandler, HTTPServer
from datetime import datetime

class HealthHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        # Custom logging format with timestamp and client info
        now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        client_ip = self.client_address[0]
        print(f"[{now}] {client_ip} - {format % args}")

    def do_GET(self):
        """Respond to any GET request with 'ok'."""
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.end_headers()
        self.wfile.write(b"ok")
        self.log_message('"%s %s" %s', self.command, self.path, str(200))

def run(server_class=HTTPServer, handler_class=HealthHandler, port=8000):
    server_address = ("", port)
    httpd = server_class(server_address, handler_class)
    print(f"Starting health server on port {port} (Ctrl+C to stop)")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        print("\nServer stopped by user")
    finally:
        httpd.server_close()

if __name__ == "__main__":
    run()
