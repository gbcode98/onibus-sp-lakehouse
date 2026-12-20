"""Webhook de teste para o CI: imprime no log cada alerta recebido.

    docker run -d --name receptor-alertas --network <rede do compose> \\
        -v "$PWD/scripts:/scripts:ro" python:3.12-slim python -u /scripts/receptor_alertas.py
"""

import http.server


class Receptor(http.server.BaseHTTPRequestHandler):
    def do_POST(self) -> None:  # noqa: N802 (nome exigido pelo http.server)
        corpo = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        print(corpo.decode("utf-8"), flush=True)
        self.send_response(204)
        self.end_headers()

    def log_message(self, *_: object) -> None:
        pass


if __name__ == "__main__":
    http.server.ThreadingHTTPServer(("0.0.0.0", 8000), Receptor).serve_forever()
