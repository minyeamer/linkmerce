import hmac
import os
import re
import ssl
import tempfile
from functools import partial
from http.server import BaseHTTPRequestHandler, HTTPServer
from ipaddress import ip_address, ip_network
from pathlib import Path


MAX_BODY = 32 * 1024
ACCOUNT = re.compile(r"[A-Za-z0-9_-]{1,128}")
COOKIE_NAME = re.compile(r"[!#$%&'*+.^_`|~0-9A-Za-z-]+")
ROUTE = re.compile(r"/api/cookies/(coupang/wing|coupang/advertising|naver)/([A-Za-z0-9_-]{1,128})")


def replace_cookie(root, service, account, body):
    directory = root / service
    if directory.resolve(strict=True) != directory:
        raise OSError("Invalid cookie directory")

    temporary = None
    try:
        with tempfile.NamedTemporaryFile(dir=directory, delete=False) as file:
            temporary = Path(file.name)
            file.write(body)
        temporary.chmod(0o640)
        temporary.replace(directory / account)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def valid_cookie(body):
    try:
        value = body.decode("utf-8")
    except UnicodeDecodeError:
        return False
    if any(ord(char) < 32 or ord(char) == 127 for char in value):
        return False
    for pair in value.split(";"):
        name, separator, _ = pair.strip().partition("=")
        if not separator or not COOKIE_NAME.fullmatch(name):
            return False
    return True


class Receiver(BaseHTTPRequestHandler):
    def __init__(self, *args, root, targets, network):
        self.root = root
        self.targets = targets
        self.network = network
        super().__init__(*args)

    def setup(self):
        self.request.settimeout(5)
        super().setup()

    def log_message(self, format, *args):
        pass

    def reply(self, status):
        self.send_response(status)
        if status != 204:
            self.send_header("Content-Length", "0")
        self.end_headers()

    def do_POST(self):
        if ip_address(self.client_address[0]) not in self.network:
            return self.reply(403)

        match = ROUTE.fullmatch(self.path)
        if not match or match.groups() not in self.targets:
            return self.reply(404)
        service, account = match.groups()
        authorization = self.headers.get("Authorization", "").encode("latin-1")
        if not hmac.compare_digest(authorization, self.targets[service, account]):
            return self.reply(401)
        if self.headers.get_content_type() != "text/plain" or "Content-Type" not in self.headers:
            return self.reply(415)
        lengths = self.headers.get_all("Content-Length", [])
        if len(lengths) != 1 or "Transfer-Encoding" in self.headers:
            return self.reply(400)
        if not re.fullmatch(r"[0-9]{1,10}", lengths[0]):
            return self.reply(400)
        length = int(lengths[0])
        if length > MAX_BODY:
            return self.reply(413)

        try:
            body = self.rfile.read(length)
        except TimeoutError:
            return self.reply(408)
        if len(body) != length or not valid_cookie(body):
            return self.reply(400)
        try:
            replace_cookie(self.root, service, account, body)
        except OSError:
            return self.reply(500)
        return self.reply(204)


def load_targets():
    targets = {}
    token = os.getenv("COOKIE_RECEIVER_TOKEN", "")
    if not re.fullmatch(r"[A-Za-z0-9_-]{32,}", token):
        raise ValueError("Invalid token configuration in COOKIE_RECEIVER_TOKEN")

    for service, accounts_key in (
        ("coupang/wing", "COOKIE_RECEIVER_WING_IDS"),
        ("coupang/advertising", "COOKIE_RECEIVER_ADS_IDS"),
        ("naver", "COOKIE_RECEIVER_NAVER_IDS"),
    ):
        accounts = os.getenv(accounts_key, "").split()
        for account in accounts:
            if not ACCOUNT.fullmatch(account):
                raise ValueError(f"Invalid account configuration in {accounts_key}")
            targets[service, account] = f"Bearer {token}".encode("ascii")
    if not targets:
        raise ValueError("No cookie targets configured")
    return targets

def main():
    root = Path(os.environ["COOKIE_RECEIVER_DIR"]).resolve(strict=True)
    address = ip_address(os.getenv("COOKIE_RECEIVER_BIND_IP", "127.0.0.1"))
    network = ip_network(os.getenv("COOKIE_RECEIVER_ALLOWED_CIDR", "127.0.0.1/32"))
    local_networks = tuple(map(ip_network, ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "127.0.0.0/8")))
    if (not address.is_unspecified and address not in network) or not any(
        network.subnet_of(local) for local in local_networks
    ):
        raise ValueError("Bind address and allowed subnet must be on a private IPv4 network")
    port = int(os.getenv("COOKIE_RECEIVER_PORT", "35741"))
    cert = os.getenv("COOKIE_RECEIVER_TLS_CERT")
    key = os.getenv("COOKIE_RECEIVER_TLS_KEY")
    if bool(cert) != bool(key) or (not address.is_loopback and not cert):
        raise ValueError("TLS certificate and key are required for LAN access")

    handler = partial(Receiver, root=root, targets=load_targets(), network=network)
    with HTTPServer((str(address), port), handler) as server:
        if cert:
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.load_cert_chain(cert, key)
            server.socket = context.wrap_socket(server.socket, server_side=True, do_handshake_on_connect=False)
        print(f"Cookie receiver listening on port {server.server_port}", flush=True)
        server.serve_forever()


if __name__ == "__main__":
    main()
