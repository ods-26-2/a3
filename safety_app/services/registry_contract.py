"""HTTP limits and address checks matching the public S1 ZONES contract."""
import hashlib
import ipaddress
from urllib.parse import urlsplit
from urllib.request import build_opener, ProxyHandler, HTTPRedirectHandler

MAX_BYTES = 1_000_000
TIMEOUT_S = 5


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def normalize_base_url(value):
    value = (value or '').strip().rstrip('/')
    parsed = urlsplit(value)
    if (parsed.scheme not in ('http', 'https') or not parsed.hostname
            or parsed.username is not None or parsed.password is not None
            or parsed.path or parsed.query or parsed.fragment
            or any(c.isspace() for c in value)):
        raise ValueError('URL base do registro inválida (use http(s)://host:porta).')
    _ = parsed.port
    return value


def is_local_url(value):
    host = urlsplit(normalize_base_url(value)).hostname.lower().rstrip('.')
    if host in ('localhost', 'registry', 'app') or host.endswith('.localhost'):
        return True
    try:
        ip = ipaddress.ip_address(host)
        return ip.is_loopback or ip.is_unspecified or ip.is_link_local or ip.is_multicast
    except ValueError:
        return False


def verify_http_bytes(uri, digest):
    """Same direct GET, no redirects, byte limit and SHA-256 as S1.

    Success proves this process can retrieve the artifact, not remote S1 access.
    """
    opener = build_opener(ProxyHandler({}), NoRedirect())
    with opener.open(uri, timeout=TIMEOUT_S) as response:
        data = response.read(MAX_BYTES + 1)
    if len(data) > MAX_BYTES:
        raise ValueError('ZONES excede 1.000.000 bytes, limite do S1.')
    if hashlib.sha256(data).hexdigest() != digest:
        raise ValueError('SHA-256 do registro HTTP não corresponde ao artefato.')
    return data
