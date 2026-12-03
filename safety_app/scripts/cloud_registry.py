"""Resolve GCE VM private IPv4 on the host; never query credentials or tokens."""
import ipaddress
from urllib.request import Request, build_opener, ProxyHandler, HTTPRedirectHandler


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def gce_private_ip():
    opener = build_opener(ProxyHandler({}), NoRedirect())
    request = Request('http://169.254.169.254/computeMetadata/v1/instance/network-interfaces/0/ip',
                      headers={'Metadata-Flavor': 'Google'})
    with opener.open(request, timeout=3) as response:
        if response.headers.get('Metadata-Flavor') != 'Google':
            raise ValueError('Resposta não confirmada como metadados Google.')
        ip = ipaddress.IPv4Address(response.read(64).decode('ascii').strip())
    if not ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_unspecified or ip.is_multicast:
        raise ValueError('IP interno da VM inválido.')
    return str(ip)


if __name__ == '__main__':
    try:
        print(gce_private_ip())
    except (OSError, ValueError) as exc:
        raise SystemExit(f'Não foi possível descobrir o IP interno GCE: {exc}')
