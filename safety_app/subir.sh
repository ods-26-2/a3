#!/usr/bin/env bash
# A3 deployment. Preserve explicitly configured cloud address.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
case "${1:-}" in
  --local)
    export A3_REGISTRY_BIND=127.0.0.1
    export A3_REGISTRY_BASE_URL=http://localhost:8502
    export A3_KAFKA_CONSUMER_GROUP="${A3_LOCAL_KAFKA_GROUP:-a3-ver6-homologacao-local-$(hostname)}"
    export A3_PUBLISH_S3_ALERTS=0
    export A3_S3_COMMANDS_EXCLUSIVE=0
    ;;
  '')
    # Compose already reads .env; preserve the explicit working deployment.
    # Do not source .env as shell code and do not replace a public URI by a private IP.
    if [[ ! -f .env ]]; then
      echo 'Falta .env operacional. Configure o registro e o Kafka antes de subir.' >&2
      exit 1
    fi
    export A3_ZONES_MODE=http
    docker compose config --format json | python3 -c '
import ipaddress,json,sys
from urllib.parse import urlsplit
c=json.load(sys.stdin); a=c["services"]["app"]["environment"]
base=a.get("A3_REGISTRY_BASE_URL", "").strip().rstrip("/"); u=urlsplit(base)
assert u.scheme in ("http","https") and u.hostname and not u.username and not u.password and not u.path and not u.query and not u.fragment, "Configure URL de registro não local no .env"
assert u.port is None or 0 < u.port <= 65535
host=u.hostname.lower().rstrip(".")
assert host not in ("localhost","app","registry") and not host.endswith(".localhost"), "Registro local"
try: ip=ipaddress.ip_address(host)
except ValueError: ip=None
assert ip is None or not (ip.is_loopback or ip.is_unspecified or ip.is_link_local or ip.is_multicast), "Registro local"
ports=c["services"]["registry"].get("ports",[])
assert any(str(p.get("published"))=="8502" and p.get("target")==8502 and p.get("host_ip", "") not in ("127.0.0.1","::1") for p in ports), "Porta 8502 não está publicada em interface externa"
print("Registro anunciado:",base)'
    docker compose up --build -d --wait
    docker compose ps
    docker compose exec -T app python -c 'import os,json; from urllib.request import build_opener,ProxyHandler; from services.registry_contract import normalize_base_url,NoRedirect,is_local_url; base=normalize_base_url(os.environ["A3_REGISTRY_BASE_URL"]); assert not is_local_url(base), "Registro anunciado local: configure o endereço acessível ao S1"; opener=build_opener(ProxyHandler({}),NoRedirect()); response=opener.open(base+"/healthz",timeout=5); assert json.load(response)["status"]=="ok"; response.close(); print("Registro HTTP acessível pelo A3:",base+"/zones/")'
    exit 0
    ;;
  --ip)
    if [[ $# != 2 ]]; then echo 'Uso: bash subir.sh --ip IP_PRIVADO_DA_VM' >&2; exit 2; fi
    ip="$(python3 -c 'import ipaddress,sys; ip=ipaddress.IPv4Address(sys.argv[1]); assert ip.is_private and not (ip.is_loopback or ip.is_unspecified or ip.is_link_local or ip.is_multicast), "IP privado inválido"; print(ip)' "$2")"
    export A3_REGISTRY_BIND="$ip"
    export A3_REGISTRY_BASE_URL="http://$ip:8502"
    ;;
  *) echo 'Uso: bash subir.sh [--local | --ip IP_PRIVADO_DA_VM]' >&2; exit 2 ;;
esac
# Force the intended deployment mode; values override bundled local .env defaults.
export A3_ZONES_MODE=http
docker compose up --build -d --wait
docker compose ps
# Check the same advertised endpoint from the A3 container (local uses Compose DNS).
if [[ "$A3_REGISTRY_BIND" == 127.0.0.1 ]]; then
  health_url=http://registry:8502/healthz
else
  health_url="$A3_REGISTRY_BASE_URL/healthz"
fi
docker compose exec -T app python -c 'import json,sys; from urllib.request import build_opener,ProxyHandler; from services.registry_contract import NoRedirect; opener=build_opener(ProxyHandler({}),NoRedirect()); response=opener.open(sys.argv[1],timeout=5); assert json.load(response)["status"] == "ok"; response.close(); print("Registro HTTP acessível pelo A3.")' "$health_url"
printf '\nA3: http://%s:8501\nRegistro: %s/zones/\n' "$A3_REGISTRY_BIND" "$A3_REGISTRY_BASE_URL"
if [[ "$A3_REGISTRY_BIND" != 127.0.0.1 ]]; then
  printf 'Entregar uma vez ao S1: S1_REGISTRY_URL=%s/zones/\n' "$A3_REGISTRY_BASE_URL"
  printf 'A rede/firewall deve permitir TCP 8502 somente ao S1/rede autorizada.\n'
else
  printf 'Modo local: nenhum anúncio HTTP será enviado ao Kafka.\n'
fi
