"""Configuracion de despliegue: Caddy delante de la API en el VPS.

Con el sitio declarado como ":443" y `tls internal`, Caddy no tenia ningun nombre para
el que emitir el certificado: el handshake TLS fallaba siempre (curl, exit 35) y ninguna
peticion por https://<IP de la VPN>, la direccion que documenta DESPLIEGUE_NETCUP.md,
llegaba a la API. El smoke test del despliegue no lo veia porque consulta la API
directamente en 127.0.0.1:8040, sin pasar por Caddy.
"""

from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
CADDYFILE = ROOT / "deploy" / "caddy" / "Caddyfile"
COMPOSE_PROD = ROOT / "docker-compose.prod.yml"


def _caddy_blocks(text: str) -> dict[str, list[str]]:
    """Bloques de primer nivel del Caddyfile: {etiqueta: lineas}; "" es el global."""
    blocks: dict[str, list[str]] = {}
    depth = 0
    current: list[str] | None = None
    for raw in text.splitlines():
        line = raw.split("#", 1)[0].strip()
        if not line:
            continue
        if depth == 0 and line.endswith("{"):
            current = blocks.setdefault(line[:-1].strip(), [])
        elif current is not None and depth >= 1 and line != "}":
            current.append(line)
        # Los marcadores {$VAR} abren y cierran llave en la misma linea.
        depth += line.count("{") - line.count("}")
    return blocks


def test_el_sitio_https_se_sirve_para_la_ip_de_la_vpn():
    blocks = _caddy_blocks(CADDYFILE.read_text(encoding="utf-8"))
    tls_sites = [label for label, lines in blocks.items() if "tls internal" in lines]
    # Una direccion sin host (":443") no da a `tls internal` ningun nombre que certificar.
    assert tls_sites == ["https://{$VPN_BIND_IP}"]
    assert "reverse_proxy api:8000" in blocks["https://{$VPN_BIND_IP}"]


def test_sni_por_defecto_para_clientes_que_entran_por_ip():
    blocks = _caddy_blocks(CADDYFILE.read_text(encoding="utf-8"))
    assert "default_sni {$VPN_BIND_IP}" in blocks[""]


def test_la_ip_de_la_vpn_llega_al_contenedor_de_caddy():
    yaml = pytest.importorskip("yaml")
    compose = yaml.safe_load(COMPOSE_PROD.read_text(encoding="utf-8"))
    caddy = compose["services"]["caddy"]
    # Sin ella {$VPN_BIND_IP} queda vacio y el sitio vuelve a ser ":443", sin certificado.
    assert caddy["environment"]["VPN_BIND_IP"].startswith("${VPN_BIND_IP:?")
    # Y es la misma IP en la que se publican los puertos.
    assert all(port.startswith("${VPN_BIND_IP:?") for port in caddy["ports"])
