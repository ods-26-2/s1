"""Testes do registro de artefatos por HTTP e da versão salva para reinícios:
o A3 serve os arquivos do ZONES num endereço HTTP e anuncia em
ods.artifact.published; o S1 baixa só do endereço autorizado, confere o hash
e guarda a última versão aceita."""

import hashlib
import http.server
import json
import logging
import threading
from functools import partial
from pathlib import Path

import pytest

from s1.__main__ import ConfigError, S1Config, build_runtime
from s1.domain import S1Service
from s1.ingestion import ArtifactRegistry, ContractError, ZonesState, normalize_registry_url, parse_artifact_descriptor, parse_zones
from s1.output import S1Publisher
from s1.runtime import S1Runtime
from tests.factories import raw_track, session_message, tracks_message

NEW_SESSION = "33333333-3333-4333-8333-333333333333"


def zones_content(zone_id, camera="cam0", x1=100):
    return {"coordinates": "PIXELS", "source_ids": [camera], "zones": [
        {"zone_id": zone_id, "name": zone_id, "polygon": [[0, 0], [x1, 0], [x1, 100], [0, 100]],
         "enter_hysteresis_ms": 0, "exit_hysteresis_ms": 0}]}


def file_bytes(content):
    # Como o editor do A3 grava: JSON indentado com quebra de linha no fim.
    return (json.dumps(content, indent=2, ensure_ascii=False) + "\n").encode("utf-8")


@pytest.fixture
def servidor(tmp_path):
    """Um servidor HTTP de verdade, servindo uma pasta como o A3 serviria."""

    pasta = tmp_path / "zones"
    pasta.mkdir()
    handler = partial(http.server.SimpleHTTPRequestHandler, directory=str(tmp_path))  # /zones/ = pasta
    handler.log_message = lambda *args: None
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield pasta, f"http://127.0.0.1:{server.server_address[1]}/zones/"
    server.shutdown()


def descriptor(uri, data, version="zones-t-2", artifact_id="zones-t"):
    return parse_artifact_descriptor({
        "artifact_id": artifact_id, "artifact_version": version, "kind": "ZONES", "owner": "A3", "uri": uri,
        "hash_sha256": hashlib.sha256(data).hexdigest(), "valid_from": "2026-12-02T12:00:00.000Z",
        "schema_version": "1.0"})


def announcement(uri, data, version="zones-t-2", message_id="a-1"):
    return {"schema": "ods.artifact.published", "schema_version": "1.0", "message_type": "event",
            "message_id": message_id, "producer": "A3",
            "payload": {"artifact_id": "zones-t", "artifact_version": version, "kind": "ZONES", "owner": "A3",
                        "uri": uri, "hash_sha256": hashlib.sha256(data).hexdigest(),
                        "valid_from": "2026-12-02T12:00:00.000Z", "schema_version": "1.0"}}


# --------------------------------------------------------------------------
# Registro
# --------------------------------------------------------------------------


def test_downloads_from_the_authorized_address_and_checks_the_hash(servidor):
    pasta, base = servidor
    data = file_bytes(zones_content("z2"))
    (pasta / "zones-t-2.json").write_bytes(data)
    registry = ArtifactRegistry(base_url=base.replace("/zones/", "/zones"))  # sem a barra final também vale

    assert registry.load_bytes(descriptor(base + "zones-t-2.json", data)) == data
    assert registry.load(descriptor(base + "zones-t-2.json", data))["zones"][0]["zone_id"] == "z2"


@pytest.mark.parametrize(
    "uri_suffix, expected",
    [("zones-t-2.json", "hash_sha256 não confere"), ("nao-existe.json", None)],
    ids=["hash-errado", "arquivo-inexistente"],
)
def test_wrong_hash_or_missing_file_is_refused(servidor, uri_suffix, expected):
    pasta, base = servidor
    (pasta / "zones-t-2.json").write_bytes(file_bytes(zones_content("z2")))
    registry = ArtifactRegistry(base_url=base, pause_s=0)
    other = file_bytes(zones_content("outra"))
    error = ContractError if expected else OSError  # 404 do servidor é um erro de rede (OSError)
    with pytest.raises(error, match=expected):
        registry.load_bytes(descriptor(base + uri_suffix, other))


@pytest.mark.parametrize(
    "uri",
    [
        "http://outro-host:8502/zones/zones-t-2.json",
        "http://127.0.0.1:1/zones/zones-t-2.json",
        "{base_sem_barra}X/zones-t-2.json",
        "ftp://127.0.0.1/zones/zones-t-2.json",
    ],
    ids=["outro-host", "outra-porta", "prefixo-parecido", "outro-protocolo"],
)
def test_never_downloads_outside_the_authorized_address(servidor, uri):
    _, base = servidor
    calls = []
    registry = ArtifactRegistry(base_url=base, download=lambda *args: calls.append(args) or b"")
    uri = uri.format(base_sem_barra=base.rstrip("/"))
    with pytest.raises(ContractError):
        registry.load_bytes(descriptor(uri, b"{}"))
    assert calls == []


def test_redirects_are_not_followed(tmp_path):
    class Redirect(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(302)
            self.send_header("Location", "http://203.0.113.9/zones/zones-t-2.json")
            self.end_headers()

        def log_message(self, *args):
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Redirect)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{server.server_address[1]}/zones/"
    try:
        with pytest.raises(OSError):  # HTTP 302 vira erro, sem ir ao outro endereço
            ArtifactRegistry(base_url=base, pause_s=0).load_bytes(descriptor(base + "zones-t-2.json", b"{}"))
    finally:
        server.shutdown()


def test_http_announcement_without_authorized_address_is_refused():
    with pytest.raises(ContractError, match="S1_REGISTRY_URL"):
        ArtifactRegistry().load_bytes(descriptor("http://127.0.0.1/zones/zones-t-2.json", b"{}"))


def test_files_bigger_than_the_limit_are_refused(servidor):
    pasta, base = servidor
    data = b" " * 2000
    (pasta / "grande.json").write_bytes(data)
    with pytest.raises(ContractError, match="maior que 1000 bytes"):
        ArtifactRegistry(base_url=base, max_bytes=1000).load_bytes(descriptor(base + "grande.json", data))


def test_network_failure_is_retried_then_reported():
    attempts = []

    def flaky(url, timeout_s, max_bytes):
        attempts.append(url)
        if len(attempts) == 1:
            raise TimeoutError("tempo esgotado")
        return b"{}"

    registry = ArtifactRegistry(base_url="http://a3:8502/zones/", download=flaky, pause_s=0)
    assert registry.load_bytes(descriptor("http://a3:8502/zones/z.json", b"{}")) == b"{}"
    assert len(attempts) == 2

    def down(url, timeout_s, max_bytes):
        raise ConnectionRefusedError("fora do ar")

    with pytest.raises(OSError):
        ArtifactRegistry(base_url="http://a3:8502/zones/", download=down, pause_s=0).load_bytes(
            descriptor("http://a3:8502/zones/z.json", b"{}"))


def test_local_registry_uri_still_works(tmp_path):
    data = file_bytes(zones_content("z2"))
    (tmp_path / "z.json").write_bytes(data)
    assert ArtifactRegistry(tmp_path).load_bytes(descriptor("registry://z.json", data)) == data


@pytest.mark.parametrize("url", ["8502/zones", "ftp://a3/zones", "http://usuario@a3/zones", "http://"])
def test_invalid_registry_address_is_rejected(url):
    with pytest.raises(ValueError):
        normalize_registry_url(url)


# --------------------------------------------------------------------------
# S1 recebendo o anúncio
# --------------------------------------------------------------------------


def _runtime(registry, state=None):
    zones = parse_zones(zones_content("z"), "zones-t-1")
    return S1Runtime(S1Service(zones), S1Publisher(), zones_artifact_id="zones-t", registry=registry, state=state)


def test_announced_http_zones_apply_at_next_session_and_are_saved(servidor, tmp_path, caplog):
    pasta, base = servidor
    data = file_bytes(zones_content("z2", x1=200))
    (pasta / "zones-t-2.json").write_bytes(data)
    state = ZonesState(tmp_path / "estado")
    runtime = _runtime(ArtifactRegistry(base_url=base), state)
    runtime.handle(tracks_message(0, [raw_track("t-1", 50, 50)]))

    with caplog.at_level(logging.INFO, logger="s1.runtime"):
        runtime.handle(announcement(base + "zones-t-2.json", data))
    assert "ZONES zones-t-2 baixado de" in caplog.text and "próxima sessão" in caplog.text
    assert state.load() == ("zones-t-2", data)

    runtime.handle(session_message(NEW_SESSION))
    after = runtime.handle(tracks_message(0, [raw_track("t-1", 150, 50)], session=NEW_SESSION))
    assert after[0]["artifact_version"] == "zones-t-2"
    assert after[0]["payload"]["positions"][0]["zone_ids"] == ["z2"]


@pytest.mark.parametrize("problem", ["fora-do-ar", "hash-errado", "zones-invalido"])
def test_failed_download_keeps_the_current_zones(servidor, tmp_path, caplog, problem):
    pasta, base = servidor
    good = file_bytes(zones_content("z2"))
    if problem == "zones-invalido":
        bad = file_bytes({"coordinates": "PIXELS", "source_ids": ["cam0"], "zones": [{"zone_id": "sem-poligono"}]})
        (pasta / "zones-t-2.json").write_bytes(bad)
        anuncio = announcement(base + "zones-t-2.json", bad)
    else:
        (pasta / "zones-t-2.json").write_bytes(good)
        uri = "http://127.0.0.1:1/zones/zones-t-2.json" if problem == "fora-do-ar" else base + "zones-t-2.json"
        anuncio = announcement(uri, good if problem == "fora-do-ar" else b"outro conteudo")
    registry_base = "http://127.0.0.1:1/zones/" if problem == "fora-do-ar" else base
    state = ZonesState(tmp_path / "estado")
    runtime = _runtime(ArtifactRegistry(base_url=registry_base, pause_s=0, timeout_s=1), state)

    with caplog.at_level(logging.ERROR, logger="s1.runtime"):
        assert runtime.handle(anuncio) == []
    assert "ZONES zones-t-2 não aplicado" in caplog.text and "mantidas as zonas atuais" in caplog.text
    assert state.load() is None
    runtime.handle(session_message(NEW_SESSION))
    after = runtime.handle(tracks_message(0, [raw_track("t-1", 50, 50)], session=NEW_SESSION))
    assert after[0]["artifact_version"] == "zones-t-1"


def test_announcement_of_another_application_is_ignored(servidor):
    pasta, base = servidor
    calls = []
    registry = ArtifactRegistry(base_url=base, download=lambda *args: calls.append(args) or b"")
    other = announcement(base + "zones-a5-cam0-3.json", b"{}")
    other["payload"]["artifact_id"] = "zones-a5-cam0"
    assert _runtime(registry).handle(other) == []
    assert calls == []


# --------------------------------------------------------------------------
# Partida: versão salva x versão fixada
# --------------------------------------------------------------------------


def _config(tmp_path, pinned_version, **extra):
    pinned = tmp_path / "zones_a3.json"
    pinned.write_bytes(file_bytes(zones_content("fixada")))
    env = {"S1_ZONES_FILE": str(pinned), "S1_ZONES_VERSION": pinned_version,
           "S1_KAFKA_BOOTSTRAP_SERVERS": "x:1", "S1_STATE_DIR": str(tmp_path / "estado"), **extra}
    return S1Config.from_env(env)


@pytest.mark.parametrize(
    "saved_version, pinned_version, expected, zone",
    [
        ("zones-a3-5", "zones-a3-4", "zones-a3-5", "salva"),  # baixada depois da partida: vale a salva
        ("zones-a3-5", "zones-a3-6", "zones-a3-6", "fixada"),  # instalada à mão depois: vale a fixada
        ("zones-a3-4", "zones-a3-4", "zones-a3-4", "fixada"),
        ("zones-a5-cam0-9", "zones-a3-4", "zones-a3-4", "fixada"),  # de outra aplicação: ignorada
    ],
    ids=["salva-mais-nova", "fixada-mais-nova", "mesma-versao", "outra-aplicacao"],
)
def test_restart_uses_the_newest_version(tmp_path, saved_version, pinned_version, expected, zone):
    ZonesState(tmp_path / "estado").save(saved_version, file_bytes(zones_content("salva")))
    runtime = build_runtime(_config(tmp_path, pinned_version))
    out = runtime.handle(tracks_message(0, [raw_track("t-1", 50, 50)]))
    assert out[0]["artifact_version"] == expected
    assert out[0]["payload"]["positions"][0]["zone_ids"] == [zone]


def test_registry_address_comes_from_the_environment(tmp_path):
    config = _config(tmp_path, "zones-a3-4", S1_REGISTRY_URL="http://34.10.20.30:8502/zones")
    assert config.registry_url == "http://34.10.20.30:8502/zones/"
    with pytest.raises(ConfigError, match="S1_REGISTRY_URL"):
        _config(tmp_path, "zones-a3-4", S1_REGISTRY_URL="34.10.20.30:8502/zones")
