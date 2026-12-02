"""Testes dos scripts de operação na nuvem (nuvem/): a subida com um comando,
com um Docker de mentira, e o resumo do script de medição."""

import json
import os
import shutil
import stat
import subprocess
import sys
import uuid
from pathlib import Path

import pytest

from s1.domain import S1Service
from s1.ingestion import load_json, parse_zones
from s1.output import S1Publisher
from s1.runtime import S1Runtime
from tests.factories import raw_track, tracks_message

ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT / "nuvem"))
from medir_s1 import analisar  # noqa: E402

precisa_bash = pytest.mark.skipif(shutil.which("bash") is None or shutil.which("sha256sum") is None,
                                  reason="precisa de bash e sha256sum")


@pytest.fixture
def vm(tmp_path):
    """Uma "VM" de mentira: pasta pessoal vazia e um docker que só anota os comandos."""

    home = tmp_path / "home"
    home.mkdir()
    log = tmp_path / "docker.log"
    docker = tmp_path / "docker"
    docker.write_text(f'#!/usr/bin/env bash\necho "$*" >> "{log}"\n')
    docker.chmod(docker.stat().st_mode | stat.S_IEXEC)
    env = {**os.environ, "S1_HOME": str(home), "DOCKER": str(docker)}

    def run(*args):
        result = subprocess.run(["bash", str(ROOT / "nuvem" / "subir.sh"), *args], env=env,
                                capture_output=True, text=True)
        calls = log.read_text().splitlines() if log.exists() else []
        return result, calls

    return home, run


@precisa_bash
def test_from_zero_one_command_builds_and_starts_every_application(vm):
    home, run = vm
    result, calls = run()

    assert result.returncode == 0, result.stderr
    assert (home / "zonas" / "zones_a3.json").read_bytes() == (ROOT / "data" / "zones_a3.json").read_bytes()
    assert (home / "apps-s1.txt").exists()
    assert stat.S_IMODE((home / "kafka.env").stat().st_mode) == 0o600
    assert calls[0].startswith("build -q -t ods-s1")
    started = next(c for c in calls if c.startswith("run "))
    for expected in ("--name s1-a3", "--restart unless-stopped", "S1_KAFKA_BOOTSTRAP_SERVERS=34.66.235.91:9093",
                     "S1_KAFKA_GROUP_ID=S1-zonas-a3", "S1_ZONES_FILE=/zonas/zones_a3.json",
                     "S1_ZONES_VERSION=zones-a3-1", "S1_STATS_INTERVAL_S=60"):
        assert expected in started
    assert "s1-a3 no ar com zones-a3-1" in result.stdout


@precisa_bash
def test_one_application_is_recreated_and_its_version_noted(vm):
    home, run = vm
    run()  # do zero
    (home / "zonas" / "zones_a4.json").write_text('{"coordinates": "PIXELS", "source_ids": ["x"], "zones": []}')

    result, calls = run("a4", "zones-a4-0")
    assert result.returncode == 0, result.stderr
    assert "rm -f s1-a4" in calls and any("S1_ZONES_VERSION=zones-a4-0" in c for c in calls)
    assert not [c for c in calls[-2:] if c.startswith("build")]  # sem reconstruir a imagem

    run("a4", "zones-a4-1")
    lines = (home / "apps-s1.txt").read_text().splitlines()
    assert "a4 zones-a4-1" in lines and "a4 zones-a4-0" not in lines and "a3 zones-a3-1" in lines


@precisa_bash
@pytest.mark.parametrize("args", [("a5", "zones-a5-0"), ("a3; rm -rf", "x"), ("a3",)],
                         ids=["sem-zones", "nome-invalido", "faltou-a-versao"])
def test_bad_requests_do_not_start_anything(vm, args):
    _, run = vm
    result, calls = run(*args)
    assert result.returncode != 0
    assert not [c for c in calls if c.startswith("run ")]


def _saidas(prefixo="zones-a3-2"):
    runtime = S1Runtime(S1Service(parse_zones(load_json(ROOT / "data" / "zones_a3.json"), prefixo)),
                        S1Publisher(), zones_artifact_id="zones-a3")
    session, saidas = str(uuid.uuid4()), []
    for i in range(30):
        x = 100 if 5 <= i < 20 else 2000
        saidas += runtime.handle(tracks_message(i, [raw_track("t-1", x, 100)], ms=i * 100,
                                                source="cam_frontal", session=session))
    return saidas


def test_measurement_counts_outputs_latency_and_losses():
    saidas = _saidas()
    perdida = next(i for i, m in enumerate(saidas) if m["schema"].endswith("zone_occupancy"))
    medidas = saidas[:perdida] + saidas[perdida + 1:] + [saidas[0]]  # uma perda e uma repetida

    texto = "\n".join(analisar(medidas, prefixo_versao="zones-a3-"))
    assert "position=30" in texto  # a repetida não conta duas vezes
    assert "quadros processados: 10.0 por segundo" in texto
    assert "ENTER em zona_segura_01: 1" in texto and "EXIT em zona_segura_01: 1" in texto
    assert "faltando 1" in texto
    assert "repetidas (mesmo message_id): 1" in texto
    exemplo = json.loads(texto.splitlines()[-1])
    assert exemplo["schema"] == "ods.s1.zone_transition"


def test_measurement_filters_by_application_version():
    assert analisar(_saidas(), prefixo_versao="zones-a4-") == ["Nenhuma mensagem do S1 com versão zones-a4-*."]


@precisa_bash
def test_registry_address_and_state_folder_reach_the_container(vm):
    home, run = vm
    run()  # do zero
    result, calls = run("a3", "zones-a3-4", "http://34.10.20.30:8502/zones/")

    assert result.returncode == 0, result.stderr
    started = [c for c in calls if c.startswith("run ")][-1]
    assert "S1_REGISTRY_URL=http://34.10.20.30:8502/zones/" in started
    assert f"{home}/estado/a3:/estado" in started and "S1_STATE_DIR=/estado" in started
    assert stat.S_IMODE((home / "estado" / "a3").stat().st_mode) == 0o777
    assert "a3 zones-a3-4 http://34.10.20.30:8502/zones/" in (home / "apps-s1.txt").read_text().splitlines()

    # Depois, só a versão: o endereço anotado na lista continua valendo.
    _, calls = run("a3", "zones-a3-5")
    assert "S1_REGISTRY_URL=http://34.10.20.30:8502/zones/" in [c for c in calls if c.startswith("run ")][-1]
    assert "a3 zones-a3-5 http://34.10.20.30:8502/zones/" in (home / "apps-s1.txt").read_text().splitlines()

    # E o "subir tudo" lê o endereço da terceira coluna.
    _, calls = run()
    assert "S1_REGISTRY_URL=http://34.10.20.30:8502/zones/" in [c for c in calls if c.startswith("run ")][-1]


@precisa_bash
def test_application_without_registry_gets_no_registry_address(vm):
    _, run = vm
    _, calls = run()
    assert "S1_REGISTRY_URL" not in [c for c in calls if c.startswith("run ")][-1]


@precisa_bash
def test_invalid_registry_address_is_refused(vm):
    _, run = vm
    run()
    result, calls = run("a3", "zones-a3-4", "http://a3:8502/zones/; rm -rf /")
    assert result.returncode != 0
    assert len([c for c in calls if c.startswith("run ")]) == 1  # só o da subida inicial
