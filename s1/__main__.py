"""Ponto de entrada do S1 em produção: `python -m s1`.

Lê a configuração das variáveis de ambiente, carrega o ZONES fixado na build
(conferindo o hash, se informado) e as calibrações iniciais, e fica no laço
do barramento até receber SIGINT ou SIGTERM (o `docker stop` manda SIGTERM).

Nada de endereço de broker, grupo de consumo ou versão de artefato fica
fixo no código: o broker da nuvem é temporário (guia do Kafka, TRA-1) e cada
build fixa a sua versão do ZONES.

| Variável | Obrigatória | Para quê |
|---|---|---|
| `S1_ZONES_FILE` | sim | conteúdo do ZONES fixado na build |
| `S1_ZONES_VERSION` | sim | `artifact_version` desse ZONES |
| `S1_ZONES_ARTIFACT_ID` | não | `artifact_id` acompanhado em `ods.artifact.published` (padrão: a versão sem o `-N` final) |
| `S1_ZONES_SHA256` | não | confere o arquivo do ZONES na partida |
| `S1_REGISTRY_DIR` | não | pasta do registro de artefatos, para carregar versões anunciadas com `uri` `registry://` |
| `S1_REGISTRY_URL` | não | endereço autorizado para baixar versões anunciadas com `uri` `http(s)://` (ex.: `http://IP_DO_A3:8502/zones/`): o S1 só baixa de dentro dele |
| `S1_STATE_DIR` | não | pasta onde o S1 guarda a última versão do ZONES aceita por anúncio; na partida, usa essa versão se for mais nova que a fixada |
| `S1_CALIBRATION_FILE` | não | mensagens `ods.i3.calibration` aplicadas na partida |
| `S1_KAFKA_BOOTSTRAP_SERVERS` | sim | endereço do broker (`host:porta`) |
| `S1_KAFKA_GROUP_ID` | não | grupo de consumo (padrão: `S1-zonas-<artifact_id>`) |
| `S1_KAFKA_<CHAVE>` | não | qualquer outra chave do librdkafka: `_` vira `.` e `__` vira `_` (`S1_KAFKA_SECURITY_PROTOCOL` → `security.protocol`, `S1_KAFKA_LOG__LEVEL` → `log_level`) |
| `S1_TOPIC_<NOME>` | não | nome de tópico, se o TRA-1 não usar o nome do schema (ver `Topics`) |
| `S1_TIME_FIELD` | não | `captured_at` (especificação, padrão) ou `occurred_at` (guia do Kafka) |
| `S1_LOG_LEVEL` | não | `INFO` (padrão), `DEBUG`, `WARNING`... |
| `S1_STATS_INTERVAL_S` | não | segundos entre os resumos no log (padrão 60; `0` desliga) |

O log sai na saída padrão do contêiner, com o horário em UTC
(`2026-12-02T14:03:11.250Z`) em cada linha.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import signal
import sys
import threading
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Mapping, Optional, Tuple

from .domain import S1Service, ZonesArtifact
from .ingestion import (
    TIME_FIELDS,
    ArtifactRegistry,
    ContractError,
    ZonesState,
    default_artifact_id,
    load_messages,
    normalize_registry_url,
    parse_calibration,
    parse_zones,
    version_number,
)
from .output import S1Publisher
from .runtime import BusStats, KafkaBus, S1Runtime, Topics

logger = logging.getLogger("s1")

# --------------------------------------------------------------------------
# Configuração
# --------------------------------------------------------------------------

KAFKA_PREFIX = "S1_KAFKA_"

# Chaves do librdkafka que só valem para o consumidor; o produtor recebe as
# demais (endereço, segurança, credenciais).
CONSUMER_ONLY_KEYS = {
    "group.id",
    "group.instance.id",
    "auto.offset.reset",
    "enable.auto.commit",
    "auto.commit.interval.ms",
    "enable.auto.offset.store",
    "session.timeout.ms",
    "heartbeat.interval.ms",
    "max.poll.interval.ms",
    "enable.partition.eof",
    "isolation.level",
}


class ConfigError(ValueError):
    """Configuração ausente ou inválida."""


@dataclass(frozen=True)
class S1Config:
    zones_file: Path
    zones_version: str
    zones_artifact_id: str
    kafka: Dict[str, str]
    zones_sha256: Optional[str] = None
    registry_dir: Optional[Path] = None
    registry_url: Optional[str] = None
    state_dir: Optional[Path] = None
    calibration_file: Optional[Path] = None
    topics: Topics = field(default_factory=Topics)
    time_field: str = "captured_at"
    log_level: str = "INFO"
    stats_interval_s: float = 60.0

    @property
    def consumer_config(self) -> Dict[str, str]:
        return dict(self.kafka)

    @property
    def producer_config(self) -> Dict[str, str]:
        return {key: value for key, value in self.kafka.items() if key not in CONSUMER_ONLY_KEYS}

    @classmethod
    def from_env(cls, environ: Optional[Mapping[str, str]] = None) -> "S1Config":
        env = os.environ if environ is None else environ

        def get(name: str) -> Optional[str]:
            value = env.get(name, "").strip()
            return value or None

        def require(name: str) -> str:
            value = get(name)
            if value is None:
                raise ConfigError(f"variável de ambiente {name} é obrigatória")
            return value

        zones_version = require("S1_ZONES_VERSION")
        zones_artifact_id = get("S1_ZONES_ARTIFACT_ID") or default_artifact_id(zones_version)

        kafka = {
            kafka_key(key[len(KAFKA_PREFIX):]): value.strip()
            for key, value in env.items()
            if key.startswith(KAFKA_PREFIX) and value.strip()
        }
        if "bootstrap.servers" not in kafka:
            raise ConfigError(f"variável de ambiente {KAFKA_PREFIX}BOOTSTRAP_SERVERS é obrigatória (host:porta do broker)")
        # Cada instância do S1 precisa do seu grupo: duas instâncias no mesmo
        # grupo dividiriam as mensagens entre si (guia do Kafka).
        kafka.setdefault("group.id", f"S1-zonas-{zones_artifact_id}")
        # Ao vivo, um grupo novo começa do agora — não reprocessa o histórico.
        kafka.setdefault("auto.offset.reset", "latest")
        kafka.setdefault("client.id", kafka["group.id"])

        try:
            stats_interval_s = float(get("S1_STATS_INTERVAL_S") or 60)
        except ValueError:
            raise ConfigError("S1_STATS_INTERVAL_S deve ser um número de segundos") from None
        if stats_interval_s < 0:
            raise ConfigError("S1_STATS_INTERVAL_S não pode ser negativo")

        registry_url = get("S1_REGISTRY_URL")
        if registry_url:
            try:
                registry_url = normalize_registry_url(registry_url)
            except ValueError as error:
                raise ConfigError(f"S1_REGISTRY_URL: {error}") from None

        time_field = get("S1_TIME_FIELD") or "captured_at"
        if time_field not in TIME_FIELDS:
            raise ConfigError(f"S1_TIME_FIELD deve ser um de {TIME_FIELDS}, recebido {time_field!r}")

        return cls(
            zones_file=Path(require("S1_ZONES_FILE")),
            zones_version=zones_version,
            zones_artifact_id=zones_artifact_id,
            kafka=kafka,
            zones_sha256=get("S1_ZONES_SHA256"),
            registry_dir=Path(get("S1_REGISTRY_DIR")) if get("S1_REGISTRY_DIR") else None,
            registry_url=registry_url,
            state_dir=Path(get("S1_STATE_DIR")) if get("S1_STATE_DIR") else None,
            calibration_file=Path(get("S1_CALIBRATION_FILE")) if get("S1_CALIBRATION_FILE") else None,
            topics=Topics.from_env(env),
            time_field=time_field,
            log_level=(get("S1_LOG_LEVEL") or "INFO").upper(),
            stats_interval_s=stats_interval_s,
        )


def kafka_key(env_suffix: str) -> str:
    """`SECURITY_PROTOCOL` → `security.protocol`. As poucas chaves do
    librdkafka com sublinhado usam dois: `LOG__LEVEL` → `log_level`."""

    return ".".join(part.replace("\0", "_") for part in env_suffix.lower().replace("__", "\0").split("_"))


# --------------------------------------------------------------------------
# Montagem na partida
# --------------------------------------------------------------------------

def load_pinned_zones(config: S1Config) -> ZonesArtifact:
    data = config.zones_file.read_bytes()
    if config.zones_sha256 and hashlib.sha256(data).hexdigest() != config.zones_sha256.lower():
        raise ContractError(f"hash_sha256 de {config.zones_file} não confere com S1_ZONES_SHA256")
    return parse_zones(json.loads(data), config.zones_version)


def load_saved_zones(config: S1Config, pinned: ZonesArtifact) -> ZonesArtifact:
    """Depois de um reinício, a última versão aceita por anúncio (salva em
    S1_STATE_DIR) vale mais que a fixada na partida, se for da mesma
    aplicação e tiver número maior. Uma versão fixada mais nova (instalada à
    mão) vence a salva."""

    if config.state_dir is None:
        return pinned
    saved = ZonesState(config.state_dir).load()
    if saved is None:
        return pinned
    version, data = saved
    saved_number, pinned_number = version_number(version), version_number(pinned.artifact_version)
    if (
        default_artifact_id(version) != config.zones_artifact_id
        or saved_number is None
        or pinned_number is None
        or saved_number <= pinned_number
    ):
        return pinned
    try:
        zones = parse_zones(json.loads(data), version)
    except ValueError as error:
        logger.warning("versão salva %s ignorada (%s): usando %s", version, error, pinned.artifact_version)
        return pinned
    logger.info("usando a versão salva %s, mais nova que a fixada %s", version, pinned.artifact_version)
    return zones


def build_runtime(config: S1Config) -> S1Runtime:
    zones = load_saved_zones(config, load_pinned_zones(config))
    service = S1Service(zones)
    if config.calibration_file is not None:
        for message in load_messages(config.calibration_file):
            service.add_calibration(parse_calibration(message))
    registry = (
        ArtifactRegistry(config.registry_dir, config.registry_url)
        if config.registry_dir or config.registry_url
        else None
    )
    logger.info(
        "ZONES %s (%s, %d zona(s)) para as câmeras %s",
        zones.artifact_version,
        zones.coordinates,
        len(zones.zones),
        ", ".join(zones.source_ids),
    )
    return S1Runtime(
        service,
        S1Publisher(time_field=config.time_field),
        zones_artifact_id=config.zones_artifact_id,
        registry=registry,
        state=ZonesState(config.state_dir) if config.state_dir else None,
    )


def create_clients(config: S1Config) -> Tuple[object, object]:
    """Consumidor e produtor reais. A importação fica aqui dentro para o
    resto do S1 (simulador, testes) funcionar sem a biblioteca."""

    from confluent_kafka import Consumer, Producer

    return Consumer(config.consumer_config), Producer(config.producer_config)


def create_validator():
    """Validador oficial dos contratos da Especificação 1.0 (ods-validator,
    da TRA-1). Os schemas vêm dentro do pacote; a versão fica fixada no
    requirements.txt."""

    from ods_validator import Validator

    validator = Validator()
    info = validator.schemas_version
    logger.info(
        "validando as saídas com ods-validator %s (%d schemas)", info.get("description", "?"), info.get("count", 0)
    )
    return validator


def build_bus(
    config: S1Config,
    runtime: S1Runtime,
    clients: Optional[Tuple[object, object]] = None,
    validator=None,
) -> KafkaBus:
    consumer, producer = clients or create_clients(config)
    return KafkaBus(
        runtime,
        consumer,
        producer,
        config.topics,
        validator=validator or create_validator(),
        stats=BusStats(config.stats_interval_s),
    )


# --------------------------------------------------------------------------
# Serviço
# --------------------------------------------------------------------------

class UtcFormatter(logging.Formatter):
    """Horário de cada linha em UTC, no formato da Especificação:
    `2026-12-02T14:03:11.250Z`."""

    def formatTime(self, record, datefmt=None):
        moment = datetime.fromtimestamp(record.created, timezone.utc)
        return moment.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def configure_logging(level: str = "INFO") -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(UtcFormatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))
    logging.basicConfig(level=level, handlers=[handler], force=True)


def main() -> int:
    try:
        config = S1Config.from_env()
    except ConfigError as error:
        configure_logging()
        logger.error("configuração inválida: %s", error)
        return 2

    configure_logging(config.log_level)
    try:
        runtime = build_runtime(config)
    except (OSError, ValueError) as error:
        logger.error("não foi possível carregar o ZONES/calibração: %s", error)
        return 2

    stop = threading.Event()
    for signal_number in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signal_number, lambda *_: stop.set())

    logger.info("S1 conectando a %s como %s", config.kafka["bootstrap.servers"], config.kafka["group.id"])
    try:
        bus = build_bus(config, runtime)
    except Exception as error:  # confluent_kafka.KafkaException: chave S1_KAFKA_* inválida
        logger.error("configuração do Kafka rejeitada: %s", error)
        return 2
    bus.run(stop.is_set)
    return 0


if __name__ == "__main__":
    sys.exit(main())
