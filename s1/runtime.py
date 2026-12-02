"""Ligação entre o barramento e o S1.

- `S1Runtime`: recebe cada mensagem assinada, descarta repetidas pelo
  message_id, encaminha pelo schema e devolve as mensagens a publicar.
- `Topics`: o tópico de cada mensagem (padrão: o nome do schema).
- `KafkaBus`: o laço do Kafka — lê dos tópicos de entrada, entrega ao
  S1Runtime e publica cada saída no tópico do seu schema, com `source_id`
  como chave. Com a chave, todas as mensagens de uma câmera caem na mesma
  partição e chegam em ordem. Antes de publicar, cada saída passa pelo
  validador dos contratos (`ods-validator`, da TRA-1); uma saída recusada
  não vai para o barramento e fica registrada no log.
- `BusStats`: contadores do laço, resumidos no log a cada minuto (quadros
  por segundo, mensagens publicadas, latência), para medir o S1 no teste.

O log (saída padrão do contêiner) registra, com o message_id: cada mensagem
descartada e o motivo, cada entrada que não é quadro (calibração, sessão,
anúncio de artefato), cada transição e cada mudança de ocupação publicadas
(com o correlation_id e a latência), as falhas de entrega e o resumo
periódico. As posições (uma por quadro) entram só no resumo.

Assinaturas do S1 (arquitetura 6c): ods.i2.tracks, ods.i3.calibration,
ods.session.started e ods.artifact.published. A arquitetura também permite
ods.i1.detections e ods.p6.replay.state, mas nenhuma saída do S1 depende
deles; mensagens de outros schemas são ignoradas. Uma mensagem com problema
(JSON inválido, fora do contrato, erro inesperado) é registrada no log e
descartada; o serviço continua.
"""

from __future__ import annotations

import json
import logging
import time
from collections import OrderedDict, defaultdict
from dataclasses import dataclass, fields
from datetime import datetime, timezone
from typing import Callable, Dict, List, Mapping, Optional

from .domain import S1Service
from .ingestion import (
    ARTIFACT_PUBLISHED,
    I2_TRACKS,
    I3_CALIBRATION,
    SESSION_STARTED,
    ArtifactRegistry,
    ContractError,
    ZonesState,
    captured_at,
    decode_message,
    parse_artifact_published,
    parse_calibration,
    parse_session_started,
    parse_tracks,
    parse_zones,
)
from .output import POSITION, ZONE_OCCUPANCY, ZONE_TRANSITION, S1Publisher

logger = logging.getLogger(__name__)


class S1Runtime:
    def __init__(
        self,
        service: S1Service,
        publisher: S1Publisher,
        zones_artifact_id: str,
        registry: Optional[ArtifactRegistry] = None,
        dedup_capacity: int = 10_000,
        state: Optional[ZonesState] = None,
    ):
        self._service = service
        self._publisher = publisher
        self._zones_artifact_id = zones_artifact_id
        self._state = state
        self._registry = registry
        self._seen: "OrderedDict[str, None]" = OrderedDict()
        self._dedup_capacity = dedup_capacity

    def handle(self, message: Dict) -> List[Dict]:
        message_id = message.get("message_id")
        if message_id is not None:
            if message_id in self._seen:
                return []
            self._seen[message_id] = None
            if len(self._seen) > self._dedup_capacity:
                self._seen.popitem(last=False)

        try:
            return self._dispatch(message)
        except (ValueError, OSError) as error:
            logger.warning("mensagem %s (%s) descartada: %s", message_id, message.get("schema"), error)
            return []

    def _dispatch(self, message: Dict) -> List[Dict]:
        schema = message.get("schema")

        if schema == I2_TRACKS:
            result = self._service.process_frame(parse_tracks(message))
            return self._publisher.frame_messages(result) if result else []

        if schema == I3_CALIBRATION:
            self._service.add_calibration(parse_calibration(message))
            return []

        if schema == SESSION_STARTED:
            session = parse_session_started(message)
            reset = self._service.start_session(session.session_id, list(session.sources), session.started_at)
            return self._publisher.occupancy_messages(reset, message.get("message_id"))

        if schema == ARTIFACT_PUBLISHED:
            descriptor = parse_artifact_published(message)
            # CALIBRATION também chega com o conteúdo em ods.i3.calibration.
            if descriptor.kind == "ZONES" and descriptor.artifact_id == self._zones_artifact_id:
                self._load_announced_zones(descriptor)
            return []

        return []

    def _load_announced_zones(self, descriptor) -> None:
        """Baixa, confere e agenda a versão anunciada. Se algo falhar, as
        zonas em uso continuam valendo e o motivo fica no log."""

        version = descriptor.artifact_version
        if self._registry is None:
            logger.error("ZONES %s anunciado, mas o S1 está sem registro de artefatos: mantidas as zonas atuais", version)
            return
        try:
            data = self._registry.load_bytes(descriptor)
            zones = parse_zones(json.loads(data), version)
        except (ValueError, OSError) as error:
            logger.error("ZONES %s não aplicado (%s): mantidas as zonas atuais", version, error)
            return
        self._service.schedule_zones(zones)
        if self._state is not None:
            try:
                self._state.save(version, data)
            except OSError as error:
                logger.warning("ZONES %s aplicado, mas não foi salvo para reinícios: %s", version, error)
        logger.info(
            "ZONES %s baixado de %s e conferido (%d zona(s), câmeras %s): vale a partir da próxima sessão",
            version,
            descriptor.uri,
            len(zones.zones),
            ", ".join(zones.source_ids),
        )


# --------------------------------------------------------------------------
# Kafka
# --------------------------------------------------------------------------

TOPIC_PREFIX = "S1_TOPIC_"


@dataclass(frozen=True)
class Topics:
    """Tópico de cada mensagem. O padrão é o próprio nome do schema, como na
    Especificação de interfaces 1.0; cada um pode ser trocado por
    `S1_TOPIC_<NOME DO CAMPO EM MAIÚSCULAS>` (ex.: `S1_TOPIC_I2_TRACKS`)."""

    i2_tracks: str = I2_TRACKS
    i3_calibration: str = I3_CALIBRATION
    session_started: str = SESSION_STARTED
    artifact_published: str = ARTIFACT_PUBLISHED
    position: str = POSITION
    zone_transition: str = ZONE_TRANSITION
    zone_occupancy: str = ZONE_OCCUPANCY

    def inputs(self) -> List[str]:
        return list(dict.fromkeys([self.i2_tracks, self.i3_calibration, self.session_started, self.artifact_published]))

    def output_for(self, schema: str) -> str:
        return {POSITION: self.position, ZONE_TRANSITION: self.zone_transition, ZONE_OCCUPANCY: self.zone_occupancy}[
            schema
        ]

    @classmethod
    def from_env(cls, environ: Mapping[str, str]) -> "Topics":
        overrides = {}
        for topic_field in fields(cls):
            value = environ.get(TOPIC_PREFIX + topic_field.name.upper(), "").strip()
            if value:
                overrides[topic_field.name] = value
        return cls(**overrides)


def encode_message(message: Dict) -> bytes:
    """JSON compacto: payloads pequenos (guia do Kafka)."""

    return json.dumps(message, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


class BusStats:
    """Contadores do laço do Kafka, resumidos no log a cada `interval_s`
    segundos (0 desliga o resumo). Por câmera: quadros processados (os que
    geraram saída, isto é, das câmeras do ZONES), mensagens publicadas por
    tipo e a latência de cada publicação — do `captured_at` do quadro do I2
    até o instante em que o S1 publicou."""

    def __init__(self, interval_s: float = 60.0, clock: Callable[[], float] = time.monotonic):
        self.interval_s = interval_s
        self._clock = clock
        self._window_start = clock()
        self._reset()

    def _reset(self) -> None:
        self.received = 0
        self.without_output = 0
        self.rejected = 0
        self.delivery_failures = 0
        self.cameras: Dict[str, Dict] = defaultdict(
            lambda: {"frames": 0, "published": defaultdict(int), "latency_ms": [], "versions": set()}
        )

    def frame(self, source_id: str) -> None:
        self.cameras[source_id]["frames"] += 1

    def published(self, message: Dict, latency_ms: Optional[float]) -> None:
        camera = self.cameras[message.get("source_id", "?")]
        camera["published"][message["schema"].rsplit(".", 1)[-1]] += 1
        camera["versions"].add(message.get("artifact_version"))
        if latency_ms is not None:
            camera["latency_ms"].append(latency_ms)

    def maybe_report(self) -> None:
        if self.interval_s <= 0:
            return
        now = self._clock()
        elapsed = now - self._window_start
        if elapsed < self.interval_s:
            return
        logger.info(
            "resumo %.0f s: recebidas=%d, sem saída=%d (outras câmeras, repetidas ou descartadas), "
            "recusadas pelo validador=%d, falhas de entrega=%d",
            elapsed,
            self.received,
            self.without_output,
            self.rejected,
            self.delivery_failures,
        )
        for source_id, camera in sorted(self.cameras.items()):
            latencies = camera["latency_ms"]
            latency = (
                f"latência média={sum(latencies) / len(latencies):.0f} ms, pior={max(latencies):.0f} ms"
                if latencies
                else "latência sem medida"
            )
            published = " ".join(f"{name}={total}" for name, total in sorted(camera["published"].items()))
            logger.info(
                "resumo %.0f s câmera %s (%s): %d quadros (%.1f/s), publicadas %s, %s",
                elapsed,
                source_id,
                ", ".join(sorted(str(v) for v in camera["versions"])) or "-",
                camera["frames"],
                camera["frames"] / elapsed,
                published or "nenhuma",
                latency,
            )
        self._window_start = now
        self._reset()


class KafkaBus:
    def __init__(
        self,
        runtime: S1Runtime,
        consumer,
        producer,
        topics: Topics,
        poll_timeout_s: float = 1.0,
        validator=None,
        stats: Optional[BusStats] = None,
        now: Callable[[], datetime] = _utc_now,
    ):
        """`validator`: objeto com `validate(message)` que lança ValueError
        (o `ContractError` do ods-validator) se a mensagem estiver fora do
        contrato. Sem ele, publica sem validar (só nos testes). `stats`:
        contadores do resumo periódico no log (padrão: a cada 60 s)."""

        self._runtime = runtime
        self._consumer = consumer
        self._producer = producer
        self._topics = topics
        self._poll_timeout_s = poll_timeout_s
        self._validator = validator
        self._now = now
        self.stats = stats if stats is not None else BusStats()
        self.delivery_failures = 0
        self.rejected = 0

    def start(self) -> None:
        topics = self._topics.inputs()
        self._consumer.subscribe(topics)
        logger.info("S1 assinando %s", ", ".join(topics))

    def poll_once(self) -> int:
        """Processa no máximo uma mensagem; devolve quantas o S1 publicou."""

        record = self._consumer.poll(self._poll_timeout_s)
        self._producer.poll(0)  # atende os avisos de entrega pendentes
        self.stats.maybe_report()
        if record is None:
            return 0
        error = record.error()
        if error is not None:
            if getattr(error, "fatal", lambda: False)():
                raise RuntimeError(f"erro fatal do Kafka: {error}")
            logger.warning("erro do Kafka em %s: %s", record.topic(), error)
            return 0

        self.stats.received += 1
        try:
            message = decode_message(record.value())
        except ContractError as problem:
            self.stats.without_output += 1
            logger.warning("mensagem descartada em %s (offset %s): %s", record.topic(), record.offset(), problem)
            return 0
        schema = message.get("schema")
        if schema != I2_TRACKS:
            # Entradas raras (calibração, sessão, anúncio de artefato): uma linha cada.
            logger.info(
                "recebida %s message_id=%s source_id=%s", schema, message.get("message_id"), message.get("source_id")
            )
        try:
            outputs = self._runtime.handle(message)
        except Exception:  # um defeito numa mensagem não derruba o serviço
            self.stats.without_output += 1
            logger.exception("falha inesperada ao processar %s (%s)", message.get("message_id"), schema)
            return 0

        if not outputs:
            self.stats.without_output += 1
            return 0
        if schema == I2_TRACKS:
            self.stats.frame(str(message.get("source_id")))
        try:
            origin = captured_at(message, str(schema))
        except ContractError:
            origin = None
        for output in outputs:
            self.publish(output, origin)
        return len(outputs)

    def publish(self, message: Dict, origin: Optional[datetime] = None) -> None:
        """Valida e publica uma saída. `origin`: o `captured_at` da entrada
        que gerou a saída (o quadro do I2), para medir a latência do S1."""

        if self._validator is not None:
            # Valida pelo campo `schema`, não pelo nome do tópico: o tópico
            # pode ter sido renomeado por S1_TOPIC_*.
            try:
                self._validator.validate(message)
            except ValueError as problem:
                self.rejected += 1
                self.stats.rejected += 1
                details = "; ".join(getattr(problem, "errors", None) or [str(problem)])
                logger.error(
                    "saída fora do contrato, NÃO publicada (%s, %s): %s",
                    message.get("schema"),
                    message.get("message_id"),
                    details,
                )
                return
        topic = self._topics.output_for(message["schema"])
        key = message["source_id"].encode("utf-8")
        value = encode_message(message)
        try:
            self._producer.produce(topic, key=key, value=value, on_delivery=self._on_delivery)
        except BufferError:
            # Fila local do produtor cheia: espera as entregas pendentes e tenta de novo.
            self._producer.poll(1.0)
            self._producer.produce(topic, key=key, value=value, on_delivery=self._on_delivery)

        latency_ms = (self._now() - origin).total_seconds() * 1000 if origin is not None else None
        self.stats.published(message, latency_ms)
        if message["schema"] != POSITION:
            self._log_event(message, latency_ms)

    @staticmethod
    def _log_event(message: Dict, latency_ms: Optional[float]) -> None:
        payload = message["payload"]
        if message["schema"] == ZONE_TRANSITION:
            what = f"{payload['transition']} track={payload['track_id']} classe={payload['class']}"
            if "dwell_s" in payload:
                what += f" dwell_s={payload['dwell_s']}"
        else:
            what = f"count={payload['count']}"
        logger.info(
            "publicada %s message_id=%s correlation_id=%s source_id=%s session_id=%s versao=%s zona=%s %s latencia_ms=%s",
            message["schema"],
            message["message_id"],
            message.get("correlation_id"),
            message["source_id"],
            message["session_id"],
            message["artifact_version"],
            payload["zone_id"],
            what,
            f"{latency_ms:.0f}" if latency_ms is not None else "-",
        )

    def run(self, should_stop: Callable[[], bool]) -> None:
        self.start()
        try:
            while not should_stop():
                self.poll_once()
        finally:
            self.close()

    def close(self, flush_timeout_s: float = 10.0) -> None:
        pending = self._producer.flush(flush_timeout_s)
        if pending:
            logger.warning("%d mensagem(ns) do S1 não foram entregues antes de fechar", pending)
        self._consumer.close()
        logger.info("S1 desconectado do barramento")

    def _on_delivery(self, error, record) -> None:
        if error is not None:
            self.delivery_failures += 1
            self.stats.delivery_failures += 1
            message_id = None
            try:
                message_id = json.loads(record.value()).get("message_id") if record else None
            except (TypeError, ValueError, AttributeError):
                pass
            logger.error(
                "falha ao publicar em %s message_id=%s: %s", record.topic() if record else "?", message_id, error
            )
