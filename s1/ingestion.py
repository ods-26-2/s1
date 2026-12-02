"""Entrada do S1: contratos consumidos e artefatos carregados.

Mensagens (Especificação de interfaces 1.0, arquitetura 6c), todas no
envelope comum — câmera, sessão e tempo de captura vêm no envelope:

- `ods.i2.tracks`: rastros de um quadro de uma câmera.
- `ods.i3.calibration`: conteúdo de um artefato CALIBRATION publicado.
- `ods.session.started`: início de sessão (ao vivo, ou replay após
  START/SEEK/LOOP/RESTART).
- `ods.artifact.published`: anúncio de nova versão de artefato.

Artefatos (registro de B5, imutáveis e versionados): ZONES e CALIBRATION.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import time
import urllib.request
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Callable, Dict, List, Optional, Tuple, Union

from .domain import Calibration, Frame, Homography, Point, TrackObservation, Zone, ZonesArtifact

PathLike = Union[str, Path]

I2_TRACKS = "ods.i2.tracks"
I3_CALIBRATION = "ods.i3.calibration"
SESSION_STARTED = "ods.session.started"
ARTIFACT_PUBLISHED = "ods.artifact.published"

_TRACK_STATES = ("CONFIRMED", "LOST")
SUPPORTED_MAJOR = "1"
TIME_FIELDS = ("captured_at", "occurred_at")


class ContractError(ValueError):
    """Mensagem ou artefato fora do contrato."""


def parse_timestamp(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _require(obj: Dict, key: str, where: str):
    if obj.get(key) is None:
        raise ContractError(f"{where}: campo obrigatório {key!r} ausente")
    return obj[key]


UUID_PATTERN = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")


def _require_uuid(obj: Dict, key: str, where: str) -> str:
    """O session_id passa adiante em todas as mensagens do S1, e os
    consumidores (S2) exigem UUID: um valor fora do formato é recusado aqui,
    para o S1 nunca publicar algo que eles descartariam."""

    value = _require(obj, key, where)
    if not isinstance(value, str) or not UUID_PATTERN.fullmatch(value):
        raise ContractError(f"{where}: {key!r} deve ser um UUID, recebido {value!r}")
    return value


def _require_int(obj: Dict, key: str, where: str) -> int:
    value = _require(obj, key, where)
    if not isinstance(value, int) or isinstance(value, bool):
        raise ContractError(f"{where}: {key!r} deve ser inteiro, recebido {value!r}")
    return value


def _point(value, where: str) -> Point:
    try:
        x, y = value
        return Point(float(x), float(y))
    except (TypeError, ValueError) as error:
        raise ContractError(f"{where}: esperado [x, y], recebido {value!r}") from error


def _expect_schema(message: Dict, schema: str) -> Dict:
    if message.get("schema") != schema:
        raise ContractError(f"esperado schema {schema!r}, recebido {message.get('schema')!r}")
    check_schema_version(message)
    return _require(message, "payload", schema)


def check_schema_version(message: Dict) -> None:
    """O S1 entende a versão maior 1 dos contratos (1.0, 1.1, ...). Uma
    versão menor nova só acrescenta campos opcionais, que o S1 ignora; uma
    versão maior nova pode mudar o significado, então é descartada."""

    version = message.get("schema_version")
    if not isinstance(version, str) or version.split(".")[0] != SUPPORTED_MAJOR:
        raise ContractError(
            f"{message.get('schema')}: schema_version {version!r} não suportada (o S1 aceita {SUPPORTED_MAJOR}.x)"
        )


def decode_message(raw: Union[bytes, str]) -> Dict:
    """Primeiro nível de validação: o valor recebido do barramento é um
    objeto JSON."""

    try:
        message = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ContractError(f"mensagem não é JSON válido: {error}") from error
    if not isinstance(message, dict):
        raise ContractError(f"mensagem deveria ser um objeto JSON, recebido {type(message).__name__}")
    return message


def captured_at(message: Dict, where: str) -> datetime:
    """Instante de captura do envelope. A Especificação 1.0 chama o campo de
    `captured_at`; o guia do Kafka (TRA-1) mostra `occurred_at`. Enquanto os
    dois documentos não forem alinhados, o S1 aceita qualquer um."""

    for field_name in TIME_FIELDS:
        if message.get(field_name) is not None:
            return parse_timestamp(message[field_name])
    raise ContractError(f"{where}: campo obrigatório 'captured_at' ausente")

# --------------------------------------------------------------------------
# Mensagens
# --------------------------------------------------------------------------

def parse_tracks(message: Dict) -> Frame:
    payload = _expect_schema(message, I2_TRACKS)
    tracks = []
    for index, raw in enumerate(_require(payload, "tracks", I2_TRACKS)):
        where = f"{I2_TRACKS} tracks[{index}]"
        state = _require(raw, "state", where)
        if state not in _TRACK_STATES:
            raise ContractError(f"{where}: state deve ser CONFIRMED ou LOST, recebido {state!r}")
        tracks.append(
            TrackObservation(
                track_id=_require(raw, "track_id", where),
                object_class=_require(raw, "class", where),
                point_px=_point(_require(raw, "point_px", where), where),
                lost=state == "LOST",
            )
        )
    return Frame(
        source_id=_require(message, "source_id", I2_TRACKS),
        session_id=_require_uuid(message, "session_id", I2_TRACKS),
        frame_index=_require_int(payload, "frame_index", I2_TRACKS),
        captured_at=captured_at(message, I2_TRACKS),
        tracks=tuple(tracks),
        message_id=message.get("message_id"),
    )


def calibration_from_content(content: Dict, source_id: str, artifact_version: str) -> Calibration:
    """Conteúdo do artefato CALIBRATION (= payload de ods.i3.calibration).
    Intrínsecos e distorção não são usados pelo S1: a homografia já parte
    do quadro bruto."""

    reference_frame = _require(content, "reference_frame", "CALIBRATION")
    try:
        homography = Homography(_require(content, "homography_px_to_m", "CALIBRATION"))
    except ValueError as error:
        raise ContractError(f"CALIBRATION: {error}") from error
    return Calibration(
        source_id=source_id,
        artifact_version=artifact_version,
        valid_from=parse_timestamp(_require(content, "valid_from", "CALIBRATION")),
        homography=homography,
        space_id=_require(reference_frame, "space_id", "CALIBRATION reference_frame"),
    )


def parse_calibration(message: Dict) -> Calibration:
    payload = _expect_schema(message, I3_CALIBRATION)
    return calibration_from_content(
        payload,
        source_id=_require(message, "source_id", I3_CALIBRATION),
        artifact_version=_require(message, "artifact_version", I3_CALIBRATION),
    )


@dataclass(frozen=True)
class SessionStart:
    session_id: str
    started_at: datetime
    sources: Tuple[str, ...]


def parse_session_started(message: Dict) -> SessionStart:
    payload = _expect_schema(message, SESSION_STARTED)
    return SessionStart(
        session_id=_require_uuid(message, "session_id", SESSION_STARTED),
        started_at=parse_timestamp(_require(payload, "started_at", SESSION_STARTED)),
        sources=tuple(_require(payload, "sources", SESSION_STARTED)),
    )


@dataclass(frozen=True)
class ArtifactDescriptor:
    artifact_id: str
    artifact_version: str
    kind: str
    owner: str
    uri: str
    hash_sha256: str
    valid_from: datetime
    schema_version: str


def parse_artifact_descriptor(data: Dict) -> ArtifactDescriptor:
    where = "descritor de artefato"
    return ArtifactDescriptor(
        artifact_id=_require(data, "artifact_id", where),
        artifact_version=_require(data, "artifact_version", where),
        kind=_require(data, "kind", where),
        owner=_require(data, "owner", where),
        uri=_require(data, "uri", where),
        hash_sha256=_require(data, "hash_sha256", where),
        valid_from=parse_timestamp(_require(data, "valid_from", where)),
        schema_version=_require(data, "schema_version", where),
    )


def parse_artifact_published(message: Dict) -> ArtifactDescriptor:
    return parse_artifact_descriptor(_expect_schema(message, ARTIFACT_PUBLISHED))

# --------------------------------------------------------------------------
# Artefato ZONES
# --------------------------------------------------------------------------

def _parse_zone(raw: Dict, index: int) -> Zone:
    zone_id = _require(raw, "zone_id", f"ZONES zones[{index}]")
    where = f"ZONES zona {zone_id!r}"
    return Zone(
        zone_id=zone_id,
        name=_require(raw, "name", where),
        polygon=tuple(_point(vertex, where) for vertex in _require(raw, "polygon", where)),
        enter_hysteresis_ms=_require_int(raw, "enter_hysteresis_ms", where),
        exit_hysteresis_ms=_require_int(raw, "exit_hysteresis_ms", where),
        max_occupancy=raw.get("max_occupancy"),
        classes=tuple(raw.get("classes") or ()),
    )


def parse_zones(content: Dict, artifact_version: str) -> ZonesArtifact:
    try:
        source_ids = _require(content, "source_ids", "ZONES")
        return ZonesArtifact(
            artifact_version=artifact_version,
            coordinates=_require(content, "coordinates", "ZONES"),
            source_ids=tuple(source_ids),
            zones=tuple(_parse_zone(raw, index) for index, raw in enumerate(_require(content, "zones", "ZONES"))),
            space_id=content.get("space_id"),
        )
    except ContractError:
        raise
    except ValueError as error:
        raise ContractError(f"ZONES: {error}") from error

# --------------------------------------------------------------------------
# Registro de artefatos. O registro oficial seria o do B5, que ainda não
# existe na nuvem. O S1 aceita dois tipos de `uri` no anúncio:
#
# - `registry://<caminho>`: arquivo numa pasta local (S1_REGISTRY_DIR);
# - `http(s)://...`: download, só de dentro do endereço autorizado
#   (S1_REGISTRY_URL). O broker não tem autenticação, então o S1 não baixa
#   de qualquer endereço que um anúncio indicar.
#
# Nos dois casos, o conteúdo só é aceito se o sha256 bater com o do descritor.
# --------------------------------------------------------------------------

HTTP_TIMEOUT_S = 5.0
HTTP_MAX_BYTES = 1_000_000
HTTP_ATTEMPTS = 2


def normalize_registry_url(url: str) -> str:
    """`http://host:8502/zones` → `http://host:8502/zones/`. A barra final
    impede que `http://host:8502/zones` autorize `http://host:8502/zonesX`."""

    url = url.strip()
    if not re.match(r"^https?://[^/@\s]+(/[^\s]*)?$", url):
        raise ValueError(f"endereço do registro inválido: {url!r} (use http:// ou https://)")
    if url.count("/") < 3:
        url += "/"
    return url if url.endswith("/") else url + "/"


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """Um redirecionamento levaria o download para fora do endereço
    autorizado: vira erro em vez de ser seguido."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _download(url: str, timeout_s: float, max_bytes: int) -> bytes:
    # Conexão direta (sem proxy de ambiente): o registro é outra VM da turma.
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirect())
    with opener.open(url, timeout=timeout_s) as response:
        data = response.read(max_bytes + 1)
    if len(data) > max_bytes:
        raise ContractError(f"{url}: arquivo maior que {max_bytes} bytes")
    return data


class ArtifactRegistry:
    def __init__(
        self,
        root: Optional[PathLike] = None,
        base_url: Optional[str] = None,
        *,
        timeout_s: float = HTTP_TIMEOUT_S,
        max_bytes: int = HTTP_MAX_BYTES,
        attempts: int = HTTP_ATTEMPTS,
        download: Callable[[str, float, int], bytes] = _download,
        pause_s: float = 0.5,
    ):
        self._root = Path(root) if root is not None else None
        self._base_url = normalize_registry_url(base_url) if base_url else None
        self._timeout_s = timeout_s
        self._max_bytes = max_bytes
        self._attempts = max(1, attempts)
        self._download = download
        self._pause_s = pause_s

    def load_bytes(self, descriptor: ArtifactDescriptor) -> bytes:
        """Os bytes exatos do artefato, já conferidos pelo sha256."""

        uri = descriptor.uri
        if uri.startswith("registry://"):
            if self._root is None:
                raise ContractError(f"{uri}: o S1 está sem pasta de registro (S1_REGISTRY_DIR)")
            data = (self._root / uri[len("registry://"):]).read_bytes()
        elif uri.startswith(("http://", "https://")):
            if self._base_url is None:
                raise ContractError(f"{uri}: o S1 está sem endereço de registro autorizado (S1_REGISTRY_URL)")
            if not uri.startswith(self._base_url):
                raise ContractError(f"{uri}: fora do endereço autorizado {self._base_url}")
            data = self._fetch(uri)
        else:
            raise ContractError(f"URI fora do registro: {uri!r}")
        if hashlib.sha256(data).hexdigest() != descriptor.hash_sha256:
            raise ContractError(f"hash_sha256 não confere para {descriptor.artifact_version}")
        return data

    def load(self, descriptor: ArtifactDescriptor) -> Dict:
        return json.loads(self.load_bytes(descriptor))

    def _fetch(self, url: str) -> bytes:
        for attempt in range(1, self._attempts + 1):
            try:
                return self._download(url, self._timeout_s, self._max_bytes)
            except ContractError:
                raise
            except OSError:  # rede, tempo esgotado, HTTP 404/500 (urllib.error é OSError)
                if attempt == self._attempts:
                    raise
                time.sleep(self._pause_s)
        raise AssertionError("inalcançável")


# --------------------------------------------------------------------------
# Última versão do ZONES aceita por anúncio, guardada em disco (S1_STATE_DIR)
# para o S1 não voltar à versão fixada na partida depois de um reinício.
# --------------------------------------------------------------------------

def version_number(artifact_version: str) -> Optional[int]:
    """`zones-a3-5` → 5; sem número no fim → None."""

    match = re.search(r"-(\d+)$", artifact_version)
    return int(match.group(1)) if match else None


class ZonesState:
    def __init__(self, directory: PathLike):
        self._dir = Path(directory)

    def save(self, artifact_version: str, data: bytes) -> None:
        self._dir.mkdir(parents=True, exist_ok=True)
        for name, content in (("zones.json", data), ("zones.version", artifact_version.encode("utf-8"))):
            temporary = self._dir / (name + ".tmp")
            temporary.write_bytes(content)
            os.replace(temporary, self._dir / name)

    def load(self) -> Optional[Tuple[str, bytes]]:
        try:
            version = (self._dir / "zones.version").read_text(encoding="utf-8").strip()
            data = (self._dir / "zones.json").read_bytes()
        except FileNotFoundError:
            return None
        return (version, data) if version else None


def load_json(path: PathLike):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def load_messages(path: PathLike) -> List[Dict]:
    """Um arquivo com uma lista de mensagens, na ordem de chegada."""

    return list(load_json(path))


def default_artifact_id(artifact_version: str) -> str:
    """`zones-a8-2` → `zones-a8`: a versão sem o número final."""

    return re.sub(r"-\d+$", "", artifact_version)
