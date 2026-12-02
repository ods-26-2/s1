"""Mede o S1 no barramento durante o teste de uma aplicação. Só LÊ.

Lê as três saídas do S1 (ods.s1.position, ods.s1.zone_transition e
ods.s1.zone_occupancy) e mostra, por versão do ZONES e câmera, os números que
o teste das aplicações pede:

- quantas mensagens de cada tipo e quantas posições por segundo (quadros
  processados, para comparar com os fps do P4);
- latência: `published_at` menos `captured_at`, média, p95 e pior caso. A
  latência que vale é a da posição; na transição, o `captured_at` é o instante
  do cruzamento, então ela inclui a histerese de propósito;
- entradas e saídas por zona, e a maior ocupação vista (para o gabarito);
- perda: lacunas em `sequence` dentro de cada sessão (o S1 numera as três
  saídas juntas, por isso o script lê os três tópicos);
- mensagens repetidas (mesmo message_id) e recusadas pelo ods-validator;
- uma mensagem real, para colar como prova no item "a mensagem é válida".

Uso (de dentro do repositório, na VM):
    bash nuvem/medir.sh                          # ao vivo, 120 s, todas as aplicações
    bash nuvem/medir.sh --segundos 300 --versao zones-a3-
    bash nuvem/medir.sh --guardadas              # o que ainda está guardado no broker

Não publica nada e não usa o grupo de consumo do S1.
"""

from __future__ import annotations

import argparse
import json
import math
import time
import uuid
from collections import Counter, defaultdict
from datetime import datetime
from typing import Dict, Iterable, List, Optional

TOPICOS = ("ods.s1.position", "ods.s1.zone_transition", "ods.s1.zone_occupancy")


def _instante(texto: Optional[str]) -> Optional[datetime]:
    if not texto:
        return None
    try:
        return datetime.fromisoformat(str(texto).replace("Z", "+00:00"))
    except ValueError:
        return None


def _percentil(valores: List[float], p: float) -> float:
    ordenados = sorted(valores)
    return ordenados[min(len(ordenados) - 1, math.ceil(p / 100 * len(ordenados)) - 1)]


def _latencia(valores: List[float]) -> str:
    if not valores:
        return "sem medida"
    return (
        f"média {sum(valores) / len(valores):.0f} ms, p95 {_percentil(valores, 95):.0f} ms, "
        f"pior {max(valores):.0f} ms ({len(valores)} mensagens)"
    )


def analisar(mensagens: Iterable[Dict], validador=None, prefixo_versao: str = "") -> List[str]:
    """Resumo das saídas do S1. `mensagens`: os JSON já decodificados."""

    grupos: Dict = defaultdict(
        lambda: {
            "contagem": Counter(),
            "lat_posicao": [],
            "lat_transicao": [],
            "captura": [],
            "transicoes": Counter(),
            "ocupacao_max": Counter(),
        }
    )
    exemplo_transicao = exemplo_qualquer = None
    sequencias: Dict = defaultdict(list)
    ids = Counter()
    invalidas = Counter()
    for msg in mensagens:
        versao = str(msg.get("artifact_version"))
        if not versao.startswith(prefixo_versao):
            continue
        ids[msg.get("message_id")] += 1
        if ids[msg.get("message_id")] > 1:
            continue  # repetida: só conta no total de repetidas
        grupo = grupos[(versao, str(msg.get("source_id")))]
        schema = str(msg.get("schema"))
        nome = schema.rsplit(".", 1)[-1]
        grupo["contagem"][nome] += 1
        if msg.get("session_id") is not None and isinstance(msg.get("sequence"), int):
            sequencias[(versao, msg["session_id"])].append(msg["sequence"])
        captura, publicacao = _instante(msg.get("captured_at")), _instante(msg.get("published_at"))
        latencia = (publicacao - captura).total_seconds() * 1000 if captura and publicacao else None
        payload = msg.get("payload") or {}
        if nome == "position":
            if latencia is not None:
                grupo["lat_posicao"].append(latencia)
            if captura:
                grupo["captura"].append(captura)
        elif nome == "zone_transition":
            if latencia is not None:
                grupo["lat_transicao"].append(latencia)
            grupo["transicoes"][f"{payload.get('transition')} em {payload.get('zone_id')}"] += 1
            if exemplo_transicao is None:
                exemplo_transicao = msg
        elif nome == "zone_occupancy":
            zona = str(payload.get("zone_id"))
            grupo["ocupacao_max"][zona] = max(grupo["ocupacao_max"][zona], int(payload.get("count") or 0))
        if exemplo_qualquer is None:
            exemplo_qualquer = msg
        if validador is not None and validador.find_message_errors(msg):
            invalidas[schema] += 1

    linhas: List[str] = []
    if not grupos:
        linhas.append("Nenhuma mensagem do S1" + (f" com versão {prefixo_versao}*" if prefixo_versao else "") + ".")
        return linhas
    for (versao, camera), g in sorted(grupos.items()):
        c = g["contagem"]
        linhas.append(f"== versão {versao}, câmera {camera}")
        linhas.append(
            f"   mensagens: position={c['position']} zone_transition={c['zone_transition']} "
            f"zone_occupancy={c['zone_occupancy']}"
        )
        if len(g["captura"]) > 1:
            duracao = (max(g["captura"]) - min(g["captura"])).total_seconds()
            if duracao > 0:
                linhas.append(f"   quadros processados: {(len(g['captura']) - 1) / duracao:.1f} por segundo (compare com os fps do P4)")
        linhas.append(f"   latência da posição (published_at - captured_at): {_latencia(g['lat_posicao'])}")
        if g["lat_transicao"]:
            linhas.append(f"   latência da transição (inclui a histerese): {_latencia(g['lat_transicao'])}")
        for evento, total in sorted(g["transicoes"].items()):
            linhas.append(f"   {evento}: {total}")
        for zona, maior in sorted(g["ocupacao_max"].items()):
            linhas.append(f"   maior ocupação vista em {zona}: {maior}")

    linhas.append("== perda: lacunas em sequence (as três saídas juntas, por sessão)")
    for (versao, sessao), numeros in sorted(sequencias.items()):
        unicos = sorted(set(numeros))
        faltando = (unicos[-1] - unicos[0] + 1) - len(unicos)
        linhas.append(f"   {versao}, sessão {sessao}: {len(unicos)} vistas, de {unicos[0]} a {unicos[-1]}, faltando {faltando}")
    repetidas = sum(total - 1 for total in ids.values() if total > 1)
    linhas.append(f"== repetidas (mesmo message_id): {repetidas}")
    if validador is not None:
        linhas.append(f"== recusadas pelo ods-validator: {sum(invalidas.values())} {dict(invalidas) or ''}".rstrip())

    linhas.append("== mensagem real, para a prova de validação (copie e valide com o ods-validator):")
    linhas.append(json.dumps(exemplo_transicao or exemplo_qualquer, ensure_ascii=False))
    return linhas


def _consumidor(broker: str):
    from confluent_kafka import Consumer

    return Consumer(
        {
            "bootstrap.servers": broker,
            "group.id": f"medir-s1-{uuid.uuid4().hex[:8]}",
            "enable.auto.commit": False,
            "auto.offset.reset": "latest",
            "log_level": 0,
        }
    )


def coletar_ao_vivo(broker: str, segundos: float) -> List[Dict]:
    leitor = _consumidor(broker)
    leitor.subscribe(list(TOPICOS))
    mensagens, fim = [], time.time() + segundos
    print(f"Lendo as saídas do S1 por {segundos:.0f} s (Ctrl+C encerra antes)...")
    try:
        while time.time() < fim:
            registro = leitor.poll(1.0)
            if registro is None or registro.error():
                continue
            try:
                mensagens.append(json.loads(registro.value()))
            except ValueError:
                pass
    except KeyboardInterrupt:
        pass
    leitor.close()
    return mensagens


def coletar_guardadas(broker: str) -> List[Dict]:
    from confluent_kafka import TopicPartition

    leitor = _consumidor(broker)
    mensagens = []
    for topico in TOPICOS:
        meta = leitor.list_topics(topico, timeout=10).topics.get(topico)
        if meta is None:
            continue
        for numero in meta.partitions:
            inicio, fim = leitor.get_watermark_offsets(TopicPartition(topico, numero), timeout=10)
            print(f"{topico} partição {numero}: {fim - inicio} guardada(s), {fim} publicada(s) desde a criação")
            if fim == inicio:
                continue
            leitor.assign([TopicPartition(topico, numero, inicio)])
            while True:
                registro = leitor.poll(5.0)
                if registro is None or registro.error():
                    break
                try:
                    mensagens.append(json.loads(registro.value()))
                except ValueError:
                    pass
                if registro.offset() >= fim - 1:
                    break
    leitor.close()
    return mensagens


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--broker", default="34.66.235.91:9093", help="host:porta do Kafka")
    parser.add_argument("--segundos", type=float, default=120, help="janela de leitura ao vivo")
    parser.add_argument("--guardadas", action="store_true", help="lê o que ainda está guardado, em vez de ao vivo")
    parser.add_argument("--versao", default="", help="só as versões que começam com isto (ex.: zones-a3-)")
    args = parser.parse_args()

    mensagens = coletar_guardadas(args.broker) if args.guardadas else coletar_ao_vivo(args.broker, args.segundos)
    try:
        from ods_validator import Validator

        validador = Validator()
    except ImportError:
        validador = None
    print(f"{len(mensagens)} mensagem(ns) lida(s).\n")
    print("\n".join(analisar(mensagens, validador, args.versao)))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
