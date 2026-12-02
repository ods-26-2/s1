#!/usr/bin/env bash
# Sobe o S1 na nuvem (uma VM com Docker): um contêiner por aplicação, todos
# da mesma imagem, cada um com o ZONES da sua aplicação.
#
#   bash nuvem/subir.sh                  # do zero: constrói a imagem e sobe todas
#                                        # as aplicações listadas em ~/apps-s1.txt
#   bash nuvem/subir.sh a3 zones-a3-4    # recria só o S1 do A3, com essa versão
#                                        # (sem reconstruir a imagem) e anota a
#                                        # versão em ~/apps-s1.txt
#   bash nuvem/subir.sh a3 zones-a3-4 http://IP_DO_A3:8502/zones/
#                                        # idem, autorizando o S1 a baixar as
#                                        # versões novas que o A3 anunciar
#
# Arquivos da VM (fora do repositório, para o git pull não mexer neles):
#   ~/zonas/zones_<app>.json   ZONES de cada aplicação (o arquivo que ela entrega)
#   ~/apps-s1.txt              uma linha por aplicação:
#                              "<app> <versão do ZONES> [<endereço do registro HTTP>]"
#   ~/estado/<app>/            a última versão do ZONES baixada por anúncio (o S1 grava)
#   ~/kafka.env                credenciais do Kafka, se houver (S1_KAFKA_*)
#
# Variáveis opcionais: S1_BROKER (padrão 34.66.235.91:9093), S1_HOME (padrão
# $HOME), S1_IMAGEM (padrão ods-s1), S1_STATS_INTERVAL_S (padrão 60) e DOCKER
# (padrão "sudo docker").
set -euo pipefail

RAIZ="$(cd "$(dirname "$0")/.." && pwd)"
BROKER="${S1_BROKER:-34.66.235.91:9093}"
BASE="${S1_HOME:-$HOME}"
ZONAS="$BASE/zonas"
ESTADO="$BASE/estado"
APPS="$BASE/apps-s1.txt"
ENVF="$BASE/kafka.env"
IMAGEM="${S1_IMAGEM:-ods-s1}"
STATS="${S1_STATS_INTERVAL_S:-60}"
read -r -a DOCKER <<< "${DOCKER:-sudo docker}"

preparar() {
  mkdir -p "$ZONAS" "$ESTADO"
  chmod 755 "$ZONAS" "$ESTADO"
  if [ ! -f "$ENVF" ]; then
    touch "$ENVF"
    chmod 600 "$ENVF"
  fi
  if [ ! -f "$APPS" ]; then
    cp "$RAIZ/nuvem/apps-s1.exemplo.txt" "$APPS"
    echo "Criado $APPS a partir do exemplo: troque pelas aplicações e versões reais."
    if [ ! -f "$ZONAS/zones_a3.json" ]; then
      cp "$RAIZ/data/zones_a3.json" "$ZONAS/zones_a3.json"
      echo "Copiado o ZONES de exemplo do A3 para $ZONAS (troque pelo ZONES que o A3 entregar)."
    fi
  fi
}

subir_um() {
  local app="$1" versao="$2" registro="${3:-}" arquivo="$ZONAS/zones_$1.json"
  if ! [[ "$app" =~ ^[a-z0-9_-]+$ && "$versao" =~ ^[A-Za-z0-9._-]+$ ]]; then
    echo "!! nome de aplicação ou versão inválido: '$app' '$versao'" >&2
    return 1
  fi
  if [ -n "$registro" ] && ! [[ "$registro" =~ ^https?://[A-Za-z0-9._:/-]+$ ]]; then
    echo "!! endereço de registro inválido: '$registro'" >&2
    return 1
  fi
  if [ ! -f "$arquivo" ]; then
    echo "!! s1-$app: falta o arquivo $arquivo (pulei)" >&2
    return 1
  fi
  chmod 644 "$arquivo"
  # O S1 roda com um usuário sem privilégios: a pasta de estado precisa aceitar escrita.
  mkdir -p "$ESTADO/$app"
  chmod 777 "$ESTADO/$app"
  local extras=()
  [ -n "$registro" ] && extras=(-e S1_REGISTRY_URL="$registro")
  "${DOCKER[@]}" rm -f "s1-$app" > /dev/null 2>&1 || true
  "${DOCKER[@]}" run -d --name "s1-$app" --restart unless-stopped --network host \
    --memory=256m --cpus=0.5 --log-opt max-size=10m --log-opt max-file=3 \
    --env-file "$ENVF" -v "$ZONAS:/zonas:ro" -v "$ESTADO/$app:/estado" \
    -e S1_KAFKA_BOOTSTRAP_SERVERS="$BROKER" \
    -e S1_KAFKA_GROUP_ID="S1-zonas-$app" \
    -e S1_ZONES_FILE="/zonas/zones_$app.json" \
    -e S1_ZONES_VERSION="$versao" \
    -e S1_STATE_DIR=/estado \
    -e S1_STATS_INTERVAL_S="$STATS" \
    ${extras[@]+"${extras[@]}"} \
    "$IMAGEM" < /dev/null > /dev/null
  echo "== s1-$app no ar com $versao ($(sha256sum "$arquivo" | cut -c1-12)...)${registro:+, baixando versões novas de $registro}"
}

registro_anotado() {
  # Terceira coluna da linha da aplicação em ~/apps-s1.txt, se houver.
  awk -v app="$1" '$1 == app { print $3; exit }' "$APPS"
}

anotar_versao() {
  local app="$1" linha="$1 $2${3:+ $3}" temporario
  temporario="$(mktemp)"
  awk -v app="$app" -v linha="$linha" '
    $1 == app && !feito { print linha; feito = 1; next }
    { print }
    END { if (!feito) print linha }' "$APPS" > "$temporario"
  cat "$temporario" > "$APPS"
  rm -f "$temporario"
}

preparar
if [ "$#" -eq 2 ] || [ "$#" -eq 3 ]; then
  registro="${3:-$(registro_anotado "$1")}"
  subir_um "$1" "$2" "$registro"
  anotar_versao "$1" "$2" "$registro"
elif [ "$#" -eq 0 ]; then
  echo "Construindo a imagem $IMAGEM..."
  "${DOCKER[@]}" build -q -t "$IMAGEM" "$RAIZ" > /dev/null
  falhas=0
  while read -r app versao registro _; do
    case "$app" in ""|\#*) continue ;; esac
    subir_um "$app" "$versao" "${registro:-}" || falhas=$((falhas + 1))
  done < "$APPS"
  [ "$falhas" -eq 0 ] || echo "!! $falhas aplicação(ões) não subiram: confira os avisos acima." >&2
else
  echo "Uso: bash nuvem/subir.sh                (todas as aplicações de $APPS)" >&2
  echo "     bash nuvem/subir.sh <app> <versão> [<endereço do registro HTTP>]  (só uma aplicação)" >&2
  exit 2
fi
echo "Confira com: bash nuvem/status.sh"
