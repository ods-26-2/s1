#!/usr/bin/env bash
# Mede as saídas do S1 no barramento (só lê). Roda o nuvem/medir_s1.py dentro
# da imagem ods-s1, que já tem o confluent-kafka e o ods-validator.
#   bash nuvem/medir.sh                          # ao vivo, 120 s
#   bash nuvem/medir.sh --segundos 300 --versao zones-a3-
#   bash nuvem/medir.sh --guardadas              # o que ainda está no broker
RAIZ="$(cd "$(dirname "$0")/.." && pwd)"
read -r -a DOCKER <<< "${DOCKER:-sudo docker}"
TERMINAL=(); [ -t 0 ] && TERMINAL=(-it)   # -it só com terminal: o Ctrl+C chega ao script
"${DOCKER[@]}" run --rm "${TERMINAL[@]}" --network host -v "$RAIZ/nuvem:/nuvem:ro" \
  --entrypoint python "${S1_IMAGEM:-ods-s1}" /nuvem/medir_s1.py --broker "${S1_BROKER:-34.66.235.91:9093}" "$@"
