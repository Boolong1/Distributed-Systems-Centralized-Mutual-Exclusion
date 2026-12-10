#!/usr/bin/env bash
# Startet Monitor (Dashboard) + 5 Nodes lokal. Node-Logs landen in logs/node<N>.log.
# Alle Optionen werden an alle Nodes weitergereicht, z.B.:
#   ./run-local.sh                            Szenario 1 (nur Node-Ausfaelle)
#   ./run-local.sh --delivery 0.95            Szenario 2 (+ 5 % Nachrichtenverlust)
#   ./run-local.sh --baseline --no-failures   Baseline fuer den Kostenvergleich
#   ./run-local.sh --baseline                 Baseline mit Ausfaellen (haengt sich auf)
#
# Waehrend es laeuft, in einem zweiten Terminal:
#   ./ctl.sh 5 crash     Node 5 faellt aus (crash = temporaer, kill = permanent, status = ins Log)

cd "$(dirname "$0")"

# Die hoechste Node (Start-Coordinator) bleibt bei Ausfaellen laenger weg,
# damit man sieht, wie eine andere Node per Bully uebernimmt. Leer lassen = normale Downtime.
COORD_DOWN="30 30"
NODES=(1 2 3 4 5)

./build.sh
mkdir -p logs
PIDS=()
HIGHEST=${NODES[-1]}
for i in "${NODES[@]}"; do
  EXTRA=()
  if [ "$i" = "$HIGHEST" ] && [ -n "$COORD_DOWN" ]; then EXTRA=(--down $COORD_DOWN); fi
  java -cp out mutex.Node "$i" nodes-local.conf "$@" "${EXTRA[@]}" > "logs/node$i.log" 2>&1 &
  PIDS+=($!)
done
trap 'kill ${PIDS[@]} 2>/dev/null' EXIT
java -cp out mutex.Monitor 6000
