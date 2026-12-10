#!/usr/bin/env bash
# Demo-Befehl an eine laufende Node schicken:  ./ctl.sh <id> crash|kill|status
# Standard: lokale Config. Fuer zwei Rechner: CONF=nodes.conf ./ctl.sh 5 crash
cd "$(dirname "$0")"
java -cp out mutex.Ctl "$1" "${CONF:-nodes-local.conf}" "$2"
