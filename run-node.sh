#!/usr/bin/env bash
# Eine Node starten (fuer verteilten Betrieb): ./run-node.sh <id> [Optionen]
cd "$(dirname "$0")"
java -cp out mutex.Node "$1" nodes.conf "${@:2}"
