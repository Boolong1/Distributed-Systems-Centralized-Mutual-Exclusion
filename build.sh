#!/usr/bin/env bash
# Kompiliert alles nach out/
set -e
cd "$(dirname "$0")"
mkdir -p out
javac -d out src/mutex/*.java
echo "Build ok -> out/"
