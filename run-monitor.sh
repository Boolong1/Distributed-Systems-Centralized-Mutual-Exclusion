#!/usr/bin/env bash
cd "$(dirname "$0")"
java -cp out mutex.Monitor 6000
