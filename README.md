# Fehlertolerante zentrale Mutual Exclusion

Java-Implementierung (UDP) eines zentralen Mutual-Exclusion-Algorithmus, der Node-Ausfälle und Nachrichtenverlust aushält. Alle Nodes laufen mit demselben Programm, der Coordinator ist nur eine Rolle. Fällt er aus, wird per Bully-Algorithmus ein neuer gewählt.

Benötigt wird Java 17+, sonst nichts.

## Aufbau

```
src/mutex/          Quellcode
out/                kompilierte Klassen (von build.sh erzeugt)
logs/               Node-Logs bei run-local.sh
nodes-local.conf    Adressen für den lokalen Test (alles auf 127.0.0.1)
nodes.conf          Adressen für den Betrieb auf zwei Rechnern
build.sh            kompilieren
run-local.sh        Monitor + 5 Nodes lokal starten
run-node.sh         eine einzelne Node starten
run-monitor.sh      nur den Monitor starten
ctl.sh              Befehle an laufende Nodes schicken (crash, kill, status)
```

Klassen in `src/mutex/`:

- `Node`: Einstiegspunkt einer Node. Event-Loop, Heartbeats, Fehlerinjektion, Konsole
- `Requester`: Client-Seite, fordert die CS an und gibt sie wieder frei
- `Coordinator`: Queue, Grants mit Lease, Zustandsrekonstruktion nach einem Wechsel
- `Election`: Bully-Wahl
- `Transport`: UDP-Versand und -Empfang, hier wird auch der Nachrichtenverlust simuliert
- `Message`: Nachrichtentypen und Serialisierung
- `Config`: liest die `.conf`-Datei und die Kommandozeilenoptionen
- `Stats`: Zähler für Nachrichten und Wartezeiten
- `Monitor`: Dashboard, prüft auf gleichzeitige CS-Zugriffe und sammelt die Statistik. Nimmt selbst nicht am Algorithmus teil.
- `Ctl`: kleines Hilfsprogramm hinter `ctl.sh`

Der Protokollzustand einer Node wird nur in einem einzigen Thread verändert (Executor mit einem Thread). Pakete, Timer und Konsoleneingaben werden dort als Tasks eingereiht, Locks sind deshalb nicht nötig.

Kurz zum Protokoll: Grundlage ist `REQUEST → GRANT → RELEASE`. Dazu kommen Leases auf jeden Grant, Heartbeats vom Coordinator (Timeout 3,5 s), Epochen bei jeder Wahl, Acks und Wiederholungen gegen Nachrichtenverlust. Ein neuer Coordinator fragt per `STATE_REQ` den Zustand der anderen ab und wartet notfalls eine Lease ab, bevor er den ersten Grant vergibt.

## Starten

### Lokal

```bash
./build.sh
./run-local.sh                              # Szenario 1: Node-Ausfälle
./run-local.sh --delivery 0.95              # Szenario 2: zusätzlich 5 % Nachrichtenverlust
./run-local.sh --baseline --no-failures     # Originalalgorithmus ohne Fehlerbehandlung
./run-local.sh --baseline                   # Originalalgorithmus mit Ausfällen (bleibt hängen)
```

`run-local.sh` baut selbst, startet die 5 Nodes im Hintergrund (Ausgabe in `logs/node<N>.log`) und zeigt im Vordergrund das Dashboard. Mit Ctrl-C wird alles beendet und der Monitor gibt eine Abschlussstatistik aus.

Node 5 ist am Anfang Coordinator und bleibt bei einem Ausfall 30 s weg, damit man die Übernahme durch Node 4 gut sieht (einstellbar über `COORD_DOWN` in `run-local.sh`).

Aus einem zweiten Terminal kann man Ausfälle von Hand auslösen:

```bash
./ctl.sh 5 crash     # Node 5 fällt vorübergehend aus
./ctl.sh 5 kill      # Node 5 fällt dauerhaft aus
./ctl.sh 5 status    # Zustand ins Log schreiben
```

### Auf zwei Rechnern

1. IPs in `nodes.conf` anpassen (Nodes 1–3 auf Rechner A, 4–5 auf Rechner B). Die Datei muss auf beiden Rechnern gleich sein.
2. Auf beiden Rechnern `./build.sh`.
3. Rechner A: `./run-monitor.sh`, dann in eigenen Terminals `./run-node.sh 1`, `./run-node.sh 2`, `./run-node.sh 3`.
4. Rechner B: `./run-node.sh 4` und `./run-node.sh 5`.
5. UDP-Ports 5001–5005 und 6000 in der Firewall freigeben.

Optionen müssen an alle Nodes gleich übergeben werden, z.B. `./run-node.sh 4 --delivery 0.95`. Die Befehle `crash`, `kill` und `status` kann man hier direkt im Terminal der Node eintippen oder mit `CONF=nodes.conf ./ctl.sh 5 crash` schicken.

### Optionen

| Option | Bedeutung | Default |
|---|---|---|
| `--delivery p` | Zustellwahrscheinlichkeit pro Nachricht | 1.0 |
| `--no-failures` | keine Ausfälle simulieren | aus |
| `--baseline` | Originalalgorithmus ohne Fehlerbehandlung | aus |
| `--fail-scale x` | Ausfallrate skalieren (1.0 = 90 % für mind. einen Ausfall in 30 s) | 1.0 |
| `--down min max` | Downtime in Sekunden | 5 20 |
| `--permanent p` | Anteil dauerhafter Ausfälle | 0.05 |
| `--lease ms` | Lease-Dauer | 5000 |

Der Monitor braucht ein Terminal mit ANSI-Farben (unter Windows das Windows Terminal, nicht `cmd.exe`) und etwa 80 × 40 Zeichen. Mit `java -cp out mutex.Monitor 6000 --log` gibt es statt des Dashboards eine fortlaufende Textausgabe.
