package mutex;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;

/**
 * Konfiguration: Node-Adressen aus Datei, Parameter von der Kommandozeile.
 *
 * Datei-Format (eine Zeile pro Eintrag, # = Kommentar):
 *   node 1 192.168.0.10 5001
 *   monitor 192.168.0.10 6000
 */
public final class Config {

    public final SortedMap<Integer, InetSocketAddress> nodes = new TreeMap<>();
    public InetSocketAddress monitor;

    // --- Szenario-Schalter ---
    public boolean faultTolerant = true;   // false = Baseline: Originalalgorithmus ohne Fehlerbehandlung
    public boolean failures = true;        // Node-Ausfaelle simulieren
    public double delivery = 1.0;          // Zustellwahrscheinlichkeit pro Nachricht (Szenario 2: 0.95)

    // --- Fehlerinjektion ---
    public double failScale = 1.0;         // 1.0 = 90 % Wahrscheinlichkeit, dass in 30 s mind. eine Node ausfaellt
    public long downMinMs = 5_000;
    public long downMaxMs = 20_000;
    public double permanentProb = 0.05;    // Anteil fail-stop (kommt nie zurueck)

    // --- Workload ---
    public long thinkMinMs = 2_000, thinkMaxMs = 8_000;  // Pause zwischen zwei Requests
    public long useMinMs = 1_000, useMaxMs = 3_000;      // Nutzungsdauer der CS

    // --- Protokoll-Timing ---
    public long heartbeatMs = 1_000;
    public long heartbeatTimeoutMs = 3_500;   // ~3 verpasste Heartbeats -> Coordinator verdaechtig
    public long answerTimeoutMs = 800;        // Bully: Warten auf ANSWER
    public long coordTimeoutMs = 3_000;       // Bully: Warten auf COORDINATOR nach ANSWER
    public long leaseMs = 5_000;              // max. Dauer eines Grants (muss > useMaxMs sein)
    public long deltaMs = 500;                // Sicherheitsmarge fuer Laufzeit/Uhrendrift
    public long stateCollectMs = 1_000;       // Zeitfenster fuer STATE-Antworten
    public long retransmitMs = 400;           // Retransmit von GRANT/RELEASE
    public long requestResendMs = 1_500;      // wartende Nodes wiederholen REQUEST (dient auch als Keepalive)
    public long queueStaleMs = 5_000;         // Queue-Eintrag ohne Keepalive wird verworfen

    public static Config load(String file, String[] args, int argStart) throws IOException {
        Config c = new Config();
        for (String raw : Files.readAllLines(Path.of(file))) {
            String line = raw.replaceAll("#.*", "").trim();
            if (line.isEmpty()) continue;
            String[] p = line.split("\\s+");
            switch (p[0]) {
                case "node" -> c.nodes.put(Integer.parseInt(p[1]), new InetSocketAddress(p[2], Integer.parseInt(p[3])));
                case "monitor" -> c.monitor = new InetSocketAddress(p[1], Integer.parseInt(p[2]));
                default -> throw new IllegalArgumentException("Unbekannte Zeile: " + raw);
            }
        }
        for (int i = argStart; i < args.length; i++) {
            switch (args[i]) {
                case "--baseline" -> c.faultTolerant = false;
                case "--no-failures" -> c.failures = false;
                case "--delivery" -> c.delivery = Double.parseDouble(args[++i]);
                case "--fail-scale" -> c.failScale = Double.parseDouble(args[++i]);
                case "--down" -> { c.downMinMs = Long.parseLong(args[++i]) * 1000; c.downMaxMs = Long.parseLong(args[++i]) * 1000; }
                case "--permanent" -> c.permanentProb = Double.parseDouble(args[++i]);
                case "--lease" -> c.leaseMs = Long.parseLong(args[++i]);
                default -> throw new IllegalArgumentException("Unbekannte Option: " + args[i]);
            }
        }
        if (c.leaseMs <= c.useMaxMs + c.deltaMs)
            throw new IllegalArgumentException("lease muss groesser als useMax + delta sein");
        return c;
    }

    public int nodeCount() { return nodes.size(); }

    public int maxId() { return nodes.lastKey(); }

    /** Ausfallrate pro Node und Sekunde, so dass P(mind. ein Ausfall in 30 s) = 90 %. */
    public double failureRatePerSecond() {
        return Math.log(10) / (30.0 * nodeCount()) * failScale;
    }
}
