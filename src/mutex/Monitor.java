package mutex;

import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.*;

/**
 * Safety-Monitor fuer die Demo. Nimmt NICHT am Algorithmus teil, sondern beobachtet nur:
 *  - meldet VIOLATION, wenn zwei Nodes gleichzeitig in der CS sind
 *  - zeigt Nodes, Coordinator, Queue, Ereignisse und die Kostenstatistik
 *
 * Start: java -cp out mutex.Monitor <port>          Live-Dashboard (Standard, fuer die Praesentation)
 *        java -cp out mutex.Monitor <port> --log    fortlaufende Log-Ausgabe
 */
public final class Monitor {

    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("HH:mm:ss");
    private static final String RED = "\u001B[31;1m", GREEN = "\u001B[32;1m", YELLOW = "\u001B[33;1m",
            CYAN = "\u001B[36;1m", GRAY = "\u001B[90m", BOLD = "\u001B[1m", INVERT = "\u001B[7m", RESET = "\u001B[0m";
    private static final int MAX_EVENTS = 12;

    /** Letzter bekannter Zustand einer Node (aus STATUS/DOWN/UP). */
    private static final class NodeView {
        String reqState = "?";
        long waitMs;
        long statusAt;           // wann der letzte STATUS kam
        int coordinatorId = -1;
        long epoch;
        boolean isCoordinator;
        int holder = -1;
        String queue = "-";
        boolean down, permanent;
        long downUntil;
    }

    private final boolean dashboard;
    private final Map<Integer, NodeView> nodes = new TreeMap<>();
    private final Map<Integer, Map<String, Long>> stats = new TreeMap<>();
    private final Set<Integer> inCs = new TreeSet<>();
    private final Deque<String> events = new ArrayDeque<>();
    private long violations = 0;
    private final long startedAt = System.currentTimeMillis();
    private String mode = "?";

    // Failover-Messung: Coordinator faellt aus -> naechster CS-Eintritt
    private int currentCoordinator = -1;
    private long failoverStart = 0;
    private final List<Long> failoverDurations = new ArrayList<>();

    private Monitor(boolean dashboard) {
        this.dashboard = dashboard;
    }

    public static void main(String[] args) throws Exception {
        int port = 6000;
        boolean dashboard = true;
        for (String a : args) {
            if (a.equals("--log")) dashboard = false;
            else if (a.matches("\\d+") && port == 6000 && a.length() >= 4) port = Integer.parseInt(a);
        }
        new Monitor(dashboard).run(port);
    }

    private void run(int port) throws Exception {
        DatagramSocket socket = new DatagramSocket(port);
        socket.setSoTimeout(100);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> System.out.println(RESET + "\n" + summaryText())));
        if (dashboard) System.out.print("\u001B[2J\u001B[?25l");   // Bildschirm leeren, Cursor aus
        else System.out.println("Monitor laeuft auf Port " + port);

        long nextRender = 0, nextSummary = System.currentTimeMillis() + 15_000;
        byte[] buf = new byte[4096];
        while (true) {
            try {
                DatagramPacket p = new DatagramPacket(buf, buf.length);
                socket.receive(p);
                handle(new String(p.getData(), 0, p.getLength(), StandardCharsets.UTF_8).trim());
            } catch (SocketTimeoutException ignored) { }
            long now = System.currentTimeMillis();
            if (dashboard && now >= nextRender) {
                render();
                nextRender = now + 500;
            } else if (!dashboard && now >= nextSummary) {
                System.out.println(summaryText());
                nextSummary += 15_000;
            }
        }
    }

    // ------------------------------------------------------------------ Eingang

    private void handle(String line) {
        String[] p = line.split("\\|", -1);
        int id = Integer.parseInt(p[1]);
        NodeView v = nodes.computeIfAbsent(id, k -> new NodeView());
        long now = System.currentTimeMillis();
        switch (p[0]) {
            case "STATUS" -> {
                if (v.down) return;                      // verspaetetes Paket vor dem Ausfall
                v.reqState = p[2];
                v.waitMs = Long.parseLong(p[3]);
                v.coordinatorId = Integer.parseInt(p[4]);
                v.epoch = Long.parseLong(p[5]);
                v.isCoordinator = p[6].equals("1");
                v.holder = Integer.parseInt(p[7]);
                v.queue = p[8];
                v.statusAt = now;
                if (v.isCoordinator) currentCoordinator = id;
                mode = describeMode(p[9].equals("1"), Double.parseDouble(p[10]), p[11].equals("1"));
            }
            case "ENTER" -> {
                if (!inCs.isEmpty()) {
                    violations++;
                    event(RED, "!!! VIOLATION: Node " + id + " betritt CS, waehrend " + inCs + " drin ist");
                }
                inCs.add(id);
                if (failoverStart > 0) {
                    long d = now - failoverStart;
                    failoverDurations.add(d);
                    failoverStart = 0;
                    event(CYAN, String.format("CS laeuft wieder: Stillstand nach Coordinator-Ausfall %.1f s", d / 1000.0));
                }
                if (!dashboard) event(GREEN, "Node " + id + " BETRITT CS (req " + p[2] + ")");
            }
            case "EXIT" -> {
                inCs.remove(id);
                if (!dashboard) event("", "Node " + id + " verlaesst CS");
            }
            case "DOWN" -> {
                v.down = true;
                v.permanent = p[2].equals("permanent");
                v.downUntil = v.permanent ? 0 : now + Long.parseLong(p[2]);
                v.isCoordinator = false;
                if (id == currentCoordinator) {
                    failoverStart = now;
                    currentCoordinator = -1;
                }
                event(YELLOW, "Node " + id + " AUSGEFALLEN" + (v.permanent ? " (permanent)"
                        : String.format(" fuer %d s", Long.parseLong(p[2]) / 1000))
                        + (failoverStart == now ? "  <- war Coordinator!" : ""));
            }
            case "UP" -> {
                v.down = false;
                v.reqState = "IDLE";
                v.isCoordinator = false;
                event(YELLOW, "Node " + id + " wieder da");
            }
            case "COORD" -> {
                currentCoordinator = id;
                event(CYAN, "Node " + id + " ist neuer Coordinator (Epoche " + p[2] + ")");
            }
            case "EVENT" -> event("", "Node " + id + ": " + p[2]);
            case "STATS" -> {
                Map<String, Long> m = new TreeMap<>();
                for (int i = 2; i < p.length; i++) {
                    String[] kv = p[i].split("=");
                    m.put(kv[0], Long.parseLong(kv[1]));
                }
                stats.put(id, m);
            }
            default -> { }
        }
    }

    private void event(String color, String text) {
        String line = LocalTime.now().format(TIME) + "  " + text;
        if (dashboard) {
            events.addFirst(color + line + RESET);
            while (events.size() > MAX_EVENTS) events.removeLast();
        } else {
            System.out.println(color + line + RESET);
        }
    }

    private static String describeMode(boolean ft, double delivery, boolean failures) {
        if (!ft) return failures ? "BASELINE mit Ausfaellen (keine Fehlerbehandlung)" : "BASELINE (Originalalgorithmus)";
        if (!failures) return delivery < 1 ? "Fehlertolerant, nur Nachrichtenverlust" : "Fehlertolerant, keine Fehler";
        return delivery < 1 ? String.format("SZENARIO 2: Node-Ausfaelle + %.0f %% Nachrichtenverlust", (1 - delivery) * 100)
                : "SZENARIO 1: Node-Ausfaelle";
    }

    // ------------------------------------------------------------------ Dashboard

    private void render() {
        long now = System.currentTimeMillis();
        List<String> out = new ArrayList<>();
        long secs = (now - startedAt) / 1000;
        out.add(BOLD + INVERT + pad(" Zentrale Mutual Exclusion - Live-Monitor", 58)
                + pad(String.format("Laufzeit %02d:%02d ", secs / 60, secs % 60), 18, true) + RESET);
        out.add(" Modus: " + BOLD + mode + RESET);
        out.add("");

        // --- Node-Tabelle ---
        out.add(BOLD + " Node  Status        Rolle          Requester           Epoche" + RESET);
        for (var e : nodes.entrySet()) {
            NodeView v = e.getValue();
            String status, statusColor;
            if (v.permanent) { status = "PERMANENT AUS"; statusColor = RED; }
            else if (v.down) { status = "DOWN (" + Math.max(0, (v.downUntil - now) / 1000) + " s)"; statusColor = YELLOW; }
            else if (now - v.statusAt > 2000) { status = "keine Meldung"; statusColor = GRAY; }
            else { status = "UP"; statusColor = GREEN; }

            String role = !v.down && v.isCoordinator ? CYAN + pad("COORDINATOR", 14) + RESET : pad("", 14);
            String req, reqColor = "";
            // CS-Belegung kommt aus ENTER/EXIT (sofort), nicht aus dem 500-ms-Status
            if (v.down) req = "";
            else if (inCs.contains(e.getKey())) { req = "IN DER CS"; reqColor = GREEN; }
            else switch (v.reqState) {
                case "IN_CS" -> req = "idle";
                case "WAITING" -> { req = String.format("wartet %.1f s", v.waitMs / 1000.0); reqColor = YELLOW; }
                default -> req = "idle";
            }
            out.add(String.format("  %-4d %s %s %s %s", e.getKey(),
                    statusColor + pad(status, 13) + RESET, role,
                    reqColor + pad(req, 19) + RESET, v.down ? "" : String.valueOf(v.epoch)));
        }
        if (nodes.isEmpty()) out.add(GRAY + "  (noch keine Node gemeldet)" + RESET);
        out.add("");

        // --- Critical Section ---
        NodeView coord = currentCoordinator >= 0 ? nodes.get(currentCoordinator) : null;
        String cs = inCs.isEmpty() ? GRAY + "frei" + RESET : GREEN + "Node " + join(inCs) + RESET;
        String queue = "kein Coordinator";
        if (coord != null && !coord.down) {
            StringJoiner q = new StringJoiner(", ");
            for (String s : coord.queue.split(","))
                if (!s.equals("-") && !inCs.contains(Integer.parseInt(s))) q.add(s);
            queue = "[" + q + "]";
        }
        out.add(String.format(" Critical Section: %s   Queue beim Coordinator: %s", cs, queue));
        out.add(" Safety-Verletzungen: " + (violations == 0 ? GREEN + "0  OK" : RED + violations + "  !!!") + RESET
                + (failoverStart > 0 ? YELLOW + String.format("    CS steht still seit Coordinator-Ausfall: %.1f s", (now - failoverStart) / 1000.0) + RESET : ""));
        out.add("");

        // --- Kosten ---
        Map<String, Long> sum = sums();
        long cs2 = sum.getOrDefault("cs", 0L);
        long sent = sum.getOrDefault("sent", 0L), core = sum.getOrDefault("core", 0L), over = sum.getOrDefault("overhead", 0L);
        out.add(BOLD + " Kosten                         gesamt    pro CS-Eintritt" + RESET);
        out.add(String.format("  CS-Eintritte                 %7d", cs2));
        out.add(String.format("  Nachrichten                  %7d    %6s", sent, perCs(sent, cs2)));
        out.add(String.format("    Kern (Request/Grant/Rel.)  %7d    %6s", core, perCs(core, cs2)));
        out.add(String.format("    Overhead (Fehlerbehandl.)  %7d    %6s", over, perCs(over, cs2)));
        out.add(String.format("    davon Heartbeats           %7d    %6s", sum.getOrDefault("msg_HEARTBEAT", 0L),
                perCs(sum.getOrDefault("msg_HEARTBEAT", 0L), cs2)));
        out.add(String.format("    verloren (simuliert)       %7d", sum.getOrDefault("dropped", 0L)));
        out.add(String.format("  Wartezeit bis Grant          avg %s   max %s",
                cs2 > 0 ? sec(sum.getOrDefault("wait_sum_ms", 0L) / cs2) : "-", sec(maxWait())));
        out.add(String.format("  Stillstand nach Coord.-Ausf. %s", failoverText()));
        out.add(String.format("  Ausfaelle / Wahlen / Lease-Ablaeufe   %d / %d / %d", sum.getOrDefault("crashes", 0L),
                sum.getOrDefault("elections", 0L), sum.getOrDefault("lease_expired", 0L)));
        out.add("");

        // --- Ereignisse ---
        out.add(BOLD + " Letzte Ereignisse" + RESET);
        for (String ev : events) out.add("  " + ev);
        for (int i = events.size(); i < MAX_EVENTS; i++) out.add("");

        StringBuilder sb = new StringBuilder("\u001B[H");             // Cursor nach oben links
        for (String l : out) sb.append(l).append("\u001B[K\n");     // Zeile schreiben, Rest loeschen
        sb.append("\u001B[J");                                       // alles darunter loeschen
        System.out.print(sb);
        System.out.flush();
    }

    // ------------------------------------------------------------------ Statistik

    private Map<String, Long> sums() {
        Map<String, Long> sum = new TreeMap<>();
        for (Map<String, Long> m : stats.values())
            for (var e : m.entrySet()) sum.merge(e.getKey(), e.getValue(), Long::sum);
        return sum;
    }

    private long maxWait() {
        long max = 0;
        for (Map<String, Long> m : stats.values()) max = Math.max(max, m.getOrDefault("wait_max_ms", 0L));
        return max;
    }

    private String failoverText() {
        if (failoverDurations.isEmpty()) return "noch keiner gemessen";
        long avg = (long) failoverDurations.stream().mapToLong(Long::longValue).average().orElse(0);
        long max = failoverDurations.stream().mapToLong(Long::longValue).max().orElse(0);
        return String.format("avg %s   max %s   (%d gemessen)", sec(avg), sec(max), failoverDurations.size());
    }

    private String summaryText() {
        Map<String, Long> sum = sums();
        long cs = sum.getOrDefault("cs", 0L), sent = sum.getOrDefault("sent", 0L);
        StringBuilder sb = new StringBuilder();
        sb.append("================ STATISTIK nach ").append((System.currentTimeMillis() - startedAt) / 1000).append(" s ================\n");
        sb.append("Modus: ").append(mode).append('\n');
        sb.append("Safety-Verletzungen: ").append(violations).append('\n');
        sb.append(String.format("CS-Eintritte: %d   Ausfaelle: %d   Wahlen: %d   Lease-Ablaeufe: %d%n", cs,
                sum.getOrDefault("crashes", 0L), sum.getOrDefault("elections", 0L), sum.getOrDefault("lease_expired", 0L)));
        sb.append(String.format("Nachrichten: %d (Kern %d, Overhead %d, davon Heartbeats %d), verloren %d%n", sent,
                sum.getOrDefault("core", 0L), sum.getOrDefault("overhead", 0L), sum.getOrDefault("msg_HEARTBEAT", 0L),
                sum.getOrDefault("dropped", 0L)));
        if (cs > 0) {
            sb.append(String.format("Pro CS-Eintritt: %s Nachrichten (Kern %s, Overhead %s)%n", perCs(sent, cs),
                    perCs(sum.getOrDefault("core", 0L), cs), perCs(sum.getOrDefault("overhead", 0L), cs)));
            sb.append(String.format("Wartezeit bis Grant: avg %s, max %s%n", sec(sum.getOrDefault("wait_sum_ms", 0L) / cs), sec(maxWait())));
        }
        sb.append("Stillstand nach Coordinator-Ausfall: ").append(failoverText()).append('\n');
        sb.append("Nach Typ: ");
        for (var e : sum.entrySet())
            if (e.getKey().startsWith("msg_")) sb.append(e.getKey().substring(4)).append('=').append(e.getValue()).append("  ");
        return sb.append("\n").toString();
    }

    // ------------------------------------------------------------------ Hilfen

    private static String perCs(long v, long cs) {
        return cs == 0 ? "-" : String.format("%.2f", (double) v / cs);
    }

    private static String sec(long ms) {
        return String.format("%.1f s", ms / 1000.0);
    }

    private static String pad(String s, int w) {
        return pad(s, w, false);
    }

    private static String pad(String s, int w, boolean right) {
        if (s.length() >= w) return s;
        String sp = " ".repeat(w - s.length());
        return right ? sp + s : s + sp;
    }

    private static String join(Collection<Integer> c) {
        StringJoiner j = new StringJoiner(", ");
        for (int i : c) j.add(String.valueOf(i));
        return j.toString();
    }
}
