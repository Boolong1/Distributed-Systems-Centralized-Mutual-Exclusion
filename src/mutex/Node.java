package mutex;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.Random;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Eine Node. Alle Nodes fuehren dasselbe Programm aus; "Coordinator" ist nur eine Rolle.
 *
 * Nebenlaeufigkeit: Der gesamte Protokollzustand wird ausschliesslich im Event-Loop-Thread
 * (single-threaded ScheduledExecutor) veraendert. Empfangene Nachrichten, Timer und
 * Konsolenbefehle werden als Tasks dort eingereiht -> keine Race Conditions.
 *
 * Start: java -cp out mutex.Node <id> <config-datei> [Optionen]
 */
public final class Node {

    final int id;
    final Config cfg;
    final Stats stats = new Stats();
    final Transport net;
    final Random rnd = new Random();
    final ScheduledExecutorService loop = Executors.newSingleThreadScheduledExecutor();

    final Election election = new Election(this);
    final Coordinator coord = new Coordinator(this);
    final Requester req = new Requester(this);

    // --- Fehlerzustand ---
    boolean down = false;
    boolean permanentlyDown = false;
    long incarnation = 0;          // wird bei Ausfall/Rueckkehr erhoeht -> alte Timer verfallen

    // --- Wer ist Coordinator? ---
    long epoch = 0;                // Epoche des aktuell bekannten Coordinators
    long maxEpochSeen = 0;
    int coordinatorId = -1;
    long lastHeartbeat;

    long lamport = 0;

    Node(int id, Config cfg) throws Exception {
        if (!cfg.nodes.containsKey(id)) throw new IllegalArgumentException("Node " + id + " nicht in der Config");
        this.id = id;
        this.cfg = cfg;
        this.net = new Transport(cfg.nodes.get(id).getPort(), cfg, stats);
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Usage: java -cp out mutex.Node <id> <config> [--baseline] [--no-failures] "
                    + "[--delivery 0.95] [--fail-scale 1.0] [--down <minSek> <maxSek>] [--permanent 0.05] [--lease ms]");
            System.exit(1);
        }
        Config cfg = Config.load(args[1], args, 2);
        new Node(Integer.parseInt(args[0]), cfg).start();
    }

    // ------------------------------------------------------------------ Start

    void start() {
        lastHeartbeat = now();
        log(String.format("Start: %d Nodes, Modus=%s, Ausfaelle=%s, Zustellung=%.0f %%, Ausfallrate=%.4f/s pro Node",
                cfg.nodeCount(), cfg.faultTolerant ? "fehlertolerant" : "BASELINE", cfg.failures,
                cfg.delivery * 100, cfg.failureRatePerSecond()));

        net.startReceiver(m -> loop.execute(() -> onMessage(m)),
                cmd -> loop.execute(() -> command(cmd)));    // Steuerbefehle von ctl.sh

        if (!cfg.faultTolerant) {
            // Baseline: statischer Coordinator = hoechste ID, kein Failover
            epoch = 1;
            coordinatorId = cfg.maxId();
            if (coordinatorId == id) coord.activate(false);
        }

        loop.scheduleAtFixedRate(this::heartbeatTick, cfg.heartbeatMs, cfg.heartbeatMs, TimeUnit.MILLISECONDS);
        loop.scheduleAtFixedRate(this::suspicionTick, 500, 500, TimeUnit.MILLISECONDS);
        loop.scheduleAtFixedRate(this::failureTick, 1000, 1000, TimeUnit.MILLISECONDS);
        loop.scheduleAtFixedRate(() -> net.monitor(stats.toLine(id)), 2000, 2000, TimeUnit.MILLISECONDS);
        loop.scheduleAtFixedRate(() -> { if (!down) net.monitor(statusLine()); }, 300, 500, TimeUnit.MILLISECONDS);
        loop.execute(req::scheduleNext);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> System.out.println("\n=== Statistik Node " + id + " ===\n" + stats)));
        startConsole();
    }

    /** Konsolenbefehle fuer die Demo: crash, kill, status, request */
    private void startConsole() {
        Thread t = new Thread(() -> {
            try (BufferedReader in = new BufferedReader(new InputStreamReader(System.in))) {
                String line;
                while ((line = in.readLine()) != null) {
                    String cmd = line.trim();
                    loop.execute(() -> command(cmd));
                }
            } catch (Exception ignored) { }
        }, "console");
        t.setDaemon(true);
        t.start();
    }

    /** Demo-Befehl ausfuehren (aus der Konsole oder per ctl.sh). */
    private void command(String cmd) {
        switch (cmd) {
            case "crash" -> { if (!down) crash(false); else log("Bin bereits ausgefallen"); }
            case "kill" -> { if (!down) crash(true); else log("Bin bereits ausgefallen"); }
            case "status" -> log(statusString() + "\n  " + stats);
            case "" -> { }
            default -> log("Befehle: crash | kill | status");
        }
    }

    /** Status fuer das Monitor-Dashboard (Messinstrument, nicht Teil des Protokolls). */
    String statusLine() {
        long waitMs = req.state == Requester.State.WAITING ? now() - req.waitStart() : 0;
        return "STATUS|" + id + "|" + req.state + "|" + waitMs + "|" + coordinatorId + "|" + epoch + "|"
                + (isCoordinator() ? 1 : 0) + "|" + coord.holderId() + "|" + coord.queueIds() + "|"
                + (cfg.faultTolerant ? 1 : 0) + "|" + cfg.delivery + "|" + (cfg.failures ? 1 : 0);
    }

    /** Wichtiges Ereignis: ins eigene Log und ans Dashboard. */
    void event(String s) {
        log(s);
        net.monitor("EVENT|" + id + "|" + s.replace('|', '/'));
    }

    String statusString() {
        return String.format("Status: %s, Coordinator=%d, Epoche=%d, Requester=%s%s",
                down ? (permanentlyDown ? "PERMANENT DOWN" : "DOWN") : "UP",
                coordinatorId, epoch, req.state, isCoordinator() ? ", " + coord.describe() : "");
    }

    // ------------------------------------------------------------------ Senden

    Message msg(Message.Type t, long reqId, long ts, long value, long lease) {
        return new Message(t, id, epoch, 0, reqId, ts, value, lease);
    }

    Message msg(Message.Type t) {
        return msg(t, 0, 0, 0, 0);
    }

    void sendTo(int to, Message m, boolean isCore) {
        if (down || to < 0) return;
        m.lamport = ++lamport;
        if (to == id) {                       // an sich selbst: lokal, ohne Netz
            loop.execute(() -> onMessage(m));
            return;
        }
        net.send(to, m, isCore);
    }

    void sendTo(int to, Message m) {
        sendTo(to, m, false);
    }

    void broadcast(Message m) {
        for (int other : cfg.nodes.keySet())
            if (other != id) sendTo(other, new Message(m.type, m.from, m.epoch, 0, m.reqId, m.ts, m.value, m.lease));
    }

    // ------------------------------------------------------------------ Empfangen

    void onMessage(Message m) {
        if (down) return;                     // ausgefallene Node verarbeitet nichts
        lamport = Math.max(lamport, m.lamport) + 1;
        maxEpochSeen = Math.max(maxEpochSeen, m.epoch);

        if (cfg.faultTolerant) {
            // Nachrichten, die nur ein Coordinator verschickt, sind gleichzeitig ein "Fuehrungsanspruch"
            switch (m.type) {
                case HEARTBEAT, COORDINATOR, GRANT, RELEASE_ACK, STATE_REQ -> observeClaim(m.from, m.epoch);
                default -> { }
            }
        }

        switch (m.type) {
            case REQUEST -> coord.onRequest(m);
            case GRANT_ACK -> coord.onGrantAck(m);
            case RELEASE -> coord.onRelease(m);
            case STATE -> coord.onState(m);
            case GRANT -> req.onGrant(m);
            case RELEASE_ACK -> req.onReleaseAck(m);
            case STATE_REQ -> { if (m.from == coordinatorId && m.epoch == epoch) sendTo(m.from, req.stateMessage()); }
            case ELECTION -> election.onElection(m);
            case ANSWER -> election.onAnswer(m);
            case HEARTBEAT, COORDINATOR -> { }    // schon in observeClaim behandelt
        }
    }

    /**
     * Kern der Fuehrungslogik. Fuehrungsansprueche werden nach (Epoche, ID) geordnet:
     * hoehere Epoche gewinnt, bei gleicher Epoche die hoehere ID.
     */
    void observeClaim(int claimant, long claimEpoch) {
        if (claimant == id) return;
        int cmp = compareClaim(claimEpoch, claimant, epoch, coordinatorId);
        if (cmp > 0) {
            if (isCoordinator()) {
                event("Trete als Coordinator zurueck (Node " + claimant + " hat Epoche " + claimEpoch + ")");
                coord.deactivate();
            }
            boolean changed = claimant != coordinatorId;
            epoch = claimEpoch;
            coordinatorId = claimant;
            lastHeartbeat = now();
            election.cancel();
            if (changed) {
                log("Neuer Coordinator: Node " + claimant + " (Epoche " + claimEpoch + ")");
                req.onCoordinatorChanged();
            }
            if (claimant < id) election.start();  // Bully: ich habe eine hoehere ID und lebe
        } else if (cmp == 0) {
            lastHeartbeat = now();
            if (claimant > id) election.cancel();          // gueltiger, hoeherer Coordinator lebt
            else if (!election.inProgress) election.start(); // Bully: ich bin hoeher
        } else if (isCoordinator()) {
            sendTo(claimant, msg(Message.Type.COORDINATOR));   // veralteter Anspruch -> aktuellen mitteilen
        }
    }

    static int compareClaim(long e1, int id1, long e2, int id2) {
        if (e1 != e2) return Long.compare(e1, e2);
        return Integer.compare(id1, id2);
    }

    boolean isCoordinator() {
        return coordinatorId == id && coord.active;
    }

    void becomeCoordinator() {
        epoch = Math.max(epoch, maxEpochSeen) + 1;
        maxEpochSeen = epoch;
        coordinatorId = id;
        log(">>> Ich bin jetzt Coordinator (Epoche " + epoch + ")");
        net.monitor("COORD|" + id + "|" + epoch);
        broadcast(msg(Message.Type.COORDINATOR));
        coord.activate(true);
        req.onCoordinatorChanged();
    }

    // ------------------------------------------------------------------ Periodische Tasks

    private void heartbeatTick() {
        if (down || !cfg.faultTolerant || !isCoordinator()) return;
        broadcast(msg(Message.Type.HEARTBEAT));
    }

    private void suspicionTick() {
        if (down || !cfg.faultTolerant || coordinatorId == id || election.inProgress) return;
        if (now() - lastHeartbeat > cfg.heartbeatTimeoutMs) {
            if (coordinatorId < 0) log("Kein Coordinator bekannt -> starte Wahl");
            else event("Coordinator " + coordinatorId + " antwortet nicht -> starte Wahl");
            election.start();
        }
    }

    // ------------------------------------------------------------------ Fehlerinjektion

    private void failureTick() {
        if (!cfg.failures || down) return;
        double p = 1 - Math.exp(-cfg.failureRatePerSecond());   // Wahrscheinlichkeit pro Sekunde
        if (rnd.nextDouble() < p) crash(rnd.nextDouble() < cfg.permanentProb);
    }

    void crash(boolean permanent) {
        long downMs = cfg.downMinMs + (long) (rnd.nextDouble() * (cfg.downMaxMs - cfg.downMinMs));
        log(permanent ? "!!! AUSFALL (permanent, fail-stop)" : "!!! AUSFALL fuer " + downMs / 1000 + " s (fail-stop-return)");
        net.monitor("DOWN|" + id + "|" + (permanent ? "permanent" : downMs));
        stats.crashes++;
        req.crash();                 // wer in der CS war, ist mit dem Absturz draussen
        if (coord.active) coord.deactivate();
        election.cancel();
        down = true;
        incarnation++;               // alle laufenden Timer verfallen
        if (permanent) permanentlyDown = true;
        else loop.schedule(this::recover, downMs, TimeUnit.MILLISECONDS);
    }

    private void recover() {
        down = false;
        incarnation++;
        // Fluechtigen Rollenzustand verwerfen: wie ein Neustart. Die Epoche bleibt bekannt.
        coordinatorId = cfg.faultTolerant ? -1 : cfg.maxId();
        lastHeartbeat = now();
        log("<<< Wieder da (Zustand zurueckgesetzt, warte auf Heartbeat)");
        net.monitor("UP|" + id);
        if (!cfg.faultTolerant && coordinatorId == id) coord.activate(false);
        req.scheduleNext();
    }

    // ------------------------------------------------------------------ Hilfen

    /** Timer, der nur feuert, wenn die Node in der Zwischenzeit nicht ausgefallen ist. */
    void after(long ms, Runnable r) {
        long inc = incarnation;
        loop.schedule(() -> {
            if (!down && incarnation == inc) r.run();
        }, ms, TimeUnit.MILLISECONDS);
    }

    long now() {
        return System.currentTimeMillis();
    }

    long rand(long min, long max) {
        return min + (long) (rnd.nextDouble() * (max - min));
    }

    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("HH:mm:ss.SSS");

    void log(String s) {
        System.out.println(LocalTime.now().format(TIME) + " [Node " + id + (isCoordinator() ? "*" : "") + "] " + s);
    }
}
