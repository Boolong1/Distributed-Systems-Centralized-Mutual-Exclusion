package mutex;

import java.util.*;

/**
 * Coordinator-Rolle: FCFS-Queue (sortiert nach Lamport-Zeitstempel des Requests), vergibt Grants.
 *
 * Fehlertoleranz:
 *  - Grants sind Leases: laeuft die Lease ab, gilt die CS als frei (auch wenn der Halter tot ist).
 *  - GRANT wird wiederholt, bis GRANT_ACK kommt (oder die Lease ablaeuft).
 *  - Queue-Eintraege ohne Keepalive (wiederholter REQUEST) werden verworfen -> tote Nodes blockieren nicht.
 *  - Nach Uebernahme: Zustand per STATE_REQ/STATE rekonstruieren. Antworten nicht alle Nodes,
 *    wird eine volle Lease abgewartet, bevor der erste Grant rausgeht (ein evtl. noch laufender
 *    Grant des alten Coordinators ist dann sicher abgelaufen).
 */
final class Coordinator {

    private static final class Req {
        final int node;
        final long reqId, ts;
        long lastSeen;

        Req(int node, long reqId, long ts, long lastSeen) {
            this.node = node;
            this.reqId = reqId;
            this.ts = ts;
            this.lastSeen = lastSeen;
        }
    }

    private final Node n;
    boolean active = false;
    private boolean recovering = false;
    private long generation = 0;       // invalidiert Timer bei Rollenwechsel
    private long takeoverAt;
    private long blockedUntil = 0;

    private final TreeSet<Req> queue = new TreeSet<>(
            Comparator.<Req>comparingLong(r -> r.ts).thenComparingInt(r -> r.node));
    private final Map<Integer, Req> byNode = new HashMap<>();

    private int holder = -1;
    private long holderReq;
    private long leaseExpiry;
    private boolean acked;

    private final Map<Integer, Message> states = new HashMap<>();

    Coordinator(Node n) {
        this.n = n;
    }

    // ------------------------------------------------------------------ Rollenwechsel

    void activate(boolean recover) {
        active = true;
        generation++;
        clear();
        if (!recover || !n.cfg.faultTolerant) return;

        recovering = true;
        takeoverAt = n.now();
        states.put(n.id, n.req.stateMessage());
        n.broadcast(n.msg(Message.Type.STATE_REQ));
        long g = generation;
        n.after(n.cfg.stateCollectMs / 2, () -> {          // einmal nachfragen bei fehlenden Antworten
            if (g != generation || !recovering) return;
            for (int other : n.cfg.nodes.keySet())
                if (!states.containsKey(other)) n.sendTo(other, n.msg(Message.Type.STATE_REQ));
        });
        n.after(n.cfg.stateCollectMs, () -> {
            if (g == generation) finishRecovery();
        });
    }

    void deactivate() {
        active = false;
        generation++;
        clear();
    }

    private void clear() {
        recovering = false;
        blockedUntil = 0;
        queue.clear();
        byNode.clear();
        holder = -1;
        states.clear();
    }

    void onState(Message m) {
        if (active && recovering && m.epoch == n.epoch) states.put(m.from, m);
    }

    private void finishRecovery() {
        long now = n.now();
        long maxExpiry = 0;
        for (Message s : states.values()) {
            if (s.value == Requester.State.IN_CS.ordinal()) {
                if (holder != -1) n.log("WARNUNG: mehrere Nodes melden IN_CS");
                holder = s.from;
                holderReq = s.reqId;
                acked = true;
                maxExpiry = Math.max(maxExpiry, now + s.lease + n.cfg.deltaMs);
                leaseExpiry = maxExpiry;
            } else if (s.value == Requester.State.WAITING.ordinal()) {
                enqueue(s.from, s.reqId, s.ts);
            }
        }
        if (holder != -1) scheduleLeaseCheck(holder, holderReq);
        if (states.size() < n.cfg.nodeCount()) {
            blockedUntil = takeoverAt + n.cfg.leaseMs + n.cfg.deltaMs;
            n.event(String.format("Rekonstruktion: %d/%d Nodes antworten -> warte %.1f s, bis alte Leases sicher abgelaufen",
                    states.size(), n.cfg.nodeCount(), (blockedUntil - now) / 1000.0));
        } else {
            n.event("Rekonstruktion: alle Nodes antworten, keine Wartezeit noetig");
        }
        n.log("Rekonstruierter Zustand: " + describe());
        recovering = false;
        tryGrant();
    }

    // ------------------------------------------------------------------ Nachrichten

    void onRequest(Message m) {
        if (!n.isCoordinator()) return;
        if (m.epoch < n.epoch) n.sendTo(m.from, n.msg(Message.Type.COORDINATOR));   // Node ist veraltet

        if (holder == m.from) {
            if (holderReq == m.reqId) {          // GRANT ging verloren -> nochmal
                sendGrant(false);
                return;
            }
            if (m.reqId > holderReq) {           // neuer Request des Halters -> alter RELEASE ging verloren
                releaseHolder("impliziter Release durch neuen Request");
            }
        }
        if (holder == m.from && m.reqId < holderReq) return;
        enqueue(m.from, m.reqId, m.ts);
        tryGrant();
    }

    void onGrantAck(Message m) {
        if (n.isCoordinator() && holder == m.from && holderReq == m.reqId) acked = true;
    }

    void onRelease(Message m) {
        if (!n.isCoordinator()) return;
        if (n.cfg.faultTolerant) n.sendTo(m.from, n.msg(Message.Type.RELEASE_ACK, m.reqId, 0, 0, 0));
        Req q = byNode.get(m.from);
        if (q != null && q.reqId <= m.reqId) remove(q);
        if (holder == m.from && holderReq == m.reqId) {
            releaseHolder("Release");
            tryGrant();
        }
    }

    // ------------------------------------------------------------------ Kernlogik

    private void enqueue(int node, long reqId, long ts) {
        Req existing = byNode.get(node);
        if (existing != null) {
            if (existing.reqId == reqId) {
                existing.lastSeen = n.now();     // Duplikat / Keepalive
                return;
            }
            if (existing.reqId > reqId) return;  // veralteter Request
            remove(existing);
        }
        Req r = new Req(node, reqId, ts, n.now());
        queue.add(r);
        byNode.put(node, r);
    }

    private void remove(Req r) {
        queue.remove(r);
        byNode.remove(r.node);
    }

    private void tryGrant() {
        if (!active || recovering || holder != -1) return;
        long now = n.now();
        if (now < blockedUntil) {
            long g = generation;
            n.after(blockedUntil - now, () -> {
                if (g == generation) tryGrant();
            });
            return;
        }
        if (n.cfg.faultTolerant) {               // tote Nodes aus der Queue werfen
            Iterator<Req> it = queue.iterator();
            while (it.hasNext()) {
                Req r = it.next();
                if (now - r.lastSeen > n.cfg.queueStaleMs && r.node != n.id) {
                    n.event("Verwerfe Request von Node " + r.node + " (kein Keepalive)");
                    it.remove();
                    byNode.remove(r.node);
                }
            }
        }
        Req next = queue.pollFirst();
        if (next == null) return;
        byNode.remove(next.node);

        holder = next.node;
        holderReq = next.reqId;
        acked = !n.cfg.faultTolerant;
        leaseExpiry = n.cfg.faultTolerant ? now + n.cfg.leaseMs : Long.MAX_VALUE;
        n.log("GRANT an Node " + holder + " (req " + holderReq + "), Queue: " + queueString());
        sendGrant(true);
        if (n.cfg.faultTolerant) {
            scheduleGrantRetransmit(holder, holderReq);
            scheduleLeaseCheck(holder, holderReq);
        }
    }

    private void sendGrant(boolean isCore) {
        long remaining = n.cfg.faultTolerant ? Math.max(0, leaseExpiry - n.now()) : 0;
        n.sendTo(holder, n.msg(Message.Type.GRANT, holderReq, 0, 0, remaining), isCore);
    }

    private void scheduleGrantRetransmit(int h, long r) {
        long g = generation;
        n.after(n.cfg.retransmitMs, () -> {
            if (g != generation || holder != h || holderReq != r || acked) return;
            if (n.now() >= leaseExpiry) return;
            sendGrant(false);
            scheduleGrantRetransmit(h, r);
        });
    }

    private void scheduleLeaseCheck(int h, long r) {
        long g = generation;
        n.after(Math.max(0, leaseExpiry - n.now()), () -> {
            if (g != generation || holder != h || holderReq != r) return;
            if (n.now() < leaseExpiry) {             // Lease wurde verlaengert (Rekonstruktion)
                scheduleLeaseCheck(h, r);
                return;
            }
            n.stats.leaseExpired++;
            n.event("Lease von Node " + h + " abgelaufen" + (acked ? "" : " (Grant nie bestaetigt)") + " -> CS frei");
            releaseHolder("Lease abgelaufen");
            tryGrant();
        });
    }

    private void releaseHolder(String reason) {
        n.log("CS frei (Node " + holder + ", req " + holderReq + "): " + reason);
        holder = -1;
    }

    private String queueString() {
        StringBuilder sb = new StringBuilder("[");
        for (Req r : queue) sb.append(sb.length() > 1 ? ", " : "").append(r.node);
        return sb.append("]").toString();
    }

    int holderId() {
        return active ? holder : -1;
    }

    String queueIds() {
        if (!active || queue.isEmpty()) return "-";
        StringBuilder sb = new StringBuilder();
        for (Req r : queue) sb.append(sb.length() > 0 ? "," : "").append(r.node);
        return sb.toString();
    }

    String describe() {
        return "Halter=" + (holder == -1 ? "-" : holder) + ", Queue=" + queueString();
    }
}
