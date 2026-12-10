package mutex;

import java.nio.charset.StandardCharsets;

/**
 * Eine Protokollnachricht. Wird als Textzeile serialisiert, z.B.
 * GRANT|from=3|epoch=2|lamport=17|reqId=5|ts=12|value=0|lease=5000
 * (kompakt ohne Schluessel: GRANT|3|2|17|5|12|0|5000)
 */
public final class Message {

    public enum Type {
        // Mutual Exclusion
        REQUEST,      // Node -> Coordinator: will in die CS (reqId, ts = Lamport-Zeit des Requests)
        GRANT,        // Coordinator -> Node: darfst rein (reqId, lease = verbleibende Lease in ms)
        GRANT_ACK,    // Node -> Coordinator: Grant erhalten
        RELEASE,      // Node -> Coordinator: CS verlassen (reqId)
        RELEASE_ACK,  // Coordinator -> Node: Release erhalten
        // Fehlererkennung
        HEARTBEAT,    // Coordinator -> alle: ich lebe (epoch)
        // Bully-Wahl
        ELECTION,     // an alle hoeheren IDs
        ANSWER,       // hoehere Node antwortet: ich uebernehme die Wahl
        COORDINATOR,  // Gewinner -> alle: ich bin Koordinator in Epoche e
        // Zustandsrekonstruktion nach Failover
        STATE_REQ,    // neuer Coordinator -> alle: was ist euer Zustand?
        STATE         // Node -> Coordinator: value = 0 IDLE / 1 WAITING / 2 IN_CS, lease = Restlease
    }

    public final Type type;
    public final int from;
    public final long epoch;
    public long lamport;          // wird beim Senden gesetzt
    public final long reqId;
    public final long ts;
    public final long value;
    public final long lease;

    public Message(Type type, int from, long epoch, long lamport, long reqId, long ts, long value, long lease) {
        this.type = type;
        this.from = from;
        this.epoch = epoch;
        this.lamport = lamport;
        this.reqId = reqId;
        this.ts = ts;
        this.value = value;
        this.lease = lease;
    }

    public byte[] toBytes() {
        String s = type + "|" + from + "|" + epoch + "|" + lamport + "|" + reqId + "|" + ts + "|" + value + "|" + lease;
        return s.getBytes(StandardCharsets.UTF_8);
    }

    public static Message parse(byte[] data, int len) {
        String[] p = new String(data, 0, len, StandardCharsets.UTF_8).trim().split("\\|");
        if (p.length != 8) throw new IllegalArgumentException("Ungueltige Nachricht: " + String.join("|", p));
        return new Message(Type.valueOf(p[0]), Integer.parseInt(p[1]), Long.parseLong(p[2]), Long.parseLong(p[3]),
                Long.parseLong(p[4]), Long.parseLong(p[5]), Long.parseLong(p[6]), Long.parseLong(p[7]));
    }

    @Override
    public String toString() {
        return type + "(from=" + from + ", epoch=" + epoch + ", reqId=" + reqId + ")";
    }
}
