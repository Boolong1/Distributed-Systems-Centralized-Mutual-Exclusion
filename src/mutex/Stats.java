package mutex;

import java.util.EnumMap;
import java.util.Map;

/** Zaehler fuer den Kostenvergleich. Wird nur vom Event-Loop-Thread benutzt. */
public final class Stats {

    public final Map<Message.Type, Long> sent = new EnumMap<>(Message.Type.class);  // Sendeversuche
    public long dropped;        // durch simulierten Verlust verworfen
    public long core;           // "Original"-Nachrichten: erster REQUEST, erster GRANT, erster RELEASE
    public long overhead;       // alles andere (Acks, Retransmits, Heartbeats, Wahl, Rekonstruktion)
    public long csEntries;
    public long waitSumMs;
    public long waitMaxMs;
    public long elections;
    public long crashes;
    public long leaseExpired;

    public void countSend(Message.Type t, boolean isCore) {
        sent.merge(t, 1L, Long::sum);
        if (isCore) core++; else overhead++;
    }

    public long totalSent() {
        return sent.values().stream().mapToLong(Long::longValue).sum();
    }

    public void csEntered(long waitMs) {
        csEntries++;
        waitSumMs += waitMs;
        waitMaxMs = Math.max(waitMaxMs, waitMs);
    }

    /** Zeile fuer den Monitor: key=value-Paare, der Monitor summiert ueber alle Nodes. */
    public String toLine(int nodeId) {
        StringBuilder sb = new StringBuilder("STATS|" + nodeId);
        sb.append("|sent=").append(totalSent())
          .append("|dropped=").append(dropped)
          .append("|core=").append(core)
          .append("|overhead=").append(overhead)
          .append("|cs=").append(csEntries)
          .append("|wait_sum_ms=").append(waitSumMs)
          .append("|wait_max_ms=").append(waitMaxMs)
          .append("|elections=").append(elections)
          .append("|crashes=").append(crashes)
          .append("|lease_expired=").append(leaseExpired);
        for (var e : sent.entrySet()) sb.append("|msg_").append(e.getKey()).append('=').append(e.getValue());
        return sb.toString();
    }

    @Override
    public String toString() {
        long cs = Math.max(1, csEntries);
        return String.format("CS-Eintritte=%d  Nachrichten=%d (core=%d, overhead=%d, verloren=%d)  Nachr./CS=%.2f  "
                        + "Wartezeit avg=%d ms max=%d ms  Wahlen=%d  Ausfaelle=%d  Lease-Ablaeufe=%d  pro Typ=%s",
                csEntries, totalSent(), core, overhead, dropped, (double) totalSent() / cs,
                waitSumMs / cs, waitMaxMs, elections, crashes, leaseExpired, sent);
    }
}
