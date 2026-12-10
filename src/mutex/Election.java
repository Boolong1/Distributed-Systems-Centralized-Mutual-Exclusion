package mutex;

/**
 * Bully-Algorithmus mit Epochen.
 *
 * start(): ELECTION an alle hoeheren IDs. Kommt kein ANSWER -> ich werde Coordinator.
 *          Kommt ein ANSWER, aber danach kein COORDINATOR -> Wahl neu starten.
 * Robust gegen Nachrichtenverlust: Eine faelschlich gewaehlte niedrigere Node wird durch
 * die hoehere Node wieder "gebullyt", sobald diese ihren Heartbeat/Anspruch sieht.
 */
final class Election {

    private final Node n;
    boolean inProgress = false;
    private boolean gotAnswer = false;
    private long round = 0;            // invalidiert Timer alter Wahlrunden

    Election(Node n) {
        this.n = n;
    }

    void start() {
        if (inProgress || n.isCoordinator() || !n.cfg.faultTolerant) return;
        inProgress = true;
        gotAnswer = false;
        long r = ++round;
        n.stats.elections++;

        boolean anyHigher = false;
        for (int other : n.cfg.nodes.keySet()) {
            if (other > n.id) {
                anyHigher = true;
                n.sendTo(other, n.msg(Message.Type.ELECTION));
            }
        }
        if (!anyHigher) {
            won();
            return;
        }
        n.after(n.cfg.answerTimeoutMs, () -> {
            if (!inProgress || round != r) return;
            if (!gotAnswer) {
                won();
            } else {
                n.after(n.cfg.coordTimeoutMs, () -> {
                    if (inProgress && round == r) {      // ANSWER kam, COORDINATOR nicht -> nochmal
                        inProgress = false;
                        start();
                    }
                });
            }
        });
    }

    void onElection(Message m) {
        if (m.from >= n.id || !n.cfg.faultTolerant) return;
        n.sendTo(m.from, n.msg(Message.Type.ANSWER));
        if (n.isCoordinator()) {
            // Ich bin schon Coordinator: kein neuer Failover noetig, nur Anspruch wiederholen
            n.sendTo(m.from, n.msg(Message.Type.COORDINATOR));
        } else {
            start();
        }
    }

    void onAnswer(Message m) {
        if (inProgress) gotAnswer = true;
    }

    void cancel() {
        inProgress = false;
        round++;
    }

    private void won() {
        inProgress = false;
        round++;
        n.becomeCoordinator();
    }
}
