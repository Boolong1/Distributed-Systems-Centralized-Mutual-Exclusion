package mutex;

/**
 * Die "Client"-Seite jeder Node: fordert in zufaelligen Abstaenden die CS an.
 *
 * Fehlertoleranz:
 *  - REQUEST wird periodisch wiederholt, solange gewartet wird (gegen Verlust; dient als Keepalive).
 *  - Ein Grant gilt nur fuer eine Lease. Die Node verlaesst die CS spaetestens bei Lease-Ende.
 *  - RELEASE wird wiederholt, bis RELEASE_ACK kommt.
 */
final class Requester {

    enum State { IDLE, WAITING, IN_CS }

    private final Node n;
    State state = State.IDLE;
    private long reqId = 0;
    private long reqTs = 0;
    private long waitStart;
    private long csDeadline;
    private long pendingRelease = -1;

    Requester(Node n) {
        this.n = n;
    }

    long waitStart() {
        return waitStart;
    }

    void scheduleNext() {
        n.after(n.rand(n.cfg.thinkMinMs, n.cfg.thinkMaxMs), () -> {
            if (state == State.IDLE) request();
        });
    }

    private void request() {
        reqId++;
        reqTs = ++n.lamport;
        state = State.WAITING;
        waitStart = n.now();
        n.log("Fordere CS an (req " + reqId + ")");
        sendRequest(true);
        if (n.cfg.faultTolerant) scheduleResend(reqId);
    }

    private void sendRequest(boolean isCore) {
        if (n.coordinatorId < 0) return;   // gerade kein Coordinator bekannt -> Resend-Timer versucht es erneut
        n.sendTo(n.coordinatorId, n.msg(Message.Type.REQUEST, reqId, reqTs, 0, 0), isCore);
    }

    private void scheduleResend(long r) {
        n.after(n.cfg.requestResendMs, () -> {
            if (state == State.WAITING && reqId == r) {
                sendRequest(false);
                scheduleResend(r);
            }
        });
    }

    void onGrant(Message m) {
        if (n.cfg.faultTolerant && (m.from != n.coordinatorId || m.epoch != n.epoch)) return;  // veraltete Epoche
        if (state == State.WAITING && m.reqId == reqId) {
            long wait = n.now() - waitStart;
            long use = n.rand(n.cfg.useMinMs, n.cfg.useMaxMs);
            state = State.IN_CS;
            n.stats.csEntered(wait);
            if (n.cfg.faultTolerant) {
                // Lease ab Empfang, abzueglich Sicherheitsmarge -> laeuft sicher vor der Coordinator-Lease ab
                csDeadline = n.now() + m.lease - n.cfg.deltaMs;
                use = Math.min(use, csDeadline - n.now());
                n.sendTo(m.from, n.msg(Message.Type.GRANT_ACK, reqId, 0, 0, 0));
            }
            n.log(String.format("==> BETRETE CS (req %d, gewartet %d ms, nutze %d ms)", reqId, wait, use));
            n.net.monitor("ENTER|" + n.id + "|" + reqId);
            long r = reqId;
            n.after(use, () -> leave(r));
        } else if (state == State.IN_CS && m.reqId == reqId) {
            n.sendTo(m.from, n.msg(Message.Type.GRANT_ACK, reqId, 0, 0, 0));   // Ack ging verloren
        } else if (n.cfg.faultTolerant && m.reqId <= reqId) {
            // Grant fuer einen bereits erledigten Request (z.B. Retransmit) -> sofort freigeben
            n.sendTo(m.from, n.msg(Message.Type.RELEASE, m.reqId, 0, 0, 0));
        }
    }

    private void leave(long r) {
        if (state != State.IN_CS || reqId != r) return;
        n.log("<== VERLASSE CS (req " + r + ")");
        n.net.monitor("EXIT|" + n.id + "|" + r);
        state = State.IDLE;
        n.sendTo(n.coordinatorId, n.msg(Message.Type.RELEASE, r, 0, 0, 0), true);
        if (n.cfg.faultTolerant) {
            pendingRelease = r;
            resendRelease(r, 1);
        }
        scheduleNext();
    }

    private void resendRelease(long r, int attempt) {
        n.after(n.cfg.retransmitMs, () -> {
            if (pendingRelease != r || attempt > 10) return;
            n.sendTo(n.coordinatorId, n.msg(Message.Type.RELEASE, r, 0, 0, 0));
            resendRelease(r, attempt + 1);
        });
    }

    void onReleaseAck(Message m) {
        if (m.reqId == pendingRelease) pendingRelease = -1;
    }

    /** Neuer Coordinator bekannt: wartenden Request sofort dorthin schicken. */
    void onCoordinatorChanged() {
        if (state == State.WAITING) sendRequest(false);
    }

    /** Antwort auf STATE_REQ eines neuen Coordinators. */
    Message stateMessage() {
        long remaining = state == State.IN_CS ? Math.max(0, csDeadline - n.now()) : 0;
        return n.msg(Message.Type.STATE, reqId, reqTs, state.ordinal(), remaining);
    }

    /** Node faellt aus: Wer in der CS war, ist mit dem Absturz draussen. */
    void crash() {
        if (state == State.IN_CS) {
            n.log("<== CS durch Absturz verlassen (req " + reqId + ")");
            n.net.monitor("EXIT|" + n.id + "|" + reqId);
        }
        state = State.IDLE;
        pendingRelease = -1;
    }
}
