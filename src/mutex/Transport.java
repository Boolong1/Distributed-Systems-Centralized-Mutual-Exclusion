package mutex;

import java.io.IOException;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.util.Random;
import java.util.function.Consumer;

/**
 * UDP-Transport mit simuliertem Nachrichtenverlust.
 * ALLE Protokollnachrichten laufen durch send() -> Verlust gilt fuer jede Nachricht.
 * Monitor-Meldungen (monitor()) sind reine Messinstrumente und bewusst nicht verlustbehaftet.
 */
public final class Transport {

    private final DatagramSocket socket;
    private final Config cfg;
    private final Stats stats;
    private final Random rnd = new Random();

    public Transport(int port, Config cfg, Stats stats) throws SocketException {
        this.socket = new DatagramSocket(port);   // bindet auf alle Interfaces
        this.cfg = cfg;
        this.stats = stats;
    }

    public void send(int to, Message m, boolean isCore) {
        stats.countSend(m.type, isCore);
        if (rnd.nextDouble() >= cfg.delivery) {   // simulierter Verlust
            stats.dropped++;
            return;
        }
        try {
            byte[] data = m.toBytes();
            socket.send(new DatagramPacket(data, data.length, cfg.nodes.get(to)));
        } catch (IOException e) {
            System.err.println("Sendefehler an " + to + ": " + e.getMessage());
        }
    }

    public void monitor(String line) {
        if (cfg.monitor == null) return;
        try {
            byte[] data = line.getBytes(StandardCharsets.UTF_8);
            socket.send(new DatagramPacket(data, data.length, cfg.monitor));
        } catch (IOException ignored) { }
    }

    /**
     * @param handler        Protokollnachrichten
     * @param controlHandler Demo-Steuerbefehle ("CTL|crash"), kommen von mutex.Ctl, nicht von anderen Nodes
     */
    public void startReceiver(Consumer<Message> handler, Consumer<String> controlHandler) {
        Thread t = new Thread(() -> {
            byte[] buf = new byte[1024];
            while (!socket.isClosed()) {
                try {
                    DatagramPacket p = new DatagramPacket(buf, buf.length);
                    socket.receive(p);
                    String text = new String(p.getData(), 0, p.getLength(), StandardCharsets.UTF_8).trim();
                    if (text.startsWith("CTL|")) {
                        controlHandler.accept(text.substring(4));
                        continue;
                    }
                    handler.accept(Message.parse(p.getData(), p.getLength()));
                } catch (Exception e) {
                    if (!socket.isClosed()) System.err.println("Empfangsfehler: " + e.getMessage());
                }
            }
        }, "udp-receiver");
        t.setDaemon(true);
        t.start();
    }
}
