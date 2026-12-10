package mutex;

import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;

/**
 * Schickt einer laufenden Node einen Demo-Befehl (crash | kill | status).
 * Gedacht fuer Nodes, die ohne eigenes Terminal laufen (run-local.sh).
 *
 * Start: java -cp out mutex.Ctl <id> <config> <befehl>
 */
public final class Ctl {

    public static void main(String[] args) throws Exception {
        if (args.length != 3) {
            System.err.println("Usage: java -cp out mutex.Ctl <id> <config> crash|kill|status");
            System.exit(1);
        }
        Config cfg = Config.load(args[1], args, 3);
        InetSocketAddress target = cfg.nodes.get(Integer.parseInt(args[0]));
        if (target == null) {
            System.err.println("Node " + args[0] + " nicht in " + args[1]);
            System.exit(1);
        }
        byte[] data = ("CTL|" + args[2]).getBytes(StandardCharsets.UTF_8);
        try (DatagramSocket s = new DatagramSocket()) {
            s.send(new DatagramPacket(data, data.length, target));
        }
        System.out.println("'" + args[2] + "' an Node " + args[0] + " gesendet");
    }
}
