import org.jgroups.*;
import org.jgroups.protocols.FRAG4;
import org.jgroups.protocols.RED;
import org.jgroups.util.Digest;
import org.jgroups.util.UUID;

import java.nio.file.Files;
import java.nio.file.Path;

/**
 * The Java member: {@code Node <config>}. Once the view has two members it sends the other one large messages, both as
 * bytes and as objects, and says what it got. It leaves once /tmp/leave exists.
 */
public class Node {
    static final int SIZE = 1_000_000, MEMBERS = 3000, BURST = 200, BURST_SIZE = 150_000;

    static byte[] pattern(int n) {
        byte[] b = new byte[n];
        for (int i = 0; i < n; i++) b[i] = (byte) (i % 251);
        return b;
    }

    static Digest digest() {
        Address[] members = new Address[MEMBERS];
        long[] seqnos = new long[2 * MEMBERS];
        for (int i = 0; i < MEMBERS; i++) {
            members[i] = new UUID(1, i + 1);
            seqnos[2 * i] = 1000 + i;
            seqnos[2 * i + 1] = 2000 + i;
        }
        return new Digest(members, seqnos);
    }

    static String check(Message msg) {
        if (msg.hasArray()) {
            byte[] want = pattern(msg.getLength());
            boolean same = java.util.Arrays.equals(msg.getArray(), msg.getOffset(), msg.getOffset() + msg.getLength(),
                                                   want, 0, want.length);
            return "bytes " + msg.getLength() + (same ? " ok" : " BAD");
        }
        Digest d = msg.getObject();
        long sum = 0;
        for (Digest.Entry e : d) sum += e.getHighestDeliveredSeqno() + e.getHighestReceivedSeqno();
        long want = 0;
        for (int i = 0; i < MEMBERS; i++) want += 3000 + 2 * i;
        return "object " + d.capacity() + (sum == want ? " ok" : " BAD");
    }

    public static void main(String[] args) throws Exception {
        JChannel ch = new JChannel(args[0]).name("java");
        ch.setReceiver(new Receiver() {
            public void receive(Message msg) {
                if (!msg.getSrc().equals(ch.getAddress()))
                    System.out.println("got " + (msg.getDest() == null ? "multicast " : "unicast ") + check(msg));
            }

            public void viewAccepted(View view) {
                System.out.println("view " + view.size() + " " + view.getMembers());
            }
        });
        ch.connect("frag4-join");
        boolean sent = false;
        while (!Files.exists(Path.of("/tmp/leave"))) {
            if (!sent && ch.getView().size() == 2) {
                Thread.sleep(500);
                Address peer = null;
                for (Address a : ch.getView().getMembers())
                    if (!a.equals(ch.getAddress())) peer = a;
                ch.send(new BytesMessage(null, pattern(SIZE)));
                ch.send(new BytesMessage(peer, pattern(SIZE)));
                ch.send(new ObjectMessage(null, digest()));
                ch.send(new ObjectMessage(peer, digest()));
                for (int i = 0; i < BURST; i++) ch.send(new BytesMessage(null, pattern(BURST_SIZE)));
                FRAG4 frag = ch.getProtocolStack().findProtocol(FRAG4.class);
                System.out.println("sent fragments=" + frag.getNumberOfSentFragments());
                sent = true;
            }
            if (Files.exists(Path.of("/tmp/report"))) {
                Files.move(Path.of("/tmp/report"), Path.of("/tmp/reported"));
                FRAG4 frag = ch.getProtocolStack().findProtocol(FRAG4.class);
                RED red = ch.getProtocolStack().findProtocol(RED.class);
                System.out.println("report received_fragments=" + frag.getNumberOfReceivedFragments() + " " + red);
            }
            Thread.sleep(100);
        }
        ch.close();
        System.out.println("left");
    }
}
