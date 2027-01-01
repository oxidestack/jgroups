// What FRAG2 of the pinned jar does with a FragHeader: one line per header handed to FRAG2.up(), lines of one case
// share a receiver. Payload of the fragment at index i is one letter, 'a' + i.
import java.util.logging.LogManager;
import org.jgroups.*;
import org.jgroups.protocols.*;
import org.jgroups.stack.Protocol;
import org.jgroups.util.UUID;

public class Frag2Probe {
    static Message delivered;
    static FRAG2 frag;
    static String name;
    static final Address SRC = UUID.randomUUID();

    static void receiver(String caseName) {
        name = caseName;
        frag = new FRAG2();
        frag.setUpProtocol(new Protocol() {
            public Object up(Message m) { delivered = m; return null; }
        });
    }

    static void send(long id, int index, int count) {
        delivered = null;
        Message m = new BytesMessage(null, new byte[]{(byte) ('a' + Math.max(0, index) % 26)}).setSrc(SRC);
        m.putHeader(frag.getId(), new FragHeader(id, index, count));
        String out;
        try {
            frag.up(m);
            out = delivered == null ? "nothing" : "delivered " + new String(delivered.getArray());
        } catch (Throwable t) {
            out = "threw " + t.getClass().getSimpleName();
        }
        System.out.println("case=" + name + " id=" + id + " index=" + index + " count=" + count + " -> " + out);
    }

    public static void main(String[] args) {
        LogManager.getLogManager().reset();
        receiver("negative-count"); send(1, 0, -1);
        receiver("zero-count"); send(1, 0, 0);
        receiver("max-count"); send(1, 0, Integer.MAX_VALUE);
        receiver("large-count"); send(1, 0, 100_000_000);
        receiver("negative-index"); send(1, -1, 2); send(1, 1, 2);
        receiver("index-at-count"); send(1, 2, 2); send(1, 0, 2); send(1, 1, 2);
        receiver("changed-count"); send(7, 0, 2); send(7, 2, 5); send(7, 1, 5);
        receiver("repeated-fragment"); send(8, 0, 2); send(8, 0, 2); send(8, 1, 2);
        receiver("out-of-order"); send(9, 2, 3); send(9, 0, 3); send(9, 1, 3);
    }
}
