// What MFC of the real JGroups does with a sender's own credits and with a member that gives none back. stdout is
// tests/vectors/mfc.vectors, which tests/mfc_self_credit_test.rs reads; stderr also shows what a blocked receiver does,
// which jgroups-rs does not reproduce and no test asserts.

import java.net.InetAddress;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

import org.jgroups.BytesMessage;
import org.jgroups.JChannel;
import org.jgroups.Message;
import org.jgroups.Receiver;
import org.jgroups.protocols.*;
import org.jgroups.protocols.pbcast.*;
import org.jgroups.stack.IpAddress;
import org.jgroups.stack.Protocol;

public class MfcProbe {
    static final int MAX_CREDITS = 10_000, SIZE = 1_000, COUNT = 100;

    static JChannel channel(boolean tcp, int port, String cluster, boolean mfc, CountDownLatch gate, AtomicInteger got) throws Exception {
        List<Protocol> stack = new ArrayList<>(tcp
            ? Arrays.asList(new TCP().setBindAddress(InetAddress.getByName("127.0.0.1")).setBindPort(port),
                            new TCPPING().setInitialHosts2(List.of(new IpAddress("127.0.0.1", 7800))))
            : Arrays.asList(new SHARED_LOOPBACK(), new SHARED_LOOPBACK_PING()));
        stack.addAll(Arrays.asList(new NAKACK2(), new UNICAST3(), new STABLE(), new GMS().setJoinTimeout(1000).printLocalAddress(false)));
        if (mfc)
            stack.add(new MFC().setMaxCredits(MAX_CREDITS).setMinThreshold(0.2));
        JChannel ch = new JChannel(stack);
        ch.setReceiver(new Receiver() {
            public void receive(Message m) {
                if (gate != null) {
                    try { gate.await(); } catch (InterruptedException e) { return; }
                }
                // a member without MFC is handed the credit requests too
                if (m.getLength() == SIZE)
                    got.incrementAndGet();
            }
        });
        ch.connect(cluster);
        return ch;
    }

    static void run(boolean tcp, String name, boolean peer, boolean peerHasMfc, String blocked, boolean dontLoopback) throws Exception {
        String cluster = (tcp ? "tcp " : "shared_loopback ") + name;
        CountDownLatch gate = new CountDownLatch(1);
        AtomicInteger gotA = new AtomicInteger(), gotB = new AtomicInteger(), sent = new AtomicInteger();
        JChannel a = channel(tcp, 7800, cluster, true, blocked.equals("a") ? gate : null, gotA);
        JChannel b = peer ? channel(tcp, 7801, cluster, peerHasMfc, blocked.equals("b") ? gate : null, gotB) : null;
        if (a.view().size() != (peer ? 2 : 1))
            throw new IllegalStateException("no cluster: " + a.view());
        Thread sender = new Thread(() -> {
            try {
                for (int i = 0; i < COUNT; i++) {
                    Message m = new BytesMessage(null, new byte[SIZE]);
                    if (dontLoopback)
                        m.setFlag(Message.TransientFlag.DONT_LOOPBACK);
                    a.send(m);
                    sent.incrementAndGet();
                }
            } catch (Exception e) {
                System.err.println(e);
            }
        });
        sender.setDaemon(true);
        sender.start();
        sender.join(3000);
        boolean stalled = sender.isAlive();
        Thread.sleep(500);
        String line = cluster + " sent=" + sent + " stalled=" + stalled + " received_a=" + gotA + " received_b=" + gotB;
        (blocked.equals("none") ? System.out : System.err).println(line);
        gate.countDown();
        if (b != null)
            b.close();
        a.close();
        Thread.sleep(300);
    }

    public static void main(String[] args) throws Exception {
        for (boolean tcp : new boolean[]{false, true}) {
            run(tcp, "two_members", true, true, "none", false);
            run(tcp, "sole_member", false, false, "none", false);
            run(tcp, "dont_loopback", true, true, "none", true);
            run(tcp, "peer_without_mfc", true, false, "none", false);
            run(tcp, "blocked_peer", true, true, "b", false);
            run(tcp, "blocked_self", true, true, "a", false);
        }
    }
}
