// When the real JGroups gives flow-control credits back: what a sender manages to send while a receiver blocks in the
// application, what returns its credits, and what happens to a blocked sender. stdout is
// tests/vectors/flow_control.vectors, which tests/flow_control_test.rs reads.

import java.net.InetAddress;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.jgroups.Address;
import org.jgroups.BytesMessage;
import org.jgroups.JChannel;
import org.jgroups.Message;
import org.jgroups.Receiver;
import org.jgroups.protocols.FRAG2;
import org.jgroups.protocols.*;
import org.jgroups.protocols.pbcast.*;
import org.jgroups.stack.IpAddress;
import org.jgroups.stack.Protocol;
import org.jgroups.util.MessageBatch;

public class FcProbe {
    static final int MAX_CREDITS = 10_000, SIZE = 1_000, COUNT = 100, REPLIES = 100;
    /** Longer than the probe: no credit request is ever due. */
    static final long NEVER = 60_000;

    /** An application's protocol above flow control that consumes every message. */
    public static class Sink extends Protocol {
        final AtomicInteger got;
        Sink(AtomicInteger got) { this.got = got; }
        public Object up(Message m) { got.incrementAndGet(); return null; }
        public void up(MessageBatch b) { got.addAndGet(b.size()); b.clear(); }
    }

    static class Member implements Receiver {
        final AtomicInteger got = new AtomicInteger(), replies = new AtomicInteger();
        final CountDownLatch gate = new CountDownLatch(1);
        volatile boolean blocked, throwing, replying;
        JChannel ch;

        public void receive(Message m) {
            if (blocked) {
                try { gate.await(); } catch (InterruptedException e) { return; }
            }
            if (m.getLength() == SIZE + 1) {
                replies.incrementAndGet();
                return;
            }
            got.incrementAndGet();
            if (replying) {
                try { ch.send(new BytesMessage(m.getSrc(), new byte[SIZE + 1])); } catch (Exception e) { System.err.println(e); }
            }
            if (throwing)
                throw new RuntimeException("receiver fails");
        }
    }

    static Member member(boolean tcp, int port, String cluster, long blockTime, Protocol top) throws Exception {
        List<Protocol> stack = new ArrayList<>(tcp
            ? Arrays.asList(new TCP().setBindAddress(InetAddress.getByName("127.0.0.1")).setBindPort(port),
                            new TCPPING().setInitialHosts2(List.of(new IpAddress("127.0.0.1", 7800))))
            : Arrays.asList(new SHARED_LOOPBACK(), new SHARED_LOOPBACK_PING()));
        stack.addAll(Arrays.asList(new NAKACK2(), new UNICAST3(), new STABLE(), new GMS().setJoinTimeout(1000).printLocalAddress(false),
                                   new UFC().setMaxCredits(MAX_CREDITS).setMinThreshold(0.2).setMaxBlockTime(blockTime),
                                   new MFC().setMaxCredits(MAX_CREDITS).setMinThreshold(0.2).setMaxBlockTime(blockTime)));
        if (top != null)
            stack.add(top);
        Member m = new Member();
        m.ch = new JChannel(stack);
        m.ch.setReceiver(m);
        m.ch.connect(cluster);
        return m;
    }

    static Thread sender(JChannel ch, Address dest, AtomicInteger sent) {
        Thread t = new Thread(() -> {
            try {
                for (int i = 0; i < COUNT; i++) {
                    ch.send(new BytesMessage(dest, new byte[SIZE]));
                    sent.incrementAndGet();
                }
            } catch (Exception e) {
                System.err.println(e);
            }
        });
        t.setDaemon(true);
        t.start();
        return t;
    }

    static void await(java.util.function.BooleanSupplier done) throws Exception {
        for (int i = 0; i < 500 && !done.getAsBoolean(); i++)
            Thread.sleep(10);
    }

    static void close(Member... members) {
        for (Member m : members)
            if (m != null)
                m.gate.countDown();
        for (int i = members.length - 1; i >= 0; i--)
            if (members[i] != null)
                members[i].ch.close();
    }

    /** A receiver that blocks: what gets sent until it is let go, and after. */
    static void blocked(String name, boolean tcp, boolean multicast, boolean self) throws Exception {
        String cluster = (tcp ? "tcp " : "shared_loopback ") + name;
        Member a = member(tcp, 7800, cluster, NEVER, null), b = member(tcp, 7801, cluster, NEVER, null);
        Member target = self ? a : b;
        target.blocked = true;
        AtomicInteger sent = new AtomicInteger();
        Thread t = sender(a.ch, multicast ? null : target.ch.getAddress(), sent);
        t.join(2000);
        String held = "sent=" + sent + " stalled=" + t.isAlive();
        target.gate.countDown();
        t.join(5000);
        await(() -> target.got.get() == COUNT);
        System.out.println(cluster + " " + held + " then_sent=" + sent + " received=" + target.got);
        close(a, b);
    }

    /** The same with max_block_time of 500 ms: whether credit requests let the sender past the first max_credits. */
    static void blockedShort(boolean tcp, boolean multicast) throws Exception {
        String cluster = (tcp ? "tcp " : "shared_loopback ") + (multicast ? "mfc" : "ufc") + "_credit_requests";
        Member a = member(tcp, 7800, cluster, 500, null), b = member(tcp, 7801, cluster, 500, null);
        b.blocked = true;
        AtomicInteger sent = new AtomicInteger();
        Thread t = sender(a.ch, multicast ? null : b.ch.getAddress(), sent);
        t.join(2200);
        System.err.println(cluster + " sent after 2.2 s: " + sent);
        System.out.println(cluster + " past_max_credits=" + (sent.get() > 10) + " bounded=" + (sent.get() <= 60));
        close(a, b);
    }

    /** A protocol above flow control consumes what arrives, or the receiver throws. */
    static void completes(String name, boolean tcp, boolean multicast, boolean consume) throws Exception {
        String cluster = (tcp ? "tcp " : "shared_loopback ") + name;
        AtomicInteger sunk = new AtomicInteger();
        Member a = member(tcp, 7800, cluster, NEVER, null), b = member(tcp, 7801, cluster, NEVER, consume ? new Sink(sunk) : null);
        b.throwing = !consume;
        AtomicInteger sent = new AtomicInteger();
        Thread t = sender(a.ch, multicast ? null : b.ch.getAddress(), sent);
        t.join(5000);
        await(() -> (consume ? sunk : b.got).get() == COUNT);
        System.out.println(cluster + " sent=" + sent + " stalled=" + t.isAlive() + " received=" + (consume ? sunk : b.got));
        close(a, b);
    }

    /** The sender waits for credits and its channel is closed, or the member it waits for leaves. */
    static void unblocked(String name, boolean tcp, boolean multicast, boolean closeSender) throws Exception {
        String cluster = (tcp ? "tcp " : "shared_loopback ") + name;
        Member a = member(tcp, 7800, cluster, NEVER, null), b = member(tcp, 7801, cluster, NEVER, null);
        b.blocked = true;
        AtomicInteger sent = new AtomicInteger();
        Thread t = sender(a.ch, multicast ? null : b.ch.getAddress(), sent);
        t.join(1000);
        boolean stalled = t.isAlive();
        Thread closer = new Thread(() -> (closeSender ? a : b).ch.close());
        closer.setDaemon(true);
        closer.start();
        t.join(10_000);
        System.out.println(cluster + " stalled=" + stalled + " released=" + !t.isAlive());
        a.gate.countDown();
        b.gate.countDown();
        closer.join(5000);
        (closeSender ? b : a).ch.close();
    }

    /** Both members send from their receive callbacks while both flood each other. */
    static void replies(String name, boolean tcp, boolean both) throws Exception {
        String cluster = (tcp ? "tcp " : "shared_loopback ") + name;
        Member a = member(tcp, 7800, cluster, 500, null), b = member(tcp, 7801, cluster, 500, null);
        b.replying = true;
        a.replying = both;
        AtomicInteger sentA = new AtomicInteger(), sentB = new AtomicInteger();
        Thread ta = sender(a.ch, b.ch.getAddress(), sentA);
        Thread tb = both ? sender(b.ch, a.ch.getAddress(), sentB) : null;
        await(() -> a.replies.get() == REPLIES && (!both || b.replies.get() == REPLIES));
        for (int i = 0; i < 100 && a.replies.get() + (both ? b.replies.get() : 0) < REPLIES * (both ? 2 : 1); i++)
            Thread.sleep(500);
        System.out.println(cluster + " replies_a=" + a.replies + " replies_b=" + b.replies);
        close(a, b);
    }

    /** Messages larger than max_credits, fragmented above flow control; and a member that discards its own copies. */
    static void large(boolean tcp, boolean multicast, boolean self) throws Exception {
        String cluster = (tcp ? "tcp " : "shared_loopback ") + (multicast ? "mfc" : "ufc") + "_fragmented_" + (self ? "self" : "peer");
        Member a = member(tcp, 7800, cluster, NEVER, new FRAG2().setFragSize(1000));
        Member b = member(tcp, 7801, cluster, NEVER, new FRAG2().setFragSize(1000));
        Member target = self ? a : b;
        AtomicInteger sent = new AtomicInteger();
        Address dest = multicast ? null : target.ch.getAddress();
        Thread t = new Thread(() -> {
            try {
                for (int i = 0; i < 4; i++) {
                    a.ch.send(new BytesMessage(dest, new byte[25_000]));
                    sent.incrementAndGet();
                }
            } catch (Exception e) {
                System.err.println(e);
            }
        });
        t.setDaemon(true);
        t.start();
        t.join(5000);
        await(() -> target.got.get() == 4);
        System.out.println(cluster + " sent=" + sent + " stalled=" + t.isAlive() + " received=" + target.got);
        close(a, b);
    }

    static void discardsOwn(boolean tcp) throws Exception {
        String cluster = (tcp ? "tcp " : "shared_loopback ") + "mfc_discards_own";
        Member a = member(tcp, 7800, cluster, NEVER, null), b = member(tcp, 7801, cluster, NEVER, null);
        a.ch.setDiscardOwnMessages(true);
        AtomicInteger sent = new AtomicInteger();
        Thread t = sender(a.ch, null, sent);
        t.join(5000);
        await(() -> b.got.get() == COUNT);
        System.out.println(cluster + " sent=" + sent + " stalled=" + t.isAlive() + " received_a=" + a.got + " received_b=" + b.got);
        close(a, b);
    }

    static void defaults() {
        for (FlowControl p : new FlowControl[]{new UFC(), new MFC()}) {
            try {
                p.init();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
            System.out.println("defaults " + p.getClass().getSimpleName() + " max_credits=" + p.getMaxCredits() + " max_block_time="
                + p.getMaxBlockTime() + " min_threshold=" + p.getMinThreshold() + " min_credits=" + p.getMinCredits());
        }
    }

    public static void main(String[] args) throws Exception {
        defaults();
        for (boolean tcp : new boolean[]{false, true}) {
            for (boolean multicast : new boolean[]{true, false}) {
                String p = multicast ? "mfc" : "ufc";
                blocked(p + "_blocked_peer", tcp, multicast, false);
                blocked(p + "_blocked_self", tcp, multicast, true);
                blockedShort(tcp, multicast);
                completes(p + "_consumed_above", tcp, multicast, true);
                completes(p + "_receiver_throws", tcp, multicast, false);
                unblocked(p + "_sender_closes", tcp, multicast, true);
                unblocked(p + "_member_leaves", tcp, multicast, false);
            }
            for (boolean multicast : new boolean[]{true, false}) {
                large(tcp, multicast, false);
                large(tcp, multicast, true);
            }
            discardsOwn(tcp);
            replies("reply_from_callback", tcp, false);
            replies("replies_from_both_callbacks", tcp, true);
        }
        System.exit(0);
    }
}
