// What protocols of the real JGroups do with attributes. UNICAST3: its acks for single messages and for batches
// against ack_threshold, its requests for a connection's first message against sync_min_interval, what xmits_enabled
// turns off, and when max_retransmit_time closes a connection. It stands between two protocols of the probe, and its
// retransmit task is run by hand ("tick"), so nothing depends on timing except the steps that sleep.
// VERIFY_SUSPECT2, asked whether it is alive, answers as num_msgs and use_mcast_rsps say. NAKACK2 resends another
// member's messages and asks a random member for missing ones as discard_delivered_msgs and xmit_from_random_member
// say, and TCP closes a connection whose frame is longer than max_length. stdout is
// tests/vectors/attributes.vectors, which the tests of src/protocols/unicast3.rs, verify_suspect2.rs, nakack2.rs and
// src/transport/tcp read.
//
// A line is the settings, then one step, then what happened in it.

import java.util.ArrayList;
import java.util.List;
import java.util.StringJoiner;

import org.jgroups.*;
import org.jgroups.protocols.*;
import org.jgroups.protocols.pbcast.NAKACK2;
import org.jgroups.protocols.pbcast.NakAckHeader2;
import org.jgroups.stack.Protocol;
import org.jgroups.util.ByteArrayDataInputStream;
import org.jgroups.util.ByteArrayDataOutputStream;
import org.jgroups.util.MessageBatch;
import org.jgroups.util.SeqnoList;
import org.jgroups.util.UUID;
import org.jgroups.util.Util;

public class AttributeProbe {
    /** No tick of the retransmit task falls into a scenario. */
    static final long NEVER = 3_600_000;
    static final Address PEER = new UUID(0, 1), OTHER = new UUID(0, 2);

    /** Below UNICAST3: keeps what it sends. */
    public static class Below extends Protocol {
        final List<String> sent = new ArrayList<>();
        public Object down(Message m) {
            UnicastHeader3 h = m.getHeader(u.getId());
            String to = m.getDest().equals(PEER) ? "" : "other:";
            if (h == null)
                return null;
            switch (h.type()) {
                case UnicastHeader3.DATA: sent.add(to + "data" + h.seqno()); break;
                case UnicastHeader3.ACK: sent.add(to + "ack" + h.seqno()); break;
                case UnicastHeader3.SEND_FIRST_SEQNO: sent.add(to + "first?"); break;
                case UnicastHeader3.XMIT_REQ: SeqnoList l = m.getObject(); sent.add(to + "xmit" + l); break;
                case UnicastHeader3.CLOSE: sent.add(to + "close"); break;
            }
            return null;
        }
        public Object down(Event e) { return null; }
    }

    /** Above UNICAST3: takes everything. */
    public static class Above extends Protocol {
        public Object up(Message m) { return null; }
        public void up(MessageBatch b) { b.clear(); }
    }

    static String name;
    static JChannel ch;
    static Below below;
    static UNICAST3 u;

    static void open(String settings, UNICAST3 unicast) throws Exception {
        name = settings;
        below = new Below();
        u = unicast;
        u.setXmitInterval(NEVER);
        ch = new JChannel(new SHARED_LOOPBACK(), below, u, new Above());
        ch.connect("probe");
        Thread.sleep(300); // the retransmit task runs once at the start
        below.sent.clear();
    }

    static void close() { ch.close(); }

    static void step(String step) {
        StringJoiner out = new StringJoiner(" ");
        below.sent.forEach(out::add);
        below.sent.clear();
        System.out.println(name + "\t" + step + "\t" + (out.length() == 0 ? "-" : out));
    }

    static Message data(Address from, long seqno, boolean oob) {
        Message m = new BytesMessage(ch.getAddress(), new byte[1]).setSrc(from)
            .putHeader(u.getId(), UnicastHeader3.createDataHeader(seqno, (short) 0, seqno == 1));
        return oob ? m.setFlag(Message.Flag.OOB) : m;
    }

    static void one(long seqno) { u.up(data(PEER, seqno, false)); step("one " + seqno); }
    static void oneOob(long seqno) { u.up(data(PEER, seqno, true)); step("oob " + seqno); }

    static void batch(long from, long to) { u.up(make(from, to, false)); step("batch " + from + ".." + to); }

    /** One frame with OOB and regular messages: TP makes two batches of it, the OOB one first. */
    static void mixed(long from, long oobTo, long to) {
        u.up(make(from, oobTo, true));
        u.up(make(oobTo + 1, to, false));
        step("mixed " + from + ".." + oobTo + ".." + to);
    }

    static MessageBatch make(long from, long to, boolean oob) {
        MessageBatch b = new MessageBatch((int) (to - from + 1)).dest(ch.getAddress()).sender(PEER)
            .mode(oob ? MessageBatch.Mode.OOB : MessageBatch.Mode.REG);
        for (long s = from; s <= to; s++)
            b.add(data(PEER, s, oob));
        return b;
    }

    static void tick() { u.triggerXmit(); step("tick"); }
    static void sleep(long ms) throws Exception { Thread.sleep(ms); step("sleep " + ms); }

    static void send(Address to) { u.down(new BytesMessage(to, new byte[1])); step(to == PEER ? "send" : "send other"); }

    static void acks(int threshold) throws Exception {
        open("ack_threshold=" + threshold, new UNICAST3().setAckThreshold(threshold));
        one(1); one(2); tick(); tick();
        batch(3, 6); tick();
        batch(7, 11); tick();
        oneOob(12); tick();
        one(12); tick();          // a duplicate
        one(14); tick();          // leaves a gap
        batch(15, 19); tick();    // behind the gap
        one(13); tick();
        mixed(20, 24, 26); tick();
        mixed(27, 28, 33); tick();
        mixed(34, 38, 43); tick();
        batch(44, 143); tick();
        one(144);
        u.stop();
        step("stop");
        close();
    }

    static void firstSeqno(long interval) throws Exception {
        open("sync_min_interval=" + interval, new UNICAST3().setSyncMinInterval(interval));
        one(5); one(6); batch(7, 9);
        u.up(data(OTHER, 5, false)); step("one other 5");
        sleep(500);
        one(10);
        one(1); tick();
        close();
    }

    static void xmits(boolean enabled) throws Exception {
        UNICAST3 unicast = new UNICAST3().setXmitsEnabled(enabled);
        open("xmits_enabled=" + enabled, unicast);
        one(1); one(3); tick(); tick(); tick();
        send(PEER); tick(); tick(); tick();
        close();
    }

    /** The view has PEER in it and not OTHER. */
    static void nonMember(long time) throws Exception {
        UNICAST3 unicast = new UNICAST3().setMaxRetransmitTime(time);
        unicast.setConnCloseTimeout(1).setConnExpiryTimeout(0).setXmitsEnabled(false);
        open("max_retransmit_time=" + time, unicast);
        u.down(new Event(Event.VIEW_CHANGE, View.create(ch.getAddress(), 1, ch.getAddress(), PEER)));
        send(PEER); send(OTHER);
        sleep(50); tick(); connections();
        sleep(700); tick(); connections();
        send(OTHER); tick(); connections();
        close();
    }

    /** What answers ARE_YOU_DEAD, and what a suspicion sends. */
    static void verify(int numMsgs, boolean mcast) throws Exception {
        name = "num_msgs=" + numMsgs + ",use_mcast_rsps=" + mcast;
        List<String> sent = new ArrayList<>();
        Protocol low = new Protocol() {
            public Object down(Message m) {
                VERIFY_SUSPECT2.VerifyHeader h = m.getHeader(up_prot.getId());
                if (h != null)
                    sent.add(h + (m.getDest() == null ? " to all" : m.getDest().equals(PEER) ? " to peer" : " to ?") + " flags=" + m.getFlags());
                return null;
            }
            public Object down(Event e) { return null; }
        };
        VERIFY_SUSPECT2 v = new VERIFY_SUSPECT2();
        v.setValue("num_msgs", numMsgs).setValue("use_mcast_rsps", mcast);
        v.setTimeout(NEVER);
        ch = new JChannel(new SHARED_LOOPBACK(), low, v, new Above());
        ch.connect("probe");
        // the header's constants and constructor are not public: 1 is ARE_YOU_DEAD
        ByteArrayDataOutputStream header = new ByteArrayDataOutputStream(64);
        header.writeShort(1);
        Util.writeAddress(PEER, header);
        VERIFY_SUSPECT2.VerifyHeader asked = new VERIFY_SUSPECT2.VerifyHeader();
        asked.readFrom(new ByteArrayDataInputStream(header.buffer(), 0, header.position()));
        v.up(new EmptyMessage(ch.getAddress()).setSrc(PEER).putHeader(v.getId(), asked));
        for (String line : sent)
            System.out.println(name + "\tasked\t" + line);
        sent.clear();
        v.up(new Event(Event.SUSPECT, List.of(PEER)));
        for (String line : sent)
            System.out.println(name + "\tsuspect\t" + line);
        close();
    }

    static void connections() {
        System.out.println(name + "\tconnections\t" + u.getNumSendConnections());
    }

    /** Below NAKACK2: keeps what it sends of its own accord. */
    public static class Wire extends Protocol {
        final List<Message> sent = new ArrayList<>();
        public Object down(Message m) { synchronized (sent) { sent.add(m); } return null; }
        public Object down(Event e) { return null; }
    }

    static String who(Address a) {
        return a == null ? "all" : a.equals(PEER) ? "peer" : a.equals(OTHER) ? "other" : "self";
    }

    /** NAKACK2 of a member of [self, PEER, OTHER]: what OTHER gets when it asks for PEER's delivered messages, and whom
     * the member asks for the ones it misses. */
    static void nakack(boolean discard, boolean random) throws Exception {
        name = "discard_delivered_msgs=" + discard + ",xmit_from_random_member=" + random;
        Wire wire = new Wire();
        NAKACK2 n = new NAKACK2().setDiscardDeliveredMsgs(discard).setXmitFromRandomMember(random);
        n.setXmitInterval(10);
        n.setValue("use_mcast_xmit", false);
        ch = new JChannel(new SHARED_LOOPBACK(), wire, n, new Above());
        ch.connect("probe");
        Address self = ch.getAddress();
        n.down(new Event(Event.BECOME_SERVER));
        n.down(new Event(Event.VIEW_CHANGE, View.create(self, 1, self, PEER, OTHER)));
        n.down(new Event(Event.SET_DIGEST, new org.jgroups.util.Digest(new Address[]{self, PEER, OTHER}, new long[6])));
        for (long s = 1; s <= 3; s++)
            n.up(multicast(n, s));
        synchronized (wire.sent) { wire.sent.clear(); }
        SeqnoList asked = new SeqnoList(3, 1).add(1, 3);
        n.up(new ObjectMessage(self, asked).setSrc(OTHER).putHeader(n.getId(), NakAckHeader2.createXmitRequestHeader(PEER)));
        StringJoiner out = new StringJoiner(" ");
        synchronized (wire.sent) {
            for (Message m : wire.sent) {
                NakAckHeader2 h = m.getHeader(n.getId());
                if (h != null && h.getType() == NakAckHeader2.XMIT_RSP)
                    out.add(h.getSeqno() + ":from=" + who(m.getSrc()) + ":to=" + who(m.getDest()));
            }
            wire.sent.clear();
        }
        System.out.println(name + "\tresent\t" + (out.length() == 0 ? "-" : out));
        n.up(multicast(n, 5)); // 4 is missing
        Thread.sleep(1000);
        java.util.TreeSet<String> dests = new java.util.TreeSet<>();
        synchronized (wire.sent) {
            for (Message m : wire.sent) {
                NakAckHeader2 h = m.getHeader(n.getId());
                if (h != null && h.getType() == NakAckHeader2.XMIT_REQ)
                    dests.add(who(m.getDest()));
            }
        }
        System.out.println(name + "\tasks\t" + String.join(" ", dests));
        close();
    }

    static Message multicast(NAKACK2 n, long seqno) {
        return new BytesMessage(null, new byte[1]).setSrc(PEER).putHeader(n.getId(), NakAckHeader2.createMessageHeader(seqno));
    }

    /** Whether TCP reads on after a frame of `length` bytes: the connection is dialled by hand, as a member's is. */
    static void maxLength(int maxLength, int length) throws Exception {
        name = "max_length=" + maxLength;
        TCP tcp = new TCP();
        tcp.setBindAddr(java.net.InetAddress.getLoopbackAddress());
        tcp.setBindPort(0);
        tcp.setMaxLength(maxLength);
        ch = new JChannel(tcp);
        ch.connect("probe");
        org.jgroups.stack.IpAddress at = (org.jgroups.stack.IpAddress) ch.down(new Event(Event.GET_PHYSICAL_ADDRESS, ch.getAddress()));
        try (java.net.Socket s = new java.net.Socket(at.getIpAddress(), at.getPort())) {
            java.io.DataOutputStream out = new java.io.DataOutputStream(s.getOutputStream());
            out.write("bela".getBytes());
            out.writeShort(Version.version);
            out.writeShort(0); // what `writeAddress` writes before the address: its size
            new org.jgroups.stack.IpAddress(java.net.InetAddress.getLoopbackAddress(), s.getLocalPort()).writeTo(out);
            out.flush();
            s.setSoTimeout(500);
            java.io.DataInputStream in = new java.io.DataInputStream(s.getInputStream());
            try { in.readFully(new byte[in.readInt()]); } catch (java.net.SocketTimeoutException ignored) { }
            out.writeInt(length);
            out.write(new byte[length]);
            out.flush();
            String after = "open";
            try { if (in.read() < 0) after = "closed"; }
            catch (java.net.SocketTimeoutException ignored) { }
            catch (java.io.IOException e) { after = "closed"; }
            System.out.println(name + "\tframe " + length + "\t" + after);
        }
        close();
    }

    public static void main(String[] args) throws Exception {
        System.out.println("# UNICAST3 and VERIFY_SUSPECT2 of JGroups " + Version.printVersion() + ", upstream-tools/attribute-probe");
        acks(100); acks(5); acks(1); acks(0); acks(-1);
        firstSeqno(2000); firstSeqno(300); firstSeqno(0);
        xmits(true); xmits(false);
        nonMember(60000); nonMember(400); nonMember(0);
        verify(1, false); verify(3, false); verify(1, true); verify(2, true);
        nakack(true, false); nakack(false, false); nakack(true, true);
        maxLength(0, 2000); maxLength(1000, 1000); maxLength(1000, 1001);
        System.exit(0);
    }
}
