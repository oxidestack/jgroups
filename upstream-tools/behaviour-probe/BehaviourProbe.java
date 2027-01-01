import org.jgroups.*;
import org.jgroups.conf.ClassConfigurator;
import org.jgroups.protocols.*;
import org.jgroups.protocols.pbcast.*;
import org.jgroups.stack.Configurator;
import org.jgroups.stack.IpAddress;
import org.jgroups.util.StackType;
import org.jgroups.stack.Protocol;
import org.jgroups.stack.ProtocolStack;
import org.jgroups.util.MessageBatch;
import org.jgroups.util.Util;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.Socket;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

/**
 * Prints what a jgroups node does, for tests/behaviour_5_3_test.rs:
 * {@code flags.<protocol>.<header type>.<ucast|mcast>=<flags>} of every control message three nodes send each other,
 * {@code time.<protocol>.<attribute>.<value>=<milliseconds>} of attributes given with a unit, and
 * {@code hosts.<value>=<addresses>} of TCPPING's host list ({@code ipv4hosts.} for a list that names IPv6 hosts
 * too), {@code tcp.<what>=<value>} of what TCP does with a raw peer, {@code name.connected} of setName on a
 * connected channel and {@code rtt.request|response=<frame>} of a round-trip-time exchange.
 */
public class BehaviourProbe {
    static final Set<String> SEEN = new ConcurrentSkipListSet<>();

    static final Set<String> DONT_BLOCK = new ConcurrentSkipListSet<>();
    /** Off while the scenario provokes the sends that the flags lines do not cover. */
    static volatile boolean record_flags = true;

    static final Class<?>[] PROTOCOLS = {GMS.class, NAKACK2.class, UNICAST3.class, STABLE.class, MERGE3.class,
        VERIFY_SUSPECT2.class, FD_ALL3.class, TCPPING.class};

    /** Sits on the transport: records what comes up and drops what the scenario asks it to. */
    static class Probe extends Protocol {
        final Set<Address> blocked = Collections.synchronizedSet(new HashSet<>());
        final AtomicBoolean drop_mcast = new AtomicBoolean(), drop_ucast = new AtomicBoolean();

        /** false: the message is lost here */
        boolean keep(Message msg) {
            if (blocked.contains(msg.src()))
                return false;
            for (Class<?> cl : PROTOCOLS) {
                Header hdr = msg.getHeader(ClassConfigurator.getProtocolId((Class<? extends Protocol>) cl));
                if (hdr == null)
                    continue;
                String type = type(hdr);
                if (record_flags)
                    SEEN.add("flags." + cl.getSimpleName() + "." + type + "." + (msg.dest() == null ? "mcast" : "ucast")
                    + "=" + msg.getFlags(false));
                if (cl == NAKACK2.class && type.equals("1") && drop_mcast.compareAndSet(true, false))
                    return false;
                if (cl == UNICAST3.class && type.equals("0") && drop_ucast.compareAndSet(true, false))
                    return false;
            }
            return true;
        }

        static String type(Header hdr) {
            for (Class<?> c = hdr.getClass(); c != null; c = c.getSuperclass())
                try {
                    Field f = c.getDeclaredField("type");
                    f.setAccessible(true);
                    return String.valueOf(f.get(hdr));
                }
                catch (NoSuchFieldException e) {
                    // the superclass may have it
                }
                catch (IllegalAccessException e) {
                    throw new IllegalStateException(e);
                }
            return "0";
        }

        /** what is sent: a transient flag never reaches the receiver */
        @Override
        public Object down(Message msg) {
            for (Class<?> cl : new Class<?>[]{UNICAST3.class, VERIFY_SUSPECT2.class, MERGE3.class}) {
                Header hdr = msg.getHeader(ClassConfigurator.getProtocolId((Class<? extends Protocol>) cl));
                if (hdr != null)
                    DONT_BLOCK.add("dont_block." + cl.getSimpleName() + "." + type(hdr) + "="
                        + msg.isFlagSet(Message.TransientFlag.DONT_BLOCK));
            }
            return down_prot.down(msg);
        }

        @Override
        public Object up(Message msg) {
            return keep(msg) ? up_prot.up(msg) : null;
        }

        @Override
        public void up(MessageBatch batch) {
            batch.removeIf(m -> !keep(m), true);
            if (!batch.isEmpty())
                up_prot.up(batch);
        }
    }

    static final String STACK = "<config xmlns=\"urn:org:jgroups\">"
        + "<TCP bind_addr=\"127.0.0.1\" bind_port=\"%d\" port_range=\"0\"/>"
        + "<TCPPING initial_hosts=\"127.0.0.1[7800],127.0.0.1[7801],127.0.0.1[7802]\" port_range=\"0\"/>"
        + "<MERGE3 min_interval=\"500\" max_interval=\"1000\"/>"
        + "<FD_ALL3 timeout=\"3000\" interval=\"500\"/>"
        + "<VERIFY_SUSPECT2 timeout=\"500\"/>"
        + "<pbcast.NAKACK2 use_mcast_xmit=\"false\" xmit_interval=\"300\"/>"
        + "<UNICAST3 xmit_interval=\"300\"/>"
        + "<pbcast.STABLE desired_avg_gossip=\"500\" max_bytes=\"1M\"/>"
        + "<pbcast.GMS join_timeout=\"1000\"/>"
        + "</config>";

    static JChannel node(int n, Probe probe) throws Exception {
        JChannel ch = new JChannel(new ByteArrayInputStream(String.format(STACK, 7800 + n).getBytes(StandardCharsets.UTF_8)));
        ch.getProtocolStack().insertProtocol(probe, ProtocolStack.Position.ABOVE, TCP.class);
        ch.connect("probe");
        return ch;
    }

    static void messages(JChannel... channels) throws Exception {
        for (JChannel ch : channels) {
            for (int i = 0; i < 3; i++) {
                ch.send(null, new byte[100]);
                for (Address member : ch.getView().getMembers())
                    if (!member.equals(ch.getAddress()))
                        ch.send(member, new byte[100]);
            }
        }
        Thread.sleep(2000);
    }

    static void scenario() throws Exception {
        Probe pa = new Probe(), pb = new Probe(), pc = new Probe();
        JChannel a = node(0, pa), b = node(1, pb), c = node(2, pc);
        Util.waitUntilAllChannelsHaveSameView(10000, 100, a, b, c);
        pb.drop_mcast.set(true);
        pb.drop_ucast.set(true);
        messages(a, b, c);
        b.down(new Event(Event.GET_VIEW_FROM_COORD));
        Thread.sleep(1000);
        // split c off and let MERGE3 join the two again
        pc.blocked.add(a.getAddress());
        pc.blocked.add(b.getAddress());
        pa.blocked.add(c.getAddress());
        pb.blocked.add(c.getAddress());
        Util.waitUntil(20000, 200, () -> a.getView().size() == 2 && c.getView().size() == 1);
        Thread.sleep(1000);
        Stream.of(pa, pb, pc).forEach(p -> p.blocked.clear());
        Util.waitUntilAllChannelsHaveSameView(30000, 200, a, b, c);
        messages(a, b, c);
        record_flags = false;
        // what the run above may not send: a verification, a request for the first seqno and its answer, a close
        VERIFY_SUSPECT2 verify = a.getProtocolStack().findProtocol(VERIFY_SUSPECT2.class);
        verify.up(new Event(Event.SUSPECT, List.of(b.getAddress())));
        UNICAST3 receiver = b.getProtocolStack().findProtocol(UNICAST3.class);
        receiver.removeReceiveConnection(a.getAddress());
        a.send(b.getAddress(), new byte[10]);
        Thread.sleep(1000);
        ((UNICAST3)a.getProtocolStack().findProtocol(UNICAST3.class)).sendClose(b.getAddress(), (short)999);
        Thread.sleep(500);
        record_flags = true;
        c.close();
        Util.waitUntilAllChannelsHaveSameView(10000, 100, a, b);
        Thread.sleep(1000);
        b.close();
        a.close();
    }

    /** Sets the attribute as the configurator does, without the protocol's checks against the others. */
    static void time(String protocol, Class<? extends Protocol> cl, String attribute, String value) throws Exception {
        Protocol p = cl.getDeclaredConstructor().newInstance();
        Map<String, String> props = new HashMap<>(Map.of(attribute, value));
        Configurator.resolveAndAssignFields(p, props, StackType.IPv4);
        Configurator.resolveAndInvokePropertyMethods(p, props, StackType.IPv4);
        Field f = Util.getField(cl, attribute);
        f.setAccessible(true);
        System.out.println("time." + protocol + "." + attribute + "." + value + "=" + f.get(p));
    }

    static void hosts(String value) throws Exception {
        hosts("hosts", value);
    }

    static void hosts(String key, String value) throws Exception {
        List<PhysicalAddress> list = new ArrayList<>();
        Util.parseCommaDelimitedHostsInto(list, new ArrayList<>(), value, 7800, 1, StackType.IPv4);
        StringJoiner out = new StringJoiner(",");
        for (PhysicalAddress a : list)
            out.add(((IpAddress) a).getIpAddress().getHostAddress() + ":" + ((IpAddress) a).getPort());
        System.out.println(key + "." + value.replace("\n", "\\n") + "=" + out);
    }

    static String hex(byte[] bytes) {
        StringBuilder sb = new StringBuilder();
        for (byte b : bytes)
            sb.append(String.format("%02x", b & 0xff));
        return sb.toString();
    }

    /** A connection as the peer 127.0.0.1:port would open it: the cookie, the version and its address. */
    static Socket dial(int to, int port) throws Exception {
        Socket sock = new Socket("127.0.0.1", to);
        sock.setSoTimeout(5000);
        DataOutputStream out = new DataOutputStream(sock.getOutputStream());
        IpAddress self = new IpAddress("127.0.0.1", port);
        out.write("bela".getBytes(StandardCharsets.US_ASCII));
        out.writeShort(Version.version);
        out.writeShort(self.serializedSize());
        self.writeTo(out);
        out.flush();
        return sock;
    }

    static byte[] frame(DataInputStream in) throws Exception {
        byte[] data = new byte[in.readInt()];
        in.readFully(data);
        return data;
    }

    static void transport() throws Exception {
        JChannel ch = new JChannel(new ByteArrayInputStream(("<config xmlns=\"urn:org:jgroups\">"
            + "<TCP bind_addr=\"127.0.0.1\" bind_port=\"7810\" port_range=\"0\" use_acks=\"true\" rtt.enabled=\"true\"/>"
            + "<TCPPING initial_hosts=\"127.0.0.1[7810]\" port_range=\"0\"/><pbcast.NAKACK2/><pbcast.GMS join_timeout=\"100\"/></config>").getBytes(StandardCharsets.UTF_8))).name("first");
        ch.connect("probe");
        ch.setName("second");
        System.out.println("name.connected=" + ch.getName());
        TCP tcp = ch.getProtocolStack().findProtocol(TCP.class);
        System.out.println("tcp.tcp_nodelay=" + tcp.tcpNodelay());
        System.out.println("tcp.peer_addr_read_timeout=" + tcp.getPeerAddrReadTimeout());

        // a peer that never says who it is
        try (Socket silent = new Socket("127.0.0.1", 7810)) {
            silent.setSoTimeout(5000);
            long start = System.currentTimeMillis();
            int read = silent.getInputStream().read();
            long took = System.currentTimeMillis() - start;
            System.out.println("tcp.silent_peer=" + (read == -1 && took >= 500 && took < 4000 ? "closed" : read + " after " + took));
        }

        // the server's address is the bigger one, so a second connection from the same peer is refused
        try (Socket first = dial(7810, 1)) {
            DataInputStream in = new DataInputStream(first.getInputStream());
            System.out.println("tcp.first_connection=" + hex(frame(in)));
            try (Socket again = dial(7810, 1)) {
                System.out.println("tcp.second_connection=" + hex(again.getInputStream().readAllBytes()));
            }

            Message req = new BytesMessage(null, new byte[3]).setSrc(new IpAddress("127.0.0.1", 1))
                .putHeader(ClassConfigurator.getProtocolId(TP.class), new TpHeader("probe", TpHeader.REQ, 7));
            req.setDest(ch.getAddress());
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            DataOutputStream out = new DataOutputStream(bytes);
            Util.writeMessage(req, out, false);
            DataOutputStream to = new DataOutputStream(first.getOutputStream());
            to.writeInt(bytes.size());
            to.write(bytes.toByteArray());
            to.flush();
            System.out.println("rtt.request=" + hex(bytes.toByteArray()));
            System.out.println("rtt.response=" + hex(frame(in)));
        }
        ch.close();
    }

    public static void main(String[] args) throws Exception {
        scenario();
        SEEN.forEach(System.out::println);
        DONT_BLOCK.forEach(System.out::println);

        String[] values = {"1500", "250ms", "2s", "1.5s", "2m", "1h", "3S"};
        for (String v : values) {
            time("FD_ALL3", FD_ALL3.class, "timeout", v);
            time("FD_ALL3", FD_ALL3.class, "interval", v);
            time("VERIFY_SUSPECT2", VERIFY_SUSPECT2.class, "timeout", v);
            time("MERGE3", MERGE3.class, "min_interval", v);
            time("MERGE3", MERGE3.class, "max_interval", v);
            time("MERGE3", MERGE3.class, "check_interval", v);
            time("pbcast.NAKACK2", NAKACK2.class, "xmit_interval", v);
            time("UNICAST3", UNICAST3.class, "xmit_interval", v);
            time("UNICAST3", UNICAST3.class, "conn_expiry_timeout", v);
            time("UNICAST3", UNICAST3.class, "conn_close_timeout", v);
            time("pbcast.STABLE", STABLE.class, "desired_avg_gossip", v);
            time("pbcast.GMS", GMS.class, "join_timeout", v);
            time("pbcast.GMS", GMS.class, "all_clients_retry_timeout", v);
            time("pbcast.GMS", GMS.class, "leave_timeout", v);
            time("pbcast.GMS", GMS.class, "view_ack_collection_timeout", v);
            time("pbcast.GMS", GMS.class, "merge_timeout", v);
        }

        for (String v : new String[]{"127.0.0.1", "127.0.0.1[7900]", "127.0.0.1,127.0.0.2[7900]",
            "127.0.0.1[7900] 127.0.0.2", "127.0.0.1[7900],\n127.0.0.2[7901]"})
            hosts(v);
        for (String v : new String[]{"::1[7900],127.0.0.1[7900]", "0:0:0:0:0:0:0:1"})
            hosts("ipv4hosts", v);
        transport();
        System.exit(0);
    }
}
