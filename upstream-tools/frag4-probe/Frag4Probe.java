import org.jgroups.*;
import org.jgroups.conf.ClassConfigurator;
import org.jgroups.protocols.FRAG4;
import org.jgroups.protocols.FragHeader;
import org.jgroups.protocols.UnicastHeader3;
import org.jgroups.stack.Protocol;
import org.jgroups.util.*;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;

/**
 * What FRAG4 of the real JGroups does to a message: one case per line group on stdout, every message as the two bytes
 * of its type followed by what {@code Message.writeTo} writes.
 */
public class Frag4Probe {
    static final class Capture extends Protocol {
        final List<byte[]> down = new ArrayList<>(), up = new ArrayList<>();

        public Object down(Message msg) {
            down.add(wire(msg));
            return null;
        }

        public Object up(Message msg) {
            up.add(wire(msg));
            return null;
        }
    }

    static byte[] wire(Message msg) {
        try {
            ByteArrayDataOutputStream out = new ByteArrayDataOutputStream();
            out.writeShort(msg.getType());
            msg.writeTo(out);
            return java.util.Arrays.copyOf(out.buffer(), out.position());
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    static String hex(byte[] b) {
        StringBuilder s = new StringBuilder(b.length * 2);
        for (byte x : b) s.append(String.format("%02x", x & 0xff));
        return s.toString();
    }

    static byte[] pattern(int n) {
        byte[] b = new byte[n];
        for (int i = 0; i < n; i++) b[i] = (byte) (i % 251);
        return b;
    }

    static final DefaultMessageFactory FACTORY = new DefaultMessageFactory();

    static void run(String name, int fragSize, Message msg) throws Exception {
        FRAG4 frag = new FRAG4();
        frag.setFragSize(fragSize);
        Capture capture = new Capture();
        frag.setDownProtocol(capture);
        frag.setUpProtocol(capture);
        for (Class<?> c = FRAG4.class; c != null; c = c.getSuperclass()) {
            for (Field f : c.getDeclaredFields()) {
                if (f.getName().equals("msg_factory")) {
                    f.setAccessible(true);
                    f.set(frag, FACTORY);
                }
            }
        }
        // the original as it enters FRAG4, then what leaves it, then what the fragments make on the way up
        System.out.println(name + ".frag_size=" + fragSize);
        System.out.println(name + ".size=" + msg.size());
        System.out.println(name + ".length=" + msg.getLength());
        System.out.println(name + ".original=" + hex(wire(msg)));
        frag.down(msg);
        System.out.println(name + ".fragments=" + capture.down.size());
        for (int i = 0; i < capture.down.size(); i++) {
            System.out.println(name + ".fragment." + i + "=" + hex(capture.down.get(i)));
        }
        for (byte[] bytes : capture.down) {
            ByteArrayDataInputStream in = new ByteArrayDataInputStream(bytes);
            Message m = FACTORY.create(in.readShort());
            m.readFrom(in);
            if (m.getHeader(ClassConfigurator.getProtocolId(FRAG4.class)) == null) capture.up(m);
            else frag.up(m);
        }
        if (capture.up.size() != 1) throw new IllegalStateException(name + ": " + capture.up.size() + " messages came up");
        System.out.println(name + ".assembled=" + hex(capture.up.get(0)));
    }

    public static void main(String[] args) throws Exception {
        short frag4 = ClassConfigurator.getProtocolId(FRAG4.class);
        System.out.println("ids.proto.FRAG4=" + frag4);
        System.out.println("ids.msg.FRAG_MSG=" + Message.FRAG_MSG);
        System.out.println("ids.magic.FragHeader=" + ClassConfigurator.getMagicNumber(FragHeader.class));
        System.out.println("defaults.frag_size=" + new FRAG4().getFragSize());

        Address a = new UUID(0x0102030405060708L, 0x1112131415161718L);
        Address b = new UUID(0x2122232425262728L, 0x3132333435363738L);
        short unicast3 = ClassConfigurator.getProtocolId(org.jgroups.protocols.UNICAST3.class);

        Message m = new BytesMessage(null, pattern(250)).setSrc(a).setFlag(Message.Flag.OOB);
        m.putHeader(unicast3, UnicastHeader3.createDataHeader(7, (short) 3, true));
        run("bytes_multicast", 100, m);
        run("bytes_unicast_exact", 100, new BytesMessage(b, pattern(200)).setSrc(a));
        run("bytes_offset", 100, new BytesMessage(b, pattern(300), 17, 230).setSrc(a));
        run("bytes_under", 100, new BytesMessage(b, pattern(100)).setSrc(a));

        Address[] members = new Address[12];
        long[] seqnos = new long[24];
        for (int i = 0; i < members.length; i++) {
            members[i] = new UUID(0x0a0b0c0d00000000L, i + 1);
            seqnos[2 * i] = 1000 + i;
            seqnos[2 * i + 1] = 2000 + i;
        }
        Digest digest = new Digest(members, seqnos);
        Message o = new ObjectMessage(null, digest).setSrc(a).setFlag(Message.Flag.OOB);
        o.putHeader(unicast3, UnicastHeader3.createDataHeader(9, (short) 1, false));
        run("object_multicast", 100, o);
        run("object_unicast", 64, new ObjectMessage(b, digest).setSrc(a));
        SeqnoList seqnoList = new SeqnoList(2000, 1);
        for (int i = 1; i < 2000; i += 2) seqnoList.add(i);
        run("object_seqnos", 100, new ObjectMessage(b, seqnoList).setSrc(a));
    }
}
