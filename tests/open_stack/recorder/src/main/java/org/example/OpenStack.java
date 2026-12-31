package org.example;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.io.PrintStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import org.jgroups.Address;
import org.jgroups.BytesMessage;
import org.jgroups.Event;
import org.jgroups.Header;
import org.jgroups.JChannel;
import org.jgroups.Message;
import org.jgroups.conf.ClassConfigurator;
import org.jgroups.conf.ProtocolConfiguration;
import org.jgroups.conf.ProtocolStackConfigurator;
import org.jgroups.protocols.FRAG2;
import org.jgroups.protocols.MFC;
import org.jgroups.protocols.SHARED_LOOPBACK;
import org.jgroups.protocols.SHARED_LOOPBACK_PING;
import org.jgroups.protocols.UFC;
import org.jgroups.protocols.UNICAST3;
import org.jgroups.protocols.pbcast.GMS;
import org.jgroups.protocols.pbcast.NAKACK2;
import org.jgroups.protocols.pbcast.STABLE;
import org.jgroups.stack.AddressGenerator;
import org.jgroups.stack.Protocol;
import org.jgroups.stack.ProtocolStack;
import org.jgroups.stack.ProtocolStack.Position;
import org.jgroups.util.Bits;
import org.jgroups.util.ByteArrayDataOutputStream;
import org.jgroups.util.ExtendedUUID;
import org.jgroups.util.UUID;
import org.jgroups.util.Util;

/** Asks the real JGroups what tests/open_stack.rs expects; every answer is one "key=value" line. */
public class OpenStack {
    static final short PROT_ID=1025, MAGIC=1050;
    static PrintStream out;

    public static class TagHeader extends Header {
        String tag;
        public TagHeader() {}
        public TagHeader(String tag) {this.tag=tag;}
        public short getMagicId() {return MAGIC;}
        public Supplier<? extends Header> create() {return TagHeader::new;}
        public int serializedSize() {return Util.size(tag);}
        public void writeTo(DataOutput o) throws IOException {Bits.writeString(tag, o);}
        public void readFrom(DataInput in) throws IOException {tag=Bits.readString(in);}
    }

    public static class OtherHeader extends TagHeader {
        public short getMagicId() {return MAGIC;}
        public Supplier<? extends Header> create() {return OtherHeader::new;}
    }

    static final List<String> calls=Collections.synchronizedList(new ArrayList<>());

    /** Records what the stack calls on it, in order. */
    public static class Recorder extends Protocol {
        public void start() {calls.add(getName() + ".start");}
        public void stop() {calls.add(getName() + ".stop");}
        public Object down(Event e) {record(e); return down_prot.down(e);}
        public Object up(Event e) {record(e); return up_prot.up(e);}
        void record(Event e) {
            switch(e.getType()) {
                case Event.CONNECT: case Event.CONNECT_USE_FLUSH: case Event.CONNECT_WITH_STATE_TRANSFER:
                case Event.CONNECT_WITH_STATE_TRANSFER_USE_FLUSH: calls.add(getName() + ".CONNECT"); break;
                case Event.DISCONNECT: calls.add(getName() + ".DISCONNECT"); break;
                case Event.VIEW_CHANGE: calls.add(getName() + ".VIEW_CHANGE"); break;
                default:
            }
        }
    }
    public static class ABOVE_GMS extends Recorder {}
    public static class BELOW_GMS extends Recorder {}
    public static class ABOVE_TRANSPORT extends Recorder {}
    public static class TAG extends Protocol {}

    interface Call {Object run() throws Exception;}

    static void line(String key, Object value) {out.println(key + "=" + value);}

    /** The answer, or the exception's message. */
    static void ask(String key, Call c) {
        try {
            line(key, c.run());
        }
        catch(Throwable t) {
            line(key, t.getMessage().replace("\n", "\\n"));
        }
    }

    static Object add(int magic, Class<?> c) {ClassConfigurator.add((short)magic, c); return "ok";}
    static Object addProtocol(int id, Class<?> c) {ClassConfigurator.addProtocol((short)id, c); return "ok";}

    static Protocol[] base() {
        return new Protocol[]{new SHARED_LOOPBACK(), new SHARED_LOOPBACK_PING(), new NAKACK2(), new UNICAST3(), new STABLE(), new GMS()};
    }

    static String names(ProtocolStack st) {
        List<Protocol> l=st.getProtocols();
        Collections.reverse(l);
        return l.stream().map(Protocol::getName).collect(Collectors.joining(","));
    }

    /** The stack's protocols, bottom first, after `edit`. */
    static void edit(String key, java.util.function.Consumer<ProtocolStack> edit) throws Exception {
        try(JChannel ch=new JChannel(base())) {
            ask(key, () -> {edit.accept(ch.getProtocolStack()); return names(ch.getProtocolStack());});
        }
    }

    interface Edit {void on(ProtocolStack st) throws Exception;}
    static java.util.function.Consumer<ProtocolStack> e(Edit x) {
        return st -> {
            try {x.on(st);}
            catch(Exception ex) {throw new RuntimeException(ex.getMessage(), ex);}
        };
    }

    static String print(Address a) throws Exception {
        ByteArrayDataOutputStream o=new ByteArrayDataOutputStream();
        Util.writeAddress(a, o);
        return HexFormat.of().formatHex(o.buffer(), 0, o.position());
    }

    interface Generate {Address from(String name);}

    static Address generate(String name, Generate... gens) throws Exception {
        try(JChannel ch=new JChannel(base()).name(name)) {
            for(Generate g: gens)
                ch.addAddressGenerator(new AddressGenerator() {
                    public Address generateAddress() {throw new IllegalStateException("called without the name");}
                    public Address generateAddress(String n) {return g.from(n);}
                });
            ch.connect("generators");
            return ch.getAddress();
        }
    }

    static void unknown(String key, String name) {
        ask(key, () -> new JChannel(new java.io.ByteArrayInputStream(("<config><SHARED_LOOPBACK/><" + name + "/></config>").getBytes())));
    }

    public static void main(String[] args) throws Exception {
        out=new PrintStream(args[0]);

        // ClassConfigurator.create before and after registering
        ask("create.unregistered", () -> {
            try {return ClassConfigurator.create(MAGIC);}
            catch(ClassNotFoundException ex) {return ex.getMessage();}
        });
        ask("create.unassigned", () -> ClassConfigurator.create((short)50));
        ask("create.negative", () -> ClassConfigurator.create((short)-2));
        ask("create.above_100", () -> ClassConfigurator.create((short)101));
        ask("add.reserved", () -> add(1023, TagHeader.class));
        ask("add.mismatch", () -> add(1051, TagHeader.class));
        ask("magic.unregistered", () -> ClassConfigurator.getMagicNumber(TagHeader.class));
        ask("add", () -> add(MAGIC, TagHeader.class));
        ask("magic", () -> ClassConfigurator.getMagicNumber(TagHeader.class));
        ask("add.same_class", () -> add(MAGIC, TagHeader.class));
        ask("add.same_id", () -> add(MAGIC, OtherHeader.class));

        ask("add_protocol.reserved", () -> addProtocol(511, TAG.class));
        ask("protocol_id.unregistered", () -> ClassConfigurator.getProtocolId(TAG.class));
        ask("add_protocol", () -> addProtocol(PROT_ID, TAG.class));
        ask("protocol_id", () -> ClassConfigurator.getProtocolId(TAG.class));
        ask("protocol", () -> ClassConfigurator.getProtocol(PROT_ID).getName());
        ask("protocol.unregistered", () -> ClassConfigurator.getProtocol((short)1999));
        ask("protocol.ported", () -> ClassConfigurator.getProtocol((short)12).getName());
        ask("add_protocol.same_class", () -> addProtocol(1027, TAG.class));
        ask("add_protocol.same_id", () -> addProtocol(PROT_ID, ABOVE_GMS.class));

        // a header above 1024 in a message
        Message msg=new BytesMessage(new UUID(1, 2), "payload".getBytes()).setSrc(new UUID(3, 4))
            .putHeader(PROT_ID, new TagHeader("trace-1"));
        ByteArrayDataOutputStream o=new ByteArrayDataOutputStream();
        Util.writeMessage(msg, o, false);
        line("frame", HexFormat.of().formatHex(o.buffer(), 0, o.position()));

        // names a stack cannot load
        unknown("load.bare", "NOPE");
        unknown("load.qualified", "org.example.NOPE");
        ask("load.duplicate_id", () -> new JChannel(new SHARED_LOOPBACK(), new TAG(), new SHARED_LOOPBACK_PING(), new TAG()));

        // ProtocolStack edits
        edit("edit.none", e(st -> {}));
        edit("edit.insert_above_transport", e(st -> st.insertProtocol(new TAG(), Position.ABOVE, "SHARED_LOOPBACK")));
        edit("edit.insert_below_transport", e(st -> st.insertProtocol(new TAG(), Position.BELOW, "SHARED_LOOPBACK")));
        edit("edit.insert_above", e(st -> st.insertProtocol(new TAG(), Position.ABOVE, "NAKACK2")));
        edit("edit.insert_below", e(st -> st.insertProtocol(new TAG(), Position.BELOW, "NAKACK2")));
        edit("edit.insert_above_top", e(st -> st.insertProtocol(new TAG(), Position.ABOVE, "GMS")));
        edit("edit.insert_missing_neighbor", e(st -> st.insertProtocol(new TAG(), Position.ABOVE, "FRAG2")));
        edit("edit.insert_two", e(st -> {
            st.insertProtocol(new UFC(), Position.ABOVE, "GMS");
            st.insertProtocol(new MFC(), Position.ABOVE, "UFC");
        }));
        edit("edit.remove", e(st -> st.removeProtocol("STABLE")));
        edit("edit.remove_top", e(st -> st.removeProtocol("GMS")));
        edit("edit.remove_missing", e(st -> st.removeProtocol("FRAG2")));
        edit("edit.replace", e(st -> st.replaceProtocol(st.findProtocol("SHARED_LOOPBACK_PING"), new TAG())));
        edit("edit.replace_top", e(st -> st.replaceProtocol(st.findProtocol("GMS"), new FRAG2())));

        // the same stack from configurations
        List<ProtocolConfiguration> cfgs=List.of(
            new ProtocolConfiguration("SHARED_LOOPBACK", Map.of()), new ProtocolConfiguration("SHARED_LOOPBACK_PING", Map.of()),
            new ProtocolConfiguration(TAG.class.getName(), Map.of()),
            new ProtocolConfiguration("pbcast.NAKACK2", Map.of()), new ProtocolConfiguration("UNICAST3", Map.of()),
            new ProtocolConfiguration("pbcast.STABLE", Map.of()),
            new ProtocolConfiguration("org.jgroups.protocols.pbcast.GMS", Map.of("join_timeout", "${no.such.property:700}")));
        try(JChannel ch=new JChannel(new ProtocolStackConfigurator() {
            public String getProtocolStackString() {return null;}
            public List<ProtocolConfiguration> getProtocolStack() {return cfgs;}
        })) {
            line("configs", names(ch.getProtocolStack()));
            line("configs.join_timeout", ((GMS)ch.getProtocolStack().findProtocol(GMS.class)).getJoinTimeout());
        }

        // what a lone member's stack calls, connect to close
        try(JChannel ch=new JChannel(new SHARED_LOOPBACK(), new ABOVE_TRANSPORT(), new SHARED_LOOPBACK_PING(), new NAKACK2(),
                                     new UNICAST3(), new STABLE(), new BELOW_GMS(), new GMS(), new ABOVE_GMS())) {
            ch.connect("lifecycle");
            ch.disconnect();
        }
        line("lifecycle", String.join(",", calls));

        // address generators
        line("generator.one", print(generate("A", n -> new ExtendedUUID(0, 7).put("site", "x".getBytes()))));
        List<String> named=new ArrayList<>();
        generate("node-a", n -> {named.add(n); return new UUID(5, 6);});
        line("generator.name", String.join(",", named));
        line("generator.merged", print(generate("A", n -> new ExtendedUUID(0, 7).put("site", "x".getBytes()).setFlag((short)1),
            n -> new UUID(5, 6), n -> new ExtendedUUID(0, 8).put("rack", "r".getBytes()).put("site", "y".getBytes()).setFlag((short)4))));
        out.close();
        System.exit(0);
    }
}
