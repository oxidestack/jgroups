package org.example;

import org.jgroups.*;
import org.jgroups.protocols.*;
import org.jgroups.stack.IpAddress;
import org.jgroups.stack.Protocol;
import org.jgroups.util.*;

import javax.sql.DataSource;
import java.io.*;
import java.lang.reflect.*;
import java.net.InetAddress;
import java.net.Inet6Address;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.sql.*;
import java.util.*;

/** Prints what 5.3.16 does, one {@code key = value} a line; the Rust test makes the same calls on the port. */
public class FilePing {
    static final List<String> out = new ArrayList<>();
    static final List<String> trace = new ArrayList<>();
    static List<String[]> rows = new ArrayList<>();

    static void say(String key, Object value) {
        out.add(key + " = " + String.valueOf(value).replace("\\", "\\\\").replace("\n", "\\n").replace("\r", "\\r"));
    }

    static <T> T proxy(Class<T> type, InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, handler));
    }

    static DataSource dataSource() {
        return proxy(DataSource.class, (p, m, a) -> m.getName().equals("getConnection") ? connection() : null);
    }

    static Connection connection() {
        return proxy(Connection.class, (p, m, a) -> m.getName().equals("prepareStatement") ? statement((String) a[0]) : null);
    }

    static PreparedStatement statement(String sql) {
        TreeMap<Integer, String> params = new TreeMap<>();
        return proxy(PreparedStatement.class, (p, m, a) -> {
            switch (m.getName()) {
                case "setString", "setBoolean" -> params.put((Integer) a[0], String.valueOf(a[1]));
                case "execute", "executeUpdate", "executeQuery" -> {
                    trace.add(sql + " " + params.values());
                    if (m.getName().equals("executeQuery"))
                        return resultSet();
                    return m.getName().equals("execute") ? (Object) false : (Object) 1;
                }
                default -> { }
            }
            return null;
        });
    }

    static ResultSet resultSet() {
        Iterator<String[]> it = new ArrayList<>(rows).iterator();
        String[][] row = new String[1][];
        return proxy(ResultSet.class, (p, m, a) -> switch (m.getName()) {
            case "next" -> {
                if (!it.hasNext())
                    yield false;
                row[0] = it.next();
                yield true;
            }
            case "getString" -> row[0][(Integer) a[0] - 1];
            case "getBoolean" -> Boolean.parseBoolean(row[0][(Integer) a[0] - 1]);
            default -> null;
        });
    }

    static final Address A = new org.jgroups.util.UUID(1, 0), B = new org.jgroups.util.UUID(2, 0), C = new org.jgroups.util.UUID(3, 0);
    static final Map<Address, PhysicalAddress> physical = new TreeMap<>();

    /** The protocols below: the transport's address cache, and what is sent. */
    static class Below extends Protocol {
        @SuppressWarnings("unchecked")
        public Object down(Event e) {
            switch (e.getType()) {
                case Event.GET_PHYSICAL_ADDRESS:
                    return physical.get((Address) e.getArg());
                case Event.GET_LOGICAL_PHYSICAL_MAPPINGS:
                    return new TreeMap<>(physical);
                case Event.ADD_PHYSICAL_ADDRESS:
                    Tuple<Address, PhysicalAddress> t = e.getArg();
                    trace.add("learn " + text(t.getVal1()) + " " + t.getVal2());
                    return true;
                default:
                    return null;
            }
        }

        public Object down(Message msg) {
            try {
                List<PingData> data = Discovery.deserialize(msg.getArray(), msg.getOffset(), msg.getLength());
                StringBuilder sb = new StringBuilder("send ").append(msg.getDest() == null ? "all" : text(msg.getDest()));
                for (PingData d : data)
                    sb.append(' ').append(data(d));
                trace.add(sb.toString());
            } catch (Exception ex) {
                throw new RuntimeException(ex);
            }
            return null;
        }
    }

    static String text(Address a) {
        return a instanceof org.jgroups.util.UUID u ? u.toStringLong() : String.valueOf(a);
    }

    static String data(PingData d) {
        return "(" + text(d.getAddress()) + " " + d.getLogicalName() + " " + d.getPhysicalAddr() + (d.isCoord() ? " coord" : "")
                + (d.isServer() ? " server" : "") + ")";
    }

    static class Jdbc extends JDBC_PING2 {
        Jdbc() throws Exception {
            setDataSource(dataSource());
            local_addr = A;
            cluster_name = "c";
            down_prot = new Below();
            setId((short) 75);
            timer = new TimeScheduler3();
            // the first run is up to sleep_time away: the statements of a step are the step's own
            info_writer_max_writes_after_view = 1;
            info_writer_sleep_time = 1_000_000_000_000L;
        }

        void set(View next, boolean coord) {
            view = next;
            is_coord = coord;
        }

        void schema() {
            createSchema();
        }

        void stopTimer() {
            timer.stop();
        }

        void step(String name, View next, View old, boolean coordChanged) {
            view = next;
            is_coord = next.getCoord().equals(local_addr);
            handleView(next, old, coordChanged);
            flush(name);
        }

        void find(String name, boolean initial) {
            Responses rsps = new Responses(0, initial, 16);
            findMembers(null, initial, rsps);
            List<String> got = new ArrayList<>();
            for (PingData d : rsps)
                got.add(data(d));
            flush(name);
            say(name + ".responses", got);
        }
    }

    static void flush(String name) {
        int i = 0;
        for (String line : trace)
            say(name + "." + (i++), line);
        trace.clear();
    }

    static String[] row(Address a, String name, String ip, boolean coord) {
        return new String[]{Util.addressToString(a), name, ip, String.valueOf(coord)};
    }

    static class Text extends FILE_PING {
        static String filename(Address a) {
            return addressToFilename(a);
        }

        String write(List<PingData> list) throws Exception {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            write(list, bytes);
            return bytes.toString(StandardCharsets.ISO_8859_1);
        }

        List<PingData> readText(String text) {
            return read(new ByteArrayInputStream(text.getBytes(StandardCharsets.UTF_8)));
        }
    }

    static void properties(String prefix, Protocol p, Class<?> from) throws Exception {
        List<String> found = new ArrayList<>();
        for (Field f : from.getDeclaredFields()) {
            if (f.getAnnotation(org.jgroups.annotations.Property.class) == null)
                continue;
            f.setAccessible(true);
            found.add(f.getName() + " = " + String.valueOf(f.get(p)));
        }
        Collections.sort(found);
        for (String line : found) {
            int at = line.indexOf(" = ");
            say(prefix + "." + line.substring(0, at), line.substring(at + 3));
        }
    }

    public static void main(String[] args) {
        try {
            record(args[0]);
        } catch (Throwable t) {
            t.printStackTrace();
            System.exit(1);
        }
        System.exit(0);
    }

    static void record(String file) throws Exception {
        properties("file_ping", new FILE_PING(), FILE_PING.class);
        properties("jdbc_ping2", new JDBC_PING2(), JDBC_PING2.class);

        ExtendedUUID ext = new ExtendedUUID(1, 0);
        ext.put("k", new byte[]{1});
        say("equals.uuid_extended", A.equals(ext));
        say("equals.extended_uuid", ext.equals(A));
        say("equals.hash", A.hashCode() == ext.hashCode());

        org.jgroups.util.UUID high = new org.jgroups.util.UUID(0xfedcba9876543210L, 0x0123456789abcdefL);
        say("string.uuid", Util.addressToString(high));
        say("string.extended", Util.addressToString(ext));
        for (String[] ip : new String[][]{{"10.1.2.3", "7800"}, {"127.0.0.1", "0"}, {"::1", "7800"}, {"2001:db8::ff00:42:8329", "65535"},
                {"fe80::1%1", "7800"}, {"::ffff:10.0.0.1", "1"}}) {
            IpAddress a = new IpAddress(ip[0], Integer.parseInt(ip[1]));
            say("string.ip." + ip[0], Util.addressToString(a));
        }
        for (String s : new String[]{"uuid://fedcba98-7654-3210-0123-456789abcdef", "uuid://1-2-3-4-5", "ip://10.1.2.3:7800",
                "ip://0:0:0:0:0:0:0:1:7800", "ip://[::1]:7801", "nonsense"}) {
            Address a = Util.addressFromString(s);
            say("parse." + s, a == null ? null : a.getClass().getSimpleName() + " " + text(a));
        }

        Text files = new Text();
        NameCache.add(A, "A");
        NameCache.add(B, "n<a>:\"/\\|?*me");
        say("filename.plain", Text.filename(A));
        say("filename.special", Text.filename(B));
        say("filename.nameless", Text.filename(C));
        say("file.write", files.write(List.of(
                new PingData(A, true, "A", new IpAddress("10.0.0.1", 7800)).coord(true),
                new PingData(B, true, "B", new IpAddress("::1", 7801)),
                new PingData(C, true, null, new IpAddress("10.0.0.3", 7800)))));
        List<PingData> read = files.readText("A 00000000-0000-0001-0000-000000000000 10.0.0.1:7800 T\n"
                + "  B\t7 10.0.0.2:7801 f \r\nbad not-a-uuid 10.0.0.3:1 F\nD 00000000-0000-0004-0000-000000000000 10.0.0.4:2 t\ntrailing 5");
        for (int i = 0; i < read.size(); i++)
            say("file.read." + i, data(read.get(i)));

        NameCache.add(A, "A");
        NameCache.add(B, "B");
        NameCache.add(C, "C");
        physical.put(A, new IpAddress("10.0.0.1", 7800));
        physical.put(B, new IpAddress("10.0.0.2", 7800));
        physical.put(C, new IpAddress("10.0.0.3", 7800));

        Jdbc j = new Jdbc();
        j.removeAllDataOnViewChange(true);
        j.schema();
        flush("init");

        rows = new ArrayList<>();
        j.find("find_empty", true);
        rows = new ArrayList<>(List.of(row(B, "B", "10.0.0.2:7800", true), row(C, "C", "10.0.0.3:7800", false)));
        j.find("find_with_coord", true);
        rows = new ArrayList<>(List.of(row(A, "A", "10.0.0.1:7800", true), row(B, "B", "10.0.0.2:7800", false)));
        j.find("find_own_coord_row", true);
        j.find("find_again_own_row", false);
        rows = new ArrayList<>(Collections.singletonList(row(A, "A", "10.0.0.9:7800", true)));
        j.find("find_own_row_old_address", true);

        View ab = View.create(A, 2, A, B), abc = View.create(A, 1, A, B, C), ba = View.create(B, 3, B, A);
        rows = new ArrayList<>();
        j.step("view_coord_member_left", ab, abc, false);
        j.step("view_lost_coordinator", ba, ab, true);
        j.removeAllDataOnViewChange(false);
        j.step("view_keep_data", View.create(A, 4, A), ba, true);
        j.removeOldCoordsOnViewChange(true);
        j.step("view_old_coord_removed", View.create(A, 5, A, C), View.create(B, 4, B, A), true);

        rows = new ArrayList<>(Collections.singletonList(row(B, "B", "10.0.0.2:7800", false)));
        j.writeDataOnFind(true);
        j.set(ab, true);
        j.find("find_write_data", false);

        j.stop();
        flush("stop");
        j.stopTimer();

        Files.write(Path.of(file), out);
    }
}
