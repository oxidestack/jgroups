import org.jgroups.JChannel;
import org.jgroups.annotations.Component;
import org.jgroups.annotations.Property;
import org.jgroups.conf.AttributeType;
import org.jgroups.conf.PropertyConverter;
import org.jgroups.conf.PropertyConverters;
import org.jgroups.stack.Configurator;
import org.jgroups.stack.Protocol;
import org.jgroups.stack.ProtocolStack;
import org.jgroups.util.Util;

import java.io.ByteArrayInputStream;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;

/**
 * Records what JGroups does with a stack configuration, tab separated:
 * {@code attr} every attribute of a protocol, {@code subst}/{@code bytes}/{@code time} value syntax,
 * {@code spec}/{@code stack} a channel's effective attributes, {@code error} a refusal.
 */
public class StackProbe {
    static final String[] PROTOCOLS = {
        "TCP", "TCPPING", "JDBC_PING2", "FILE_PING", "dns.DNS_PING", "RED", "MERGE3", "FD_SOCK2", "FD_ALL3",
        "VERIFY_SUSPECT2", "pbcast.NAKACK2", "UNICAST3", "pbcast.STABLE", "pbcast.GMS", "UFC", "MFC", "FRAG2", "FRAG4",
        "SHARED_LOOPBACK", "SHARED_LOOPBACK_PING"};

    public static void main(String[] args) throws Exception {
        switch (args[0]) {
            case "attributes" -> attributes();
            case "values" -> values();
            case "spec" -> spec(args[1], args[2]);
            case "error" -> error(args[1], args[2]);
            default -> throw new IllegalArgumentException(args[0]);
        }
        System.exit(0);
    }

    static void line(String... parts) {
        System.out.println(String.join("\t", parts).replace("\n", "\\n"));
    }

    static String shortName(String name) {
        return name.substring(name.lastIndexOf('.') + 1);
    }

    static void attributes() throws Exception {
        for (String name : PROTOCOLS) {
            Class<?> cls = Class.forName("org.jgroups.protocols." + name);
            Map<String, String> out = new TreeMap<>();
            declared(cls, "", out);
            components(cls, "", out);
            out.forEach((attr, type) -> line("attr", shortName(name), attr, type));
        }
    }

    static void components(Class<?> cls, String prefix, Map<String, String> out) throws Exception {
        for (Class<?> c = cls; c != null && c != Object.class; c = c.getSuperclass()) {
            for (Field f : c.getDeclaredFields()) {
                Component component = f.getAnnotation(Component.class);
                if (component == null)
                    continue;
                String name = component.name().isEmpty() ? f.getName() : component.name();
                List<Class<?>> types = new ArrayList<>();
                if (f.getType().getSimpleName().equals("Bundler")) {
                    types.add(Class.forName("org.jgroups.protocols.TransferQueueBundler"));
                    types.add(Class.forName("org.jgroups.protocols.PerDestinationBundler"));
                } else
                    types.add(f.getType());
                for (Class<?> type : types) {
                    declared(type, prefix + name + ".", out);
                    components(type, prefix + name + ".", out);
                }
            }
        }
    }

    /** The attributes of one class, with the type their value is converted to. */
    static void declared(Class<?> cls, String prefix, Map<String, String> out) {
        for (Class<?> c = cls; c != null && c != Object.class; c = c.getSuperclass()) {
            for (Field f : c.getDeclaredFields()) {
                Property p = f.getAnnotation(Property.class);
                if (p != null) {
                    String name = p.name().isEmpty() ? f.getName() : p.name();
                    out.putIfAbsent(prefix + name, type(f.getType(), p));
                }
            }
            for (Method m : c.getDeclaredMethods()) {
                Property p = m.getAnnotation(Property.class);
                if (p != null && m.getParameterCount() == 1) {
                    String name = p.name().isEmpty() ? Util.methodNameToAttributeName(m.getName()) : p.name();
                    out.putIfAbsent(prefix + name, type(m.getParameterTypes()[0], p));
                }
            }
        }
    }

    static String type(Class<?> t, Property p) {
        String converter = p.converter() == PropertyConverters.Default.class ? "" : ":" + p.converter().getSimpleName();
        if (t.isEnum()) {
            StringJoiner values = new StringJoiner(",");
            for (Object o : t.getEnumConstants())
                values.add(((Enum<?>) o).name());
            return "enum(" + values + ")" + converter;
        }
        if ((t == int.class || t == long.class) && p.type() == AttributeType.TIME)
            return t.getSimpleName() + "-time(" + p.unit() + ")" + converter;
        return t.getSimpleName() + converter;
    }

    static void values() {
        System.setProperty("probe.set", "abc");
        System.setProperty("probe.empty", "");
        String[] inputs = {
            "plain", "${probe.set}", "${probe.unset}", "${probe.unset:def}", "${probe.unset: spaced }", "${probe.unset:}",
            "${probe.unset,probe.set:def}", "${probe.set,probe.unset}", "a${probe.set}b", "a${probe.unset}b", "${probe.empty}",
            "${probe.empty:def}", "${probe.unset:a:b}", "${probe.unset:${probe.set}}", "${probe.set", "$probe.set", "a$", "}",
            "${probe.set}${probe.set}", "\\${probe.set}", "${}", "${:d}", "${ probe.set }", "${HOME}", "${probe.unset,HOME:x}",
            "${probe.unset:-1}", "$${probe.set}", "${a${probe.set}}"};
        for (String in : inputs) {
            String out;
            try {
                String v = Util.substituteVariable(in);
                out = v == null ? "null" : "=" + v;
            } catch (Throwable t) {
                out = "!" + t.getClass().getSimpleName();
            }
            line("subst", in, out);
        }
        String[] bytes = {"0", "640k", "640K", "4m", "1M", "2g", "1.5k", " 60000 ", "60kb", "1kib", "1mb", "1mib", "1gb", "-1",
            "1e3", "k", "", "abc", "4 m", "12x", "1bk", "+5", "0x10", "1_000", "5.", ".5m", "NaN", "Infinity", "2d", "3f"};
        for (String in : bytes) {
            line("bytes", in, call(() -> Util.readBytesLong(in)), call(() -> Util.readBytesInteger(in)),
                 call(() -> Util.readBytesDouble(in)));
        }
        String[] times = {"0", "300", "60000", "500ms", "2s", "0.5m", "1h", "1d", "1.5", "-1", "2S", "", "soon", "1e3", "ms"};
        for (String in : times)
            line("time", in, call(() -> Util.readDurationLong(in, java.util.concurrent.TimeUnit.MILLISECONDS)));
    }

    interface Value { Object get() throws Exception; }

    static String call(Value v) {
        try {
            return String.valueOf(v.get());
        } catch (Throwable t) {
            return "!" + t.getClass().getSimpleName();
        }
    }

    static void spec(String label, String file) throws Exception {
        byte[] xml = Files.readAllBytes(Path.of(file));
        JChannel ch = new JChannel(new ByteArrayInputStream(xml));
        ProtocolStack stack = ch.getProtocolStack();
        line("stack", label, stack.printProtocolSpec(false));
        Method getProps = ProtocolStack.class.getDeclaredMethod("getProps", Protocol.class);
        getProps.setAccessible(true);
        List<Protocol> protocols = stack.getProtocols();
        Collections.reverse(protocols);
        for (Protocol prot : protocols) {
            Map<?, ?> props = (Map<?, ?>) getProps.invoke(null, prot);
            Map<String, String> sorted = new TreeMap<>();
            props.forEach((k, v) -> sorted.put((String) k, String.valueOf(v)));
            values(prot, "", sorted);
            sorted.forEach((k, v) -> line("spec", label, prot.getName(), k, v));
        }
        // where the transport says it is
        line("address", label, String.valueOf(call(() -> {
            ch.connect("probe");
            return ch.down(new org.jgroups.Event(org.jgroups.Event.GET_PHYSICAL_ADDRESS, ch.getAddress()));
        })));
        ch.close();
    }

    /** The attributes of the components, which printProtocolSpec leaves out. */
    static void values(Object owner, String prefix, Map<String, String> out) throws Exception {
        for (Class<?> c = owner.getClass(); c != null && c != Object.class; c = c.getSuperclass()) {
            for (Field f : c.getDeclaredFields()) {
                Component component = f.getAnnotation(Component.class);
                if (component == null)
                    continue;
                f.setAccessible(true);
                Object value = f.get(owner);
                if (value == null)
                    continue;
                String name = (component.name().isEmpty() ? f.getName() : component.name()) + ".";
                for (Class<?> k = value.getClass(); k != null && k != Object.class; k = k.getSuperclass()) {
                    for (Field a : k.getDeclaredFields()) {
                        if (a.getAnnotation(Property.class) == null)
                            continue;
                        a.setAccessible(true);
                        Object v = a.get(value);
                        if (v != null)
                            out.put(prefix + name + a.getName(), String.valueOf(v));
                    }
                }
                values(value, prefix + name, out);
            }
        }
    }

    static void error(String label, String xml) {
        try (JChannel ch = new JChannel(new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)))) {
            line("error", label, xml, "none");
        } catch (Throwable t) {
            while (t.getCause() != null)
                t = t.getCause();
            line("error", label, xml, t.getClass().getSimpleName() + ": " + t.getMessage());
        }
    }
}
