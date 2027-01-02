import org.jgroups.*;
import org.jgroups.protocols.TCP;
import org.jgroups.protocols.VERIFY_SUSPECT2;
import org.jgroups.stack.IpAddress;
import org.jgroups.util.Util;

import java.io.ByteArrayInputStream;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.StringJoiner;
import java.util.concurrent.ConcurrentHashMap;

/**
 * One Java member: {@code Node <config> <cluster> <name>}. Every 100 ms it multicasts a numbered message and sends one
 * to each other member, each destination from its own thread, and prints every view and message with its time, and
 * every write of the transport: when it begins, and when it ends, with the messages in it.
 */
public class Node {
    public static void main(String[] args) throws Exception {
        String config = Files.readString(Path.of(args[0])).replace("<TCP ", "<" + LoggedTcp.class.getName() + " ");
        log("address " + InetAddress.getLocalHost().getHostAddress());
        JChannel ch = new JChannel(new ByteArrayInputStream(config.getBytes(StandardCharsets.UTF_8))).name(args[2]);
        String name = args[2];
        ch.setReceiver(new Receiver() {
            public void receive(Message msg) {
                log("got " + new String(msg.getArray(), msg.getOffset(), msg.getLength()));
            }

            public void viewAccepted(View view) {
                log("view " + view.size() + " " + view.getMembers());
            }
        });
        ch.connect(args[1]);
        Map<Address, Thread> unicasts = new ConcurrentHashMap<>();
        sender(ch, null, "multicast from " + name, () -> true);
        while (true) {
            for (Address member : ch.getView().getMembers())
                if (!member.equals(ch.getAddress()))
                    unicasts.computeIfAbsent(member,
                        to -> sender(ch, to, "unicast from " + name, () -> ch.getView().containsMember(to)));
            unicasts.keySet().removeIf(to -> !ch.getView().containsMember(to));
            Thread.sleep(100);
        }
    }

    /** JGroups' TCP, unchanged but for the log. */
    public static class LoggedTcp extends TCP {
        @Override
        public void send(Address dest, byte[] data, int offset, int length) throws Exception {
            String write = Thread.currentThread().getId() + " " + ((IpAddress) dest).getIpAddress().getHostAddress();
            log("writing " + write);
            try {
                super.send(dest, data, offset, length);
                log("wrote " + write + " " + messages(data, offset, length));
            } catch (Exception e) {
                log("failed " + write);
                throw e;
            }
        }

        /** What the frame has for the survivors' log: the messages by number, and answers to VERIFY_SUSPECT2. */
        private static String messages(byte[] data, int offset, int length) {
            StringJoiner found = new StringJoiner(",");
            Util.parse(data, offset, length, (version, msg) -> {
                for (Header header : msg.getHeaders().values())
                    if (header instanceof VERIFY_SUSPECT2.VerifyHeader && header.toString().contains("I_AM_NOT_DEAD"))
                        found.add("answer:0");
                if (msg.hasArray()) {
                    String[] words = new String(msg.getArray(), msg.getOffset(), msg.getLength()).split(" ");
                    if (words.length == 4 && words[1].equals("from"))
                        found.add(words[0] + ":" + words[3]);
                }
            }, null, null, false, false);
            return found.toString();
        }
    }

    interface Wanted {
        boolean test();
    }

    static Thread sender(JChannel ch, Address to, String text, Wanted wanted) {
        Thread thread = new Thread(() -> {
            try {
                for (int n = 0; wanted.test(); n++) {
                    ch.send(new BytesMessage(to, (text + " " + n).getBytes()));
                    Thread.sleep(100);
                }
            } catch (Exception e) {
                log("send failed: " + e);
            }
        });
        thread.start();
        return thread;
    }

    static void log(String line) {
        System.out.println(System.currentTimeMillis() + " " + line);
    }
}
