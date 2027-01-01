import org.jgroups.*;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * One Java member: {@code Node <config> <cluster> <name>}. Every 100 ms it multicasts a numbered message and sends one
 * to each other member, each destination from its own thread, and prints every view and message with its time.
 */
public class Node {
    public static void main(String[] args) throws Exception {
        JChannel ch = new JChannel(args[0]).name(args[2]);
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
