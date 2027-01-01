import org.jgroups.*;

import java.nio.file.Files;
import java.nio.file.Path;

/**
 * One Java member: {@code Node <config> <cluster> <name>}. At each view of three it multicasts a line and sends one to
 * each other member; it leaves once /tmp/leave exists. A member's name can reach this node after the view that adds it,
 * so a view is printed again once it reads differently.
 */
public class Node {
    static String shown;

    public static void main(String[] args) throws Exception {
        JChannel ch = new JChannel(args[0]).name(args[2]);
        String name = args[2];
        ch.setReceiver(new Receiver() {
            public void receive(Message msg) {
                System.out.println("got " + new String(msg.getArray(), msg.getOffset(), msg.getLength()));
            }

            public void viewAccepted(View view) {
                show(view);
                if (view.size() == 3)
                    new Thread(() -> greet(ch, view, name)).start();
            }
        });
        ch.connect(args[1]);
        while (!Files.exists(Path.of("/tmp/leave"))) {
            Thread.sleep(100);
            synchronized (Node.class) { // not a view older than the one viewAccepted has shown
                show(ch.getView());
            }
        }
        ch.close();
        System.out.println("left");
    }

    static synchronized void show(View view) {
        String line = "view " + view.size() + " " + view.getCoord() + " " + view.getMembers();
        if (!line.equals(shown))
            System.out.println(shown = line);
    }

    static void greet(JChannel ch, View view, String name) {
        try {
            Thread.sleep(500);
            ch.send(new BytesMessage(null, ("multicast from " + name).getBytes()).setFlag(Message.TransientFlag.DONT_LOOPBACK));
            for (Address member : view.getMembers())
                if (!member.equals(ch.getAddress()))
                    ch.send(new BytesMessage(member, ("unicast from " + name).getBytes()));
        } catch (Exception e) {
            System.out.println("send failed: " + e);
        }
    }
}
