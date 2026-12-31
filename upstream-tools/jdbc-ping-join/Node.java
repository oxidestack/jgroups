import org.jgroups.*;
import org.jgroups.protocols.JDBC_PING2;

import java.nio.file.Files;
import java.nio.file.Path;

/** One Java member: {@code Node <config> <cluster> <name>}. It leaves once /tmp/leave exists. */
public class Node {
    public static void main(String[] args) throws Exception {
        JChannel ch = new JChannel(args[0]).name(args[2]);
        ch.setReceiver(new Receiver() {
            public void receive(Message msg) {
                System.out.println("got " + new String(msg.getArray(), msg.getOffset(), msg.getLength()));
            }

            public void viewAccepted(View view) {
                System.out.println("view " + view.size() + " " + view.getCoord() + " " + view.getMembers());
            }
        });
        ch.connect(args[1]);
        JDBC_PING2 ping = ch.getProtocolStack().findProtocol(JDBC_PING2.class);
        boolean sent = false, dumped = false;
        while (!Files.exists(Path.of("/tmp/leave"))) {
            if (!sent && ch.getView().size() == 2) {
                Thread.sleep(500);
                ch.send(new BytesMessage(null, ("hello from " + args[2]).getBytes()).setFlag(Message.TransientFlag.DONT_LOOPBACK));
                sent = true;
            }
            if (!dumped && Files.exists(Path.of("/tmp/dump"))) {
                System.out.println("dump " + ping.dump(args[1]).replace('\n', ';'));
                dumped = true;
            }
            Thread.sleep(100);
        }
        ch.close();
        System.out.println("left");
    }
}
