import org.jgroups.*;
import org.jgroups.blocks.MessageDispatcher;
import org.jgroups.blocks.RequestOptions;
import org.jgroups.util.MessageBatch;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicInteger;

/** The Java node of a captured cluster: joins, multicasts, unicasts and reports what it received from the other. */
public class Node {
    public static void main(String[] args) throws Exception {
        boolean first = args[0].equals("first"), rpc = args.length > 1 && args[1].equals("rpc");
        AtomicInteger received = new AtomicInteger();
        JChannel ch = new JChannel("/capture/stack.xml");
        Receiver receiver = new Receiver() {
            public void receive(Message msg) {
                if (!msg.src().equals(ch.getAddress()))
                    received.incrementAndGet();
            }
            public void viewAccepted(View view) {
                System.out.println("VIEW " + view);
            }
        };
        ch.setReceiver(receiver);
        ch.connect("capture");
        for (int i = 0; i < 300 && ch.getView().size() < 2; i++)
            Thread.sleep(100);
        Thread.sleep(1000);
        for (int i = 0; i < 20; i++)
            ch.send(null, ("m" + i).getBytes(StandardCharsets.UTF_8));
        ch.send(null, new byte[2500]);
        for (Address member : ch.getView().getMembers())
            if (!member.equals(ch.getAddress()))
                ch.send(member, "unicast".getBytes(StandardCharsets.UTF_8));
        if (rpc) {
            // a dispatcher takes over the channel's deliveries, so it is set up once the plain traffic is in
            Thread.sleep(2000);
            MessageDispatcher disp = new MessageDispatcher(ch, req -> "pong");
            Thread.sleep(1000);
            if (first)
                System.out.println("RPC " + disp.castMessage(null, new BytesMessage(null, "ping".getBytes(StandardCharsets.UTF_8)),
                        RequestOptions.SYNC().timeout(5000)));
        }
        // the first member outlives the second, so that a leave is on the wire
        Thread.sleep(first ? 14000 : 9000);
        System.out.println("RECEIVED " + received.get() + " VIEW " + ch.getView());
        ch.close();
    }
}
