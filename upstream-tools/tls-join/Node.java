import org.jgroups.*;
import org.jgroups.protocols.TCP;
import org.jgroups.protocols.TCPPING;
import org.jgroups.protocols.UNICAST3;
import org.jgroups.protocols.pbcast.GMS;
import org.jgroups.protocols.pbcast.NAKACK2;
import org.jgroups.protocols.pbcast.STABLE;
import org.jgroups.util.DefaultSocketFactory;

import javax.net.ssl.*;
import java.io.FileInputStream;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.security.KeyStore;
import java.security.cert.CertificateFactory;

/**
 * One Java member over mTLS: {@code Node <keystore.p12> <ca.pem> <initial-host> <name>}. The socket factory is the one
 * Keycloak 26.5.3 builds (JGroupsConfigurator.createFromContext): TLS 1.3 and a client certificate needed on the
 * server socket. Before it joins, a member that is not the first one dials the first and prints what came of it.
 */
public class Node {
    public static void main(String[] args) throws Exception {
        char[] password = "secret".toCharArray();
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream in = new FileInputStream(args[0])) {
            keys.load(in, password);
        }
        KeyStore trust = KeyStore.getInstance(KeyStore.getDefaultType());
        trust.load(null, null);
        try (InputStream in = new FileInputStream(args[1])) {
            trust.setCertificateEntry("ca", CertificateFactory.getInstance("X.509").generateCertificate(in));
        }
        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(keys, password);
        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(trust);

        SSLContext context = SSLContext.getInstance("TLS");
        context.init(kmf.getKeyManagers(), tmf.getTrustManagers(), null);
        DefaultSocketFactory factory = new DefaultSocketFactory(context);
        SSLParameters server = new SSLParameters();
        server.setProtocols(new String[]{"TLSv1.3"});
        server.setNeedClientAuth(true);
        factory.setServerSocketConfigurator(socket -> ((SSLServerSocket) socket).setSSLParameters(server));

        if (!args[3].startsWith("first-")) {
            probe(factory, args[2]);
        }

        TCP tcp = new TCP();
        tcp.setBindAddress(InetAddress.getLocalHost()).setBindPort(7800);
        tcp.setPortRange(0);
        tcp.setSocketFactory(factory);
        TCPPING ping = new TCPPING();
        ping.setInitialHosts(java.util.List.of(new InetSocketAddress(args[2], 7800))).setPortRange(0);
        JChannel ch = new JChannel(tcp, ping, new NAKACK2(), new UNICAST3(), new STABLE(), new GMS().setJoinTimeout(3000))
            .name(args[3]);
        ch.setReceiver(new Receiver() {
            public void receive(Message msg) {
                System.out.println("got " + new String(msg.getArray(), msg.getOffset(), msg.getLength()));
            }

            public void viewAccepted(View view) {
                System.out.println("view " + view.size() + " " + view.getMembers());
            }
        });
        ch.connect("tls-join");
        while (true) {
            if (ch.getView().size() == 2) {
                ch.send(new BytesMessage(null, ("hello from " + args[3]).getBytes()).setFlag(Message.TransientFlag.DONT_LOOPBACK));
            }
            Thread.sleep(500);
        }
    }

    /** A server that takes the handshake waits for the cookie (JGroups for a second); one that does not sends an alert. */
    private static void probe(DefaultSocketFactory factory, String host) {
        try (Socket socket = factory.createSocket("probe", host, 7800)) {
            socket.setSoTimeout(500);
            ((SSLSocket) socket).startHandshake();
            socket.getInputStream().read();
            System.out.println("probe refused: closed");
        } catch (SocketTimeoutException e) {
            System.out.println("probe accepted");
        } catch (Exception e) {
            System.out.println("probe refused: " + e);
        }
    }
}
