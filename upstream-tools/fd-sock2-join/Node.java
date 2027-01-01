import org.jgroups.JChannel;
import org.jgroups.Receiver;
import org.jgroups.View;
import org.jgroups.protocols.FD_ALL3;
import org.jgroups.protocols.FD_SOCK2;
import org.jgroups.protocols.TCP;
import org.jgroups.protocols.TCPPING;
import org.jgroups.protocols.UNICAST3;
import org.jgroups.protocols.VERIFY_SUSPECT2;
import org.jgroups.protocols.pbcast.GMS;
import org.jgroups.protocols.pbcast.NAKACK2;
import org.jgroups.protocols.pbcast.STABLE;
import org.jgroups.stack.Protocol;
import org.jgroups.util.DefaultSocketFactory;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.TrustManagerFactory;
import java.io.FileInputStream;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.security.KeyStore;
import java.security.cert.CertificateFactory;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * One Java member with FD_SOCK2: {@code Node <initial-host>[,<initial-host>...] <name> [<keystore.p12> <ca.pem>]}. With a keystore the
 * transport's socket factory is the one Keycloak 26.5.3 builds (JGroupsConfigurator.createFromContext). FD_ALL3's
 * timeout is a minute, so that within a run only FD_SOCK2 can see a member die. {@code NO_FD_SOCK2=1} leaves FD_SOCK2
 * out, for the control. Every view is printed with the time it was installed.
 */
public class Node {
    public static void main(String[] args) throws Exception {
        TCP tcp = new TCP();
        tcp.setBindAddress(InetAddress.getLocalHost()).setBindPort(7800);
        tcp.setPortRange(0);
        if (args.length > 2) {
            tcp.setSocketFactory(tls(args[2], args[3]));
        }
        TCPPING ping = new TCPPING();
        ping.setInitialHosts(Arrays.stream(args[0].split(",")).map(h -> new InetSocketAddress(h, 7800)).toList()).setPortRange(0);

        List<Protocol> stack = new ArrayList<>(List.of(tcp, ping));
        if (System.getenv("NO_FD_SOCK2") == null) {
            stack.add(new FD_SOCK2().setOffset(50000).setBindAddress(InetAddress.getLocalHost()));
        }
        stack.add(new FD_ALL3().setTimeout(60000).setInterval(5000));
        stack.add(new VERIFY_SUSPECT2());
        stack.add(new NAKACK2());
        stack.add(new UNICAST3());
        stack.add(new STABLE());
        stack.add(new GMS().setJoinTimeout(3000));

        JChannel ch = new JChannel(stack).name(args[1]);
        ch.setReceiver(new Receiver() {
            public void viewAccepted(View view) {
                System.out.println("view " + view.size() + " at " + System.currentTimeMillis() + " " + view.getMembers());
            }
        });
        ch.connect("fd-sock2-join");
        Thread.sleep(Long.MAX_VALUE);
    }

    private static DefaultSocketFactory tls(String keystore, String ca) throws Exception {
        char[] password = "secret".toCharArray();
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream in = new FileInputStream(keystore)) {
            keys.load(in, password);
        }
        KeyStore trust = KeyStore.getInstance(KeyStore.getDefaultType());
        trust.load(null, null);
        try (InputStream in = new FileInputStream(ca)) {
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
        return factory;
    }
}
