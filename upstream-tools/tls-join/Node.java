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
import java.security.Principal;
import java.security.PrivateKey;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;

/**
 * One Java member over mTLS: {@code Node <keystore.p12> <trusted.pem> <initial-host> <name> [<next.p12> <next.pem>]}.
 * The socket factory is the one Keycloak 26.5.3 builds (JGroupsConfigurator.createFromContext): TLS 1.3 and a client
 * certificate needed on the server socket; the one trusted certificate goes into the default trust manager, as
 * Utils.createTrustManager does it. Before it joins, a member that is not the first one dials the first and prints
 * what came of it. Given a next keystore and certificate, it takes them into use when /tmp/rotate appears, through
 * reloading key and trust managers as Keycloak's.
 */
public class Node {
    public static void main(String[] args) throws Exception {
        ReloadingKeys keys = new ReloadingKeys();
        ReloadingTrust trust = new ReloadingTrust();
        load(args[0], args[1], keys, trust);
        if (args.length > 4) {
            Thread rotation = new Thread(() -> {
                try {
                    while (!new java.io.File("/tmp/rotate").exists()) {
                        Thread.sleep(200);
                    }
                    load(args[4], args[5], keys, trust);
                    System.out.println("rotated");
                } catch (Exception e) {
                    System.out.println("rotation failed: " + e);
                }
            });
            rotation.setDaemon(true);
            rotation.start();
        }

        SSLContext context = SSLContext.getInstance("TLS");
        context.init(new KeyManager[]{keys}, new TrustManager[]{trust}, null);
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
            if (ch.getView().size() >= 2) {
                ch.send(new BytesMessage(null, ("hello from " + args[3]).getBytes()).setFlag(Message.TransientFlag.DONT_LOOPBACK));
            }
            Thread.sleep(500);
        }
    }

    private static void load(String keystore, String trusted, ReloadingKeys keys, ReloadingTrust trust) throws Exception {
        char[] password = "secret".toCharArray();
        KeyStore own = KeyStore.getInstance("PKCS12");
        try (InputStream in = new FileInputStream(keystore)) {
            own.load(in, password);
        }
        KeyStore anchors = KeyStore.getInstance("PKCS12");
        anchors.load(null, null);
        try (InputStream in = new FileInputStream(trusted)) {
            anchors.setCertificateEntry("trusted", CertificateFactory.getInstance("X.509").generateCertificate(in));
        }
        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(own, password);
        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(anchors);
        keys.delegate = (X509ExtendedKeyManager) kmf.getKeyManagers()[0];
        trust.delegate = (X509ExtendedTrustManager) tmf.getTrustManagers()[0];
    }

    private static final class ReloadingKeys extends X509ExtendedKeyManager {
        volatile X509ExtendedKeyManager delegate;

        public String[] getClientAliases(String type, Principal[] issuers) {
            return delegate.getClientAliases(type, issuers);
        }

        public String chooseClientAlias(String[] types, Principal[] issuers, Socket socket) {
            return delegate.chooseClientAlias(types, issuers, socket);
        }

        public String[] getServerAliases(String type, Principal[] issuers) {
            return delegate.getServerAliases(type, issuers);
        }

        public String chooseServerAlias(String type, Principal[] issuers, Socket socket) {
            return delegate.chooseServerAlias(type, issuers, socket);
        }

        public X509Certificate[] getCertificateChain(String alias) {
            return delegate.getCertificateChain(alias);
        }

        public PrivateKey getPrivateKey(String alias) {
            return delegate.getPrivateKey(alias);
        }
    }

    private static final class ReloadingTrust extends X509ExtendedTrustManager {
        volatile X509ExtendedTrustManager delegate;

        public void checkClientTrusted(X509Certificate[] chain, String auth, SSLEngine engine) throws CertificateException {
            delegate.checkClientTrusted(chain, auth, engine);
        }

        public void checkClientTrusted(X509Certificate[] chain, String auth, Socket socket) throws CertificateException {
            delegate.checkClientTrusted(chain, auth, socket);
        }

        public void checkClientTrusted(X509Certificate[] chain, String auth) throws CertificateException {
            delegate.checkClientTrusted(chain, auth);
        }

        public void checkServerTrusted(X509Certificate[] chain, String auth, SSLEngine engine) throws CertificateException {
            delegate.checkServerTrusted(chain, auth, engine);
        }

        public void checkServerTrusted(X509Certificate[] chain, String auth, Socket socket) throws CertificateException {
            delegate.checkServerTrusted(chain, auth, socket);
        }

        public void checkServerTrusted(X509Certificate[] chain, String auth) throws CertificateException {
            delegate.checkServerTrusted(chain, auth);
        }

        public X509Certificate[] getAcceptedIssuers() {
            return delegate.getAcceptedIssuers();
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
