import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;
import java.io.FileInputStream;
import java.io.InputStream;
import java.security.KeyStore;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;

/**
 * What the trust manager Keycloak 26.5.3 builds for its JGroups certificate (jgroups/certificates/Utils
 * .createTrustManager: one certificate entry, the default {@code TrustManagerFactory}) says of a peer's certificate:
 * {@code TrustProbe <trusted.pem> <peer.pem>...}.
 */
public class TrustProbe {
    public static void main(String[] args) throws Exception {
        KeyStore trust = KeyStore.getInstance("PKCS12");
        trust.load(null, null);
        trust.setCertificateEntry("jgroups", read(args[0]));
        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(trust);
        X509TrustManager manager = (X509TrustManager) tmf.getTrustManagers()[0];
        for (int i = 1; i < args.length; i++) {
            X509Certificate[] chain = {read(args[i])};
            String name = args[i].replaceAll(".*/|\\.pem$", "");
            for (String role : new String[]{"client", "server"}) {
                try {
                    if (role.equals("client")) {
                        manager.checkClientTrusted(chain, "RSA");
                    } else {
                        manager.checkServerTrusted(chain, "UNKNOWN");
                    }
                    System.out.println(name + " as " + role + ": accepted (version " + chain[0].getVersion() + ")");
                } catch (Exception e) {
                    System.out.println(name + " as " + role + ": refused, " + e.getMessage());
                }
            }
        }
    }

    private static X509Certificate read(String path) throws Exception {
        try (InputStream in = new FileInputStream(path)) {
            return (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(in);
        }
    }
}
