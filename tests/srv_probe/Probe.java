// What JGroups' AddressedDNSResolver, which DNS_PING takes for a dns_address, gives for each query asked of that server.
// Arguments: the server as host:port, then pairs of record type and name. Run by tests/dns_ping_srv_test.rs.

import org.jgroups.protocols.dns.AddressedDNSResolver;
import org.jgroups.protocols.dns.DNSResolver.DNSRecordType;

public class Probe {
    public static void main(String[] args) throws Exception {
        AddressedDNSResolver resolver = new AddressedDNSResolver("com.sun.jndi.dns.DnsContextFactory", args[0]);
        for (int i = 1; i < args.length; i += 2) {
            String found;
            try {
                found = resolver.resolveIps(args[i + 1], DNSRecordType.valueOf(args[i])).toString();
            } catch (RuntimeException e) {
                found = e.getClass().getSimpleName();
            }
            System.out.println(args[i] + " " + args[i + 1] + " " + found);
        }
    }
}
