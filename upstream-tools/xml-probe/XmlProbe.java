import org.jgroups.conf.ProtocolConfiguration;
import org.jgroups.conf.XmlConfigurator;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.TreeMap;

/** What JGroups's own XML reader makes of a stack document: one line per document, every text field in hex. */
public class XmlProbe {
    static final String[] DOCUMENTS = {
        "<config><TCP a=\"1\"/></config>",
        "<config><TCP a=\"&amp;&lt;&#65;\"/></config>",
        "<config><TCP a='1'/></config>",
        "<config><TCP a='1' b=\"2\"/></config>",
        "<config><TCP a=1/></config>",
        "<config><TCP a=\"1\" a=\"2\"/></config>",
        "<config><TCP a=\"x\\\"y\\z\\\\w\"/></config>",
        "<config><TCP a = \"1\" b=\"  s  \"/></config>",
        "<config><TCP a=\"1\"b=\"2\"/></config>",
        "<config><TCP a=\"x>y\"/></config>",
        "<config><TCP a=\"x/>y\"/></config>",
        "<config><TCP a=\"x<y\"/></config>",
        "<config><TCP a=\"x-->y\"/></config>",
        "<config><TCP a=\"x<!--c-->y\"/></config>",
        "<config><TCP a=\"-1\" b=\"a->b\"/></config>",
        "<config><TCP a=\"\u00e9\"/></config>",
        "<config><TCP a=\"\"/></config>",
        "<config><TCP></TCP></config>",
        "<config><TCP><x y=\"1\"/></TCP><GMS/></config>",
        "<config><TCP/></config> ",
        "<config><TCP/></config><!-- t -->",
        "<config><TCP/></config>junk",
        "<config><TCP/></config><EXTRA/>",
        "<config><TCP/>",
        "<config><TCP/><GMS",
        "<config/>",
        "<config></config>",
        "",
        "   ",
        "<stack><TCP/></stack>",
        "<CONFIG><TCP/></CONFIG>",
        "<j:config><TCP/></j:config>",
        "<config><j:TCP j:a=\"1\"/></config>",
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<config><TCP/></config>",
        "<!DOCTYPE config>\n<config><TCP/></config>",
        "<config><TCP></GMS></config>",
        "<config></TCP></config>",
        "<config></config></config>",
        "<config>text<TCP/></config>",
        "<config><TCP/ ></config>",
        "<config><TCP\n/\n></config>",
        "<config><TCP a=\"1\" junk/></config>",
        "<config><TCP junk a=\"1\"/></config>",
        "<config><!- x --><TCP/></config>",
        "<config><! -- x -- ><TCP/></config>",
        "<config>--><TCP/></config>",
        "<config><!-- <TCP/></config>",
        "<config><!-- a <!-- b --> c --><TCP/></config>",
        "<config><![CDATA[x]]><TCP/></config>",
        "<config><TCP <!--a=\"1\"--> b=\"2\"/></config>",
    };

    static String hex(String s) {
        StringBuilder b = new StringBuilder();
        for (byte x : s.getBytes(StandardCharsets.UTF_8))
            b.append(String.format("%02x", x));
        return b.toString();
    }

    public static void main(String[] args) {
        for (String document : DOCUMENTS) {
            StringBuilder line = new StringBuilder("xml\t").append(hex(document)).append('\t');
            try {
                XmlConfigurator c = XmlConfigurator.getInstance(
                    new ByteArrayInputStream(document.getBytes(StandardCharsets.UTF_8)));
                line.append("ok");
                for (ProtocolConfiguration p : c.getProtocolStack()) {
                    line.append('\t').append(hex(p.getProtocolName()));
                    new TreeMap<>(p.getProperties()).forEach((k, v) -> line.append(' ').append(hex(k)).append('=').append(hex(v)));
                }
            } catch (Exception e) {
                line.append("refused");
            }
            System.out.println(line);
        }
    }
}
