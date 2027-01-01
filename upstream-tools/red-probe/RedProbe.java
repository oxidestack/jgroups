import org.jgroups.Address;
import org.jgroups.EmptyMessage;
import org.jgroups.Message;
import org.jgroups.conf.ClassConfigurator;
import org.jgroups.protocols.BaseBundler;
import org.jgroups.protocols.Bundler;
import org.jgroups.protocols.RED;
import org.jgroups.protocols.SHARED_LOOPBACK;
import org.jgroups.stack.Protocol;
import org.jgroups.util.Util;

import java.lang.reflect.Method;
import java.util.List;

/**
 * What RED of the real JGroups decides for a sequence of bundler queue sizes: its thresholds, its average, the drop
 * probability and, where chance has no say, whether the message passes.
 */
public class RedProbe {
    static final class Queue extends BaseBundler {
        int size;

        public int getQueueSize() {
            return size;
        }

        public void start() {}

        public void stop() {}

        public void send(Message msg) {}

        protected void sendMessageList(Address dest, Address src, List<Message> list) {}
    }

    static final class Count extends Protocol {
        int passed;

        public Object down(Message msg) {
            passed++;
            return null;
        }
    }

    static Object get(Object o, String name) throws Exception {
        java.lang.reflect.Field f = RED.class.getDeclaredField(name);
        f.setAccessible(true);
        return f.get(o);
    }

    static void set(Object o, String name, Object value) throws Exception {
        java.lang.reflect.Field f = RED.class.getDeclaredField(name);
        f.setAccessible(true);
        f.set(o, value);
    }

    static RED started(int capacity, double min, double max, double weightFactor, Queue queue) throws Exception {
        SHARED_LOOPBACK transport = new SHARED_LOOPBACK();
        transport.setBundler(queue);
        queue.setCapacity(capacity);
        RED red = new RED();
        set(red, "min_threshold", min);
        set(red, "max_threshold", max);
        set(red, "weight_factor", weightFactor);
        red.setDownProtocol(transport);
        red.start();
        return red;
    }

    static void run(String name, int capacity, double min, double max, double weightFactor, int... sizes) throws Exception {
        Queue queue = new Queue();
        RED red = started(capacity, min, max, weightFactor, queue);
        Count count = new Count();
        red.setDownProtocol(count);
        System.out.println("case=" + name + " capacity=" + capacity + " min_threshold=" + min + " max_threshold=" + max
                             + " weight_factor=" + weightFactor + " min=" + get(red, "min") + " max=" + get(red, "max")
                             + " enabled=" + red.isEnabled());
        Method probability = RED.class.getDeclaredMethod("computeDropProbability", double.class);
        probability.setAccessible(true);
        for (int size : sizes) {
            queue.size = size;
            int before = count.passed;
            red.down(new EmptyMessage());
            double avg = (double) get(red, "avg_queue_size");
            long lo = (long) get(red, "min"), hi = (long) get(red, "max");
            String decision = avg <= lo || avg >= hi ? (count.passed == before ? "drop" : "pass") : "chance";
            System.out.println("step=" + size + " avg=" + avg + " p=" + probability.invoke(red, avg) + " " + decision);
        }
    }

    public static void main(String[] args) throws Exception {
        RED defaults = new RED();
        System.out.println("defaults enabled=" + get(defaults, "enabled") + " min_threshold=" + get(defaults, "min_threshold")
                             + " max_threshold=" + get(defaults, "max_threshold") + " weight_factor=" + get(defaults, "weight_factor"));
        System.out.println("protocol_id=" + ClassConfigurator.getProtocolId(RED.class));
        System.out.println("dont_block=" + Message.TransientFlag.DONT_BLOCK.value());

        int[] sizes = {0, 100, 600, 700, 900, 1024, 1024, 1024, 1024, 2000, 5000, 512, 0, 0, 0};
        run("defaults", 16384 / 16, 0.5, 1.0, 1, sizes);
        run("narrow", 1024, 0.25, 0.75, 2, sizes);
        run("odd", 1000, 0.3, 0.9, 0.5, sizes);
        run("no_span", 1024, 0.5, 0.5, 0, sizes);
        run("inverted", 1024, 0.8, 0.4, 0, sizes);

        // a message that must not block passes whatever the queue holds
        Queue queue = new Queue();
        RED red = started(100, 0.5, 1.0, 0, queue);
        Count count = new Count();
        red.setDownProtocol(count);
        queue.size = 100;
        red.down(new EmptyMessage().setFlag(Message.TransientFlag.DONT_BLOCK));
        System.out.println("dont_block_passed=" + count.passed + " avg=" + get(red, "avg_queue_size"));

        // a bundler without a queue switches RED off
        queue = new Queue();
        queue.size = -1;
        System.out.println("no_queue enabled=" + started(100, 0.5, 1.0, 1, queue).isEnabled());

        for (double[] bad : new double[][]{{-0.1, 1.0}, {1.5, 1.0}, {0.5, 2.0}}) {
            try {
                started(100, bad[0], bad[1], 1, new Queue());
                System.out.println("accepted");
            } catch (IllegalArgumentException e) {
                System.out.println("error " + bad[0] + " " + bad[1] + " " + e.getMessage());
            }
        }

        // the draw of Util.tossWeightedCoin: its range, and how often it says yes
        long low = Long.MAX_VALUE, high = Long.MIN_VALUE;
        for (int i = 0; i < 1_000_000; i++) {
            long r = Util.random(100);
            low = Math.min(low, r);
            high = Math.max(high, r);
        }
        System.out.println("draw_low=" + low + " draw_high=" + high);
        for (double p : new double[]{0, 0.01, 0.019, 0.25, 0.5, 0.999, 1}) {
            int yes = 0, n = 4_000_000;
            for (int i = 0; i < n; i++)
                if (Util.tossWeightedCoin(p)) yes++;
            System.out.printf(java.util.Locale.ROOT, "coin p=%s rate=%.2f%n", p, yes / (double) n);
        }
    }
}
