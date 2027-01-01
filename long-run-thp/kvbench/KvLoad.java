import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

import javax.management.Attribute;
import javax.management.MBeanAttributeInfo;
import javax.management.MBeanServerConnection;
import javax.management.ObjectName;
import javax.management.remote.JMXConnector;
import javax.management.remote.JMXConnectorFactory;
import javax.management.remote.JMXServiceURL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

/**
 * Load generator for kvbench. It only uses the public client API, so the same source compiles against
 * every Kafka release from 3.9 to trunk (javac --release 11).
 *
 *   KvLoad MODE key=value ... prop.KEY=VALUE ...
 *
 * Load modes (produce, consume, commits) never stop on their own: once a second they print one JSON line
 *   {"t":epochMs,"n":records,"b":bytes,"e":errors,"n2":..,"h":"bucket:count,...","h2":"..."}
 * with the counts of that second, and the harness picks the seconds it wants. "h" is a latency histogram
 * (see bucket()), in microseconds. The harness changes the rate by rewriting the file given as rate_file=.
 *
 *   wait     bootstrap= brokers=N timeout=S            wait until N brokers are registered
 *   topic    bootstrap= topic= parts= rf= cfg.K=V      create a topic and wait until every partition has a full ISR
 *   produce  bootstrap= topic= producers= size= [rate_file=] [payload=FILE] [txn_ms=N]
 *   consume  bootstrap= topic= consumers= group= from=latest|earliest [loop=1]
 *   commits  bootstrap= topic= consumers= threads= [rate_file=]
 *   admin    bootstrap= topics= parts= rf= batch=      time topic creation and deletion (controller path)
 *   jmx      url= interval_ms= q=OBJECTNAME ... attrs=A,B,C
 */
public class KvLoad {
    static final int BUCKETS = 1100;
    static volatile double rate = 0;            // records/s for the whole process; 0 or less = as fast as possible
    static volatile long rateEpoch = 0;         // bumped when the rate changes so the senders restart their schedule
    static final AtomicLong ERRORS = new AtomicLong();
    static final List<Stats> ALL = Collections.synchronizedList(new ArrayList<>());

    /** One writer thread each; the reporter reads them racily, which is fine for per-second sums. */
    static final class Stats {
        long n, b, n2;
        final long[] h = new long[BUCKETS];
        final long[] h2 = new long[BUCKETS];
        Stats() { ALL.add(this); }
    }

    /** Log-linear buckets: exact below 64, then 32 buckets per power of two (about 3% wide). */
    static int bucket(long v) {
        if (v < 0) v = 0;
        if (v < 64) return (int) v;
        int exp = 63 - Long.numberOfLeadingZeros(v);
        int idx = 64 + (exp - 6) * 32 + (int) ((v >>> (exp - 5)) & 31);
        return Math.min(idx, BUCKETS - 1);
    }

    static Map<String, String> A = new HashMap<>();
    static Properties EXTRA = new Properties();
    static Map<String, String> CFG = new HashMap<>();
    static List<String> QUERIES = new ArrayList<>();

    static String arg(String k, String def) { return A.getOrDefault(k, def); }
    static int argInt(String k, int def) { return Integer.parseInt(arg(k, String.valueOf(def))); }
    static String need(String k) {
        String v = A.get(k);
        if (v == null) throw new IllegalArgumentException(k + "= is required");
        return v;
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 1) throw new IllegalArgumentException("usage: KvLoad MODE key=value ...");
        for (int i = 1; i < args.length; i++) {
            int eq = args[i].indexOf('=');
            if (eq < 0) throw new IllegalArgumentException("not key=value: " + args[i]);
            String k = args[i].substring(0, eq), v = args[i].substring(eq + 1);
            if (k.startsWith("prop.")) EXTRA.put(k.substring(5), v);
            else if (k.startsWith("cfg.")) CFG.put(k.substring(4), v);
            else if (k.equals("q")) QUERIES.add(v);
            else A.put(k, v);
        }
        switch (args[0]) {
            case "wait": waitBrokers(); return;
            case "topic": topic(); return;
            case "admin": admin(); return;
            case "jmx": jmx(); return;
            case "produce": produce(); break;
            case "consume": consume(); break;
            case "commits": commits(); break;
            default: throw new IllegalArgumentException("unknown mode " + args[0]);
        }
        report(arg("rate_file", null));
    }

    // ------------------------------------------------------------------ reporting

    static String delta(long[] sum, long[] prev) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < BUCKETS; i++) {
            long d = sum[i] - prev[i];
            if (d > 0) {
                if (sb.length() > 0) sb.append(',');
                sb.append(i).append(':').append(d);
            }
            prev[i] = sum[i];
        }
        return sb.toString();
    }

    static void readRate(String file) {
        if (file == null) return;
        try {
            double r = Double.parseDouble(new String(Files.readAllBytes(Paths.get(file)), StandardCharsets.UTF_8).trim());
            if (r != rate) { rate = r; rateEpoch++; }
        } catch (Exception e) {
            // the harness is rewriting it, or it does not exist yet: keep the current rate
        }
    }

    static void report(String rateFile) throws InterruptedException {
        long[] ph = new long[BUCKETS], ph2 = new long[BUCKETS];
        long pn = 0, pb = 0, pn2 = 0, pe = 0;
        long next = System.currentTimeMillis() / 1000 * 1000 + 1000;
        while (true) {
            long sleep = next - System.currentTimeMillis();
            if (sleep > 0) Thread.sleep(sleep);
            next += 1000;
            readRate(rateFile);
            long n = 0, b = 0, n2 = 0;
            long[] h = new long[BUCKETS], h2 = new long[BUCKETS];
            Stats[] all;
            synchronized (ALL) { all = ALL.toArray(new Stats[0]); }
            for (Stats s : all) {
                n += s.n; b += s.b; n2 += s.n2;
                for (int i = 0; i < BUCKETS; i++) { h[i] += s.h[i]; h2[i] += s.h2[i]; }
            }
            long e = ERRORS.get();
            System.out.println("{\"t\":" + System.currentTimeMillis() + ",\"n\":" + (n - pn) + ",\"b\":" + (b - pb)
                + ",\"e\":" + (e - pe) + ",\"n2\":" + (n2 - pn2) + ",\"rate\":" + rate
                + ",\"h\":\"" + delta(h, ph) + "\",\"h2\":\"" + delta(h2, ph2) + "\"}");
            System.out.flush();
            pn = n; pb = b; pn2 = n2; pe = e;
        }
    }

    /**
     * Wait until a record is due. Sleeping costs tens of microseconds, so nothing sleeps for less than 200 us: records
     * that are due sooner go out a little early, in a small burst. Returns the due time, or the current time when the
     * sender is more than two seconds behind (then the schedule starts over instead of flooding the broker).
     */
    static long pace(long due) {
        long now = System.nanoTime(), wait = due - now;
        if (wait > 200_000L) {
            LockSupport.parkNanos(wait - 50_000L);
            return due;
        }
        if (wait < -2_000_000_000L) return now;
        return wait > 0 ? now : due;
    }

    static void fail(String where, Throwable e) {
        if (ERRORS.incrementAndGet() <= 20) System.err.println("ERROR " + where + ": " + e);
    }

    // ------------------------------------------------------------------ produce

    static void produce() throws Exception {
        int producers = argInt("producers", 1), size = argInt("size", 1024), txnMs = argInt("txn_ms", 0);
        String topic = need("topic");
        readRate(arg("rate_file", null));
        byte[][] payloads;
        if (A.containsKey("payload")) {
            List<String> lines = Files.readAllLines(Paths.get(A.get("payload")), StandardCharsets.UTF_8);
            payloads = new byte[lines.size()][];
            for (int i = 0; i < payloads.length; i++) payloads[i] = lines.get(i).getBytes(StandardCharsets.UTF_8);
        } else {
            payloads = new byte[64][];
            java.util.Random rnd = new java.util.Random(42);
            for (int i = 0; i < payloads.length; i++) { payloads[i] = new byte[size]; rnd.nextBytes(payloads[i]); }
        }
        for (int p = 0; p < producers; p++) {
            final int id = p;
            Thread t = new Thread(() -> producer(id, producers, topic, payloads, txnMs), "kv-produce-" + p);
            t.setDaemon(true);
            t.start();
        }
    }

    static void producer(int id, int producers, String topic, byte[][] payloads, int txnMs) {
        Properties p = new Properties();
        p.put("bootstrap.servers", need("bootstrap"));
        p.put("key.serializer", ByteArraySerializer.class.getName());
        p.put("value.serializer", ByteArraySerializer.class.getName());
        p.put("client.id", "kv-p-" + id);
        p.putAll(EXTRA);
        if (txnMs > 0) p.put("transactional.id", "kv-txn-" + id);
        final Stats cb = new Stats();       // written by this producer's sender thread (callbacks)
        final Stats own = new Stats();      // written by this thread (transaction commits)
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(p)) {
            if (txnMs > 0) producer.initTransactions();
            long epoch = -1, next = 0, periodNs = 0, txnStart = 0;
            boolean inTxn = false;
            int i = id;
            while (true) {
                if (epoch != rateEpoch) {
                    epoch = rateEpoch;
                    double r = rate;
                    periodNs = r > 0 ? Math.max(1, (long) (1e9 * producers / r)) : 0;
                    next = System.nanoTime();
                }
                long start;
                if (periodNs > 0) {
                    next += periodNs;
                    start = pace(next);         // the time the record was due, so a stalled broker shows up as latency
                    if (start > next) next = start;
                } else {
                    start = System.nanoTime();
                }
                try {
                    if (txnMs > 0 && !inTxn) { producer.beginTransaction(); inTxn = true; txnStart = System.nanoTime(); }
                    final byte[] value = payloads[i++ % payloads.length];
                    final long s = start;
                    producer.send(new ProducerRecord<>(topic, value), (m, e) -> {
                        if (e != null) { fail("send", e); return; }
                        cb.n++;
                        cb.b += value.length;
                        cb.h[bucket((System.nanoTime() - s) / 1000)]++;
                    });
                    if (inTxn && System.nanoTime() - txnStart >= txnMs * 1_000_000L) {
                        long c0 = System.nanoTime();
                        producer.commitTransaction();
                        inTxn = false;
                        own.n2++;
                        own.h2[bucket((System.nanoTime() - c0) / 1000)]++;
                    }
                } catch (RuntimeException e) {
                    fail("produce", e);
                    if (txnMs > 0) {
                        try { producer.abortTransaction(); } catch (RuntimeException e2) { fail("abort", e2); return; }
                        inTxn = false;
                    }
                }
            }
        } catch (Throwable e) {
            fail("producer " + id, e);
        }
    }

    // ------------------------------------------------------------------ consume

    static Properties consumerProps(String clientId, String group) {
        Properties p = new Properties();
        p.put("bootstrap.servers", need("bootstrap"));
        p.put("key.deserializer", ByteArrayDeserializer.class.getName());
        p.put("value.deserializer", ByteArrayDeserializer.class.getName());
        p.put("client.id", clientId);
        p.put("group.id", group);
        p.put("enable.auto.commit", "false");
        p.putAll(EXTRA);
        return p;
    }

    static void consume() {
        int consumers = argInt("consumers", 1);
        String topic = need("topic"), group = arg("group", "kv"), from = arg("from", "latest");
        boolean loop = arg("loop", "0").equals("1");
        for (int c = 0; c < consumers; c++) {
            final int id = c;
            Thread t = new Thread(() -> {
                Properties p = consumerProps("kv-c-" + id, group);
                p.put("auto.offset.reset", from);
                Stats st = new Stats();
                try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(p)) {
                    consumer.subscribe(Collections.singletonList(topic));
                    int empty = 0;
                    while (true) {
                        ConsumerRecords<byte[], byte[]> rs = consumer.poll(Duration.ofMillis(200));
                        long now = System.currentTimeMillis(), bytes = 0;
                        for (ConsumerRecord<byte[], byte[]> r : rs) {
                            bytes += r.serializedValueSize();
                            st.h[bucket((now - r.timestamp()) * 1000)]++;
                        }
                        st.n += rs.count();
                        st.b += bytes;
                        if (loop) {
                            empty = rs.isEmpty() ? empty + 1 : 0;
                            if (empty >= 3 && !consumer.assignment().isEmpty()) {
                                consumer.seekToBeginning(consumer.assignment());
                                st.n2++;
                                empty = 0;
                            }
                        }
                    }
                } catch (Throwable e) {
                    fail("consumer " + id, e);
                }
            }, "kv-consume-" + c);
            t.setDaemon(true);
            t.start();
        }
    }

    // ------------------------------------------------------------------ offset commits

    /** Many consumers, each with its own group and one assigned partition; every commitSync is timed. */
    static void commits() {
        int consumers = argInt("consumers", 100);
        int threads = Math.max(1, Math.min(consumers, argInt("threads", Runtime.getRuntime().availableProcessors())));
        String topic = need("topic");
        readRate(arg("rate_file", null));
        for (int t = 0; t < threads; t++) {
            final int tid = t;
            Thread th = new Thread(() -> {
                Stats st = new Stats();
                List<KafkaConsumer<byte[], byte[]>> mine = new ArrayList<>();
                List<TopicPartition> tps = new ArrayList<>();
                try {
                    int partitions = -1;
                    for (int i = tid; i < consumers; i += threads) {
                        KafkaConsumer<byte[], byte[]> c = new KafkaConsumer<>(consumerProps("kv-o-" + i, arg("group", "kv-commit") + "-" + i));
                        if (partitions < 0) partitions = c.partitionsFor(topic).size();
                        TopicPartition tp = new TopicPartition(topic, i % partitions);
                        c.assign(Collections.singletonList(tp));
                        mine.add(c);
                        tps.add(tp);
                    }
                    long epoch = -1, next = 0, periodNs = 0, offset = 1;
                    while (true) {
                        for (int i = 0; i < mine.size(); i++) {
                            if (epoch != rateEpoch) {
                                epoch = rateEpoch;
                                double r = rate;
                                periodNs = r > 0 ? Math.max(1, (long) (1e9 * threads / r)) : 0;
                                next = System.nanoTime();
                            }
                            long start;
                            if (periodNs > 0) {
                                next += periodNs;
                                start = pace(next);
                                if (start > next) next = start;
                            } else {
                                start = System.nanoTime();
                            }
                            try {
                                mine.get(i).commitSync(Collections.singletonMap(tps.get(i), new OffsetAndMetadata(offset)));
                                st.n++;
                                st.h[bucket((System.nanoTime() - start) / 1000)]++;
                            } catch (RuntimeException e) {
                                fail("commit", e);
                            }
                        }
                        offset++;
                    }
                } catch (Throwable e) {
                    fail("commit thread " + tid, e);
                }
            }, "kv-commit-" + t);
            th.setDaemon(true);
            th.start();
        }
    }

    // ------------------------------------------------------------------ admin helpers

    static Admin adminClient() {
        Properties p = new Properties();
        p.put("bootstrap.servers", need("bootstrap"));
        p.put("client.id", "kv-admin");
        p.put("request.timeout.ms", "60000");
        p.put("default.api.timeout.ms", "300000");
        p.putAll(EXTRA);
        return Admin.create(p);
    }

    static void waitBrokers() throws Exception {
        int want = argInt("brokers", 1);
        long t0 = System.currentTimeMillis(), end = t0 + argInt("timeout", 120) * 1000L;
        String last = "";
        while (System.currentTimeMillis() < end) {
            try (Admin admin = adminClient()) {
                int nodes = admin.describeCluster().nodes().get(10, TimeUnit.SECONDS).size();
                if (nodes >= want) {
                    System.out.println("{\"ok\":true,\"nodes\":" + nodes + ",\"ms\":" + (System.currentTimeMillis() - t0) + "}");
                    return;
                }
                last = nodes + " nodes";
            } catch (Exception e) {
                last = String.valueOf(e);
            }
            Thread.sleep(1000);
        }
        System.out.println("{\"ok\":false,\"why\":\"" + last.replace('"', '\'') + "\"}");
        System.exit(2);
    }

    static boolean ready(Admin admin, Collection<String> names, int rf) throws Exception {
        Map<String, TopicDescription> ds;
        try {
            ds = allTopics(admin, names);
        } catch (Exception e) {
            return false;
        }
        for (TopicDescription d : ds.values())
            for (TopicPartitionInfo pi : d.partitions())
                if (pi.leader() == null || pi.isr().size() < rf) return false;
        return ds.size() == names.size();
    }

    @SuppressWarnings("deprecation")
    static Map<String, TopicDescription> allTopics(Admin admin, Collection<String> names) throws Exception {
        Map<String, TopicDescription> out = new HashMap<>();
        List<String> list = new ArrayList<>(names);
        for (int i = 0; i < list.size(); i += 500)
            out.putAll(admin.describeTopics(list.subList(i, Math.min(list.size(), i + 500))).allTopicNames().get(120, TimeUnit.SECONDS));
        return out;
    }

    static void topic() throws Exception {
        String name = need("topic");
        int parts = argInt("parts", 1), rf = argInt("rf", 1);
        long t0 = System.currentTimeMillis();
        try (Admin admin = adminClient()) {
            admin.createTopics(Collections.singletonList(new NewTopic(name, parts, (short) rf).configs(CFG))).all().get(300, TimeUnit.SECONDS);
            long end = t0 + 600_000L;
            while (!ready(admin, Collections.singletonList(name), rf)) {
                if (System.currentTimeMillis() > end) { System.out.println("{\"ok\":false,\"why\":\"topic not ready\"}"); System.exit(2); }
                Thread.sleep(500);
            }
        }
        System.out.println("{\"ok\":true,\"ms\":" + (System.currentTimeMillis() - t0) + "}");
    }

    /** Controller path: create topics in batches, wait until all partitions have leaders, then delete them. */
    static void admin() throws Exception {
        int topics = argInt("topics", 100), parts = argInt("parts", 10), rf = argInt("rf", 1), batch = argInt("batch", 20);
        int rounds = argInt("rounds", 3);
        try (Admin admin = adminClient()) {
            for (int round = 0; round < rounds; round++) {
                List<String> names = new ArrayList<>();
                for (int i = 0; i < topics; i++) names.add("kv-admin-" + round + "-" + i);
                long t0 = System.nanoTime();
                for (int i = 0; i < topics; i += batch) {
                    List<NewTopic> nts = new ArrayList<>();
                    for (String n : names.subList(i, Math.min(topics, i + batch))) nts.add(new NewTopic(n, parts, (short) rf));
                    admin.createTopics(nts).all().get(600, TimeUnit.SECONDS);
                }
                long t1 = System.nanoTime();
                while (!ready(admin, names, rf)) Thread.sleep(100);
                long t2 = System.nanoTime();
                Set<String> listed = admin.listTopics().names().get(120, TimeUnit.SECONDS);
                allTopics(admin, names);
                long t3 = System.nanoTime();
                admin.deleteTopics(names).all().get(600, TimeUnit.SECONDS);
                Set<String> left = new HashSet<>(names);
                while (true) {
                    left.retainAll(admin.listTopics().names().get(120, TimeUnit.SECONDS));
                    if (left.isEmpty()) break;
                    Thread.sleep(100);
                }
                long t4 = System.nanoTime();
                System.out.println("{\"t\":" + System.currentTimeMillis() + ",\"round\":" + round + ",\"topics\":" + topics
                    + ",\"parts\":" + parts + ",\"create_ms\":" + (t1 - t0) / 1_000_000 + ",\"ready_ms\":" + (t2 - t0) / 1_000_000
                    + ",\"describe_ms\":" + (t3 - t2) / 1_000_000 + ",\"delete_ms\":" + (t4 - t3) / 1_000_000
                    + ",\"listed\":" + listed.size() + "}");
                System.out.flush();
            }
        }
        System.out.println("{\"done\":true}");
    }

    // ------------------------------------------------------------------ jmx poller

    static void jmx() throws Exception {
        String url = need("url");
        long interval = Long.parseLong(arg("interval_ms", "2000"));
        Set<String> attrs = new HashSet<>(java.util.Arrays.asList(arg("attrs", "Count,Value,Mean").split(",")));
        JMXConnector conn = null;
        long end = System.currentTimeMillis() + 120_000;
        while (conn == null) {
            try {
                conn = JMXConnectorFactory.connect(new JMXServiceURL(url));
            } catch (Exception e) {
                if (System.currentTimeMillis() > end) throw e;
                Thread.sleep(1000);
            }
        }
        MBeanServerConnection mbs = conn.getMBeanServerConnection();
        Map<ObjectName, String[]> beans = new TreeMap<>();
        long lastScan = 0;
        while (true) {
            long now = System.currentTimeMillis();
            if (now - lastScan > 30_000) {      // beans appear late (request metrics on first use, GC beans)
                lastScan = now;
                for (String q : QUERIES) {
                    for (ObjectName on : mbs.queryNames(new ObjectName(q), null)) {
                        if (beans.containsKey(on)) continue;
                        List<String> have = new ArrayList<>();
                        for (MBeanAttributeInfo ai : mbs.getMBeanInfo(on).getAttributes())
                            if (attrs.contains(ai.getName())) have.add(ai.getName());
                        beans.put(on, have.toArray(new String[0]));
                    }
                }
            }
            StringBuilder sb = new StringBuilder("{\"t\":" + now + ",\"v\":{");
            boolean first = true;
            for (Map.Entry<ObjectName, String[]> e : beans.entrySet()) {
                try {
                    for (Object o : mbs.getAttributes(e.getKey(), e.getValue())) {
                        Attribute a = (Attribute) o;
                        if (!(a.getValue() instanceof Number)) continue;
                        double v = ((Number) a.getValue()).doubleValue();
                        if (Double.isNaN(v) || Double.isInfinite(v)) continue;
                        if (!first) sb.append(',');
                        first = false;
                        sb.append('"').append(e.getKey().getCanonicalName().replace('"', '\'')).append('|').append(a.getName())
                            .append("\":").append(v);
                    }
                } catch (Exception ex) {
                    // the bean went away or the broker is stopping
                }
            }
            System.out.println(sb.append("}}"));
            System.out.flush();
            long sleep = interval - (System.currentTimeMillis() - now);
            if (sleep > 0) Thread.sleep(sleep);
        }
    }
}
