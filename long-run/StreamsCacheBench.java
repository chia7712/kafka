import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.SessionWindows;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.kstream.WindowedSerdes;
import org.apache.kafka.streams.state.SessionStore;
import org.apache.kafka.streams.state.Stores;
import org.apache.kafka.streams.state.WindowStore;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.SplittableRandom;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.LockSupport;

/**
 * Measures the Kafka Streams record cache with one topology: input, groupByKey, aggregate, output topic.
 *
 *   gen      writes a fixed input topic and the expected final aggregates
 *   app      runs the topology until the input is used up, samples CPU and progress
 *   load     sends at a fixed rate and measures how long each input record needs until a result that includes it arrives
 *   verify   reads the output or changelog topic: record count, bytes, and a checksum of the last value per key
 *
 * Key: 16 bytes (hash of the id, id). Input value: long, then payload. Aggregate: count, sum, payload of the newest record.
 * The last line on stdout is one JSON object.
 */
public class StreamsCacheBench {

    private static final Map<String, String> ARGS = new HashMap<>();
    // the current time: old record timestamps would make the broker roll and compact changelog segments early
    private static final long T0 = System.currentTimeMillis();

    public static void main(final String[] args) throws Exception {
        for (int i = 1; i < args.length; i++) {
            final var eq = args[i].indexOf('=');
            ARGS.put(args[i].substring(0, eq), args[i].substring(eq + 1));
        }
        final var out = switch (args[0]) {
            case "gen" -> gen();
            case "app" -> app();
            case "load" -> load();
            case "verify" -> verify();
            case "delete" -> delete();
            default -> throw new IllegalArgumentException(args[0]);
        };
        final var json = new StringBuilder("{");
        out.forEach((k, v) -> json.append(json.length() > 1 ? "," : "").append('"').append(k).append("\":")
            .append(v instanceof String ? "\"" + v + "\"" : v));
        System.out.println(json.append('}'));
        System.exit(0);
    }

    static String str(final String k, final String d) {
        return ARGS.getOrDefault(k, d);
    }

    static long num(final String k, final long d) {
        return Long.parseLong(str(k, Long.toString(d)));
    }

    // ---------------------------------------------------------------- keys

    static long mix(final long x) {
        var z = x + 0x9E3779B97F4A7C15L;
        z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
        z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
        return z ^ (z >>> 31);
    }

    /** u1000: uniform over 1000 keys. z1000000: zipf (s = 1) over 1M keys. seq: every record has a new key. */
    static final class Keys {
        final int space;
        private final SplittableRandom random;
        private final double[] cdf;
        private final boolean seq;
        private int next;

        Keys(final String dist, final long records, final long seed) {
            random = new SplittableRandom(seed);
            seq = dist.equals("seq");
            space = seq ? Math.toIntExact(records) : Integer.parseInt(dist.substring(1));
            if (dist.charAt(0) == 'z') {
                cdf = new double[space];
                var sum = 0.0;
                for (int i = 0; i < space; i++) {
                    sum += 1.0 / (i + 1);
                    cdf[i] = sum;
                }
                for (int i = 0; i < space; i++) cdf[i] /= sum;
            } else {
                cdf = null;
            }
        }

        int next() {
            if (seq) return next++;
            if (cdf == null) return random.nextInt(space);
            final var at = Arrays.binarySearch(cdf, random.nextDouble());
            return Math.min(space - 1, at < 0 ? -at - 1 : at);
        }
    }

    static byte[] key(final int id) {
        return ByteBuffer.allocate(16).putLong(mix(id)).putLong(id).array();
    }

    static int partition(final int id, final int partitions) {
        return (int) ((mix(id) >>> 1) % partitions);
    }

    static byte[] value(final int size, final long i) {
        final var b = ByteBuffer.allocate(size).putLong(mix(i));
        var x = i;
        while (b.remaining() >= 8) b.putLong(x = mix(x));
        return b.array();
    }

    static long checksum(final long[] count, final long[] sum) {
        var h = 0L;
        for (int id = 0; id < count.length; id++)
            if (count[id] > 0) h += mix(mix(mix(id) ^ count[id]) ^ sum[id]);
        return h;
    }

    static Properties client() {
        final var p = new Properties();
        p.put("bootstrap.servers", str("bootstrap", "127.0.0.1:39301"));
        return p;
    }

    static void createTopic(final String topic, final int partitions) throws Exception {
        try (var admin = Admin.create(client())) {
            admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1))).all().get();
        }
    }

    static KafkaProducer<byte[], byte[]> producer(final String linger, final String batch) {
        final var p = client();
        p.put("acks", "1");
        p.put("linger.ms", linger);
        p.put("batch.size", batch);
        p.put("enable.idempotence", "false");
        p.put("buffer.memory", "134217728");
        return new KafkaProducer<>(p, new ByteArraySerializer(), new ByteArraySerializer());
    }

    // ---------------------------------------------------------------- gen

    static Map<String, Object> gen() throws Exception {
        final var topic = str("topic", null);
        final var records = num("records", 0);
        final var partitions = (int) num("partitions", 4);
        final var size = (int) num("value", 100);
        final var keys = new Keys(str("dist", null), records, 42);
        final var count = new long[keys.space];
        final var sum = new long[keys.space];
        createTopic(topic, partitions);
        final var error = new AtomicReference<Exception>();
        final var start = System.nanoTime();
        try (var producer = producer("5", "262144")) {
            for (long i = 0; i < records; i++) {
                final var id = keys.next();
                count[id]++;
                sum[id] += mix(i);
                producer.send(new ProducerRecord<>(topic, partition(id, partitions), T0 + i / 1000, key(id), value(size, i)),
                    (m, e) -> { if (e != null) error.set(e); });
            }
        }
        if (error.get() != null) throw error.get();
        final var out = new TreeMap<String, Object>();
        out.put("records", records);
        out.put("keys", Arrays.stream(count).filter(c -> c > 0).count());
        out.put("checksum", Long.toHexString(checksum(count, sum)));
        out.put("seconds", (System.nanoTime() - start) / 1e9);
        return out;
    }

    static Map<String, Object> delete() throws Exception {
        try (var admin = Admin.create(client())) {
            final var names = admin.listTopics().names().get().stream().filter(t -> t.startsWith(str("prefix", "?"))).toList();
            admin.deleteTopics(names).all().get();
            return Map.of("deleted", names.size());
        }
    }

    // ---------------------------------------------------------------- app

    record Sample(long nanos, long count, long processCpu, long brokerCpu, long streamCpu, long producerCpu, long allocated, long gcMs) { }

    static final LongAdder PROCESSED = new LongAdder();
    static final com.sun.management.OperatingSystemMXBean OS =
        (com.sun.management.OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
    static final com.sun.management.ThreadMXBean THREADS = (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();

    /** user + system CPU time of another process, in nanoseconds. Clock ticks are 10 ms. */
    static long pidCpu(final long pid) {
        if (pid <= 0) return 0;
        try {
            final var s = Files.readString(Path.of("/proc/" + pid + "/stat"));
            final var f = s.substring(s.lastIndexOf(')') + 2).split(" ");
            return (Long.parseLong(f[11]) + Long.parseLong(f[12])) * 10_000_000L;
        } catch (final Exception e) {
            return 0;
        }
    }

    static Sample sample(final long brokerPid) {
        var stream = 0L;
        var producer = 0L;
        for (final var info : THREADS.getThreadInfo(THREADS.getAllThreadIds())) {
            if (info == null) continue;
            final var name = info.getThreadName();
            if (name.startsWith("kafka-producer-network-thread")) producer += THREADS.getThreadCpuTime(info.getThreadId());
            else if (name.matches(".*-StreamThread-\\d+")) stream += THREADS.getThreadCpuTime(info.getThreadId());
        }
        final var gc = ManagementFactory.getGarbageCollectorMXBeans().stream().mapToLong(g -> g.getCollectionTime()).sum();
        return new Sample(System.nanoTime(), PROCESSED.sum(), OS.getProcessCpuTime(), pidCpu(brokerPid), stream, producer,
            THREADS.getTotalThreadAllocatedBytes(), gc);
    }

    static byte[] aggregate(final byte[] value, final byte[] agg, final int aggSize) {
        final var in = ByteBuffer.wrap(value);
        final var old = ByteBuffer.wrap(agg);
        final var result = ByteBuffer.allocate(aggSize);
        result.putLong(old.getLong(0) + 1).putLong(old.getLong(8) + in.getLong(0));
        result.put(value, 8, Math.min(aggSize - 16, value.length - 8));
        PROCESSED.increment();
        return result.array();
    }

    static Map<String, Object> app() throws Exception {
        final var name = str("name", null);
        final var aggSize = (int) num("agg", 100);
        final var records = num("records", 0);
        final var warm = num("warm", records / 4);
        final var end = num("end", records);
        final var brokerPid = num("brokerPid", 0);
        final var eos = str("eos", "0").equals("1");
        final var logging = str("logging", "1").equals("1");

        final var p = client();
        p.put(StreamsConfig.APPLICATION_ID_CONFIG, name);
        p.put(StreamsConfig.STATE_DIR_CONFIG, str("state", null));
        p.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, str("cache", "10485760"));
        p.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, str("commit", eos ? "100" : "30000"));
        p.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, eos ? StreamsConfig.EXACTLY_ONCE_V2 : StreamsConfig.AT_LEAST_ONCE);
        p.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, str("threads", "1"));
        p.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, "1");
        p.put("auto.offset.reset", "earliest");
        // keep every changelog record so that it can be counted afterwards
        p.put(StreamsConfig.topicPrefix("min.compaction.lag.ms"), "604800000");

        final var bytes = Serdes.ByteArray();
        final var builder = new StreamsBuilder();
        final var grouped = builder.stream(str("input", null), Consumed.with(bytes, bytes)).groupByKey(Grouped.with(bytes, bytes));
        final var output = str("output", null);
        final var kind = str("store", "rocksdb");
        switch (kind) {
            case "window" -> {
                // one window per key, so the final aggregates can be checked
                final var size = Duration.ofDays(1);
                grouped.windowedBy(TimeWindows.ofSizeWithNoGrace(size))
                    .aggregate(() -> new byte[aggSize], (k, v, agg) -> aggregate(v, agg, aggSize),
                        Materialized.<byte[], byte[], WindowStore<Bytes, byte[]>>as("agg").withKeySerde(bytes).withValueSerde(bytes))
                    .toStream().to(output, Produced.with(new WindowedSerdes.TimeWindowedSerde<>(bytes, size.toMillis()), bytes));
            }
            // one session per key that grows with every record
            case "session" -> grouped.windowedBy(SessionWindows.ofInactivityGapWithNoGrace(Duration.ofHours(6)))
                .aggregate(() -> new byte[aggSize], (k, v, agg) -> aggregate(v, agg, aggSize), (k, x, y) -> {
                    final var left = ByteBuffer.wrap(x);
                    final var right = ByteBuffer.wrap(y);
                    final var result = y.clone();
                    ByteBuffer.wrap(result).putLong(left.getLong() + right.getLong()).putLong(left.getLong() + right.getLong());
                    return result;
                }, Materialized.<byte[], byte[], SessionStore<Bytes, byte[]>>as("agg").withKeySerde(bytes).withValueSerde(bytes))
                .toStream().to(output, Produced.with(new WindowedSerdes.SessionWindowedSerde<>(bytes), bytes));
            default -> {
                final var store = kind.equals("memory") ? Stores.inMemoryKeyValueStore("agg") : Stores.persistentTimestampedKeyValueStore("agg");
                final var materialized = Materialized.<byte[], byte[]>as(store).withKeySerde(bytes).withValueSerde(bytes);
                grouped.aggregate(() -> new byte[aggSize], (k, v, agg) -> aggregate(v, agg, aggSize),
                        logging ? materialized : materialized.withLoggingDisabled())
                    .toStream().to(output, Produced.with(bytes, bytes));
            }
        }

        createTopic(str("output", null), (int) num("partitions", 4));
        final var failure = new AtomicReference<Throwable>();
        final var streams = new KafkaStreams(builder.build(p), p);
        streams.setUncaughtExceptionHandler(e -> {
            failure.set(e);
            return org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.SHUTDOWN_CLIENT;
        });
        final var running = new CountDownLatch(1);
        streams.setStateListener((now, before) -> { if (now == KafkaStreams.State.RUNNING) running.countDown(); });
        streams.start();
        if (!running.await(120, TimeUnit.SECONDS)) throw new IllegalStateException("not running", failure.get());
        System.out.println("RUNNING");

        Sample from = null;
        Sample to = null;
        var lastCount = -1L;
        var lastChange = System.nanoTime();
        var longestStall = 0L;
        while (true) {
            final var count = PROCESSED.sum();
            final var now = System.nanoTime();
            if (count != lastCount) {
                if (from != null && to == null) longestStall = Math.max(longestStall, now - lastChange);
                lastCount = count;
                lastChange = now;
            }
            if (from == null && count >= warm) from = sample(brokerPid);
            if (to == null && count >= end) to = sample(brokerPid);
            if (count >= records) break;
            if (failure.get() != null) throw new IllegalStateException("streams failed", failure.get());
            if (now - lastChange > 180_000_000_000L) throw new IllegalStateException("no progress for 180 s at " + count);
            Thread.sleep(5);
        }
        var heapMb = 0.0;
        if (str("heap", "0").equals("1")) {
            System.gc();
            heapMb = ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed() / 1048576.0;
        }
        streams.close(Duration.ofSeconds(120));
        final var closed = sample(brokerPid);
        // the stream and producer threads are gone after close, so their CPU is taken from the sample before it
        final var last = end == records ? closed : to;

        final var out = new TreeMap<String, Object>();
        final var n = end - from.count;
        final var wall = (last.nanos - from.nanos) / 1e9;
        out.put("window_records", n);
        out.put("window_s", wall);
        out.put("close_s", (closed.nanos - to.nanos) / 1e9);
        out.put("krec_per_s", n / wall / 1e3);
        out.put("app_cpu_us_per_rec", (last.processCpu - from.processCpu) / 1e3 / n);
        out.put("broker_cpu_us_per_rec", (last.brokerCpu - from.brokerCpu) / 1e3 / n);
        out.put("app_cores", (last.processCpu - from.processCpu) / 1e9 / wall);
        out.put("broker_cores", (last.brokerCpu - from.brokerCpu) / 1e9 / wall);
        final var busy = (to.nanos - from.nanos) / 1e9;
        out.put("stream_thread_cores", (to.streamCpu - from.streamCpu) / 1e9 / busy);
        out.put("producer_thread_cores", (to.producerCpu - from.producerCpu) / 1e9 / busy);
        out.put("alloc_bytes_per_rec", (double) (to.allocated - from.allocated) / n);
        out.put("gc_ms", to.gcMs - from.gcMs);
        out.put("longest_stall_ms", longestStall / 1e6);
        out.put("heap_after_gc_mb", heapMb);
        return out;
    }

    // ---------------------------------------------------------------- load

    static Map<String, Object> load() throws Exception {
        final var rate = num("rate", 0);
        final var warm = Math.toIntExact(rate * num("warmSeconds", 30));
        final var end = Math.toIntExact(warm + rate * num("seconds", 60));
        final var total = Math.toIntExact(end + rate * num("tailSeconds", 35));
        final var partitions = (int) num("partitions", 4);
        final var size = (int) num("value", 100);
        final var keys = new Keys(str("dist", null), total, 43);
        // the whole sequence is known in advance: next[i] is the following record with the same key
        final var ids = new int[total];
        final var next = new int[total];
        final var head = new int[keys.space];
        final var tail = new int[keys.space];
        final var resolved = new long[keys.space];
        Arrays.fill(head, -1);
        for (int i = 0; i < total; i++) {
            final var id = ids[i] = keys.next();
            next[i] = -1;
            if (head[id] < 0) head[id] = i;
            else next[tail[id]] = i;
            tail[id] = i;
        }
        final var due = new long[total];
        final VarHandle dueHandle = MethodHandles.arrayElementVarHandle(long[].class);
        final var latency = new long[end - warm];
        Arrays.fill(latency, -1);
        final var open = new CountDownLatch(end - warm);
        final var failure = new AtomicReference<Exception>();
        final var ready = new CountDownLatch(1);
        final var outputs = new LongAdder();

        final var consumerThread = new Thread(() -> {
            final var c = client();
            c.put("group.id", "ksc-load");
            c.put("isolation.level", str("eos", "0").equals("1") ? "read_committed" : "read_uncommitted");
            c.put("enable.auto.commit", "false");
            try (var consumer = new KafkaConsumer<>(c, new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
                final var tps = consumer.partitionsFor(str("output", null)).stream()
                    .map(i -> new TopicPartition(i.topic(), i.partition())).toList();
                consumer.assign(tps);
                consumer.seekToBeginning(tps);
                tps.forEach(consumer::position);
                ready.countDown();
                while (open.getCount() > 0) {
                    final var records = consumer.poll(Duration.ofMillis(100));
                    final var now = System.nanoTime();
                    for (final var r : records) {
                        outputs.increment();
                        final var id = (int) ByteBuffer.wrap(r.key()).getLong(8);
                        final var count = ByteBuffer.wrap(r.value()).getLong(0);
                        while (resolved[id] < count) {
                            final var i = head[id];
                            head[id] = next[i];
                            resolved[id]++;
                            if (i >= warm && i < end) {
                                latency[i - warm] = now - (long) dueHandle.getAcquire(due, i);
                                open.countDown();
                            }
                        }
                    }
                }
            } catch (final Exception e) {
                failure.set(e);
                ready.countDown();
            }
        }, "result-consumer");
        consumerThread.setDaemon(true);
        consumerThread.start();
        ready.await();

        var late = 0L;
        try (var producer = producer("0", "16384")) {
            final var start = System.nanoTime() + 1_000_000_000L;
            for (int i = 0; i < total; i++) {
                final var at = start + (long) (i * 1e9 / rate);
                long now;
                while ((now = System.nanoTime()) < at) if (at - now > 60_000) LockSupport.parkNanos(at - now);
                if (i >= warm && i < end) late = Math.max(late, now - at);
                dueHandle.setRelease(due, i, at);
                producer.send(new ProducerRecord<>(str("input", null), partition(ids[i], partitions), key(ids[i]), value(size, i)),
                    (m, e) -> { if (e != null) failure.compareAndSet(null, e); });
            }
        }
        final var complete = open.await(120, TimeUnit.SECONDS);
        if (failure.get() != null) throw failure.get();
        if (!complete) throw new IllegalStateException(open.getCount() + " input records never showed up in a result");
        Arrays.sort(latency);
        final var out = new TreeMap<String, Object>();
        out.put("lat_records", latency.length);
        for (final var q : new double[]{0.5, 0.9, 0.99, 0.999})
            out.put("lat_p" + Double.toString(q * 100).replaceAll("\\.0$", "").replace(".", "") + "_ms", latency[(int) (q * (latency.length - 1))] / 1e6);
        out.put("lat_max_ms", latency[latency.length - 1] / 1e6);
        out.put("lat_mean_ms", Arrays.stream(latency).average().orElseThrow() / 1e6);
        out.put("sender_max_late_ms", late / 1e6);
        out.put("results_seen", outputs.sum());
        return out;
    }

    // ---------------------------------------------------------------- verify

    static Map<String, Object> verify() throws Exception {
        final var topic = str("topic", null);
        final var aggSize = (int) num("agg", 100);
        final var space = (int) num("space", 0);
        final var count = new long[space];
        final var sum = new long[space];
        final var records = new LongAdder();
        final var bytes = new LongAdder();
        final var failure = new AtomicReference<Exception>();
        final List<TopicPartition> tps;
        try (var admin = Admin.create(client())) {
            tps = admin.describeTopics(List.of(topic)).allTopicNames().get().get(topic).partitions().stream()
                .map(i -> new TopicPartition(topic, i.partition())).toList();
        }
        // a key lives in one partition only, so the threads never touch the same array slot
        final var threads = tps.stream().map(tp -> new Thread(() -> {
            final var c = client();
            c.put("isolation.level", "read_committed");
            c.put("max.poll.records", "20000");
            c.put("enable.auto.commit", "false");
            try (var consumer = new KafkaConsumer<>(c, new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
                consumer.assign(List.of(tp));
                consumer.seekToBeginning(List.of(tp));
                final var stop = consumer.endOffsets(List.of(tp)).get(tp);
                while (consumer.position(tp) < stop) {
                    var n = 0L;
                    var b = 0L;
                    for (final var r : consumer.poll(Duration.ofMillis(200))) {
                        n++;
                        b += r.key().length + (r.value() == null ? 0 : r.value().length);
                        if (r.value() == null) continue;   // a session that was replaced
                        final var id = (int) ByteBuffer.wrap(r.key()).getLong(8);
                        final var v = ByteBuffer.wrap(r.value(), r.value().length - aggSize, aggSize);
                        count[id] = v.getLong();
                        sum[id] = v.getLong();
                    }
                    records.add(n);
                    bytes.add(b);
                }
            } catch (final Exception e) {
                failure.set(e);
            }
        })).toList();
        threads.forEach(Thread::start);
        for (final var t : threads) t.join();
        if (failure.get() != null) throw failure.get();
        final var out = new TreeMap<String, Object>();
        out.put("records", records.sum());
        out.put("bytes", bytes.sum());
        out.put("checksum", Long.toHexString(checksum(count, sum)));
        return out;
    }
}
