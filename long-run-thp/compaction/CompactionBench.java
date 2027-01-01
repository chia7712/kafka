/*
 * Direct harness around Kafka's log cleaner.
 *
 * It lives in Kafka's own package because LogCleanerManager, CleanerStats and friends expose what we need
 * package-privately. One JVM runs one case:
 *   1. "prep" work (main thread): write a deterministic log once, then before every iteration rebuild the same
 *      starting state from it (hard links to the .log files, copies of the indexes) and load it as UnifiedLog.
 *   2. "cleaner" thread: the same steps as LogCleaner.CleanerThread#cleanFilthiestLog (grab the dirtiest log,
 *      Cleaner#clean, doneCleaning, deletable logs, uncleanable partitions) until nothing is left to clean, with a
 *      clock around each step. Nothing else ever runs on that thread, so the profile of the thread is the cleaner.
 *   3. verify (main thread): read the result back and check that exactly the last record of every key is there.
 */
package org.apache.kafka.storage.internals.log;

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.record.internal.CompressionType;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.MemoryRecordsBuilder;
import org.apache.kafka.common.record.internal.Record;
import org.apache.kafka.common.record.internal.RecordBatch;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.internals.BufferSupplier;
import org.apache.kafka.common.utils.internals.CloseableIterator;
import org.apache.kafka.server.util.Scheduler;
import org.apache.kafka.storage.internals.checkpoint.OffsetCheckpointFile;
import org.apache.kafka.storage.internals.utils.Throttler;
import org.apache.kafka.storage.log.metrics.BrokerTopicStats;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.DigestException;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Delayed;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import java.util.stream.Stream;

public class CompactionBench {

    // ------------------------------------------------------------------ data: a pure function of (spec, offset)

    /**
     * Partition content. Offsets [0, clean) hold every key once: that is what an already compacted section looks like.
     * Offsets [clean, records) hold keys in a pseudo-random order in which every key shows up equally often (+-1).
     */
    public static final class Spec {
        final int recordSize;
        final int keySize = 16;
        final int valueSize;
        final long records;
        final long keys;
        final long clean;
        final long permN;
        final int halfBits;
        final byte[] blob;

        public Spec(int recordSize, long records, double dup, double cleanFraction) {
            this.recordSize = recordSize;
            this.valueSize = Math.max(10, recordSize - keySize);
            this.records = records;
            if (cleanFraction > 0) {
                this.clean = Math.max(1, Math.round(records * cleanFraction));
                this.keys = clean;
            } else {
                this.clean = 0;
                this.keys = Math.max(1, Math.round(records * (1 - dup)));
            }
            this.permN = records - clean;
            int bits = 64 - Long.numberOfLeadingZeros(Math.max(1, permN - 1));
            this.halfBits = Math.max(1, (bits + 1) / 2);
            this.blob = textBlob(1 << 20);
        }

        /** Bijection on [0, permN): a small Feistel network with cycle walking. */
        private long perm(long i) {
            long mask = (1L << halfBits) - 1;
            long x = i;
            do {
                long l = x >>> halfBits;
                long r = x & mask;
                for (int round = 1; round <= 4; round++) {
                    long h = (r + 0x9E3779B97F4A7C15L * round) * 0xBF58476D1CE4E5B9L;
                    h ^= h >>> 29;
                    h *= 0x94D049BB133111EBL;
                    h ^= h >>> 32;
                    long nr = l ^ (h & mask);
                    l = r;
                    r = nr;
                }
                x = (l << halfBits) | r;
            } while (x >= permN);
            return x;
        }

        public long keyCount() {
            return keys;
        }

        public int valueSize() {
            return valueSize;
        }

        public long keyAt(long offset) {
            return offset < clean ? offset : perm(offset - clean) % keys;
        }

        /** The last offset of every key: exactly these records must survive. */
        long[] lastOffsets() {
            long[] last = new long[Math.toIntExact(keys)];
            Arrays.fill(last, -1L);
            for (long o = 0; o < records; o++)
                last[(int) keyAt(o)] = o;
            return last;
        }

        static void digits(byte[] dst, int from, int n, long v) {
            for (int i = from + n - 1; i >= from; i--) {
                dst[i] = (byte) ('0' + v % 10);
                v /= 10;
            }
        }

        public void fillKey(byte[] dst, long offset) {
            dst[0] = 'k';
            dst[1] = 'e';
            dst[2] = 'y';
            dst[3] = '-';
            digits(dst, 4, keySize - 4, keyAt(offset));
        }

        /** 10 digits of the offset, then a slice of log-like JSON text (so that compression behaves like real data). */
        public void fillValue(byte[] dst, long offset) {
            digits(dst, 0, 10, offset);
            long h = (offset + 1) * 0x9E3779B97F4A7C15L;
            int from = (int) ((h >>> 40) % (blob.length - dst.length));
            System.arraycopy(blob, from, dst, 10, dst.length - 10);
        }

        /** The key index stored in a record, after checking key and value byte for byte. */
        long check(Record r, byte[] k, byte[] v) {
            long offset = r.offset();
            if (offset < 0 || offset >= records)
                throw new IllegalStateException("unexpected offset " + offset);
            fillKey(k, offset);
            fillValue(v, offset);
            ByteBuffer rk = r.key();
            ByteBuffer rv = r.value();
            if (!ByteBuffer.wrap(k).equals(rk) || !ByteBuffer.wrap(v).equals(rv))
                throw new IllegalStateException("record content differs at offset " + offset);
            return keyAt(offset);
        }

        private static byte[] textBlob(int size) {
            String[] words = ("order payment shipment customer account inventory request response timeout retry success failure "
                + "warehouse region gateway session token profile checkout refund invoice ledger balance transfer "
                + "pending approved rejected created updated deleted service endpoint latency upstream downstream").split(" ");
            Random rnd = new Random(42);
            StringBuilder sb = new StringBuilder(size + 2048);
            while (sb.length() < size) {
                sb.append("{\"ts\":\"2026-12-").append(10 + rnd.nextInt(19)).append('T').append(10 + rnd.nextInt(14)).append(':')
                    .append(10 + rnd.nextInt(50)).append(':').append(10 + rnd.nextInt(50)).append("Z\",\"level\":\"")
                    .append(rnd.nextInt(5) == 0 ? "WARN" : "INFO").append("\",\"host\":\"api-").append(rnd.nextInt(24))
                    .append(".prod.example.internal\",\"service\":\"").append(words[rnd.nextInt(words.length)])
                    .append("\",\"trace_id\":\"").append(Long.toHexString(rnd.nextLong())).append(Long.toHexString(rnd.nextLong()))
                    .append("\",\"user_id\":").append(rnd.nextInt(5000000)).append(",\"msg\":\"");
                int n = 10 + rnd.nextInt(40);
                for (int i = 0; i < n; i++)
                    sb.append(rnd.nextInt(100) < 85 ? words[rnd.nextInt(words.length)] : String.valueOf(rnd.nextInt(100000))).append(' ');
                sb.append("\"}\n");
            }
            return Arrays.copyOf(sb.toString().getBytes(StandardCharsets.US_ASCII), size);
        }
    }

    // ------------------------------------------------------------------ clocks

    /** Wall time, CPU time of this thread, and bytes allocated by this thread, per phase. */
    static final class Phases {
        static final String[] NAMES = {"select", "clear", "map", "clean", "plan", "finish"};
        static final int SELECT = 0, CLEAR = 1, MAP = 2, CLEAN = 3, PLAN = 4, FINISH = 5;
        static final com.sun.management.ThreadMXBean MX = (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
        final long[] wall = new long[NAMES.length];
        final long[] cpu = new long[NAMES.length];
        final long[] alloc = new long[NAMES.length];

        void add(int phase, long[] from, long[] to, int sign) {
            wall[phase] += sign * (to[0] - from[0]);
            cpu[phase] += sign * (to[1] - from[1]);
            alloc[phase] += sign * (to[2] - from[2]);
        }

        static long[] now() {
            return new long[]{System.nanoTime(), MX.getCurrentThreadCpuTime(), MX.getCurrentThreadAllocatedBytes()};
        }
    }

    static final class TimedMap extends SkimpyOffsetMap {
        Phases phases;
        long clears;

        TimedMap(int memory) throws NoSuchAlgorithmException {
            super(memory, CleanerConfig.HASH_ALGORITHM);
        }

        // Only a Kafka with the "clear only what is needed" patch has clear(long). It is looked up by name, so this file
        // compiles and runs with and without the patch; there is no @Override below for the same reason.
        private static final java.lang.invoke.MethodHandle CLEAR_N = sized();

        private static java.lang.invoke.MethodHandle sized() {
            try {
                return java.lang.invoke.MethodHandles.lookup().findSpecial(SkimpyOffsetMap.class, "clear",
                    java.lang.invoke.MethodType.methodType(void.class, long.class), TimedMap.class);
            } catch (ReflectiveOperationException e) {
                return null;
            }
        }

        private boolean inClear;                  // clear() may call clear(long); time only the outer one

        @Override
        public void clear() {
            timed(-1);
        }

        public void clear(long maxEntries) {
            timed(maxEntries);
        }

        private void timed(long n) {
            boolean outer = !inClear;
            inClear = true;
            long[] a = Phases.now();
            try {
                if (n < 0)
                    super.clear();
                else
                    CLEAR_N.invokeExact(this, n);
            } catch (RuntimeException | Error e) {
                throw e;
            } catch (Throwable t) {
                throw new IllegalStateException(t);
            }
            if (outer) {
                long[] b = Phases.now();
                phases.add(Phases.CLEAR, a, b, 1);
                phases.add(Phases.MAP, a, b, -1);      // clear() runs inside buildOffsetMap()
                clears++;
                inClear = false;
            }
        }
    }

    static final class TimedCleaner extends Cleaner {
        Phases phases;

        TimedCleaner(OffsetMap map, int ioBufferSize, int maxMessage, Throttler throttler, java.util.function.Consumer<TopicPartition> checkDone) {
            super(0, map, ioBufferSize, maxMessage, CleanerConfig.LOG_CLEANER_DEDUPE_BUFFER_LOAD_FACTOR, throttler, Time.SYSTEM, checkDone);
        }

        @Override
        public void buildOffsetMap(UnifiedLog log, long start, long end, OffsetMap map, CleanerStats stats) throws IOException, DigestException {
            long[] a = Phases.now();
            super.buildOffsetMap(log, start, end, map, stats);
            long[] b = Phases.now();
            phases.add(Phases.MAP, a, b, 1);
            phases.add(Phases.PLAN, a, b, -1);     // the rest of doClean() is "plan": grouping segments and so on
        }

        @Override
        public void cleanSegments(UnifiedLog log, List<LogSegment> segments, OffsetMap map, long currentTime, CleanerStats stats,
                                  CleanedTransactionMetadata txn, long legacyDeleteHorizonMs) throws IOException {
            long[] a = Phases.now();
            super.cleanSegments(log, segments, map, currentTime, stats, txn, legacyDeleteHorizonMs);
            long[] b = Phases.now();
            phases.add(Phases.CLEAN, a, b, 1);
            phases.add(Phases.PLAN, a, b, -1);
        }
    }

    /** Segment files are deleted 60 s later in a broker, on another thread. Here: after the iteration, off the clock. */
    static final class DeferredScheduler implements Scheduler {
        final ConcurrentLinkedQueue<Runnable> tasks = new ConcurrentLinkedQueue<>();

        @Override
        public void startup() { }

        @Override
        public void shutdown() { }

        @Override
        public ScheduledFuture<?> schedule(String name, Runnable task, long delayMs, long periodMs) {
            if (name.contains("delete"))
                tasks.add(task);
            return new Handle();
        }

        @Override
        public void resizeThreadPool(int newSize) { }

        /** What schedule() must return: UnifiedLog#close cancels its periodic task through it. */
        static final class Handle extends FutureTask<Void> implements ScheduledFuture<Void> {
            Handle() {
                super(() -> null);
            }

            @Override
            public long getDelay(TimeUnit unit) {
                return 0;
            }

            @Override
            public int compareTo(Delayed o) {
                return 0;
            }
        }

        void runAll() {
            for (Runnable r = tasks.poll(); r != null; r = tasks.poll())
                r.run();
        }
    }

    static final class Result {
        final Phases phases = new Phases();
        long wall;
        long cpu;
        long alloc;
        long gcCount;
        long gcMs;
        long cleans;
        long clears;
        long mapBytes;
        long mapRecords;
        long readBytes;
        long readRecords;
        long writtenBytes;
        long writtenRecords;
        double maxUtilization;
        String kind;
    }

    // ------------------------------------------------------------------ one case

    final Map<String, String> args;
    final Spec spec;
    final int parts;
    final Compression compression;
    final int batchBytes;
    final long segmentBytes;
    final File root;
    final File pristine;
    final LogDirFailureChannel failures = new LogDirFailureChannel(16);
    final BrokerTopicStats stats = new BrokerTopicStats();
    final DeferredScheduler scheduler = new DeferredScheduler();
    final LogConfig logConfig;
    long logBytes;

    CompactionBench(Map<String, String> args) {
        this.args = args;
        parts = Integer.parseInt(args.get("parts"));
        spec = new Spec(Integer.parseInt(args.get("size")), Long.parseLong(args.get("records")),
            Double.parseDouble(args.get("dup")), Double.parseDouble(args.get("clean")));
        compression = Compression.of(CompressionType.forName(args.get("comp"))).build();
        batchBytes = Integer.parseInt(args.get("batch"));
        segmentBytes = Long.parseLong(args.get("seg")) << 20;
        root = new File(args.get("dir"));
        pristine = new File(root, "pristine");
        Properties p = new Properties();
        p.put(TopicConfig.CLEANUP_POLICY_CONFIG, "compact");
        p.put(TopicConfig.SEGMENT_BYTES_CONFIG, String.valueOf(segmentBytes));
        p.put(TopicConfig.MIN_CLEANABLE_DIRTY_RATIO_CONFIG, "0.001");
        p.put(TopicConfig.RETENTION_MS_CONFIG, "-1");
        p.put(TopicConfig.SEGMENT_MS_CONFIG, String.valueOf(Long.MAX_VALUE));
        logConfig = new LogConfig(p);
    }

    UnifiedLog open(File parent, int part, long recoveryPoint) throws IOException {
        return UnifiedLog.create(new File(parent, "kc-" + part), logConfig, 0L, recoveryPoint, scheduler, stats, Time.SYSTEM,
            5 * 60 * 1000, new ProducerStateManagerConfig(86400000, false), 600000, failures, true, Optional.empty());
    }

    void generate() throws Exception {
        Files.createDirectories(pristine.toPath());
        IntStream.range(0, parts).parallel().forEach(p -> {
            try {
                generatePartition(p);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        });
        if (spec.clean > 0) {
            Map<TopicPartition, Long> cp = new HashMap<>();
            for (int p = 0; p < parts; p++)
                cp.put(new TopicPartition("kc", p), spec.clean);
            new OffsetCheckpointFile(new File(pristine, LogCleanerManager.OFFSET_CHECKPOINT_FILE), failures).write(cp);
        }
    }

    void generatePartition(int p) throws IOException {
        UnifiedLog log = open(pristine, p, 0L);
        ByteBuffer buffer = ByteBuffer.allocate(Math.max(batchBytes, spec.recordSize * 2) + 4096);
        byte[] key = new byte[spec.keySize];
        byte[] value = new byte[spec.valueSize];
        long base = 1796083200000L;                // fixed, so two runs write the same bytes
        long o = 0;
        while (o < spec.records) {
            buffer.clear();
            MemoryRecordsBuilder b = new MemoryRecordsBuilder(buffer, RecordBatch.CURRENT_MAGIC_VALUE, compression,
                TimestampType.CREATE_TIME, o, RecordBatch.NO_TIMESTAMP, RecordBatch.NO_PRODUCER_ID, RecordBatch.NO_PRODUCER_EPOCH,
                RecordBatch.NO_SEQUENCE, false, false, 0, batchBytes);
            long limit = o < spec.clean ? spec.clean : spec.records;
            boolean first = true;
            while (o < limit) {
                spec.fillKey(key, o);
                spec.fillValue(value, o);
                if (!first && !b.hasRoomFor(base + o, key, value, Record.EMPTY_HEADERS))
                    break;
                b.append(base + o, key, value);
                first = false;
                o++;
            }
            log.appendAsFollower(b.build(), 0);
            if (o == spec.clean)
                log.roll();
        }
        log.roll();                                // the active segment is never cleaned, so leave it empty
        log.updateHighWatermark(log.logEndOffset());
        long bytes = log.logSegments().stream().mapToLong(LogSegment::size).sum();
        synchronized (this) {
            logBytes += bytes;
        }
        log.flush(true);
        log.close();
        scheduler.runAll();
    }

    /** A fresh copy of the starting state. The .log files are hard links: the cleaner only reads, renames and unlinks them. */
    File restore() throws IOException {
        File work = new File(root, "work");
        deleteTree(work.toPath());
        Files.createDirectories(work.toPath());
        File[] top = pristine.listFiles();
        Arrays.stream(top).parallel().forEach(f -> {
            try {
                Path to = work.toPath().resolve(f.getName());
                if (f.isFile()) {
                    Files.copy(f.toPath(), to);
                    return;
                }
                Files.createDirectories(to);
                for (File s : f.listFiles()) {
                    Path target = to.resolve(s.getName());
                    if (s.getName().endsWith(".log")) {
                        Files.createLink(target, s.toPath());
                    } else if (s.getName().endsWith("index") && emptySegment(s)) {
                        // 10 MB of preallocated zeros per index. Copying them would fill the holes and need 20 MB per partition.
                        try (RandomAccessFile r = new RandomAccessFile(target.toFile(), "rw")) {
                            r.setLength(s.length());
                        }
                    } else
                        Files.copy(s.toPath(), target, StandardCopyOption.COPY_ATTRIBUTES);
                }
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        });
        return work;
    }

    private static boolean emptySegment(File index) {
        String name = index.getName();
        return new File(index.getParentFile(), name.substring(0, name.indexOf('.')) + ".log").length() == 0;
    }

    static void deleteTree(Path p) throws IOException {
        if (!Files.exists(p))
            return;
        try (Stream<Path> s = Files.walk(p)) {
            for (Path x : s.sorted(java.util.Comparator.reverseOrder()).toList())
                Files.deleteIfExists(x);
        }
    }

    Result iterate(String kind, TimedMap map, ExecutorService cleanerThread, boolean verify) throws Exception {
        File work = restore();
        ConcurrentHashMap<TopicPartition, UnifiedLog> logs = new ConcurrentHashMap<>();
        IntStream.range(0, parts).parallel().forEach(p -> {
            try {
                UnifiedLog log = open(work, p, spec.records);
                log.updateHighWatermark(log.logEndOffset());
                logs.put(log.topicPartition(), log);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        });
        if (logs.values().stream().anyMatch(l -> l.logEndOffset() != spec.records))
            throw new IllegalStateException("the restored log is not the generated log");
        if (args.containsKey("evict")) {           // real disk: make the cleaner read from the device, not the page cache
            Process e = new ProcessBuilder("python3", args.get("evict"), "_evict", pristine.getPath()).inheritIO().start();
            if (e.waitFor() != 0)
                throw new IllegalStateException("evicting the page cache failed");
        }
        System.gc();
        Result r = new Result();
        r.kind = kind;
        if ("1".equals(args.get("real"))) {
            realCleaner(r, work, logs);
            if (verify)
                verify(logs);
            scheduler.runAll();
            logs.values().forEach(UnifiedLog::close);
            scheduler.runAll();
            deleteTree(work.toPath());
            return r;
        }
        LogCleanerManager manager = new LogCleanerManager(List.of(work), logs, failures);
        try {
            long gc0 = gcCount();
            long gcm0 = gcMs();
            cleanerThread.submit(() -> {
                cleanAll(r, map, manager, logs);
                return null;
            }).get();
            r.gcCount = gcCount() - gc0;
            r.gcMs = gcMs() - gcm0;
        } finally {
            manager.removeMetrics();
        }
        if (verify)
            verify(logs);
        scheduler.runAll();
        logs.values().forEach(UnifiedLog::close);
        scheduler.runAll();
        deleteTree(work.toPath());
        return r;
    }

    /** real=1: Kafka's own LogCleaner with one thread, from startup() until the checkpoint file says that every log is clean. No phases. */
    void realCleaner(Result r, File work, ConcurrentHashMap<TopicPartition, UnifiedLog> logs) throws Exception {
        LogCleaner cleaner = new LogCleaner(new CleanerConfig(1, Long.parseLong(args.get("buf")) << 20, CleanerConfig.LOG_CLEANER_DEDUPE_BUFFER_LOAD_FACTOR,
            CleanerConfig.LOG_CLEANER_IO_BUFFER_SIZE, 1048588, CleanerConfig.LOG_CLEANER_IO_MAX_BYTES_PER_SECOND, CleanerConfig.LOG_CLEANER_BACKOFF_MS, true),
            List.of(work), logs, failures, Time.SYSTEM);
        long target = logs.values().stream().mapToLong(l -> l.activeSegment().baseOffset()).sum();
        java.nio.file.Path file = new File(work, LogCleanerManager.OFFSET_CHECKPOINT_FILE).toPath();
        long t0 = System.nanoTime();
        cleaner.startup();
        try {
            while (true) {
                long sum = 0;
                for (String line : Files.readAllLines(file)) {      // read outside the cleaner's lock; the file is replaced atomically
                    String[] f = line.split(" ");
                    if (f.length == 3)
                        sum += Long.parseLong(f[2]);
                }
                if (sum >= target)
                    break;
                if (System.nanoTime() - t0 > 600e9)
                    throw new IllegalStateException("the cleaner did not finish in 10 minutes");
                Thread.sleep(20);
            }
            r.wall = System.nanoTime() - t0;
            r.cleans = parts;
        } finally {
            cleaner.shutdown();
        }
    }

    /** What LogCleaner.CleanerThread#doWork does, repeated until there is nothing left to clean. */
    void cleanAll(Result r, TimedMap map, LogCleanerManager manager, ConcurrentHashMap<TopicPartition, UnifiedLog> logs) throws Exception {
        Phases ph = r.phases;
        Throttler throttler = new Throttler(CleanerConfig.LOG_CLEANER_IO_MAX_BYTES_PER_SECOND, 300, "cleaner-io", "bytes", Time.SYSTEM);
        TimedCleaner cleaner = new TimedCleaner(map, CleanerConfig.LOG_CLEANER_IO_BUFFER_SIZE / 2, 1048588, throttler, manager::checkCleaningAborted);
        cleaner.phases = ph;
        map.phases = ph;
        map.clears = 0;
        long[] t0 = Phases.now();
        long[] a = t0;
        while (true) {
            Optional<LogToClean> ltc = manager.grabFilthiestCompactedLog(Time.SYSTEM, new PreCleanStats());
            long[] b = Phases.now();
            ph.add(Phases.SELECT, a, b, 1);
            if (ltc.isEmpty())
                break;
            LogToClean cleanable = ltc.get();
            Map.Entry<Long, CleanerStats> entry = cleaner.clean(cleanable);
            long[] c = Phases.now();
            ph.add(Phases.PLAN, b, c, 1);
            manager.doneCleaning(cleanable.topicPartition(), cleanable.log().parentDirFile(), entry.getKey());
            Map<TopicPartition, UnifiedLog> deletable = manager.deletableLogs();
            for (UnifiedLog log : deletable.values())
                log.deleteOldSegments();
            manager.doneDeleting(deletable.keySet().stream().toList());
            manager.maintainUncleanablePartitions();
            CleanerStats s = entry.getValue();
            r.cleans++;
            r.mapBytes += s.mapBytesRead;
            r.mapRecords += s.mapMessagesRead();
            r.readBytes += s.bytesRead;
            r.readRecords += s.messagesRead;
            r.writtenBytes += s.bytesWritten;
            r.writtenRecords += s.messagesWritten;
            r.maxUtilization = Math.max(r.maxUtilization, s.bufferUtilization);
            a = Phases.now();
            ph.add(Phases.FINISH, c, a, 1);
        }
        long[] t1 = Phases.now();
        r.wall = t1[0] - t0[0];
        r.cpu = t1[1] - t0[1];
        r.alloc = t1[2] - t0[2];
        r.clears = map.clears;
    }

    /** Exactly the last record of every key, unchanged, in offset order, with valid batches. */
    void verify(ConcurrentHashMap<TopicPartition, UnifiedLog> logs) {
        long[] last = spec.lastOffsets();
        logs.values().parallelStream().forEach(log -> {
            BufferSupplier supplier = BufferSupplier.create();
            byte[] k = new byte[spec.keySize];
            byte[] v = new byte[spec.valueSize];
            long seen = 0;
            long previous = -1;
            for (LogSegment segment : log.logSegments()) {
                for (RecordBatch batch : segment.log().batches()) {
                    batch.ensureValid();
                    try (CloseableIterator<Record> it = batch.streamingIterator(supplier, Integer.MAX_VALUE - 16)) {
                        while (it.hasNext()) {
                            Record rec = it.next();
                            long key = spec.check(rec, k, v);
                            if (rec.offset() <= previous)
                                throw new IllegalStateException("offsets out of order at " + rec.offset());
                            previous = rec.offset();
                            if (last[(int) key] != rec.offset())
                                throw new IllegalStateException(log.name() + ": stale record survived at offset " + rec.offset());
                            seen++;
                        }
                    }
                }
            }
            if (seen != spec.keys)
                throw new IllegalStateException(log.name() + ": " + seen + " records left, expected " + spec.keys);
        });
    }

    static long gcCount() {
        return ManagementFactory.getGarbageCollectorMXBeans().stream().mapToLong(GarbageCollectorMXBean::getCollectionCount).sum();
    }

    static long gcMs() {
        return ManagementFactory.getGarbageCollectorMXBeans().stream().mapToLong(GarbageCollectorMXBean::getCollectionTime).sum();
    }

    void run() throws Exception {
        long g0 = System.nanoTime();
        generate();
        say(String.format("generated %d partition(s), %.1f MB of log in %.1f s", parts, logBytes / 1048576.0, (System.nanoTime() - g0) / 1e9));
        TimedMap map = new TimedMap(Integer.parseInt(args.get("buf")) << 20);
        List<Result> results = new ArrayList<>();
        ExecutorService cleanerThread = Executors.newSingleThreadExecutor(r -> new Thread(r, "cleaner"));
        Object profiler = null;
        try {
            phase("warmup", map, cleanerThread, results, Integer.parseInt(args.get("warm")), Double.parseDouble(args.get("warmsec")));
            phase("measure", map, cleanerThread, results, Integer.parseInt(args.get("iters")), 0);
            if (args.containsKey("jfr")) {
                one.profiler.AsyncProfiler ap = one.profiler.AsyncProfiler.getInstance(args.get("aplib"));
                say("profiler: " + ap.execute("start,event=" + args.get("event") + ",interval=" + args.get("interval")
                    + ",alloc=256k,threads,jfr,file=" + args.get("jfr")).trim());
                profiler = ap;
                phase("profile", map, cleanerThread, results, 1, Double.parseDouble(args.get("profsec")));
            }
        } finally {
            if (profiler != null)
                ((one.profiler.AsyncProfiler) profiler).execute("stop,file=" + args.get("jfr"));
            cleanerThread.shutdown();
        }
        Result first = results.get(0);
        for (Result r : results) {
            if (r.writtenBytes != first.writtenBytes || r.writtenRecords != first.writtenRecords || r.readRecords != first.readRecords
                    || r.mapRecords != first.mapRecords)
                throw new IllegalStateException("iterations did not do the same work");
        }
        Files.writeString(Path.of(args.get("out")), json(map, results));
        say("verified: the last record of each of the " + spec.keys + " keys" + (parts > 1 ? " in every partition" : "") + ", and nothing else, is left");
    }

    /** At least `iters` iterations and at least `seconds` of cleaning. The first warm-up and the last iteration are verified. */
    void phase(String kind, TimedMap map, ExecutorService t, List<Result> out, int iters, double seconds) throws Exception {
        double total = 0;
        for (int i = 0; i < iters || total < seconds; i++) {
            Result r = iterate(kind, map, t, out.isEmpty() || kind.equals("profile") || (kind.equals("measure") && i == 0));
            out.add(r);
            total += r.wall / 1e9;
            say(String.format("%-7s %d: %.2f s, %.1f MB/s, %d clean(s)", kind, i + 1, r.wall / 1e9, logBytes / 1048576.0 / (r.wall / 1e9), r.cleans));
        }
    }

    String json(TimedMap map, List<Result> results) {
        StringBuilder sb = new StringBuilder("{");
        sb.append("\"log_bytes\":").append(logBytes).append(",\"records\":").append(spec.records * parts)
            .append(",\"keys\":").append(spec.keys * parts).append(",\"parts\":").append(parts)
            .append(",\"raw_bytes\":").append(spec.records * parts * (spec.keySize + spec.valueSize))
            .append(",\"clean_records\":").append(spec.clean * parts)
            .append(",\"slots\":").append(map.slots()).append(",\"phases\":[\"").append(String.join("\",\"", Phases.NAMES)).append("\"],\"iterations\":[");
        for (int i = 0; i < results.size(); i++) {
            Result r = results.get(i);
            sb.append(i == 0 ? "" : ",").append("\n{\"kind\":\"").append(r.kind).append("\",\"wall\":").append(r.wall).append(",\"cpu\":").append(r.cpu)
                .append(",\"alloc\":").append(r.alloc).append(",\"gc_count\":").append(r.gcCount).append(",\"gc_ms\":").append(r.gcMs)
                .append(",\"cleans\":").append(r.cleans).append(",\"clears\":").append(r.clears)
                .append(",\"map_bytes\":").append(r.mapBytes).append(",\"map_records\":").append(r.mapRecords)
                .append(",\"read_bytes\":").append(r.readBytes).append(",\"read_records\":").append(r.readRecords)
                .append(",\"written_bytes\":").append(r.writtenBytes).append(",\"written_records\":").append(r.writtenRecords)
                .append(",\"utilization\":").append(r.maxUtilization)
                .append(",\"p_wall\":").append(Arrays.toString(r.phases.wall)).append(",\"p_cpu\":").append(Arrays.toString(r.phases.cpu))
                .append(",\"p_alloc\":").append(Arrays.toString(r.phases.alloc)).append("}");
        }
        return sb.append("]}\n").toString();
    }

    static void say(String s) {
        System.out.println(s);
        System.out.flush();
    }

    public static void main(String[] argv) throws Exception {
        Map<String, String> args = new HashMap<>();
        for (String a : argv) {
            int eq = a.indexOf('=');
            args.put(a.substring(0, eq), a.substring(eq + 1));
        }
        new CompactionBench(args).run();
        System.exit(0);
    }
}
