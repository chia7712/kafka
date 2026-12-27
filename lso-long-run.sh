#!/usr/bin/env bash
# Long Kafka run that watches the last stable offset (LSO). For: vm-long <name> <this file> --hours N
# Runs on the kafka-test image: builds a pinned trunk commit in the JDK container, then runs LsoLongRun.java (below)
# in it: 3 brokers and 1 controller as processes, load, faults and checks. No credentials, only GitHub and Maven Central.
# Exit code: 0 clean, 2 at least one hard violation (evidence-*.tgz), 3 the harness or the cluster could not go on.
set -uo pipefail
RUN_MINUTES=660
APPLY_FIX=1                    # 1: build with HW read first in UnifiedLog.lastStableOffset(), then that race counts as a violation
COMMIT=b2eb1c8a445ec959bac0ff7b633d5c966f489fab
export KNOWN_RACE=$((1 - APPLY_FIX))   # 1: count the lastStableOffset() read order race, do not stop for it
export PARTS=16 PRODUCERS=40 TROUBLE=6 PLAIN=2 ROUND_SEC=240 BROKER_HEAP=3g LSO_POLLERS=4
MAX_ATTEMPTS=30                # a hard violation ends an attempt, then a fresh cluster goes on

if [ "${1:-}" != inner ]; then
  mkdir -p ~/results ~/lso
  cp "$0" ~/lso/run.sh
  cd ~/project/kafka && git fetch -q --depth 1 origin "$COMMIT" && git checkout -q --force "$COMMIT" && git checkout -q -- . || exit 3
  podman run --rm --init --userns=keep-id --pids-limit=-1 --shm-size=1g \
    -e HOME=/tmp/home -e GRADLE_USER_HOME=/gradle -v ~/.gradle:/gradle -v ~/project/kafka:/kafka -v ~/lso:/lso -v ~/results:/results \
    -w /lso eclipse-temurin-21-jdk-with-git bash /lso/run.sh inner
  exit $?
fi

# ---- inside the container
KAFKA=${KAFKA_DIR:-/kafka} L=${LSO_DIR:-/lso} R=${RESULTS_DIR:-/results}
export KAFKA_HOME=$KAFKA; mkdir -p "${HOME:-/tmp/home}" "$L" "$R"
say() { echo "$(date -Is) $*"; }
block() { sed -n "/^#$1-BEGIN\$/,/^#$1-END\$/p" "$0" | sed '1d;$d'; }
if [ $APPLY_FIX -eq 1 ]; then block FIX > "$L/fix.diff"; (cd "$KAFKA" && git apply "$L/fix.diff") || exit 3; say "read order fix applied"; fi
if [ -z "${SKIP_BUILD:-}" ]; then
  ok=false
  for i in 1 2 3 4 5 6 7 8; do
    (cd "$KAFKA" && ./gradlew --no-daemon jar copyDependantLibs > "$R/build.log" 2>&1) && { ok=true; break; }
    say "build attempt $i failed"; sleep 30
  done
  $ok || exit 3
fi
say "kafka $(git -c safe.directory='*' -C "$KAFKA" rev-parse HEAD)"
CP="$(ls -d "$KAFKA"/core/build/dependant-libs-*)/*:$(ls "$KAFKA"/clients/build/libs/*.jar | grep -v test | tr "\n" ":")"
block JAVA > "$L/LsoLongRun.java"
mkdir -p "$L/cls" && javac -proc:none -nowarn -cp "$CP" -d "$L/cls" "$L/LsoLongRun.java" || exit 3

small() {   # the files worth pulling often; broker logs stay on this machine
  mkdir -p "$R/attempt-$1"
  for f in harness.log violations.txt faults.txt rounds.txt counts.txt; do cp "$L/a$1/out/$f" "$R/attempt-$1/" 2>/dev/null; done
  cp -r "$L/a$1"/out/stuck-round* "$R/attempt-$1/" 2>/dev/null
}
end=$(( $(date +%s) + RUN_MINUTES * 60 )) code=0
for a in $(seq $MAX_ATTEMPTS); do
  left=$(( (end - $(date +%s)) / 60 ))
  [ $left -ge 3 ] || break
  mkdir -p "$L/a$a"
  export DATA_DIR=$L/a$a/data OUT_DIR=$L/a$a/out MINUTES=$left
  say "attempt $a, $left minutes"
  java -Xmx${HARNESS_HEAP:-12g} -cp "$L/cls:$CP" LsoLongRun > "$L/a$a/stdout.log" 2>&1 & pid=$!
  while kill -0 $pid 2>/dev/null; do
    sleep 20; small $a
    free=$(df -Pk "$L" | awk 'NR==2 {print int($4 / 1048576)}')
    [ "$free" -ge "${MIN_FREE_GB:-20}" ] || { say "only $free GB of disk left, stopping"; kill $pid; }
  done
  wait $pid; c=$?
  small $a; tail -c 200000 "$L/a$a/stdout.log" > "$R/attempt-$a/stdout.log"
  say "attempt $a ended with $c"
  [ $c -eq 0 ] && break
  [ $c -eq 2 ] || c=3
  [ $code -eq 2 ] || code=$c
  # broker logs from 3 minutes before the first hard violation on (the last 6 minutes when there is none)
  from=$(awk 2>/dev/null '$3 == "HARD" {printf "%.0f", $1 - ($4 == "STUCK_LSO" ? 900000 : 180000); exit}' "$L/a$a/out/violations.txt"); from=${from:-$(( ($(date +%s) - 360) * 1000 ))}
  e=$L/a$a/out/evidence; mkdir -p "$e"
  for n in 1 2 3 100; do for f in server unifiedlog; do
    ls -tr "$L/a$a/out/broker-logs/n$n/$f.log"* 2>/dev/null | xargs -r cat | awk -F'[][]' -v from="$from" '/^\[[0-9]+\]/ {on = ($2 >= from)} on' | head -c 400000000 > "$e/n$n-$f.log"
  done; done
  tar czf "$R/evidence-$a.tgz" -C "$L/a$a/out" evidence
  max=600000000; [ $a -le 8 ] || max=100000000
  [ "$(stat -c %s "$R/evidence-$a.tgz")" -lt $max ] || { say "evidence is big, leaving out unifiedlog"; tar czf "$R/evidence-$a.tgz" --exclude='*unifiedlog.log' -C "$L/a$a/out" evidence; }
  rm -rf "$L/a$a/data" "$L/a$a/out/broker-logs"
done
say "done, exit code $code"
exit $code
#FIX-BEGIN
diff --git a/storage/src/main/java/org/apache/kafka/storage/internals/log/UnifiedLog.java b/storage/src/main/java/org/apache/kafka/storage/internals/log/UnifiedLog.java
index 4710783ab9..b14aff762e 100644
--- a/storage/src/main/java/org/apache/kafka/storage/internals/log/UnifiedLog.java
+++ b/storage/src/main/java/org/apache/kafka/storage/internals/log/UnifiedLog.java
@@ -675,12 +675,14 @@ public class UnifiedLog implements AutoCloseable {
      * beyond the high watermark.
      */
     public long lastStableOffset() {
-        // cache the first unstable offset metadata to avoid a concurrent update breaking the isPresent check
+        // Read the high watermark first. A transaction that starts after this read is above it, so an older first unstable
+        // offset combined with a newer high watermark can never report an offset beyond an open transaction.
+        long highWatermark = highWatermark();
         Optional<LogOffsetMetadata> firstUnstableOffsetMetadataCopy = firstUnstableOffsetMetadata;
-        if (firstUnstableOffsetMetadataCopy.isPresent() && firstUnstableOffsetMetadataCopy.get().messageOffset < highWatermark()) {
+        if (firstUnstableOffsetMetadataCopy.isPresent() && firstUnstableOffsetMetadataCopy.get().messageOffset < highWatermark) {
             return firstUnstableOffsetMetadataCopy.get().messageOffset;
         } else {
-            return highWatermark();
+            return highWatermark;
         }
     }
 
#FIX-END
#JAVA-BEGIN
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.*;
import org.apache.kafka.common.serialization.*;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.stream.*;

/**
 * Long run that watches the last stable offset (LSO) as clients see it while transactions and broker faults go on.
 * Everything (load, faults, checks) lives in one JVM, so all times come from one clock. See README.md.
 *
 * Exit code: 0 clean, 2 at least one hard violation (evidence saved), 3 the harness or the cluster could not go on.
 */
public class LsoLongRun {
    // ---------------------------------------------------------------- settings
    static final String KAFKA = env("KAFKA_HOME", System.getProperty("user.home") + "/project/kafka");
    static final Path DATA = Path.of(env("DATA_DIR", "/tmp/lso-data"));
    static final Path OUT = Path.of(env("OUT_DIR", "/tmp/lso-out"));
    static final int MINUTES = num("MINUTES", 5);
    static final int ROUND_SEC = num("ROUND_SEC", 240);
    static final int PARTS = num("PARTS", 16);
    static final int PRODUCERS = num("PRODUCERS", 40);
    static final int TROUBLE = num("TROUBLE", 6);
    static final int PLAIN = num("PLAIN", 2);
    static final int PAUSE_MS = num("PAUSE_MS", 20);
    static final int LSO_POLLERS = num("LSO_POLLERS", 3);
    static final String BROKER_HEAP = env("BROKER_HEAP", "2g");
    static final long SEED = Long.parseLong(env("SEED", "" + System.nanoTime()));
    static final boolean FAULTS = !"0".equals(env("FAULTS", "1"));
    static final int QUIESCE_SEC = num("QUIESCE_SEC", 180);
    static final int NORMAL_TIMEOUT = 30_000, TROUBLE_TIMEOUT = 10_000;
    static final String EXACT = "exact", DEL = "del";
    static final int PORT = num("PORT_BASE", 19000);
    static final String BOOT = "localhost:" + (PORT + 1) + ",localhost:" + (PORT + 2) + ",localhost:" + (PORT + 3);

    static String env(String k, String d) { String v = System.getenv(k); return v == null || v.isEmpty() ? d : v; }
    static int num(String k, int d) { return Integer.parseInt(env(k, "" + d)); }

    // ---------------------------------------------------------------- output
    static PrintWriter logOut, violOut, faultOut, roundOut;
    static synchronized void log(String f, Object... a) {
        String s = Instant.now() + " " + (a.length == 0 ? f : String.format(f, a));
        System.out.println(s);
        if (logOut != null) { logOut.println(s); logOut.flush(); }
    }
    static void line(PrintWriter w, String s) { if (w != null) synchronized (w) { w.println(s); w.flush(); } }
    static PrintWriter open(String n) throws IOException { return new PrintWriter(new FileWriter(OUT.resolve(n).toFile(), true)); }

    // ---------------------------------------------------------------- the checker
    enum V { LSO_BACKWARD, LSO_BELOW_CONSUMED, LSO_ABOVE_HW, LSO_PAST_OPEN_TXN, LSO_BELOW_LOG_START, HW_BACKWARD, LOG_START_BACKWARD,
        STUCK_LSO, LSO_CHANGED_BY_LEADER_MOVE, CONSUMER_STUCK, CONSUMER_ERROR, CONSUMER_ORDER, ABORTED_VISIBLE, COMMITTED_MISSING,
        PARTIAL_TXN, OFFSET_MISMATCH, UNKNOWN_RECORD, FENCED_COMMIT_OK, CONSUMER_PAST_OPEN_TXN }

    record Obs(long value, int epoch, String src, long endMs) { }
    static final Obs NONE = new Obs(-1, -1, "none", 0);
    record Open(long firstOffset, Txn txn, long deadlineMs, ConcurrentSkipListSet<Long> offsets) { }

    static class Part {
        final TopicPartition tp;
        volatile Obs lso = NONE, hw = NONE, start = NONE, read = NONE;   // highest value whose answer has already come back
        volatile long delTarget = 0;                            // highest offset we ever asked DeleteRecords for
        final Set<Long> delTargets = ConcurrentHashMap.newKeySet();
        final ConcurrentSkipListMap<Long, Open> open = new ConcurrentSkipListMap<>();
        final NavigableMap<Integer, Long> epochs = new TreeMap<>();   // leader epoch -> first time any answer carried it
        final ConcurrentSkipListMap<Long, Long> reached = new ConcurrentSkipListMap<>();   // value -> when an LSO answer got there
        final ArrayDeque<Obs> recent = new ArrayDeque<>();                                  // last LSO answers
        Part(TopicPartition tp) { this.tp = tp; }
        synchronized String lastAnswers() { return recent.stream().skip(Math.max(0, recent.size() - 25)).map(o -> o.value + "@" + o.endMs + "/" + o.src).toList().toString(); }
        /**
         * How many answers carried this too high value around that time, before the LSO was lower again. The LSO may
         * rightly reach the same value once the transaction has ended, those answers do not count.
         */
        synchronized long answersAt(long value, int epoch, long ms) {
            if (recent.isEmpty() || recent.peekFirst().endMs > ms && recent.size() >= 20000) return Long.MAX_VALUE;
            long n = 0, beforeLower = -1;
            for (Obs o : recent) {
                if (o.epoch != epoch || Math.abs(o.endMs - ms) >= 1000) continue;
                if (o.value == value) n++;
                else if (o.value < value && n > 0) beforeLower = n;
            }
            return beforeLower >= 0 ? beforeLower : n;
        }
        synchronized void saw(char k, Obs o) {
            if (k == 'L') {
                recent.addLast(o);
                if (recent.size() > 20000) recent.removeFirst();
                reached.headMap(o.value, true).replaceAll((v, t) -> t == 0 ? o.endMs : t);
                if (o.value > lso.value) lso = o;
            }
            if (k == 'R' && o.value > read.value) read = o;
            if (k == 'H' && o.value > hw.value) hw = o;
            if (k == 'S' && o.value > start.value) start = o;
            if (o.epoch >= 0) epochs.putIfAbsent(o.epoch, o.endMs);
        }
        volatile long startLostMs = -1_000_000;
        synchronized void startLost(Obs o) { startLostMs = o.endMs; if (o.value < start.value) start = o; }
        void willDelete(long target) { delTargets.add(target); synchronized (this) { delTarget = Math.max(delTarget, target); } }
        synchronized Integer newerEpoch(int e) { return epochs.higherKey(e); }
        synchronized Long epochSeenAt(int e) { return epochs.get(e); }
    }
    record Snap(Obs lso, Obs hw, Obs start, Obs read) { static Snap of(Part p) { return new Snap(p.lso, p.hw, p.start, p.read); } }

    record Viol(V type, TopicPartition tp, long got, long bound, int epoch, String detail, long ms) { }
    static final Queue<Viol> pending = new ConcurrentLinkedQueue<>();
    static final Map<String, AtomicLong> counts = new ConcurrentSkipListMap<>();
    static long count(String k) { return counts.computeIfAbsent(k, x -> new AtomicLong()).incrementAndGet(); }
    static void count(String k, long n) { counts.computeIfAbsent(k, x -> new AtomicLong()).addAndGet(n); }
    static void violate(V t, TopicPartition tp, long got, long bound, int epoch, String detail) {
        Part p = parts.get(tp);
        if (p != null && t == V.LSO_BELOW_CONSUMED) p.reached.putIfAbsent(bound, 0L);
        if (p != null && (t == V.LSO_PAST_OPEN_TXN || t == V.LSO_BACKWARD) && counts.getOrDefault("raw." + t, new AtomicLong()).get() < 3000) detail += " recent=" + p.lastAnswers();
        pending.add(new Viol(t, tp, got, bound, epoch, detail, System.currentTimeMillis()));
        count("raw." + t);
    }

    /** One finished query. s was taken before the request went out, so everything in it had already been answered. */
    static void onAnswer(Part p, char kind, Snap s, long value, int epoch, String src, long startMs, long endMs) {
        String when = " src=" + src + " start=" + startMs + " end=" + endMs;
        if (kind == 'L') {
            if (value < s.lso.value) violate(V.LSO_BACKWARD, p.tp, value, s.lso.value, epoch, "earlier=" + s.lso + when);
            else if (value < s.read.value) violate(V.LSO_BELOW_CONSUMED, p.tp, value, s.read.value, epoch, "consumed=" + s.read + when);
            if (value < s.start.value) violate(V.LSO_BELOW_LOG_START, p.tp, value, s.start.value, epoch, "logStart=" + s.start + when);
            checkOpen(p, value, V.LSO_PAST_OPEN_TXN, epoch, when);
        } else if (kind == 'H') {
            if (value < s.hw.value) violate(V.HW_BACKWARD, p.tp, value, s.hw.value, epoch, "earlier=" + s.hw + when);
            if (value < s.lso.value) violate(V.LSO_ABOVE_HW, p.tp, value, s.lso.value, epoch, "lso=" + s.lso + when);
        } else if (value < s.start.value) {
            violate(V.LOG_START_BACKWARD, p.tp, value, s.start.value, epoch, "earlier=" + s.start + when);
            p.startLost(new Obs(value, epoch, src, endMs));
        }
        p.saw(kind, new Obs(value, epoch, src, endMs));
    }

    /**
     * Offsets are never reused, so an LSO beyond an acked record of a transaction that nobody has tried to end is wrong
     * whenever it was read. DeleteRecords may move the log start into an open transaction. Replicas may then disagree on
     * the LSO (one that was refilled from the new log start has never heard of the transaction), so only records that
     * still exist count here.
     */
    static void checkOpen(Part p, long lso, V type, int epoch, String when) {
        for (Open o : p.open.headMap(lso, false).values()) {
            Long left = o.offsets.ceiling(p.delTarget);
            if (left == null || left >= lso) continue;
            if (System.currentTimeMillis() >= o.deadlineMs) continue;
            if (p.open.get(o.firstOffset) != o) continue;       // somebody started to end it in the meantime
            violate(type, p.tp, lso, left, epoch, "delTarget=" + p.delTarget + " txn=" + o.txn + when);
            return;
        }
    }

    // ---------------------------------------------------------------- ledger
    static final int MAX_RECS = 12;         // per transaction, so also per batch
    static final int OPEN = 0, COMMITTED = 1, ABORTED = 2, UNKNOWN = 3, SINGLES = 4;
    static final String[] ST = {"OPEN", "COMMITTED", "ABORTED", "UNKNOWN", "SINGLES"};
    static class Txn {
        final long no; final String pid, kind; final long beginMs; final int n;
        final Part[] part; final AtomicLongArray offset; final AtomicIntegerArray seen;
        volatile int state = OPEN; volatile boolean tracked = true; volatile long endMs;
        Txn(long no, String pid, String kind, int n) {
            this.no = no; this.pid = pid; this.kind = kind; this.n = n; beginMs = System.currentTimeMillis();
            part = new Part[n]; offset = new AtomicLongArray(n); seen = new AtomicIntegerArray(n);
            for (int i = 0; i < n; i++) offset.set(i, -1);
        }
        final Map<Part, Open> opened = new HashMap<>();
        synchronized void acked(int i, long off, long timeout) {
            offset.set(i, off);
            if (!tracked || state == SINGLES) return;
            Open o = opened.get(part[i]);
            if (o != null) o.offsets.add(off);
            else {
                o = new Open(off, this, beginMs + timeout - 1000, new ConcurrentSkipListSet<>(List.of(off)));
                opened.put(part[i], o);
                part[i].open.put(off, o);
            }
            Obs l = part[i].lso, r = part[i].read;              // already read before this ack reached us
            if (l.value > off) checkOpen(part[i], l.value, V.LSO_PAST_OPEN_TXN, l.epoch, " at-ack earlier=" + l);
            if (r.value > off) checkOpen(part[i], r.value, V.CONSUMER_PAST_OPEN_TXN, -1, " at-ack earlier=" + r);
        }
        /** Call before anything that may end the transaction. */
        synchronized void untrack() {
            if (!tracked) return;
            tracked = false;
            endMs = System.currentTimeMillis();
            opened.forEach((p, o) -> p.open.remove(o.firstOffset, o));
        }
        @Override public String toString() {
            StringBuilder b = new StringBuilder("{no=" + no + " id=" + pid + " kind=" + kind + " state=" + ST[state] + " begin=" + beginMs + " endCall=" + endMs + " recs=");
            for (int i = 0; i < n; i++) b.append(part[i] == null ? "-" : part[i].tp + "@" + offset.get(i) + "/" + seen.get(i)).append(' ');
            return b.append('}').toString();
        }
    }
    static final AtomicLong txnNo = new AtomicLong();
    static volatile ConcurrentHashMap<Long, Txn> ledger = new ConcurrentHashMap<>();
    static final Map<TopicPartition, Part> parts = new LinkedHashMap<>();
    static final List<Part> exactParts = new ArrayList<>(), delParts = new ArrayList<>(), all = new ArrayList<>();

    // ---------------------------------------------------------------- run state
    static volatile boolean stop, frozen;
    static volatile boolean loadOn;
    static final Set<Thread> busy = ConcurrentHashMap.newKeySet();
    static void sleep(long ms) { try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); } }
    static Thread go(String n, Runnable r) {
        Thread t = new Thread(() -> {
            try { r.run(); } catch (Throwable e) {
                if (!stop) { log("HARNESS thread %s died: %s", n, stack(e)); count("harness.thread-died"); harnessError = true; }
            }
        }, n);
        t.setDaemon(true); t.start(); return t;
    }
    static volatile boolean harnessError;
    static String stack(Throwable e) { StringWriter w = new StringWriter(); e.printStackTrace(new PrintWriter(w)); return w.toString(); }
    /** Parks load threads while loadOn is false. */
    static boolean gate() {
        Thread t = Thread.currentThread();
        while (!loadOn && !stop) { busy.remove(t); sleep(20); }
        busy.add(t);
        if (!loadOn) { busy.remove(t); return !stop && gate(); }
        return !stop;
    }

    // ---------------------------------------------------------------- load
    static Properties pprops(String id, int timeout) {
        Properties p = new Properties();
        p.put("bootstrap.servers", BOOT);
        p.put("acks", "all");
        p.put("linger.ms", "2");
        p.put("request.timeout.ms", "8000");
        p.put("delivery.timeout.ms", "20000");
        p.put("max.block.ms", "20000");
        p.put("buffer.memory", "8388608");
        p.put("reconnect.backoff.max.ms", "500");
        if (id != null) { p.put("transactional.id", id); p.put("transaction.timeout.ms", "" + timeout); }
        return p;
    }
    static KafkaProducer<byte[], byte[]> producer(String id, int timeout) {
        return new KafkaProducer<>(pprops(id, timeout), new ByteArraySerializer(), new ByteArraySerializer());
    }
    static KafkaProducer<byte[], byte[]> initProducer(String id, int timeout) {
        while (!stop) {
            KafkaProducer<byte[], byte[]> p = producer(id, timeout);
            try { p.initTransactions(); return p; }
            catch (KafkaException e) { count("init.retry." + e.getClass().getSimpleName()); p.close(Duration.ZERO); sleep(200); }
        }
        return null;
    }
    static byte[] value(long no, int i, int size) { ByteBuffer b = ByteBuffer.allocate(Math.max(12, size)); b.putLong(no).putInt(i); return b.array(); }
    static Txn newTxn(Random r, String id, String kind) {
        int n = 1 + r.nextInt(MAX_RECS), np = 1 + r.nextInt(3);
        Txn t = new Txn(txnNo.incrementAndGet(), id, kind, n);
        Part[] ps = new Part[np];
        for (int i = 0; i < np; i++) ps[i] = all.get(r.nextInt(all.size()));
        for (int i = 0; i < n; i++) t.part[i] = ps[r.nextInt(np)];
        ledger.put(t.no, t);
        return t;
    }
    static Future<RecordMetadata> send(KafkaProducer<byte[], byte[]> p, Txn t, int i, Random r, int timeout) {
        TopicPartition tp = t.part[i].tp;
        return p.send(new ProducerRecord<>(tp.topic(), tp.partition(), null, value(t.no, i, 100 + r.nextInt(1500))),
            (m, e) -> { if (e == null) t.acked(i, m.offset(), timeout); });
    }
    static void sendAll(KafkaProducer<byte[], byte[]> p, Txn t, Random r, int from, int to, int timeout) throws Exception {
        List<Future<RecordMetadata>> fs = new ArrayList<>();
        for (int i = from; i < to; i++) fs.add(send(p, t, i, r, timeout));
        p.flush();
        for (Future<RecordMetadata> f : fs) f.get();
    }

    static void normalProducer(int k) {
        Random r = new Random(SEED * 31 + k);
        String id = "tx-" + k;
        KafkaProducer<byte[], byte[]> p = null;
        while (gate()) {
            if (p == null && (p = initProducer(id, NORMAL_TIMEOUT)) == null) return;
            boolean commit = r.nextInt(100) < 70;
            Txn t = newTxn(r, id, commit ? "commit" : "abort");
            try {
                p.beginTransaction();
                if (!commit && r.nextInt(4) == 0) {             // abort with records still in flight
                    for (int i = 0; i < t.n; i++) send(p, t, i, r, NORMAL_TIMEOUT);
                } else sendAll(p, t, r, 0, t.n, NORMAL_TIMEOUT);
                t.untrack();
                if (commit) {
                    t.state = UNKNOWN;
                    p.commitTransaction();
                    t.state = COMMITTED;
                } else {
                    t.state = ABORTED;
                    p.abortTransaction();
                }
                count("txn." + t.kind + ".ok");
            } catch (Exception e) { p = recover(p, t, e); }
            if (PAUSE_MS > 0) sleep(r.nextInt(PAUSE_MS * 2));
        }
    }
    /** The commit was never called (then the outcome is aborted) or its result is not known. */
    static KafkaProducer<byte[], byte[]> recover(KafkaProducer<byte[], byte[]> p, Txn t, Exception e) {
        Throwable c = e instanceof ExecutionException && e.getCause() != null ? e.getCause() : e;
        t.untrack();
        count("txn." + t.kind + "." + (t.state == UNKNOWN ? "end" : "send") + ".error." + c.getClass().getSimpleName());
        if (t.state == OPEN) {
            t.state = ABORTED;
            try { p.abortTransaction(); return p; } catch (Exception e2) { count("abort.error." + e2.getClass().getSimpleName()); }
        }
        p.close(Duration.ZERO);
        return null;
    }

    static void troubleProducer(int k) {
        Random r = new Random(SEED * 37 + k);
        String id = "trouble-" + k;
        KafkaProducer<byte[], byte[]> p = null;
        List<Runnable> leaked = new ArrayList<>();
        while (gate()) {
            if (p == null && (p = initProducer(id, TROUBLE_TIMEOUT)) == null) return;
            String kind = new String[] {"slow", "slow", "hang", "leak", "zombie", "zombie"}[r.nextInt(6)];
            Txn t = newTxn(r, id, kind);
            try {
                p.beginTransaction();
                int half = Math.max(1, t.n / 2);
                sendAll(p, t, r, 0, half, TROUBLE_TIMEOUT);
                long hold = kind.equals("hang") || kind.equals("leak") ? TROUBLE_TIMEOUT + 1000 + r.nextInt(6000) : 200 + r.nextInt(7000);
                long until = System.currentTimeMillis() + hold;
                while (System.currentTimeMillis() < until && !stop && (loadOn || hold > TROUBLE_TIMEOUT)) sleep(20);
                switch (kind) {
                    case "slow", "hang" -> {
                        if (kind.equals("slow")) sendAll(p, t, r, half, t.n, TROUBLE_TIMEOUT);
                        t.untrack();
                        t.state = UNKNOWN;
                        p.commitTransaction();
                        t.state = COMMITTED;
                        count("txn." + kind + ".ok");
                    }
                    case "leak" -> {                            // the client just goes away, the coordinator has to time it out
                        t.untrack();
                        t.state = ABORTED;
                        p.close(Duration.ZERO);
                        p = null;
                        count("txn.leak.ok");
                    }
                    case "zombie" -> {                          // a new instance takes over, the old one keeps trying
                        t.untrack();
                        t.state = UNKNOWN;                      // until the takeover has succeeded
                        KafkaProducer<byte[], byte[]> old = p;
                        p = initProducer(id, TROUBLE_TIMEOUT);
                        t.state = ABORTED;
                        boolean ok = false;
                        try { sendAll(old, t, r, half, t.n, TROUBLE_TIMEOUT); old.commitTransaction(); ok = true; }
                        catch (Exception e) { count("zombie.refused." + (e instanceof ExecutionException ? e.getCause() : e).getClass().getSimpleName()); }
                        if (ok) violate(V.FENCED_COMMIT_OK, t.part[0].tp, 0, 0, -1, "txn=" + t);
                        old.close(Duration.ZERO);
                        count("txn.zombie.ok");
                    }
                    default -> throw new IllegalStateException(kind);
                }
            } catch (Exception e) { p = p == null ? null : recover(p, t, e); }
        }
    }

    static void plainProducer(int k) {
        Random r = new Random(SEED * 41 + k);
        KafkaProducer<byte[], byte[]> p = producer(null, 0);
        while (gate()) {
            Txn t = newTxn(r, "plain-" + k, "plain");
            t.state = SINGLES;
            for (int i = 0; i < t.n; i++) send(p, t, i, r, 0);
            p.flush();
            count("plain.batches");
            sleep(r.nextInt(20));
        }
    }

    // ---------------------------------------------------------------- queries
    static Admin admin(String id) {
        return Admin.create(Map.of("bootstrap.servers", BOOT, "client.id", id, "request.timeout.ms", "4000",
            "default.api.timeout.ms", "10000", "reconnect.backoff.max.ms", "500"));
    }
    static void query(Admin a, List<Part> ps, char kind, String src) {
        Map<TopicPartition, OffsetSpec> req = new HashMap<>();
        Map<Part, Snap> snaps = new HashMap<>();
        for (Part p : ps) { req.put(p.tp, kind == 'S' ? OffsetSpec.earliest() : OffsetSpec.latest()); }
        for (Part p : ps) snaps.put(p, Snap.of(p));
        long t0 = System.currentTimeMillis();
        ListOffsetsResult res = a.listOffsets(req, new ListOffsetsOptions(kind == 'L' ? IsolationLevel.READ_COMMITTED : IsolationLevel.READ_UNCOMMITTED));
        CountDownLatch done = new CountDownLatch(ps.size());
        for (Part p : ps) {
            res.partitionResult(p.tp).whenComplete((ListOffsetsResultInfo i, Throwable e) -> {
                try {
                    if (e != null) count("query." + kind + ".error." + (e.getCause() == null ? e : e.getCause()).getClass().getSimpleName());
                    else {
                        // only "latest" answers carry the epoch of the leader that answered, "earliest" carries the record's
                        onAnswer(p, kind, snaps.get(p), i.offset(), kind == 'S' ? -1 : i.leaderEpoch().orElse(-1), src, t0, System.currentTimeMillis());
                        count("query." + kind + ".ok");
                    }
                } finally { done.countDown(); }
            });
        }
        try { if (!done.await(60, TimeUnit.SECONDS)) count("query.hung"); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }
    static void poller(char kind, int k, int pause) {
        Random r = new Random(SEED * 43 + kind * 100 + k);
        try (Admin a = admin("poll-" + kind + k)) {
            while (!stop) {
                if (frozen) { sleep(100); continue; }
                List<Part> ps = all;
                if (r.nextInt(3) != 0) ps = all.stream().filter(p -> r.nextBoolean()).toList();   // other batching, other timing
                if (!ps.isEmpty()) query(a, ps, kind, "poll-" + kind + k);
                if (pause > 0) sleep(pause);
            }
        }
    }

    static void deleter() {
        Random r = new Random(SEED * 47);
        try (Admin a = admin("deleter")) {
            while (gate()) {
                Part p = delParts.get(r.nextInt(delParts.size()));
                long start = Math.max(0, p.start.value), lso = p.lso.value, hw = p.hw.value;
                long target = switch (r.nextInt(3)) { case 0 -> lso; case 1 -> hw; default -> start + (long) (r.nextDouble() * Math.max(0, hw - start)); };
                if (target > start) {
                    p.willDelete(target);
                    try {
                        long low = a.deleteRecords(Map.of(p.tp, RecordsToDelete.beforeOffset(target))).lowWatermarks().get(p.tp).get().lowWatermark();
                        p.saw('S', new Obs(low, -1, "deleteRecords", System.currentTimeMillis()));
                        count("deleteRecords." + (target > lso ? "past-lso" : "below-lso"));
                    } catch (Exception e) { count("deleteRecords.error." + (e.getCause() == null ? e : e.getCause()).getClass().getSimpleName()); }
                }
                sleep(50 + r.nextInt(400));
            }
        }
    }

    // ---------------------------------------------------------------- read_committed consumers, one per rack and topic
    static final Map<String, Map<TopicPartition, Long>> positions = new ConcurrentHashMap<>();
    static void consumer(String topic, int rack) {
        String name = "consumer-" + topic + "-r" + rack;
        int bit = 1 << (rack - 1);
        List<Part> ps = topic.equals(EXACT) ? exactParts : delParts;
        Map<TopicPartition, Long> pos = new ConcurrentHashMap<>();
        positions.put(name, pos);
        Properties c = new Properties();
        c.put("bootstrap.servers", BOOT); c.put("isolation.level", "read_committed"); c.put("client.rack", "r" + rack);
        c.put("enable.auto.commit", "false"); c.put("auto.offset.reset", topic.equals(EXACT) ? "none" : "earliest");
        c.put("max.poll.records", "2000"); c.put("fetch.max.wait.ms", "100"); c.put("request.timeout.ms", "8000"); c.put("metadata.max.age.ms", "5000");
        c.put("reconnect.backoff.max.ms", "500"); c.put("client.id", name);
        Map<TopicPartition, Long> last = new HashMap<>();
        try (KafkaConsumer<byte[], byte[]> k = new KafkaConsumer<>(c, new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            k.assign(ps.stream().map(p -> p.tp).toList());
            for (Part p : ps) k.seek(p.tp, 0);
            while (!stop) {
                ConsumerRecords<byte[], byte[]> rs;
                try { rs = k.poll(Duration.ofMillis(200)); }
                catch (KafkaException e) {
                    violate(V.CONSUMER_ERROR, ps.get(0).tp, 0, 0, -1, name + " " + e);
                    sleep(1000); continue;
                }
                for (TopicPartition tp : rs.partitions()) {
                    Part p = parts.get(tp);
                    long prev = last.getOrDefault(tp, -1L), hi = prev;
                    for (ConsumerRecord<byte[], byte[]> rec : rs.records(tp)) {
                        ByteBuffer b = ByteBuffer.wrap(rec.value());
                        long no = b.getLong(); int i = b.getInt();
                        if (rec.offset() <= hi) violate(V.CONSUMER_ORDER, tp, rec.offset(), hi, -1, name);
                        hi = Math.max(hi, rec.offset());
                        Txn t = ledger.get(no);
                        if (t == null) { violate(V.UNKNOWN_RECORD, tp, rec.offset(), no, -1, name + " txn " + no + " idx " + i); continue; }
                        long off = t.offset.get(i);
                        if (off >= 0 && off != rec.offset() || t.part[i] != p) violate(V.OFFSET_MISMATCH, tp, rec.offset(), off, -1, name + " idx=" + i + " txn=" + t);
                        int before = t.seen.getAndUpdate(i, x -> x | bit);
                        if ((before & bit) != 0) violate(V.CONSUMER_ORDER, tp, rec.offset(), off, -1, name + " twice idx=" + i + " txn=" + t);
                        if (t.state == ABORTED || t.state == OPEN) violate(V.ABORTED_VISIBLE, tp, rec.offset(), off, -1, name + " idx=" + i + " txn=" + t);
                    }
                    last.put(tp, hi);
                    count("consumed.r" + rack, rs.records(tp).size());
                    p.saw('R', new Obs(hi + 1, -1, name, System.currentTimeMillis()));  // it was below some LSO already
                    checkOpen(p, hi + 1, V.CONSUMER_PAST_OPEN_TXN, -1, " src=" + name);
                }
                for (Part p : ps) try { pos.put(p.tp, k.position(p.tp, Duration.ofMillis(200))); } catch (KafkaException e) { count("position.retry"); }
            }
        }
    }

    // ---------------------------------------------------------------- cluster
    static final Map<Integer, Process> procs = new ConcurrentHashMap<>();
    static final int CTRL = 100;
    static String sh(String... cmd) throws Exception {
        Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
        p.getOutputStream().close();
        String s = new String(p.getInputStream().readAllBytes());
        if (p.waitFor() != 0) throw new IOException(String.join(" ", cmd) + " -> " + s);
        return s;
    }
    static void makeCluster() throws Exception {
        String uuid = Uuid.randomUuid().toString();
        for (int id : new int[] {CTRL, 1, 2, 3}) {
            Path d = DATA.resolve("n" + id); Files.createDirectories(d);
            StringBuilder s = new StringBuilder("node.id=" + id + "\nlog.dirs=" + d.resolve("data") + "\n");
            s.append("controller.quorum.bootstrap.servers=localhost:" + (PORT + 100) + "\ncontroller.listener.names=CONTROLLER\n");
            s.append("listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT\n");
            if (id == CTRL) s.append("process.roles=controller\nlisteners=CONTROLLER://localhost:" + (PORT + 100) + "\nadvertised.listeners=CONTROLLER://localhost:" + (PORT + 100) + "\n");
            else s.append("process.roles=broker\nlisteners=PLAINTEXT://localhost:" + (PORT + id) + "\nadvertised.listeners=PLAINTEXT://localhost:" + (PORT + id) + "\nbroker.rack=r" + id + "\n");
            s.append("""
                replica.selector.class=org.apache.kafka.common.replica.RackAwareReplicaSelector
                unclean.leader.election.enable=false
                auto.leader.rebalance.enable=false
                auto.create.topics.enable=false
                default.replication.factor=3
                min.insync.replicas=2
                offsets.topic.num.partitions=1
                offsets.topic.replication.factor=3
                transaction.state.log.num.partitions=6
                transaction.state.log.replication.factor=3
                transaction.state.log.min.isr=2
                transaction.state.log.segment.bytes=10485760
                transaction.abort.timed.out.transaction.cleanup.interval.ms=1000
                transactional.id.expiration.ms=604800000
                broker.session.timeout.ms=6000
                broker.heartbeat.interval.ms=1000
                replica.lag.time.max.ms=5000
                log.segment.bytes=1048576
                log.retention.ms=-1
                log.retention.bytes=-1
                log.retention.check.interval.ms=5000
                log.segment.delete.delay.ms=5000
                num.replica.fetchers=2
                num.recovery.threads.per.data.dir=4
                controlled.shutdown.enable=true
                """);
            Path conf = d.resolve("server.properties"); Files.writeString(conf, s);
            List<String> f = new ArrayList<>(List.of(KAFKA + "/bin/kafka-storage.sh", "format", "-t", uuid, "-c", conf.toString()));
            if (id == CTRL) f.add("--standalone");
            sh(f.toArray(new String[0]));
        }
        // first unstable offset changes are DEBUG in UnifiedLog; keep them, in files of limited size
        Files.writeString(DATA.resolve("log4j2.yaml"), """
            Configuration:
              Appenders:
                RollingFile:
                  - name: S
                    fileName: "${sys:kafka.logs.dir}/server.log"
                    filePattern: "${sys:kafka.logs.dir}/server.log.%i"
                    PatternLayout: {pattern: "[%d{UNIX_MILLIS}] [%d] %p %m (%c)%n"}
                    SizeBasedTriggeringPolicy: {size: "100MB"}
                    DefaultRolloverStrategy: {max: "8"}
                  - name: U
                    fileName: "${sys:kafka.logs.dir}/unifiedlog.log"
                    filePattern: "${sys:kafka.logs.dir}/unifiedlog.log.%i"
                    PatternLayout: {pattern: "[%d{UNIX_MILLIS}] %p %m%n"}
                    SizeBasedTriggeringPolicy: {size: "200MB"}
                    DefaultRolloverStrategy: {max: "8"}
              Loggers:
                Root: {level: INFO, AppenderRef: {ref: S}}
                Logger:
                  - {name: org.apache.kafka.storage.internals.log, level: DEBUG, additivity: false, AppenderRef: {ref: U}}
            """);
        for (int id : new int[] {CTRL, 1, 2, 3}) start(id);
        long until = System.currentTimeMillis() + 90_000;
        try (Admin a = admin("setup")) {
            while (true) {
                try { if (a.describeCluster().nodes().get().size() == 3) break; } catch (Exception e) { /* not up yet */ }
                if (System.currentTimeMillis() > until) throw new IllegalStateException("the cluster did not come up");
                sleep(500);
            }
            Map<String, String> conf = Map.of("min.insync.replicas", "2", "segment.bytes", "1048576", "retention.ms", "-1", "file.delete.delay.ms", "5000");
            a.createTopics(List.of(new NewTopic(EXACT, PARTS, (short) 3).configs(conf), new NewTopic(DEL, PARTS, (short) 3).configs(conf))).all().get();
            log("finalized features: %s", a.describeFeatures().featureMetadata().get().finalizedFeatures());
        }
    }
    static void start(int id) throws Exception {
        Path d = DATA.resolve("n" + id);
        ProcessBuilder b = new ProcessBuilder(KAFKA + "/bin/kafka-server-start.sh", d.resolve("server.properties").toString());
        b.environment().put("LOG_DIR", OUT.resolve("broker-logs/n" + id).toString());
        b.environment().put("KAFKA_LOG4J_OPTS", "-Dlog4j2.configurationFile=" + DATA.resolve("log4j2.yaml"));
        b.environment().put("KAFKA_HEAP_OPTS", "-Xms512m -Xmx" + (id == CTRL ? "1g" : BROKER_HEAP));
        b.redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.appendTo(d.resolve("stdout.log").toFile()));
        procs.put(id, b.start());
    }
    static void signal(int id, String sig) throws Exception { Process p = procs.get(id); if (p != null && p.isAlive()) sh("bash", "-c", "kill -" + sig + " " + p.pid()); }
    static void kill9(int id) throws Exception { signal(id, "KILL"); procs.get(id).waitFor(); }
    static int upBrokers(Admin a) { try { return a.describeCluster().nodes().get().size(); } catch (Exception e) { return 0; } }

    // ---------------------------------------------------------------- faults
    static volatile boolean faultBusy;
    static void fault(String s) { count("fault." + s.split(" ")[0]); line(faultOut, System.currentTimeMillis() + " " + Instant.now() + " " + s); }
    static void moveLeaders(Admin a, Random r, boolean everything) throws Exception {
        Set<TopicPartition> tps = new HashSet<>();
        for (Part p : all) if (everything || r.nextInt(3) == 0) tps.add(p.tp);
        for (int i = 0; i < 6; i++) if (everything || r.nextInt(3) == 0) tps.add(new TopicPartition("__transaction_state", i));
        int shift = 1 + r.nextInt(2);
        moveTo(a, tps, shift);
    }
    static void moveTo(Admin a, Set<TopicPartition> tps, int shift) throws Exception {
        Map<String, TopicDescription> d = a.describeTopics(tps.stream().map(TopicPartition::topic).distinct().toList()).allTopicNames().get(20, TimeUnit.SECONDS);
        Map<TopicPartition, Optional<NewPartitionReassignment>> m = new HashMap<>();
        d.forEach((t, td) -> td.partitions().forEach(pi -> {
            TopicPartition tp = new TopicPartition(t, pi.partition());
            if (!tps.contains(tp)) return;
            List<Integer> rs = new ArrayList<>(pi.replicas().stream().map(Node::id).sorted().toList());
            int cur = pi.leader() == null ? 0 : rs.indexOf(pi.leader().id());
            Collections.rotate(rs, -((cur + shift) % rs.size()));
            m.put(tp, Optional.of(new NewPartitionReassignment(rs)));
        }));
        a.alterPartitionReassignments(m).all().get(20, TimeUnit.SECONDS);
        a.electLeaders(ElectionType.PREFERRED, m.keySet()).partitions().get(20, TimeUnit.SECONDS);
    }
    static void faults() {
        Random r = new Random(SEED * 53);
        try (Admin a = admin("faults")) {
            while (gate()) {
                faultBusy = true;
                try {
                    int b = 1 + r.nextInt(3), x = r.nextInt(100);
                    if (x < 35) { fault("move-leaders"); moveLeaders(a, r, r.nextInt(4) == 0); }
                    else if (x < 60) {
                        int down = r.nextInt(3) == 0 ? 0 : r.nextInt(12_000);
                        fault("kill9 broker=" + b + " down=" + down); kill9(b); nap(down); start(b); fault("started broker=" + b);
                    } else if (x < 70) {
                        fault("clean-restart broker=" + b); signal(b, "TERM"); Process p = procs.get(b);
                        if (!p.waitFor(60, TimeUnit.SECONDS)) { fault("clean-stop-timeout broker=" + b); kill9(b); }
                        nap(r.nextInt(5000)); start(b); fault("started broker=" + b);
                    } else if (x < 88) {
                        int ms = r.nextBoolean() ? 500 + r.nextInt(4000) : 6000 + r.nextInt(9000);    // below or above the session timeout
                        fault("pause broker=" + b + " ms=" + ms); signal(b, "STOP"); nap(ms); signal(b, "CONT"); fault("resumed broker=" + b);
                    } else if (x < 96) {
                        int c = 1 + b % 3;
                        fault("kill9-two brokers=" + b + "," + c); kill9(b); nap(r.nextInt(4000)); kill9(c); nap(r.nextInt(8000));
                        start(b); nap(r.nextInt(3000)); start(c); fault("started brokers=" + b + "," + c);
                    } else {
                        fault("kill9-all"); for (int i = 1; i <= 3; i++) kill9(i); nap(r.nextInt(5000));
                        for (int i = 1; i <= 3; i++) start(i); fault("started all");
                    }
                    // sometimes the next fault comes before the replicas have caught up
                    if (r.nextInt(3) != 0) { long u = System.currentTimeMillis() + 40_000; while (loadOn && !stop && !healthy(a) && System.currentTimeMillis() < u) sleep(300); }
                } catch (Exception e) { count("fault.error." + e.getClass().getSimpleName()); fault("error " + e); }
                finally { faultBusy = false; }
                nap(1000 + r.nextInt(9000));
            }
        }
    }
    static void nap(long ms) { long u = System.currentTimeMillis() + ms; while (System.currentTimeMillis() < u && !stop) sleep(Math.min(50, ms)); }
    static boolean healthy(Admin a) {
        try {
            return upBrokers(a) == 3 && a.describeTopics(List.of(EXACT, DEL, "__transaction_state")).allTopicNames().get(10, TimeUnit.SECONDS).values().stream()
                .flatMap(t -> t.partitions().stream()).allMatch(p -> p.leader() != null && !p.leader().isEmpty() && p.isr().size() == 3);
        } catch (Exception e) { return false; }
    }

    /**
     * A follower whose fetch failed with an unexpected error stays out of the ISR until its broker restarts. Keep the log
     * of that broker, restart it and go on, or one stuck replica would end the whole run.
     */
    static void healStuckReplicas(Admin a, int round) throws Exception {
        Set<Integer> behind = new TreeSet<>();
        for (var t : a.describeTopics(List.of(EXACT, DEL, "__transaction_state")).allTopicNames().get(20, TimeUnit.SECONDS).values())
            for (var p : t.partitions()) for (var n : p.replicas()) if (!p.isr().contains(n)) {
                behind.add(n.id()); count("stuck.replica." + t.name());
                log("STUCK replica %s-%d broker=%d isr=%s round=%d", t.name(), p.partition(), n.id(), p.isr().stream().map(Node::id).toList(), round);
                Path to = OUT.resolve("stuck-round" + round); Files.createDirectories(to);
                sh("bash", "-c", "cp -r '" + DATA.resolve("n" + n.id() + "/data/" + t.name() + "-" + p.partition()) + "' '" + to + "/n" + n.id() + "-" + t.name() + "-" + p.partition() + "'; cp '" + DATA.resolve("n" + n.id() + "/data") + "'/*checkpoint* '" + to + "/' || true");
                sh("bash", "-c", "grep -h -A25 'marked as failed\\|error occurred while processing' '" + OUT.resolve("broker-logs/n" + n.id() + "/server.log") + "' | tail -400 > '" + to + "/n" + n.id() + "-errors.log' || true");
            }
        for (int b : behind) {
            fault("heal broker=" + b); signal(b, "TERM");
            if (!procs.get(b).waitFor(60, TimeUnit.SECONDS)) kill9(b);
            start(b);
        }
    }

    /**
     * Known: DeleteRecords up to the log end and a kill -9 of all replicas can cut transaction markers off the log, see
     * LostMarker.java. The coordinator is done with such a transaction, so the LSO stays for ever. Only for partitions
     * that did lose their log start: keep what the replicas know, count it, abort by hand and go on. The rest is HARD.
     */
    static volatile long lastSettleMs;
    static void abortLostMarkers(Admin a, int round) throws Exception {
        Map<TopicPartition, Long> l = ends(a, IsolationLevel.READ_COMMITTED), h = ends(a, IsolationLevel.READ_UNCOMMITTED);
        for (TopicPartition tp : l.keySet()) {
            if (l.get(tp).equals(h.get(tp)) || !tp.topic().equals(DEL) || parts.get(tp).startLostMs < lastSettleMs) continue;
            for (ProducerState ps : a.describeProducers(List.of(tp)).partitionResult(tp).get(20, TimeUnit.SECONDS).activeProducers()) {
                if (ps.currentTransactionStartOffset().isEmpty()) continue;
                log("LOST-MARKER %s lso=%d hw=%d logStartLostAt=%s round=%d %s", tp, l.get(tp), h.get(tp), Instant.ofEpochMilli(parts.get(tp).startLostMs), round, ps);
                if (count("lost.marker") <= 3) for (int i = 1; i <= 3; i++) {
                    Path to = OUT.resolve("stuck-round" + round); Files.createDirectories(to);
                    sh("bash", "-c", "cp -r '" + DATA.resolve("n" + i + "/data/" + tp) + "' '" + to + "/n" + i + "-" + tp + "' || true");
                }
                a.abortTransaction(new AbortTransactionSpec(tp, ps.producerId(), (short) ps.producerEpoch(), ps.coordinatorEpoch().orElse(0))).all().get(20, TimeUnit.SECONDS);
            }
        }
    }

    // ---------------------------------------------------------------- judging what the checker saw
    static final AtomicInteger hard = new AtomicInteger();
    static final Queue<Viol> hardList = new ConcurrentLinkedQueue<>();
    static final Map<String, AtomicInteger> written = new ConcurrentHashMap<>();
    /**
     * A leader that was cut off or paused can answer with what it knew before it learns that it was replaced. The answer
     * carries its old epoch, so wait a little and see whether a newer epoch had begun around that time.
     */
    static String judge(Viol v) {
        if (v.type == V.LOG_START_BACKWARD || v.type == V.LSO_BELOW_LOG_START && v.epoch < 0) return "soft";
        // DeleteRecords went past the first record of an open transaction: this replica holds the LSO at its log start,
        // another one that never saw those records had already gone further
        if (v.type == V.LSO_BACKWARD || v.type == V.LSO_BELOW_CONSUMED || v.type == V.LSO_BELOW_LOG_START) {
            Set<Long> targets = parts.get(v.tp).delTargets;
            if (v.type != V.LSO_BELOW_LOG_START && targets.contains(v.got)) return "after-delete";
            // DeleteRecords into the middle of a batch: the LSO becomes the base offset of that batch, below the log start
            for (long t = v.got + 1; t < v.got + MAX_RECS; t++) if (targets.contains(t)) return "delete-mid-batch";
        }
        // The log start is checkpointed once a minute, so killing every replica at once can lose a DeleteRecords. If that one
        // went up to the log end, the replicas also come back without a leader epoch and may truncate to their checkpointed
        // high watermark: offsets of deleted records are used again and the high watermark goes back.
        if (v.tp.topic().equals(DEL) && EnumSet.of(V.LSO_BACKWARD, V.LSO_BELOW_CONSUMED, V.LSO_BELOW_LOG_START, V.LSO_ABOVE_HW, V.HW_BACKWARD, V.CONSUMER_ORDER).contains(v.type)) {
            long lost = parts.get(v.tp).startLostMs;
            if (v.ms > lost - 20_000 && v.ms < lost + 90_000) return "log-start-lost";
        }
        boolean canBeStale = v.type == V.LSO_BACKWARD || v.type == V.LSO_BELOW_CONSUMED || v.type == V.HW_BACKWARD || v.type == V.LSO_ABOVE_HW || v.type == V.LSO_BELOW_LOG_START;
        if (canBeStale && v.epoch >= 0) {
            Part p = parts.get(v.tp);
            Integer newer = p.newerEpoch(v.epoch);
            if (newer != null && p.epochSeenAt(newer) < v.ms + 15_000) return "stale-leader";
        }
        // a follower may serve a consumer a moment before the leader has moved its own LSO over the same marker
        if (v.type == V.LSO_BELOW_CONSUMED) {
            long at = parts.get(v.tp).reached.getOrDefault(v.bound, 0L);
            if (at > 0 && at < v.ms + 2000) return "follower-ahead";
        }
        // UnifiedLog.lastStableOffset() reads the first unstable offset and then the high watermark, so one answer can
        // carry a high watermark that already covers a transaction that began in between. Seen as single answers only.
        if (KNOWN_RACE && (v.type == V.LSO_PAST_OPEN_TXN || v.type == V.LSO_BACKWARD)) {
            long n = parts.get(v.tp).answersAt(v.type == V.LSO_BACKWARD ? v.bound : v.got, v.epoch, v.ms);
            if (n >= 1 && n <= 3) return "read-race";
        }
        return "HARD";
    }
    static boolean KNOWN_RACE = "1".equals(env("KNOWN_RACE", "0"));   // count that race, do not stop for it
    static void judgeLoop() {
        while (!stop) { judgePending(false); sleep(500); }
    }
    static synchronized void judgePending(boolean now) {
        for (Iterator<Viol> it = pending.iterator(); it.hasNext(); ) {
            Viol v = it.next();
            if (!now && System.currentTimeMillis() < v.ms + 1000) continue;
            boolean wait = (v.epoch >= 0 || v.type == V.CONSUMER_ORDER) && v.type != V.LSO_PAST_OPEN_TXN;
            if (!now && wait && System.currentTimeMillis() < v.ms + 16_000 && judge(v).equals("HARD")) continue;
            it.remove();
            String c = judge(v);
            count("judged." + c + "." + v.type);
            if (written.computeIfAbsent(c + v.type, k -> new AtomicInteger()).incrementAndGet() <= 2000)
                line(violOut, v.ms + " " + Instant.ofEpochMilli(v.ms) + " " + c + " " + v.type + " " + v.tp + " got=" + v.got + " bound=" + v.bound + " epoch=" + v.epoch + " " + v.detail);
            if (c.equals("HARD")) { hardList.add(v); if (hard.incrementAndGet() <= 20) log("HARD %s", v); }
        }
    }

    // ---------------------------------------------------------------- rounds
    static boolean waitFor(int sec, BooleanSupplierX c) { long u = System.currentTimeMillis() + sec * 1000L; while (System.currentTimeMillis() < u) { try { if (c.get()) return true; } catch (Exception e) { /* again */ } sleep(200); } return false; }
    interface BooleanSupplierX { boolean get() throws Exception; }
    static Map<TopicPartition, Long> ends(Admin a, IsolationLevel l) throws Exception {
        Map<TopicPartition, Long> m = new TreeMap<>(Comparator.comparing(TopicPartition::toString));
        a.listOffsets(all.stream().collect(Collectors.toMap(p -> p.tp, p -> OffsetSpec.latest())), new ListOffsetsOptions(l)).all().get(20, TimeUnit.SECONDS).forEach((k, v) -> m.put(k, v.offset()));
        return m;
    }
    /** Everything has ended: check the final state, then empty the topics and the ledger. False when the run has to end. */
    static boolean settle(Admin a, int round) throws Exception {
        loadOn = false;
        long t0 = System.currentTimeMillis();
        if (!waitFor(180, () -> busy.isEmpty())) { log("HARNESS load threads did not park: %s", busy); harnessError = true; return false; }
        for (int i = 1; i <= 3; i++) { if (!procs.get(i).isAlive()) { log("broker %d is dead (exit %d), starting it", i, procs.get(i).exitValue()); count("broker.died"); start(i); } }
        if (!waitFor(90, () -> healthy(a))) healStuckReplicas(a, round);
        if (!waitFor(180, () -> healthy(a))) {
            log("cluster not healthy after 180 s: %s", a.describeTopics(List.of(EXACT, DEL, "__transaction_state")).allTopicNames().get());
            unhealthy = true; return false;
        }
        BooleanSupplierX same = () -> {
            Map<TopicPartition, Long> l = ends(a, IsolationLevel.READ_COMMITTED), h = ends(a, IsolationLevel.READ_UNCOMMITTED);
            return l.equals(h) && l.equals(ends(a, IsolationLevel.READ_COMMITTED));
        };
        boolean ok = waitFor(60, same);
        if (!ok) { abortLostMarkers(a, round); ok = waitFor(QUIESCE_SEC, same); }
        if (!ok) {
            Map<TopicPartition, Long> l = ends(a, IsolationLevel.READ_COMMITTED), h = ends(a, IsolationLevel.READ_UNCOMMITTED);
            l.forEach((tp, v) -> { if (!v.equals(h.get(tp))) violate(V.STUCK_LSO, tp, v, h.get(tp), -1, "no writer for " + (System.currentTimeMillis() - t0) + " ms, round " + round); });
            judgePending(true); return false;
        }
        long stable = System.currentTimeMillis() - t0;
        Map<TopicPartition, Long> end = ends(a, IsolationLevel.READ_COMMITTED);
        ok = waitFor(120, () -> positions.values().stream().allMatch(m -> m.entrySet().stream().allMatch(e -> e.getValue() >= end.get(e.getKey()))) && positions.values().stream().mapToInt(Map::size).sum() == all.size() * 3);
        if (!ok) positions.forEach((n, m) -> m.forEach((tp, v) -> { if (v < end.get(tp)) violate(V.CONSUMER_STUCK, tp, v, end.get(tp), -1, n); }));
        else verify(round);
        // every replica in turn as the leader must know the same LSO
        for (int i = 0; i < 3 && hard.get() == 0; i++) {
            moveTo(a, end.keySet(), 1);
            int move = i;
            AtomicReference<Map<TopicPartition, Long>> got = new AtomicReference<>();
            if (!waitFor(60, () -> { got.set(ends(a, IsolationLevel.READ_COMMITTED)); return got.get().equals(end); }) && got.get() != null)
                got.get().forEach((tp, v) -> { if (!v.equals(end.get(tp))) violate(V.LSO_CHANGED_BY_LEADER_MOVE, tp, v, end.get(tp), -1, "move " + move + " round " + round); });
        }
        judgePending(false);
        long committed = ledger.values().stream().filter(t -> t.state == COMMITTED).count(), aborted = ledger.values().stream().filter(t -> t.state == ABORTED).count(), unknown = ledger.values().stream().filter(t -> t.state == UNKNOWN).count();
        String s = String.format("round=%d txns=%d committed=%d aborted=%d unknown=%d records=%d settledAfterMs=%d hard=%d", round, ledger.size(), committed, aborted, unknown,
            ledger.values().stream().mapToLong(t -> t.n).sum(), stable, hard.get());
        log(s); line(roundOut, Instant.now() + " " + s);
        writeCounts();
        if (hard.get() > 0) return false;
        for (Part p : all) { p.delTargets.clear(); p.willDelete(end.get(p.tp)); }
        Map<TopicPartition, RecordsToDelete> del = end.entrySet().stream().filter(e -> e.getValue() > 0).collect(Collectors.toMap(Map.Entry::getKey, e -> RecordsToDelete.beforeOffset(e.getValue())));
        waitFor(60, () -> { a.deleteRecords(del).all().get(20, TimeUnit.SECONDS); return true; });
        ledger = new ConcurrentHashMap<>();
        lastSettleMs = System.currentTimeMillis();
        return true;
    }
    static volatile boolean unhealthy;
    static void verify(int round) {
        for (Txn t : ledger.values()) {
            int first = -1; boolean mixed = false;
            for (int i = 0; i < t.n; i++) {
                if (t.part[i] == null) continue;
                long off = t.offset.get(i); int seen = t.seen.get(i); TopicPartition tp = t.part[i].tp;
                boolean mayBeDeleted = tp.topic().equals(DEL) && (off < 0 || off < t.part[i].delTarget);
                boolean must = (t.state == COMMITTED || t.state == SINGLES) && off >= 0;   // a hanging transaction never sent its second half
                if (must && seen != 7 && !mayBeDeleted) violate(V.COMMITTED_MISSING, tp, seen, off, -1, "idx=" + i + " txn=" + t);
                if (t.state == ABORTED && seen != 0) violate(V.ABORTED_VISIBLE, tp, seen, off, -1, "idx=" + i + " txn=" + t);
                if ((t.state == UNKNOWN || t.state == SINGLES && off < 0) && !mayBeDeleted) {
                    if (seen != 0 && seen != 7) mixed = true;
                    if (t.state == UNKNOWN && off >= 0) { if (first == -1) first = seen; else if (first != seen) mixed = true; }
                }
            }
            if (mixed) violate(V.PARTIAL_TXN, t.part[0].tp, 0, 0, -1, "txn=" + t);
            if (t.state == UNKNOWN) count("unknown.resolved." + (first == 7 ? "committed" : first == 0 ? "aborted" : "undecidable"));
        }
    }
    static void writeCounts() throws IOException {
        StringBuilder b = new StringBuilder();
        counts.forEach((k, v) -> b.append(k).append(' ').append(v).append('\n'));
        Files.writeString(OUT.resolve("counts.txt"), b);
    }

    // ---------------------------------------------------------------- evidence
    static void evidence() throws Exception {
        Path e = OUT.resolve("evidence"); Files.createDirectories(e);
        StringBuilder b = new StringBuilder();
        Set<TopicPartition> tps = hardList.stream().map(Viol::tp).limit(200).collect(Collectors.toCollection(LinkedHashSet::new));
        for (Viol v : hardList) b.append(v).append('\n');
        try (Admin a = admin("evidence")) {
            for (TopicPartition tp : tps) {
                for (int i = 1; i <= 3; i++) try {
                    b.append("producers ").append(tp).append(" broker ").append(i).append(": ").append(a.describeProducers(List.of(tp), new DescribeProducersOptions().brokerId(i)).all().get(15, TimeUnit.SECONDS)).append('\n');
                } catch (Exception x) { b.append("producers ").append(tp).append(" broker ").append(i).append(": ").append(x).append('\n'); }
            }
            try { b.append("topics ").append(a.describeTopics(List.of(EXACT, DEL, "__transaction_state")).allTopicNames().get(15, TimeUnit.SECONDS)).append('\n'); } catch (Exception x) { b.append(x).append('\n'); }
            try { b.append("transactions ").append(a.listTransactions().all().get(15, TimeUnit.SECONDS)).append('\n'); } catch (Exception x) { b.append(x).append('\n'); }
        }
        Files.writeString(e.resolve("state.txt"), b);
        try (PrintWriter w = new PrintWriter(Files.newBufferedWriter(e.resolve("ledger.txt")))) { ledger.values().stream().sorted(Comparator.comparingLong(t -> t.no)).forEach(w::println); }
        for (int i = 1; i <= 3; i++) signal(i, "STOP");
        for (int i : new int[] {1, 2, 3}) {
            Path to = e.resolve("n" + i); Files.createDirectories(to);
            Path from = DATA.resolve("n" + i + "/data");
            int n = 0;
            for (TopicPartition tp : tps) if (n++ < 8) sh("bash", "-c", "cp -r '" + from.resolve(tp.toString()) + "' '" + to + "/' || true");
            sh("bash", "-c", "cp -r '" + from + "'/__transaction_state-* '" + from + "'/__cluster_metadata-0 '" + from + "'/*checkpoint* '" + to + "/' || true");
        }
        log("evidence saved in %s", e);
    }

    // ---------------------------------------------------------------- proof that the checker sees each kind of mistake
    static int selfTest() {
        int[] bad = {0};
        boolean known = KNOWN_RACE;
        KNOWN_RACE = false;
        interface Case { void run(Part p); }
        BiFunctionX expect = (name, want, c) -> {
            pending.clear(); parts.clear();
            Part p = new Part(new TopicPartition(EXACT, 0)); parts.put(p.tp, p);
            ((Case) c).run(p);
            Set<String> got = pending.stream().map(v -> judge(v) + ":" + v.type).collect(Collectors.toCollection(TreeSet::new));
            boolean ok = got.equals(want);
            if (!ok) bad[0]++;
            System.out.println((ok ? "ok   " : "FAIL ") + name + " -> " + got);
        };
        long t = System.currentTimeMillis();
        expect.t("steady history", Set.of(), (Case) p -> { ans(p, 'L', 5, 1); ans(p, 'H', 9, 1); ans(p, 'L', 9, 1); ans(p, 'S', 3, -1); ans(p, 'L', 9, 2); ans(p, 'H', 9, 2); });
        expect.t("LSO goes back, same leader epoch", Set.of("HARD:LSO_BACKWARD"), (Case) p -> { ans(p, 'L', 10, 1); ans(p, 'L', 7, 1); });
        expect.t("LSO goes back after a new leader", Set.of("HARD:LSO_BACKWARD"), (Case) p -> { ans(p, 'L', 10, 1); ans(p, 'L', 7, 2); });
        expect.t("old leader answers late", Set.of("stale-leader:LSO_BACKWARD"), (Case) p -> { ans(p, 'L', 10, 2); ans(p, 'L', 7, 1); });
        expect.t("overlapping queries may swap", Set.of(), (Case) p -> { Snap s = Snap.of(p); ans(p, 'L', 10, 1); onAnswer(p, 'L', s, 7, 1, "t", t, t); });
        expect.t("LSO above a later high watermark", Set.of("HARD:LSO_ABOVE_HW"), (Case) p -> { ans(p, 'L', 10, 1); ans(p, 'H', 9, 1); });
        expect.t("high watermark goes back", Set.of("HARD:HW_BACKWARD"), (Case) p -> { ans(p, 'H', 10, 1); ans(p, 'H', 9, 1); });
        expect.t("DeleteRecords into the middle of a batch", Set.of("delete-mid-batch:LSO_BELOW_LOG_START"), (Case) p -> { p.willDelete(172); ans(p, 'S', 172, -1); ans(p, 'L', 171, 1); });
        expect.t("LSO below the log start", Set.of("HARD:LSO_BELOW_LOG_START"), (Case) p -> { ans(p, 'S', 10, -1); ans(p, 'L', 9, 1); });
        expect.t("log start lost when all replicas were killed", Set.of("soft:LOG_START_BACKWARD", "log-start-lost:LSO_BACKWARD", "log-start-lost:LSO_BELOW_LOG_START"), (Case) p0 -> {
            Part p = new Part(new TopicPartition(DEL, 0)); parts.put(p.tp, p);
            ans(p, 'S', 100, -1); ans(p, 'L', 120, 1); ans(p, 'S', 60, -1); ans(p, 'L', 50, 2); });
        expect.t("LSO at an open transaction", Set.of(), (Case) p -> { txn(p, 20); ans(p, 'L', 20, 1); });
        expect.t("LSO past an open transaction", Set.of("HARD:LSO_PAST_OPEN_TXN"), (Case) p -> { txn(p, 20); ans(p, 'L', 21, 1); });
        expect.t("same, but the ack came after the answer", Set.of("HARD:LSO_PAST_OPEN_TXN"), (Case) p -> { ans(p, 'L', 21, 1); txn(p, 20); });
        expect.t("transaction is being ended", Set.of(), (Case) p -> { txn(p, 20).untrack(); ans(p, 'L', 25, 1); });
        expect.t("transaction is past its timeout", Set.of(), (Case) p -> { Txn x = new Txn(1, "x", "x", 1); x.part[0] = p; x.acked(0, 20, 0); ans(p, 'L', 25, 1); });
        expect.t("DeleteRecords into an open transaction", Set.of(), (Case) p -> { txn(p, 20, 30); p.willDelete(24); ans(p, 'L', 24, 1); ans(p, 'L', 30, 1); });
        expect.t("LSO past a record that is left", Set.of("HARD:LSO_PAST_OPEN_TXN"), (Case) p -> { txn(p, 20, 30); p.willDelete(24); ans(p, 'L', 31, 1); });
        expect.t("replicas disagree after that delete", Set.of("after-delete:LSO_BACKWARD"), (Case) p -> { txn(p, 20); p.willDelete(24); ans(p, 'L', 40, 1); ans(p, 'L', 24, 2); });
        expect.t("a consumer read past an open transaction", Set.of("HARD:CONSUMER_PAST_OPEN_TXN"), (Case) p -> { p.saw('R', new Obs(21, -1, "c", t)); txn(p, 20); });
        expect.t("LSO below what was consumed", Set.of("HARD:LSO_BELOW_CONSUMED"), (Case) p -> { p.saw('R', new Obs(21, -1, "c", t)); ans(p, 'L', 20, 1); });
        expect.t("end check: all fine", Set.of(), (Case) p -> { fin(p, COMMITTED, 7, 7); fin(p, ABORTED, 0, 0); fin(p, UNKNOWN, 7, 7); fin(p, UNKNOWN, 0, 0); fin(p, SINGLES, 7, 7); verify(0); });
        expect.t("end check: committed record missing", Set.of("HARD:COMMITTED_MISSING"), (Case) p -> { fin(p, COMMITTED, 7, 5); verify(0); });
        expect.t("end check: aborted record visible", Set.of("HARD:ABORTED_VISIBLE"), (Case) p -> { fin(p, ABORTED, 0, 2); verify(0); });
        expect.t("end check: half a transaction", Set.of("HARD:PARTIAL_TXN"), (Case) p -> { fin(p, UNKNOWN, 7, 0); verify(0); });
        KNOWN_RACE = true;
        expect.t("known race: one answer too high", Set.of("read-race:LSO_PAST_OPEN_TXN", "read-race:LSO_BACKWARD"), (Case) p -> { txn(p, 20); ans(p, 'L', 24, 1); ans(p, 'L', 20, 1); });
        expect.t("known race: not when it stays too high", Set.of("HARD:LSO_PAST_OPEN_TXN"), (Case) p -> { txn(p, 20); for (int i = 0; i < 5; i++) ans(p, 'L', 24, 1); });
        expect.t("known race: not across leaders", Set.of("HARD:LSO_BACKWARD"), (Case) p -> { ans(p, 'L', 24, 1); ans(p, 'L', 20, 2); });
        expect.t("known race: the same value again later does not count", Set.of("read-race:LSO_BACKWARD"), (Case) p -> { ans(p, 'L', 24, 1); ans(p, 'L', 20, 1); for (int i = 0; i < 9; i++) ans(p, 'L', 24, 1); });
        expect.t("known race: not when many answers were too high", Set.of("HARD:LSO_BACKWARD"), (Case) p -> { for (int i = 0; i < 9; i++) ans(p, 'L', 24, 1); ans(p, 'L', 20, 1); });
        KNOWN_RACE = known;
        System.out.println(bad[0] == 0 ? "self test passed" : bad[0] + " self tests FAILED");
        pending.clear(); parts.clear(); ledger.clear(); counts.clear();
        return bad[0];
    }
    interface BiFunctionX { void t(String n, Set<String> want, Object c); }
    static void ans(Part p, char k, long v, int e) { long n = System.currentTimeMillis(); onAnswer(p, k, Snap.of(p), v, e, "test", n, n); }
    static Txn txn(Part p, long... off) { Txn x = new Txn(1, "x", "x", off.length); for (int i = 0; i < off.length; i++) { x.part[i] = p; x.acked(i, off[i], 60_000); } return x; }
    static void fin(Part p, int state, int a, int b) {
        if (p.open.isEmpty() && ledger.size() > 5) ledger.clear();
        Txn x = new Txn(txnNo.incrementAndGet(), "x", "x", 2); x.part[0] = x.part[1] = p; x.offset.set(0, x.no * 10); x.offset.set(1, x.no * 10 + 1); x.state = state; x.seen.set(0, a); x.seen.set(1, b);
        if (state != UNKNOWN && ledger.values().stream().anyMatch(y -> y.part[0] != p)) ledger.clear();
        ledger.values().removeIf(y -> y.part[0] != p);
        ledger.put(x.no, x);
    }

    // ---------------------------------------------------------------- main
    public static void main(String[] args) throws Exception {
        if (selfTest() != 0) System.exit(3);
        if (args.length > 0 && args[0].equals("selftest")) return;
        Files.createDirectories(OUT); Files.createDirectories(DATA);
        logOut = open("harness.log"); violOut = open("violations.txt"); faultOut = open("faults.txt"); roundOut = open("rounds.txt");
        Runtime.getRuntime().addShutdownHook(new Thread(() -> procs.values().forEach(Process::destroyForcibly)));
        int code = 3;
        try { code = run(); } catch (Throwable e) { log("HARNESS failed: %s", stack(e)); }
        stop = true;
        writeCounts();
        log("exit code %d", code);
        procs.values().forEach(Process::destroyForcibly);
        logOut.flush();
        Runtime.getRuntime().halt(code);
    }
    static int run() throws Exception {
        log("seed=%d minutes=%d roundSec=%d partitions=2x%d producers=%d trouble=%d", SEED, MINUTES, ROUND_SEC, PARTS, PRODUCERS, TROUBLE);
        makeCluster();
        for (String t : new String[] {EXACT, DEL}) for (int i = 0; i < PARTS; i++) {
            Part p = new Part(new TopicPartition(t, i)); parts.put(p.tp, p); all.add(p); (t.equals(EXACT) ? exactParts : delParts).add(p);
        }
        for (int i = 0; i < PRODUCERS; i++) { int k = i; go("tx-" + k, () -> normalProducer(k)); }
        for (int i = 0; i < TROUBLE; i++) { int k = i; go("trouble-" + k, () -> troubleProducer(k)); }
        for (int i = 0; i < PLAIN; i++) { int k = i; go("plain-" + k, () -> plainProducer(k)); }
        for (int i = 0; i < LSO_POLLERS; i++) { int k = i; go("poll-L" + k, () -> poller('L', k, 0)); }
        go("poll-H", () -> poller('H', 0, 0));
        go("poll-S", () -> poller('S', 0, 100));
        for (int i = 1; i <= 3; i++) { int k = i; go("c-exact-" + k, () -> consumer(EXACT, k)); go("c-del-" + k, () -> consumer(DEL, k)); }
        go("deleter", LsoLongRun::deleter);
        go("judge", LsoLongRun::judgeLoop);
        if (FAULTS) go("faults", LsoLongRun::faults);
        long end = System.currentTimeMillis() + MINUTES * 60_000L;
        try (Admin a = admin("main")) {
            for (int round = 1; System.currentTimeMillis() < end; round++) {
                loadOn = true;
                long u = Math.min(end, System.currentTimeMillis() + ROUND_SEC * 1000L), nextNote = System.currentTimeMillis() + 60_000;
                while (System.currentTimeMillis() < u && hard.get() == 0 && !harnessError) {
                    sleep(500);
                    if (System.currentTimeMillis() > nextNote) { nextNote += 60_000; writeCounts(); log("running: ledger=%d open=%d stale=%s", ledger.size(), all.stream().mapToInt(p -> p.open.size()).sum(), counts.getOrDefault("judged.stale-leader.LSO_BACKWARD", new AtomicLong())); }
                }
                if (harnessError) return 3;
                if (hard.get() > 0) { frozen = true; evidence(); judgePending(true); return 2; }
                if (!settle(a, round)) {
                    frozen = true;
                    if (hard.get() > 0) { evidence(); return 2; }
                    if (unhealthy) hardList.add(new Viol(V.STUCK_LSO, all.get(0).tp, 0, 0, -1, "cluster not healthy", System.currentTimeMillis()));
                    if (unhealthy) evidence();
                    return 3;
                }
            }
            sleep(17_000); judgePending(true);
            if (hard.get() > 0) { evidence(); return 2; }
        }
        return 0;
    }
}
#JAVA-END
