#!/usr/bin/env python3
"""kscache: how much the Kafka Streams record cache (statestore.cache.max.bytes) helps. See README.md."""
import argparse, glob, json, os, re, shutil, signal, subprocess, sys, time
from statistics import median

HERE = os.path.dirname(os.path.abspath(__file__))
HOME = os.environ.get('KSC_HOME', os.path.expanduser('~/kscache'))
DATA = os.environ.get('KSC_DATA', '/dev/shm/kscache-data' if os.path.isdir('/dev/shm') else os.path.join(HOME, 'data'))
DISK_STATE = os.path.join(HOME, 'state-on-disk')
DEADLINE = float(os.environ.get('DEADLINE', 'inf'))
MARK = '.kscache-data'                     # only directories with this file in them are ever deleted
KAFKA_REF = os.environ.get('KAFKA_REF', '56f70ed34ca882c8fc4ea68b4c83851630dc5686')   # trunk, 2026-12-26, right after PR 24552
SRC = os.environ.get('KAFKA_DIST', os.path.join(HOME, 'kafka-src'))
GIT_URL = 'https://github.com/apache/kafka.git'
PORT = int(os.environ.get('KSC_PORT', '39301'))
PARTITIONS = 4
NCPU = os.cpu_count()


def split():
    """two fifths of the physical cores for the broker, two fifths for the app, the rest for load and checks; hyperthreads stay together"""
    if NCPU < 24:
        return {}
    cores = sorted({open('/sys/devices/system/cpu/cpu%d/topology/thread_siblings_list' % i).read().strip() for i in range(NCPU)},
                   key=lambda s: int(re.split('[,-]', s)[0]))
    n = len(cores) * 2 // 5
    return {'broker': ','.join(cores[:n]), 'app': ','.join(cores[n:2 * n]), 'load': ','.join(cores[2 * n:])}


PIN = split()
HEAP = {'broker': os.environ.get('KSC_BROKER_HEAP', '6g'), 'app': os.environ.get('KSC_APP_HEAP', '4g'), 'load': '4g'}
MB = 1024 * 1024
CHILDREN = []                              # JVMs started by this run, killed when it ends early


def case(name, caches=(0, 10), **kw):
    return dict(name=name, caches=caches, **kw)


# Cache sizes: +1000 is the complete patch (hash lookup and unlink), +2000 is the unlink fix alone. 1010 is the complete patch with 10 MB.
HASH, UNLINK = 1000, 2000
ALL = (0, 10, UNLINK + 10, HASH + 10, 100, HASH + 100)
FEW = (0, 10, HASH + 10)
# key distribution, input records, what is run on that input. Everything not named is the default:
# one stream thread, RocksDB store with changelog, at least once, commit every 30 s, 100-byte values.
THROUGHPUT = [
    ('u1000000', 12_000_000, [case('base', ALL)]),
    ('u100000', 12_000_000, [case('base', ALL)]),
    ('z1000000', 12_000_000, [case('base', ALL)]),
    ('u10000', 12_000_000, [case('base', FEW)]),
    ('seq', 8_000_000, [case('base', (0, 10, UNLINK + 10, HASH + 10))]),
    ('z1000000', 12_000_000, [case('in-memory', FEW, store='memory')]),
    ('u100000', 8_000_000, [case('window', FEW, store='window')]),
    ('u100000', 3_000_000, [case('session', FEW, store='session')]),
    ('u1000', 12_000_000, [case('base', FEW)]),
]
LATENCY = [
    ('z1000000', [case('commit-1s', FEW, commit=1000), case('commit-30s', FEW), case('eos', FEW, eos=1)]),
]
LATENCY_RATE = 40_000


def log(msg):
    print('%s %s' % (time.strftime('%H:%M:%S'), msg), flush=True)


def die(msg):
    log('FAILED: ' + msg)
    sys.exit(1)


def env():
    e = dict(os.environ)
    e.pop('JAVA_TOOL_OPTIONS', None)
    return e


def sh(cmd, **kw):
    r = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, env=env(), **kw)
    if r.returncode:
        die('%s\n%s' % (' '.join(cmd), r.stdout[-4000:]))
    return r.stdout


def pin(role):
    return ['taskset', '-c', PIN[role]] if PIN else []


# ---------------------------------------------------------------- setup

def classpath():
    jars = [j for pat in ('*/build/libs/*.jar', '*/*/build/libs/*.jar', 'core/build/dependant-libs-*/*.jar',
                          'streams/build/dependant-libs-*/*.jar', 'tools/build/dependant-libs-*/*.jar')
            for j in glob.glob(os.path.join(SRC, pat))
            if not re.search(r'(test|sources|javadoc|scaladoc)[^/]*\.jar$', j)]
    if not jars:
        die('no Kafka jars under %s, run setup first' % SRC)
    seen, out = set(), []
    for j in jars:
        if os.path.basename(j) not in seen:
            seen.add(os.path.basename(j))
            out.append(j)
    return ':'.join(out)


def cmd_setup(args):
    os.makedirs(HOME, exist_ok=True)
    name = 'streams/src/main/java/org/apache/kafka/streams/state/internals/NamedCache.java'
    sh(['javac', '-nowarn', '-cp', classpath(), '-d', os.path.join(HOME, 'classes'), os.path.join(HERE, 'StreamsCacheBench.java')])
    for variant, patch in (('hash', 'named-cache-hash-lookup-and-unlink.patch'), ('unlink', 'named-cache-unlink-only.patch')):
        src = os.path.join(HOME, 'src-' + variant)
        shutil.rmtree(src, ignore_errors=True)
        os.makedirs(os.path.dirname(os.path.join(src, name)))
        shutil.copy(os.path.join(SRC, name), os.path.join(src, name))
        sh(['git', 'init', '-q'], cwd=src)
        sh(['git', 'apply', '--include=' + name, os.path.join(HERE, patch)], cwd=src)
        sh(['javac', '-nowarn', '-cp', classpath(), '-d', os.path.join(HOME, 'named-cache-' + variant), os.path.join(src, name)])
        log('%s: %s' % (variant, sh(['git', 'hash-object', name], cwd=src).strip()))
    with open(os.path.join(HOME, 'log4j2.properties'), 'w') as f:
        f.write('rootLogger.level=WARN\nrootLogger.appenderRef.a.ref=A\nappender.a.type=Console\nappender.a.name=A\n'
                'appender.a.target=SYSTEM_ERR\nappender.a.layout.type=PatternLayout\nappender.a.layout.pattern=%d %p %c %m%n\n')
    log('ready')


def cmd_preflight(args):
    def read(cmd):
        return subprocess.run(cmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, env=env()).stdout.strip()
    print('machine: %s, %s cpus, %s' % (read('uname -nr'), NCPU, read("free -g | awk '/Mem/{print $2\" GB memory, \"$7\" GB available\"}'")))
    print('cpu: ' + read("grep -m1 'model name' /proc/cpuinfo | cut -d: -f2"))
    print('java: ' + read('java -version 2>&1 | head -1'))
    print('cpu split: ' + (str(PIN) if PIN else 'none, fewer than 32 cpus'))
    os.makedirs(HOME, exist_ok=True)
    print(read('df -h %s %s 2>/dev/null' % (HOME, os.path.dirname(DATA))))
    print('broker data and RocksDB state: %s; state-on-disk cases: %s' % (DATA, DISK_STATE))
    print('load: ' + open('/proc/loadavg').read().strip())
    print('other Java processes:\n' + (read("pgrep -af '[j]ava' | cut -c1-160") or '  none'))


# ---------------------------------------------------------------- broker

class Broker:
    def __init__(self, run_dir):
        self.dir, self.proc = run_dir, None

    def start(self):
        remove(DATA)
        os.makedirs(DATA)
        open(os.path.join(DATA, MARK), 'w').close()
        conf = os.path.join(self.dir, 'server.properties')
        with open(conf, 'w') as f:
            f.write('\n'.join('%s=%s' % kv for kv in {
                'process.roles': 'broker,controller', 'node.id': 1, 'controller.quorum.voters': '1@127.0.0.1:%d' % (PORT + 1),
                'listeners': 'PLAINTEXT://127.0.0.1:%d,CONTROLLER://127.0.0.1:%d' % (PORT, PORT + 1),
                'controller.listener.names': 'CONTROLLER', 'log.dirs': os.path.join(DATA, 'broker'),
                'num.network.threads': 4, 'num.io.threads': 8, 'offsets.topic.replication.factor': 1,
                'transaction.state.log.replication.factor': 1, 'transaction.state.log.min.isr': 1,
                'share.coordinator.state.topic.replication.factor': 1, 'share.coordinator.state.topic.min.isr': 1,
                'group.initial.rebalance.delay.ms': 0, 'offsets.topic.num.partitions': 1, 'transaction.state.log.num.partitions': 1,
                'auto.create.topics.enable': 'false', 'log.segment.bytes': 512 * MB, 'log.segment.delete.delay.ms': 1000,
                'log.retention.ms': -1, 'log.initial.task.delay.ms': 1000}.items()) + '\n')
        java = ['java', '-Dlog4j2.configurationFile=' + os.path.join(HOME, 'log4j2.properties')]
        sh(java + ['-cp', classpath(), 'kafka.tools.StorageTool', 'format', '-t', 'MkU3OEVBNTcwNTJENDM2Qg', '-c', conf])
        self.err = open(os.path.join(self.dir, 'broker.log'), 'a')
        self.proc = subprocess.Popen(pin('broker') + java + ['-Xms' + HEAP['broker'], '-Xmx' + HEAP['broker'], '-XX:+AlwaysPreTouch',
                                     '-Dkscache.broker=1', '-cp', classpath(), 'kafka.Kafka', conf],
                                     stdout=self.err, stderr=subprocess.STDOUT, env=env(), start_new_session=True)
        with open(os.path.join(HOME, 'pids'), 'a') as f:
            f.write('%d\n' % self.proc.pid)
        import socket
        for _ in range(240):
            if self.proc.poll() is not None:
                die('the broker died, see ' + self.err.name)
            try:
                socket.create_connection(('127.0.0.1', PORT), 1).close()
                time.sleep(2)
                return
            except OSError:
                time.sleep(0.5)
        die('the broker did not start')

    def stop(self):
        if self.proc and self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait()
        self.proc = None
        remove(DATA)


def remove(d):
    if os.path.isdir(d):
        if not os.path.exists(os.path.join(d, MARK)):
            die('%s exists but was not made by this script, not touching it' % d)
        shutil.rmtree(d)


def bench(role, run_dir, tag, cmd, variant='', **kw):
    """starts one JVM of StreamsCacheBench"""
    first = os.path.join(HOME, 'named-cache-' + variant) + ':' if variant else ''
    gc = ['-Xlog:gc:file=' + os.path.join(run_dir, 'logs', tag + '-gc.txt')] if role == 'app' else []
    java = pin(role) + ['java', '-Xms' + HEAP[role], '-Xmx' + HEAP[role], '-XX:+AlwaysPreTouch', '-Dkscache=1',
                        '-Dlog4j2.configurationFile=' + os.path.join(HOME, 'log4j2.properties'),
                        *gc, '-cp', first + os.path.join(HOME, 'classes') + ':' + classpath(), 'StreamsCacheBench', cmd,
                        'bootstrap=127.0.0.1:%d' % PORT, 'partitions=%d' % PARTITIONS] + ['%s=%s' % kv for kv in kw.items()]
    err = open(os.path.join(run_dir, 'logs', '%s-%s.log' % (tag, cmd)), 'w')
    p = subprocess.Popen(java, stdout=subprocess.PIPE, stderr=err, text=True, env=env(), start_new_session=True)
    CHILDREN.append(p)
    return p


def result(p, what, timeout=1800):
    try:
        out, _ = p.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        p.kill()
        raise RuntimeError(what + ' timed out')
    if p.returncode:
        raise RuntimeError('%s failed (exit %d), see logs' % (what, p.returncode))
    return json.loads(out.strip().split('\n')[-1])


def space(dist, records):
    return records if dist == 'seq' else int(dist[1:])


def app_args(c, cache, tag, broker):
    disk = c.get('disk')
    root = DISK_STATE if disk else os.path.join(DATA, 'state')
    if disk and not os.path.isdir(root):
        os.makedirs(root)
        open(os.path.join(root, MARK), 'w').close()
    kw = {k: c[k] for k in ('commit', 'eos', 'store', 'logging', 'threads', 'agg', 'heap') if k in c}
    return dict(name=tag, state=os.path.join(root, tag), output=tag + '-out', cache=cache % 1000 * MB,
                variant={0: '', 1: 'hash', 2: 'unlink'}[cache // 1000], brokerPid=broker.proc.pid, **kw)


def check(run_dir, tag, c, want, keys):
    """the last value per key, in the output topic and in the changelog, must be the expected aggregate"""
    rec = {}
    windowed = c.get('store') in ('window', 'session')
    topics = [('out', tag + '-out')] + ([('changelog', tag + '-agg-changelog')] if c.get('logging', 1) and not windowed else [])
    ps = [(k, bench('load', run_dir, '%s-%s' % (tag, k), 'verify', topic=t, space=keys, agg=c.get('agg', 100))) for k, t in topics]
    for k, p in ps:
        v = result(p, 'verify ' + k)
        rec[k + '_records'], rec[k + '_bytes'] = v['records'], v['bytes']
        rec[k + '_ok'] = want is None or v['checksum'] == want
    return rec


def gc_stats(run_dir, tag):
    """young collections of the whole run: the most that was still in the heap after one, and the pauses"""
    p = [(int(m[1]), float(m[2])) for m in re.finditer(r'Pause Young.*->(\d+)M\(\d+M\) ([0-9.]+)ms', open(os.path.join(run_dir, 'logs', tag + '-gc.txt')).read())]
    return dict(heap_kept_mb=max((m for m, _ in p), default=0), pause_max_ms=max((t for _, t in p), default=0), pause_sum_ms=sum(t for _, t in p), pauses=len(p))


def clean_run(run_dir, tag, c):
    result(bench('load', run_dir, tag, 'delete', prefix=tag), 'delete')
    for root in (os.path.join(DATA, 'state'), DISK_STATE):
        shutil.rmtree(os.path.join(root, tag), ignore_errors=True)
    time.sleep(3)


def cmd_run(args):
    if not os.path.isdir(os.path.join(HOME, 'classes')):
        die('run setup first')
    run_dir = os.path.join(HOME, 'results', args.name)
    os.makedirs(os.path.join(run_dir, 'logs'), exist_ok=True)
    path = os.path.join(run_dir, 'runs.jsonl')
    done = set()
    if os.path.exists(path):
        done = {(r['block'], r['dist'], r['case'], r['cache'], r['round']) for r in map(json.loads, open(path)) if 'error' not in r}
    signal.signal(signal.SIGTERM, lambda *a: sys.exit(143))
    want_case = lambda kind, dist, c: re.search(args.only, '%s/%s/%s' % (kind, dist, c['name']))
    blocks = []
    if args.part in ('all', 'throughput'):
        blocks += [('throughput', d, max(int(n * args.scale), 100_000), cs) for d, n, cs in THROUGHPUT]
    if args.part in ('all', 'latency'):
        blocks += [('latency', d, 0, cs) for d, cs in LATENCY]
    for kind, dist, records, cases in blocks:
        cases = [c for c in cases if want_case(kind, dist, c)]
        rounds = min(args.rounds, args.latency_rounds) if kind == 'latency' else args.rounds
        todo = [(r, c, m) for r in range(1, rounds + 1) for c in cases
                for m in (c['caches'] if r % 2 else tuple(reversed(c['caches']))) if (kind, dist, c['name'], m, r) not in done]
        if not todo:
            continue
        broker = Broker(run_dir)
        try:
            broker.start()
            want = None
            if kind == 'throughput':
                g = result(bench('load', run_dir, '%s-%d' % (dist, records), 'gen', topic='in', dist=dist, records=records), 'gen')
                want = g['checksum']
                log('input %s: %d records, %d keys, written in %.0f s' % (dist, g['records'], g['keys'], g['seconds']))
            for rnd, c, cache in todo:
                if time.time() > DEADLINE - 900:
                    log('no time left, skipping the rest')
                    return
                tag = 'ksc-%s-%s-c%d-r%d' % (dist, c['name'], cache, rnd)
                rec = dict(block=kind, dist=dist, case=c['name'], cache=cache, round=rnd)
                try:
                    a = app_args(c, cache, tag, broker)
                    if kind == 'throughput':
                        rec.update(result(bench('app', run_dir, tag, 'app', input='in', records=records, **a), 'app'))
                        rec['input_records'] = records
                        rec.update(check(run_dir, tag, c, want, space(dist, records)))
                    else:
                        rec.update(latency_run(run_dir, tag, dist, c, a, args))
                    rec.update(gc_stats(run_dir, tag))
                    if 'changelog_records' in rec and rec['changelog_records'] != rec['out_records']:
                        rec['error'] = 'the changelog and the output topic have different record counts'
                    if not (rec.get('out_ok', True) and rec.get('changelog_ok', True)):
                        rec['error'] = 'the final aggregates are not the expected ones'
                except RuntimeError as e:
                    rec['error'] = str(e)
                with open(path, 'a') as f:
                    f.write(json.dumps(rec) + '\n')
                log('%-46s %s' % (tag, 'ERROR ' + rec['error'] if 'error' in rec else
                    '%7.0f krec/s  app %5.2f us/rec  out %.4f/rec  p50 %s ms' % (rec['krec_per_s'], rec['app_cpu_us_per_rec'],
                    rec['out_records'] / rec['input_records'], '%.1f' % rec['lat_p50_ms'] if 'lat_p50_ms' in rec else '-')))
                clean_run(run_dir, tag, c)
                write_report(run_dir)
        finally:
            for p in CHILDREN:
                if p.poll() is None:
                    p.kill()
                    p.wait()
            CHILDREN.clear()
            broker.stop()
            remove(DISK_STATE)
        write_report(run_dir)
    write_report(run_dir)
    log('RUN-DONE ' + args.name)


def latency_run(run_dir, tag, dist, c, a, args):
    rate = args.rate
    commit_s = 0.1 if c.get('eos') else c.get('commit', 30000) / 1000
    warm, secs = args.warm_seconds, args.seconds
    tail = int(commit_s) + 5
    total = rate * (warm + secs + tail)
    inp = tag + '-in'
    sh_create(run_dir, tag, inp)
    app = bench('app', run_dir, tag, 'app', input=inp, records=total, warm=rate * warm, end=rate * (warm + secs), **a)
    try:
        while True:
            line = app.stdout.readline()
            if line.startswith('RUNNING'):
                break
            if not line:
                raise RuntimeError('the app did not start')
        l = result(bench('load', run_dir, tag, 'load', dist=dist, rate=rate, warmSeconds=warm, seconds=secs, tailSeconds=tail,
                         input=inp, output=tag + '-out', eos=c.get('eos', 0)), 'load')
        r = result(app, 'app', 300)
    finally:
        if app.poll() is None:
            app.kill()
    r.update(l)
    r['input_records'] = total
    r.update(check(run_dir, tag, c, None, space(dist, 0)))
    return r


def sh_create(run_dir, tag, topic):
    result(bench('load', run_dir, tag, 'gen', topic=topic, dist='u1', records=0), 'create')


def cmd_stop(args):
    pids = os.path.join(HOME, 'pids')
    for p in (open(pids).read().split() if os.path.exists(pids) else []):
        try:
            if 'kscache.broker' in open('/proc/%s/cmdline' % p).read():
                os.kill(int(p), signal.SIGKILL)
        except OSError:
            pass
    time.sleep(1)
    remove(DATA)
    remove(DISK_STATE)
    log('stopped')


# ---------------------------------------------------------------- report

def label(cache):
    return 'no cache' if not cache else '%d MB, %s' % (cache % 1000, ('original', 'hash + unlink', 'unlink only')[cache // 1000])


def markdown(rows, good, bad, order):
    """medians; ratios are paired by round, with the lowest and highest round"""
    def ratio(a, b):
        x = [a[r]['krec_per_s'] / b[r]['krec_per_s'] for r in a if r in b]
        return '%.2fx (%.2f to %.2f)' % (median(x), min(x), max(x)) if x else '-'
    m = lambda rs, f: median(r[f] for r in rs.values())
    out = ['%d runs, %d failed, %d cpus. Kafka trunk %s' % (len(rows), len(bad), NCPU, KAFKA_REF[:10]), '',
           '| keys | case | cache | rounds | krec/s | vs no cache | vs original, same size | written/in | heap kept MB | GC s | max pause ms | longest stall ms |',
           '|---|---|---|---|---|---|---|---|---|---|---|---|']
    for key in order:
        if key[0] != 'throughput':
            continue
        for k in [k for k in good if k[:3] == key]:
            rs = good[k]
            orig = good.get(key + (k[3] % 1000,), {})
            out.append('| %s | %s | %s | %d | %.1f | %s | %s | %.3f | %.0f | %.1f | %.0f | %.0f |' % (k[1], k[2], label(k[3]), len(rs), m(rs, 'krec_per_s'),
                       ratio(rs, good.get(key + (0,), {})) if k[3] else '', ratio(rs, orig) if k[3] >= 1000 else '',
                       median(r['out_records'] / r['input_records'] for r in rs.values()), m(rs, 'heap_kept_mb'), m(rs, 'gc_ms') / 1000, m(rs, 'pause_max_ms'), m(rs, 'longest_stall_ms')))
    out += ['', 'Latency at a fixed input rate, from when a record was due until a result with it arrives', '',
            '| keys | case | cache | rounds | p50 ms | p99 ms | max ms | app cores | heap kept MB | max pause ms |', '|---|---|---|---|---|---|---|---|---|---|']
    for k in [k for key in order if key[0] == 'latency' for k in good if k[:3] == key]:
        rs = good[k]
        out.append('| %s | %s | %s | %d | %.1f | %.1f | %.1f | %.2f | %.0f | %.0f |' % (k[1], k[2], label(k[3]), len(rs), *(m(rs, f) for f in ('lat_p50_ms', 'lat_p99_ms', 'lat_max_ms', 'app_cores', 'heap_kept_mb', 'pause_max_ms'))))
    return '\n'.join(out + [''] + ['failed: ' + json.dumps({f: r[f] for f in ('dist', 'case', 'cache', 'round', 'error')}) for r in bad]) + '\n'


def write_report(run_dir):
    rows = [json.loads(l) for l in open(os.path.join(run_dir, 'runs.jsonl'))]
    good, bad, order = {}, [], []
    for r in rows:
        k = (r['block'], r['dist'], r['case'], r['cache'])
        if 'error' in r:
            bad.append(r)
            continue
        if k[:3] not in order:
            order.append(k[:3])
        good.setdefault(k, {})[r['round']] = r
    out = ['kscache report, %s, Kafka %s' % (time.strftime('%F %T'), KAFKA_REF[:10]),
           'medians over the rounds; (a..b) is the slowest and fastest round. cache is statestore.cache.max.bytes in MB.', '']

    def med(rs, f):
        return median(f(r) for r in rs.values())

    out += ['THROUGHPUT, input already in the topic',
            '%-10s %-14s %5s %2s %9s %-15s %9s %9s %9s %9s %9s %7s %7s %7s' % ('keys', 'case', 'cache', 'n', 'krec/s', '', 'app us', 'broker us',
            'out/in', 'chlog/in', 'MB wr/M', 'thread', 'broker', 'close s')]
    for kind, dist, cs in order:
        if kind != 'throughput':
            continue
        for k in [k for k in good if k[:3] == (kind, dist, cs)]:
            rs = good[k]
            v = [r['krec_per_s'] for r in rs.values()]
            out.append('%-10s %-14s %5d %2d %9.1f %-15s %9.3f %9.3f %9.5f %9.5f %9.2f %7.2f %7.2f %7.1f' % (dist, cs, k[3], len(rs), median(v),
                       '(%.0f..%.0f)' % (min(v), max(v)), med(rs, lambda r: r['app_cpu_us_per_rec']), med(rs, lambda r: r['broker_cpu_us_per_rec']),
                       med(rs, lambda r: r['out_records'] / r['input_records']), med(rs, lambda r: r.get('changelog_records', 0) / r['input_records']),
                       med(rs, lambda r: (r['out_bytes'] + r.get('changelog_bytes', 0)) / r['input_records']),
                       med(rs, lambda r: r['stream_thread_cores']), med(rs, lambda r: r['broker_cores']), med(rs, lambda r: r['close_s'])))
    out += ['', 'against cache 0 on the same input, paired by round: median (min..max)']
    for kind, dist, cs in order:
        zero = good.get((kind, dist, cs, 0), {})
        for k in [k for k in good if k[:3] == (kind, dist, cs) and k[3] and kind == 'throughput']:
            def ratio(f):
                x = [f(good[k][r]) / f(zero[r]) for r in good[k] if r in zero]
                return '%5.2fx (%.2f..%.2f)' % (median(x), min(x), max(x)) if x else '-'
            out.append('%-10s %-14s %5d  speed %-22s app cpu %-22s broker cpu %-22s' % (dist, cs, k[3], ratio(lambda r: r['krec_per_s']),
                       ratio(lambda r: r['app_cpu_us_per_rec']), ratio(lambda r: max(r['broker_cpu_us_per_rec'], 1e-6))))
    out += ['', 'LATENCY at a fixed input rate: from the time a record was due to be sent until a result that includes it arrives',
            '%-10s %-12s %5s %2s %9s %9s %9s %9s %9s %9s %9s %9s %9s' % ('keys', 'case', 'cache', 'n', 'krec/s', 'p50 ms', 'p90 ms', 'p99 ms', 'max ms',
            'app core', 'brk core', 'out/in', 'late ms')]
    for kind, dist, cs in order:
        for k in [k for k in good if k[:3] == (kind, dist, cs) and kind == 'latency']:
            rs = good[k]
            out.append('%-10s %-12s %5d %2d %9.1f %9.1f %9.1f %9.1f %9.1f %9.3f %9.3f %9.5f %9.1f' % (dist, cs, k[3], len(rs), med(rs, lambda r: r['krec_per_s']),
                       *(med(rs, lambda r, q=q: r['lat_%s_ms' % q]) for q in ('p50', 'p90', 'p99', 'max')), med(rs, lambda r: r['app_cores']),
                       med(rs, lambda r: r['broker_cores']), med(rs, lambda r: r['out_records'] / r['input_records']), med(rs, lambda r: r['sender_max_late_ms'])))
    out += ['', 'failed runs: %d' % len(bad)] + ['  ' + json.dumps(r) for r in bad]
    text = '\n'.join(out) + '\n'
    with open(os.path.join(run_dir, 'report.txt'), 'w') as f:
        f.write(text)
    with open(os.path.join(run_dir, 'summary.md'), 'w') as f:
        f.write(markdown(rows, good, bad, order))
    return text


def main():
    p = argparse.ArgumentParser()
    s = p.add_subparsers(dest='cmd', required=True)
    for n in ('preflight', 'setup', 'stop'):
        s.add_parser(n)
    r = s.add_parser('run')
    r.add_argument('--name', default='run1')
    r.add_argument('--part', choices=('all', 'throughput', 'latency'), default='all')
    r.add_argument('--rounds', type=int, default=3)
    r.add_argument('--latency-rounds', type=int, default=2)
    r.add_argument('--scale', type=float, default=1.0, help='multiplies the number of input records')
    r.add_argument('--only', default='.', help='regular expression on block/keys/case')
    r.add_argument('--rate', type=int, default=LATENCY_RATE)
    r.add_argument('--warm-seconds', type=int, default=35)
    r.add_argument('--seconds', type=int, default=90)
    q = s.add_parser('report')
    q.add_argument('--name', default='run1')
    a = p.parse_args()
    if a.cmd == 'report':
        print(write_report(os.path.join(HOME, 'results', a.name)))
    else:
        dict(preflight=cmd_preflight, setup=cmd_setup, run=cmd_run, stop=cmd_stop)[a.cmd](a)


if __name__ == '__main__':
    main()
