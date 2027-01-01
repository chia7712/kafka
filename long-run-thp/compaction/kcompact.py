#!/usr/bin/env python3
"""kcompact: measure Kafka's log cleaner on one machine and write one text report.

  kcompact.py preflight          machine, load, running Kafka processes, free space (changes nothing)
  kcompact.py setup              build Kafka in its own clone, fetch async-profiler, compile the harness
  kcompact.py run [case ...]     run the cases in cases.conf (default: all), then write the report
  kcompact.py report [run]       rebuild kcompact-report.txt for a run (default: the latest)
  kcompact.py patched FILE       build a second Kafka with this patch applied (git apply), next to the first one
  kcompact.py compare [case ...] run the cases on both, alternating, and write kcompact-compare.txt
  kcompact.py drill CASE REGEX   print the hottest stacks that contain a frame (--kind cpu or alloc)
  kcompact.py stop               stop a run that is still going, and only that

Needs python3 (3.8+), a JDK 17+, git, tar and taskset. No root. Everything lives under KCOMPACT_HOME (~/kcompact)
and the data directory (KCOMPACT_DATA, default /dev/shm/kcompact-data).
"""
import argparse
import collections
import hashlib
import json
import math
import os
import platform
import re
import resource
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import time
import urllib.request
import zipfile

HERE = os.path.dirname(os.path.abspath(__file__))
HOME = os.path.abspath(os.path.expanduser(os.environ.get('KCOMPACT_HOME', '~/kcompact')))
DATA = os.path.abspath(os.path.expanduser(os.environ.get('KCOMPACT_DATA', '/dev/shm/kcompact-data')))
TOOLS = os.path.join(HOME, 'tools')
CLASSES = os.path.join(TOOLS, 'classes')
RESULTS = os.path.join(HOME, 'results')
PIDFILE = os.path.join(HOME, 'run.pid')
RUNLOG = os.path.join(HOME, 'run.log')
MARKER = '.kcompact-data'            # only directories that hold this file are ever deleted
# The harness uses Kafka's internal classes, so the default is the commit it was tested with.
KAFKA_REF = os.environ.get('KAFKA_REF', '2c1505c4174721613e2f1a49a323db6f776105c3')
AP_VERSION = '4.6'
MAVEN = ['https://repo1.maven.org/maven2', 'https://maven-central.storage-download.googleapis.com/maven2']
PORT = int(os.environ.get('KCOMPACT_PORT', '19392'))     # broker case: PORT and PORT + 1, localhost only
JVM = ['-XX:+UseG1GC', '-XX:MaxGCPauseMillis=20', '-XX:InitiatingHeapOccupancyPercent=35', '-XX:+ExplicitGCInvokesConcurrent',
       '-XX:MaxInlineLevel=15']      # what kafka-run-class.sh gives a broker
MB = 1048576.0
CHILD = None                         # the one child process of this run


def log(msg):
    try:
        print(time.strftime('%H:%M:%S ') + msg, flush=True)
    except OSError:                  # the terminal is gone
        pass


def die(msg):
    log('ERROR: ' + msg)
    sys.exit(1)


# ---------------------------------------------------------------- machine

def read(path, default=''):
    try:
        with open(path) as f:
            return f.read()
    except OSError:
        return default


def mem_gb(key='MemTotal'):
    m = re.search(r'^%s:\s+(\d+)' % key, read('/proc/meminfo'), re.M)
    return int(m.group(1)) / MB if m else 0


def java_bin(name='java'):
    jh = os.environ.get('JAVA_HOME')
    return os.path.join(jh, 'bin', name) if jh else name


def clean_env(extra=None):
    e = dict(os.environ)
    for k in ('JAVA_TOOL_OPTIONS', 'KAFKA_OPTS', 'KAFKA_JVM_PERFORMANCE_OPTS', 'KAFKA_HEAP_OPTS', 'KAFKA_LOG4J_OPTS', 'CLASSPATH'):
        e.pop(k, None)
    e.update(extra or {})
    return e


def java_version():
    try:
        return subprocess.run([java_bin(), '-version'], capture_output=True, text=True, env=clean_env()).stderr.strip()
    except OSError:
        return ''


def java_major():
    m = re.search(r'version "(\d+)', java_version())
    return int(m.group(1)) if m else 0


def cpu_list():
    """CPUs for the measured JVM: 8 at the end of what we may use. The cleaner needs one, the rest is for JIT and GC."""
    if os.environ.get('KCOMPACT_CPUS'):
        return os.environ['KCOMPACT_CPUS']
    allowed = sorted(os.sched_getaffinity(0))
    return ','.join(map(str, allowed[-8:]))


def jvm_flags():
    out = subprocess.run([java_bin(), '-XX:+UnlockDiagnosticVMOptions', '-XX:+PrintFlagsFinal', '-version'],
                         capture_output=True, text=True, env=clean_env()).stdout
    found = {}
    for name in ('UseMD5Intrinsics', 'UseCRC32CIntrinsics', 'UseAVX'):
        m = re.search(r'\b%s\s*:?=\s*(\S+)' % name, out)
        found[name] = m.group(1) if m else 'n/a'
    return found


def machine_info():
    L = []
    try:
        for line in subprocess.run(['lscpu'], capture_output=True, text=True).stdout.splitlines():
            if line.strip().startswith(('Model name', 'CPU(s):', 'Thread(s) per core', 'L2 cache', 'L3 cache', 'Hypervisor vendor')):
                L.append('  ' + ' '.join(line.split()))
    except OSError:
        pass
    flags = set((re.search(r'^flags\s*:\s*(.*)$', read('/proc/cpuinfo'), re.M) or [None, ''])[1].split())
    L.append('  memory: %.0f GB   kernel: %s   transparent hugepages: %s' % (
        mem_gb(), platform.release(), (re.search(r'\[(\w+)\]', read('/sys/kernel/mm/transparent_hugepage/enabled')) or [None, 'n/a'])[1]))
    L.append('  java: ' + (java_version().splitlines() or ['n/a'])[-1])
    jf = jvm_flags()
    L.append('  JVM: ' + '  '.join('%s=%s' % kv for kv in jf.items()))
    if platform.machine() == 'x86_64':
        has = 'pclmulqdq' in flags
        L.append('  cpu flag pclmulqdq: ' + ('present' if has else 'MISSING'))
        if not has or jf['UseCRC32CIntrinsics'] == 'false':
            L.append('  NOTE: CRC32C runs without its fast path on this machine, so the CRC32C share below is higher than on ordinary servers.')
    L.append('  kafka: ' + (read(os.path.join(dist(), 'kcompact-commit.txt')).strip() or dist()))
    return L


def kafka_processes():
    """[(pid, what)] of brokers, Gradle builds, ducktape and benchmark runs. Looks only, touches nothing."""
    found = []
    for pid in filter(str.isdigit, os.listdir('/proc')):
        argv = read('/proc/%s/cmdline' % pid).split('\0')
        exe = os.path.basename(argv[0])
        if exe == 'java':
            m = re.search(r'\b(kafka\.Kafka|GradleWorkerMain|GradleWrapperMain|GradleDaemon|org\.apache\.kafka\.[\w.]+|kafka\.tools\.\w+)\b', ' '.join(argv[1:]))
            if m:
                found.append((int(pid), m.group(1)))
        elif exe.startswith(('python', 'bash', 'sh', 'ducktape')):
            names = [os.path.basename(x) for x in argv[:3]]
            hit = [x for x in names if x in ('ducktape', 'kperf.py', 'test-kafka', 'test-kafka-e2e')]
            if hit:
                found.append((int(pid), hit[0]))
    return found


def fs_type(path):
    while not os.path.exists(path):
        path = os.path.dirname(path)
    try:
        return subprocess.run(['stat', '-f', '-c', '%T', path], capture_output=True, text=True).stdout.strip()
    except OSError:
        return 'unknown'


def free_gb(path):
    while not os.path.exists(path):
        path = os.path.dirname(path)
    return shutil.disk_usage(path).free / MB / 1024


def cpu_steal():
    f = read('/proc/stat').split('\n')[0].split()[1:]
    v = [int(x) for x in f]
    return sum(v[:8]), v[7] if len(v) > 7 else 0


def cmd_preflight(args):
    print('\n'.join(['machine:'] + machine_info()))
    ok = True
    jm = java_major()
    print('java major version: %d %s' % (jm, 'ok' if jm >= 17 else 'TOO OLD, need 17+'))
    ok &= jm >= 17
    for tool in ('git', 'tar', 'taskset', java_bin('javac')):
        have = shutil.which(tool) is not None
        print('%-10s %s' % (os.path.basename(tool), 'ok' if have else 'MISSING'))
        ok &= have
    print('measured JVM runs on cpus: ' + cpu_list())
    load = os.getloadavg()
    busy = kafka_processes()
    print('load average: %.1f %.1f %.1f %s' % (load + ('ok' if load[0] < 1.5 else '<- something else is running, the numbers will suffer',)))
    print('other Kafka related processes: ' + (', '.join('%s (pid %d)' % (n, p) for p, n in busy[:12]) or 'none'))
    if busy:
        print('  they are left alone. Wait until they are done, or the numbers will suffer.')
    print('perf_event_paranoid: %s (above 1 the profile has no kernel frames; everything still works)'
          % read('/proc/sys/kernel/perf_event_paranoid').strip())
    print('data dir %s: %s, %.0f GB free (a run needs about 6 GB)' % (DATA, fs_type(DATA), free_gb(DATA)))
    print('memory available: %.0f GB (a run needs about 10 GB when the data dir is a tmpfs)' % mem_gb('MemAvailable'))
    ok &= free_gb(DATA) > 6 and mem_gb('MemAvailable') > (10 if fs_type(DATA) == 'tmpfs' else 5)
    files = resource.getrlimit(resource.RLIMIT_NOFILE)[1]
    print('open files limit (hard): %s %s' % (files, 'ok' if files < 0 or files >= 20000 else 'LOW: the 1000 partition cases need about 10000'))
    for p in (PORT, PORT + 1):
        try:
            socket.create_connection(('localhost', p), 0.3).close()
            print('port %d is in use: set KCOMPACT_PORT to another one' % p)
            ok = False
        except OSError:
            pass
    print('preflight %s' % ('ok' if ok else 'FAILED'))
    return 0 if ok else 1


# ---------------------------------------------------------------- setup

def dist():
    return os.path.abspath(os.path.expanduser(os.environ.get('KAFKA_DIST', os.path.join(HOME, 'dist'))))


def download(rel, dest):
    last = None
    for attempt in range(3):
        for base in MAVEN:
            try:
                with urllib.request.urlopen(base + '/' + rel, timeout=60) as r:
                    data = r.read()
                with urllib.request.urlopen(base + '/' + rel + '.sha256', timeout=60) as r:
                    want = r.read().decode().split()[0].strip()
                if hashlib.sha256(data).hexdigest() != want:
                    raise IOError('sha256 mismatch for ' + rel)
                with open(dest, 'wb') as f:
                    f.write(data)
                return
            except Exception as e:
                last = e
        time.sleep(5 * (attempt + 1))
    die('cannot download %s: %s' % (rel, last))


def classpath():
    return os.pathsep.join([CLASSES, os.path.join(dist(), 'libs', '*'), os.path.join(TOOLS, 'async-profiler.jar')])


def compile_harness():
    shutil.rmtree(CLASSES, ignore_errors=True)
    os.makedirs(CLASSES)
    src = [os.path.join(HERE, f) for f in ('CompactionBench.java', 'BrokerCheck.java')]
    for release in (['--release', '17'], []):      # classes for 17 run on any JDK we accept; some JDK packages lack the data for --release
        r = subprocess.run([java_bin('javac')] + release + ['-nowarn', '-cp', classpath(), '-d', CLASSES] + src,
                           capture_output=True, text=True, env=clean_env())
        if r.returncode == 0:
            return
    die('compiling the harness failed. It uses Kafka internals; this Kafka may differ from the tested commit %s.\n%s'
        % (KAFKA_REF[:9], (r.stdout + r.stderr)[-3000:]))


def build(src, d, patch):
    if not os.path.isdir(os.path.join(src, '.git')):
        subprocess.check_call(['git', 'init', '-q', src])
        subprocess.check_call(['git', '-C', src, 'remote', 'add', 'origin', 'https://github.com/apache/kafka.git'])
    log('fetching apache/kafka %s into %s' % (KAFKA_REF, src))
    subprocess.check_call(['git', '-C', src, 'fetch', '-q', '--depth', '1', 'origin', KAFKA_REF])
    subprocess.check_call(['git', '-C', src, 'checkout', '-q', '--force', '--detach', 'FETCH_HEAD'])      # src is our own clone
    subprocess.check_call(['git', '-C', src, 'clean', '-fdq'])                       # files an earlier patch added; keeps ignored build output
    if patch:
        subprocess.check_call(['git', '-C', src, 'apply', '--verbose', patch])
    blog = src + '-build.log' if patch else os.path.join(HOME, 'build.log')
    log('building the distribution; the first build downloads dependencies and takes a while. Output: ' + blog)
    cmd = ['./gradlew', '--no-daemon', '-q', 'releaseTarGz', '-x', 'javadoc', '-x', 'scaladoc', '-x', 'siteDocsTar']
    if os.environ.get('KCOMPACT_GRADLE_MIRROR'):
        cmd[1:1] = ['-I', os.path.join(HERE, 'gradle-mirror.init.gradle')]
    with open(blog, 'wb') as f:
        if subprocess.call(cmd, cwd=src, stdout=f, stderr=subprocess.STDOUT) != 0:
            die('the build failed, see %s. If it says 429 Too Many Requests, run this again with KCOMPACT_GRADLE_MIRROR=1' % blog)
    dd = os.path.join(src, 'core', 'build', 'distributions')
    tgz = [n for n in sorted(os.listdir(dd)) if n.startswith('kafka_') and n.endswith('.tgz') and 'site-docs' not in n][-1]
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d)
    subprocess.check_call(['tar', '-xzf', os.path.join(dd, tgz), '-C', d, '--strip-components=1'])
    head = subprocess.check_output(['git', '-C', src, 'log', '-1', '--format=%H %cI %s'], text=True).strip()
    if patch:
        with open(patch, 'rb') as f:
            head += '\n  + patch %s (sha256 %s)' % (os.path.basename(patch), hashlib.sha256(f.read()).hexdigest()[:12])
    with open(os.path.join(d, 'kcompact-commit.txt'), 'w') as f:
        f.write(head + '\n')
    log('built ' + head)


def named_dist(name):
    return os.path.join(HOME, os.path.basename(name))


def cmd_patched(args):
    if not os.path.isdir(os.path.join(HOME, 'dist')):
        die('run "kcompact.py setup" first')
    build(os.path.join(HOME, 'kafka-src-patched'), named_dist(args.to), os.path.abspath(args.patch))


def cmd_setup(args):
    os.makedirs(TOOLS, exist_ok=True)
    if java_major() < 17:
        die('need a JDK 17 or newer on PATH or in JAVA_HOME (found %d)' % java_major())
    d = dist()
    if os.environ.get('KAFKA_DIST'):
        if not os.path.isdir(os.path.join(d, 'libs')):
            die('KAFKA_DIST=%s is not a Kafka distribution' % d)
        log('using the Kafka distribution ' + d)
    elif os.path.exists(os.path.join(d, 'kcompact-commit.txt')) and not args.rebuild:
        log('Kafka is already built: %s (setup --rebuild builds it again)' % read(os.path.join(d, 'kcompact-commit.txt')).strip())
    else:
        build(os.path.join(HOME, 'kafka-src'), d, None)
    arch = {'x86_64': 'linux-x64', 'aarch64': 'linux-arm64'}.get(platform.machine())
    if not arch:
        die('no async-profiler build for ' + platform.machine())
    jar, lib, conv = (os.path.join(TOOLS, n) for n in ('async-profiler.jar', 'libasyncProfiler.so', 'jfr-converter.jar'))
    if not os.path.exists(jar):
        log('downloading async-profiler %s from Maven Central' % AP_VERSION)
        download('tools/profiler/async-profiler/%s/async-profiler-%s-%s.jar' % (AP_VERSION, AP_VERSION, arch), jar)
    if not os.path.exists(lib):
        with zipfile.ZipFile(jar) as z, z.open(arch + '/libasyncProfiler.so') as s, open(lib, 'wb') as o:
            shutil.copyfileobj(s, o)
        os.chmod(lib, 0o755)
    if not os.path.exists(conv):
        download('tools/profiler/jfr-converter/%s/jfr-converter-%s.jar' % (AP_VERSION, AP_VERSION), conv)
    compile_harness()
    log('setup done')


# ---------------------------------------------------------------- cases

def parse_cases(path):
    cases = collections.OrderedDict()
    for line in read(path).splitlines():
        line = line.split('#')[0].split()
        if line:
            cases[line[0]] = dict([('kind', line[1])] + [kv.split('=', 1) for kv in line[2:]])
    return cases


def resolve(case, scale):
    c = dict(kind='direct', size='256', mb='512', dup='0.5', comp='none', parts='1', buf='128', clean='0', batch='16384', seg='256', topics='6')
    c.update(case)
    parts = int(c['parts'])
    mb = float(c['mb']) * scale
    if parts > 1:
        parts = max(2, int(round(parts * scale)))
    c.update(parts=parts, records=max(100, int(mb * MB / int(c['size']) / parts)))
    return c


def owned(d):
    return os.path.exists(os.path.join(d, MARKER))


def fresh_data():
    if os.path.exists(DATA):
        if os.listdir(DATA) and not owned(DATA):
            die('%s is not empty and was not made by this script; set KCOMPACT_DATA to another directory' % DATA)
        drop_data()
    os.makedirs(DATA, exist_ok=True)
    open(os.path.join(DATA, MARKER), 'w').close()


def drop_data():
    """Remove our data directory. The marker goes last, so an interrupted removal can be finished later."""
    if not owned(DATA):
        return
    for n in os.listdir(DATA):
        p = os.path.join(DATA, n)
        if n != MARKER:
            shutil.rmtree(p, ignore_errors=True) if os.path.isdir(p) else os.remove(p)
    os.remove(os.path.join(DATA, MARKER))
    os.rmdir(DATA)


def spawn(cmd, out, env=None):
    global CHILD
    with open(out, 'ab') as f:
        CHILD = subprocess.Popen(['taskset', '-c', cpu_list()] + cmd, stdout=f, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                                 env=clean_env(env), start_new_session=True)
    return CHILD


def kill_child():
    if CHILD and CHILD.poll() is None:
        try:
            os.killpg(CHILD.pid, signal.SIGKILL)       # its own session, so this reaches only what we started
        except OSError:
            pass
        CHILD.wait()


def tail(path, n=25):
    return '\n'.join(read(path).splitlines()[-n:])


def run_direct(name, c, d, args, disk):
    heap = '%dg' % max(2, min(6, int(mem_gb() // 6)))
    out = os.path.join(d, 'harness.log')
    jfr = os.path.join(d, 'profile.jfr')
    q = args.quick
    kv = dict(real=c.get('real', '0'), size=c['size'], records=c['records'], dup=c['dup'], clean=c['clean'], comp=c['comp'], parts=c['parts'], buf=c['buf'], batch=c['batch'],
              seg=c['seg'], dir=os.path.join(DATA, 'direct'), warm=1 if q else 2, warmsec=2 if q else 12, iters=2 if q else args.iters,
              profsec=2 if q else 12, **({} if args.no_profile else {'jfr': jfr}), event=os.environ.get('KCOMPACT_CPU_EVENT', 'cpu'), interval='1ms',
              aplib=os.path.join(TOOLS, 'libasyncProfiler.so'), out=os.path.join(d, 'result.json'))
    if disk:
        kv['evict'] = os.path.abspath(__file__)
    cmd = [java_bin(), '-Xms' + heap, '-Xmx' + heap] + JVM + ['-XX:+UnlockDiagnosticVMOptions', '-XX:+DebugNonSafepoints']
    cmd += os.environ.get('KCOMPACT_JVM_OPTS', '').split()
    if java_major() >= 22:
        cmd.append('--enable-native-access=ALL-UNNAMED')
    cmd += ['-Dlog4j2.configurationFile=' + os.path.join(HERE, 'log4j2-harness.yaml'), '-Dkc.logs=' + d, '-Djava.io.tmpdir=' + d,
            '-cp', classpath(), 'org.apache.kafka.storage.internals.log.CompactionBench'] + ['%s=%s' % x for x in kv.items()]
    p = spawn(cmd, out)
    shown = 0
    while True:
        done = p.poll() is not None
        lines = [x for x in read(out).splitlines() if re.match(r'(generated|warmup|measure|profile|verified)', x)]
        for x in lines[shown:]:
            log('  ' + x)
        shown = len(lines)
        if done:
            break
        time.sleep(0.5)
    if p.returncode != 0:
        raise RuntimeError('the harness failed:\n' + tail(out))
    for kind, flags in () if args.no_profile else (('cpu', ['--cpu']), ('alloc', ['--alloc', '--total'])):
        base = [java_bin(), '-Xmx1g', '-jar', os.path.join(TOOLS, 'jfr-converter.jar')] + flags + ['--norm']
        subprocess.run(base + ['--threads', '-o', 'collapsed', jfr, os.path.join(d, kind + '.collapsed')], capture_output=True, env=clean_env())
        subprocess.run(base + ['-o', 'html', '--title', '%s %s' % (name, kind), jfr, os.path.join(d, kind + '.html')],
                       capture_output=True, env=clean_env())


STATS_RE = re.compile(r'cleaned log (\S+) \(dirty section = \[(\d+), (\d+)\]\)\s+([\d,.]+) MB of log processed in ([\d,.]+) seconds \(([\d,.]+) MB/sec\)'
                      r'\.\s+Indexed ([\d,.]+) MB in ([\d,.]+) seconds \(([\d,.]+) Mb/sec, ([\d.]+)% of total time\)'
                      r'.*?End size: ([\d,.]+) MB \(([\d,]+) messages\)', re.S)


def run_broker(name, c, d, args):
    k = dist()
    topics = int(c['topics'])
    logs = os.path.join(d, 'logs')
    os.makedirs(logs, exist_ok=True)
    props = os.path.join(d, 'server.properties')
    with open(props, 'w') as f:
        f.write('\n'.join(['process.roles=broker,controller', 'node.id=1',
                           'listeners=PLAINTEXT://localhost:%d,CONTROLLER://localhost:%d' % (PORT, PORT + 1),
                           'advertised.listeners=PLAINTEXT://localhost:%d' % PORT, 'controller.listener.names=CONTROLLER',
                           'listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT',
                           'controller.quorum.bootstrap.servers=localhost:%d' % (PORT + 1), 'log.dirs=' + os.path.join(DATA, 'broker'),
                           'offsets.topic.replication.factor=1', 'log.cleaner.dedupe.buffer.size=%d' % (int(c['buf']) << 20),
                           'log.cleaner.backoff.ms=1000', 'log.initial.task.delay.ms=1000']) + '\n')
    env = {'KAFKA_HEAP_OPTS': ('-Xms2g -Xmx2g ' + os.environ.get('KCOMPACT_JVM_OPTS', '')).strip(), 'LOG_DIR': logs}
    r = subprocess.run([k + '/bin/kafka-storage.sh', 'format', '--standalone', '-t', 'S2NvbXBhY3QtYmVuY2gtMQ', '-c', props],
                       capture_output=True, text=True, env=clean_env({'LOG_DIR': logs}))
    if r.returncode != 0:
        raise RuntimeError('formatting the broker storage failed: ' + (r.stdout + r.stderr)[-1500:])
    p = spawn([k + '/bin/kafka-server-start.sh', props], os.path.join(d, 'broker.out'), env)
    t0 = time.time()
    while True:
        try:
            socket.create_connection(('localhost', PORT), 1).close()
            break
        except OSError:
            if p.poll() is not None or time.time() - t0 > 90:
                raise RuntimeError('the broker did not start:\n' + tail(os.path.join(d, 'broker.out')))
            time.sleep(0.5)

    def client(action, timeout=1800):
        cmd = [java_bin(), '-Xmx2g', '-Dlog4j2.configurationFile=' + os.path.join(HERE, 'log4j2-harness.yaml'), '-Dkc.logs=' + d,
               '-cp', classpath(), 'BrokerCheck', action, 'localhost:%d' % PORT, topics, c['size'], c['records'], c['dup'], c['comp'], c['batch'],
               int(c['seg']) << 20]
        r = subprocess.run([str(x) for x in cmd], capture_output=True, text=True, env=clean_env(), timeout=timeout)
        if r.returncode != 0:
            raise RuntimeError('%s failed: %s' % (action, (r.stdout + r.stderr)[-2000:]))
        for x in r.stdout.splitlines():
            if x.startswith(('loaded', 'verified')):
                log('  ' + x)

    client('load')
    clog = os.path.join(logs, 'log-cleaner.log')
    if 'cleaned log kc' in read(clog):
        raise RuntimeError('the cleaner started before the data was complete')
    client('compact')
    t0 = time.time()
    while True:
        rows = [m for m in STATS_RE.findall(read(clog)) if m[0].startswith('kc')]
        if len({m[0] for m in rows}) >= topics:
            break
        if p.poll() is not None or time.time() - t0 > 1200:
            raise RuntimeError('the broker did not finish compaction, see ' + clog)
        time.sleep(0.5)
    client('verify')
    kill_child()
    num = lambda s: float(s.replace(',', ''))
    out = [dict(log=m[0], mb=num(m[3]), secs=num(m[4]), mbs=num(m[5]), map_pct=num(m[9]), left=int(num(m[11]))) for m in rows]
    for i, x in enumerate(out):
        log('  %s: %.1f MB in %.1f s, %.1f MB/s%s' % (x['log'], x['mb'], x['secs'], x['mbs'], ' (warm-up)' if i < topics // 2 else ''))
    with open(os.path.join(d, 'result.json'), 'w') as f:
        json.dump(dict(broker=out, warm=topics // 2), f)


# ---------------------------------------------------------------- run

def running_pid():
    try:
        pid = int(read(PIDFILE).split()[0])
    except (ValueError, IndexError):
        return None
    return pid if 'kcompact.py' in read('/proc/%d/cmdline' % pid) else None


def background(args):
    argv = [sys.executable, os.path.abspath(__file__)] + [a for a in sys.argv[1:] if a != '--bg']
    if '--name' not in ' '.join(argv):
        argv += ['--name', args.name]
    with open(RUNLOG, 'wb') as f:
        p = subprocess.Popen(argv, stdout=f, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, start_new_session=True)
    print('started in the background (pid %d). Follow it with: tail -f %s' % (p.pid, RUNLOG))
    return 0


def cmd_run(args):
    if not os.path.isdir(CLASSES) or not os.path.exists(os.path.join(TOOLS, 'jfr-converter.jar')):
        die('run "kcompact.py setup" first')
    if running_pid() and running_pid() != os.getpid():
        die('a run is still going (pid %d); see %s or use "kcompact.py stop"' % (running_pid(), RUNLOG))
    cases = parse_cases(args.cases)
    names = args.case or list(cases)
    for n in names:
        if n not in cases:
            die('unknown case %s. Known: %s' % (n, ' '.join(cases)))
    args.name = args.name or time.strftime('%m%d-%H%M%S')
    if args.bg:
        return background(args)
    rundir = os.path.join(RESULTS, args.name)
    os.makedirs(rundir, exist_ok=True)
    with open(PIDFILE, 'w') as f:
        f.write('%d\n' % os.getpid())

    def bye(sig, frame):
        raise KeyboardInterrupt
    for s in (signal.SIGTERM, signal.SIGHUP):
        signal.signal(s, bye)
    tmpfs = fs_type(DATA) == 'tmpfs'
    with open(os.path.join(rundir, 'run.json'), 'w') as f:
        json.dump(dict(started=time.strftime('%Y-%m-%d %H:%M:%S %z'), args=sys.argv[1:], quick=args.quick, scale=args.scale, data=DATA,
                       fs=fs_type(DATA), cpus=cpu_list(), machine=machine_info()), f, indent=1)
    busy = kafka_processes()
    if os.getloadavg()[0] >= 1.5 or busy:
        log('WARNING: load average %.1f, other Kafka related processes: %s. The report will show it.' % (os.getloadavg()[0], len(busy)))
    log('run %s: %d case(s), data in %s (%s)' % (args.name, len(names), DATA, fs_type(DATA)))
    failed, stopped = 0, False
    try:
        for i, n in enumerate(names):
            d = os.path.join(rundir, n)
            if args.skip_done and os.path.exists(os.path.join(d, 'result.json')):
                log('[%d/%d] %s: already done' % (i + 1, len(names), n))
                continue
            shutil.rmtree(d, ignore_errors=True)
            os.makedirs(d)
            c = resolve(cases[n], args.scale)
            log('[%d/%d] %s: %s' % (i + 1, len(names), n, describe(c)))
            fresh_data()
            meta = dict(case=c, load_before=os.getloadavg()[0], others=len(kafka_processes()))
            s0 = cpu_steal()
            t0 = time.time()
            try:
                if c['kind'] == 'broker':
                    run_broker(n, c, d, args)
                else:
                    run_direct(n, c, d, args, not tmpfs)
            except (RuntimeError, OSError, subprocess.SubprocessError) as e:
                failed += 1
                meta['error'] = str(e)[-3000:]
                log('  FAILED: ' + str(e)[-1500:])
            finally:
                kill_child()
                drop_data()
            s1 = cpu_steal()
            meta.update(seconds=time.time() - t0, load_after=os.getloadavg()[0], steal=(s1[1] - s0[1]) / max(1.0, s1[0] - s0[0]))
            with open(os.path.join(d, 'meta.json'), 'w') as f:
                json.dump(meta, f, indent=1)
    except KeyboardInterrupt:
        for sig in (signal.SIGTERM, signal.SIGHUP, signal.SIGINT):
            signal.signal(sig, signal.SIG_IGN)
        log('interrupted, cleaning up')
        kill_child()
        drop_data()
        stopped = True
    finally:
        try:
            os.remove(PIDFILE)
        except OSError:
            pass
    path = build_report(rundir)
    log('report: ' + path)
    return 130 if stopped else 1 if failed else 0


def cmd_compare(args):
    dists = [('before', named_dist(args.before)), ('after', named_dist(args.after))]
    for _, d in dists:
        if not os.path.isdir(os.path.join(d, 'libs')):
            die('%s is missing; run "kcompact.py setup" and "kcompact.py patched FILE" first' % d)
    if running_pid():
        die('a run is still going (pid %d)' % running_pid())
    cases = args.case or ['parts-1', 'parts-1000', 'parts-1000-buf8', 'base', 'size-100', 'dup-0', 'steady']
    bad = [n for n in cases if n not in parse_cases(args.cases)]
    if bad:
        die('unknown case %s' % ' '.join(bad))
    args.name = args.name or time.strftime('cmp-%m%d-%H%M%S')
    if args.bg:
        return background(args)
    top = os.path.join(RESULTS, args.name)
    os.makedirs(top, exist_ok=True)
    rc = 0
    for i in range(args.rounds):
        for tag, d in dists if i % 2 == 0 else dists[::-1]:      # before after, after before, ...: drift hits both the same
            log('round %d of %d, %s' % (i + 1, args.rounds, tag))
            argv = [sys.executable, os.path.abspath(__file__), 'run'] + cases + ['--cases', args.cases, '--scale', str(args.scale), '--iters', str(args.iters),
                    '--no-profile', '--skip-done', '--name', '%s/r%d-%s' % (args.name, i + 1, tag)] + (['--quick'] if args.quick else [])
            r = subprocess.run(argv, env=dict(os.environ, KAFKA_DIST=d))
            rc = rc or r.returncode
            if r.returncode < 0 or r.returncode == 130:
                die('stopped')
    compare_report(top, cases, dists)
    return rc


def compare_report(top, cases, dists):
    run = json.loads(read(os.path.join(top, 'r1-before', 'run.json')))
    L = ['kcompact compare: %s, started %s, data %s (%s), cpus %s' % (os.path.basename(top), run['started'], run['data'], run['fs'], run['cpus'])]
    L += ['%-6s %s' % (t, read(os.path.join(d, 'kcompact-commit.txt')).strip()) for t, d in dists] + ['', 'MACHINE'] + run['machine'] + ['']
    if run.get('quick') or run.get('scale', 1) != 1:
        L += ['*** quick or scaled down run: do not read the numbers. ***', '']
    L += ['Median wall time of one iteration over all rounds, both sides alternating. range: fastest to slowest iteration.',
          'A change smaller than the ranges overlap means nothing. Every case was checked: the last record of every key is left, byte for byte.', '']
    rows, ph, bad = [], [], []
    for n in cases:
        S = {}
        for t, _ in dists:
            its, names, k = [], [], 1
            for r in sorted(os.listdir(top)):
                d = os.path.join(top, r, n)
                if not r.endswith('-' + t) or not os.path.exists(os.path.join(d, 'meta.json')):
                    continue
                m = json.loads(read(os.path.join(d, 'meta.json')))
                if m.get('error'):
                    bad.append('%s %s: %s' % (r, n, m['error'].strip()[-600:]))
                    continue
                res = json.loads(read(os.path.join(d, 'result.json')))
                if 'broker' in res:
                    its += [dict(wall=x['secs'] * 1e9) for x in res['broker'][res['warm']:]]
                    continue
                names, k = res['phases'], res['iterations'][0]['cleans']
                its += [x for x in res['iterations'] if x['kind'] == 'measure']
            if its:
                S[t] = (its, names, k)
        if len(S) < 2:
            continue
        w = {t: sorted(x['wall'] / 1e9 for x in S[t][0]) for t in S}
        mb, ma = med(w['before']), med(w['after'])
        rows.append([n, '%.3f' % mb, '%.3f' % ma, '%.2fx' % (mb / ma), '%+.0f%%' % (100 * (ma / mb - 1)), '%.3f to %.3f' % (w['before'][0], w['before'][-1]),
                     '%.3f to %.3f' % (w['after'][0], w['after'][-1]), len(w['before']) + len(w['after'])])
        for t in ('before', 'after'):
            its, names, k = S[t]
            if names:
                p = {x: 1000 * med([y['p_wall'][i] for y in its]) / 1e9 / k for i, x in enumerate(names)}
                ph.append([n, t, k] + ['%.3f' % p[x] for x in ('clear', 'map', 'clean')] + ['%.3f' % (p['select'] + p['plan'] + p['finish'])])
    L += table(rows, ['case', 'before s', 'after s', 'speedup', 'time', 'before range', 'after range', 'iterations']) + ['', 'Per clean of one partition, ms:']
    L += table(ph, ['case', '', 'cleans', 'zero-fill', 'map', 'clean', 'pick+checkpoint'])
    if bad:
        L += ['', 'FAILED'] + ['  ' + b for b in bad]
    path = os.path.join(top, 'kcompact-compare.txt')
    with open(path, 'w') as f:
        f.write('\n'.join(L) + '\n')
    print('\n'.join(L))
    log('report: ' + path)


def cmd_stop(args):
    pid = running_pid()
    if not pid:
        print('nothing is running')
        return 0
    os.kill(pid, signal.SIGTERM)                       # the run stops its own child and removes its own data
    for _ in range(120):
        if not os.path.exists('/proc/%d' % pid):
            print('stopped')
            return 0
        time.sleep(0.5)
    print('pid %d is still there, look at %s' % (pid, RUNLOG))
    return 1


def cmd_evict(args):
    """Internal: flush the files and drop them from the page cache, so the next read comes from the disk. Needs no root."""
    for base, _, files in os.walk(args.dir):
        for n in files:
            fd = os.open(os.path.join(base, n), os.O_RDONLY)
            try:
                os.fsync(fd)
                os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
            finally:
                os.close(fd)


# ---------------------------------------------------------------- report

def describe(c):
    s = '%s records x %s bytes' % ('{:,}'.format(c['records'] * c['parts']), c['size'])
    s += ', %s' % c['comp']
    s += ', %.0f%% already clean' % (100 * float(c['clean'])) if float(c['clean']) else ', %.0f%% removable' % (100 * float(c['dup']))
    s += ', %d partition%s' % (c['parts'], '' if c['parts'] == 1 else 's')
    if c['buf'] != '128':
        s += ', dedupe buffer %s MB' % c['buf']
    if c['kind'] == 'broker':
        s += ', %s topics, real broker' % c['topics']
    return s


# leaf-most matching frame wins
CATEGORIES = [(n, re.compile(r)) for n, r in [
    ('map clear', r'(TimedMap\.clear|SkimpyOffsetMap\.clear)'),
    ('MD5', r'(MD5|md5_|MessageDigest|DigestBase|SkimpyOffsetMap\.hashInto)'),
    ('map lookup (random memory access)', r'SkimpyOffsetMap'),
    ('decompress', r'(DStream|ZstdInput|ZstdBufferDecompress|decompress|LZ4SafeDecompressor|Lz4BlockInputStream|SnappyInput|rawUncompress|GZIPInput|Inflater|inflate|ChunkedBytesStream)'),
    ('compress', r'(CStream|ZstdOutput|Lz4BlockOutputStream|LZ4.*Compressor|LZ4_compress|SnappyOutput|rawCompress|GZIPOutput|Deflater|deflate|Compression\.wrapForOutput)'),
    ('CRC32C', r'(Crc32C|CRC32C|crc32c)'),
    ('file read', r'(FileRecords\.readInto|Utils\.readFully|FileChannelImpl\.read|IOUtil\.read)'),
    ('file write', r'(FileRecords\.append|MemoryRecords\.writeFullyTo|FileChannelImpl\.write|IOUtil\.write)'),
    ('fsync / flush', r'(LogSegment\.flush|FileChannelImpl\.force|MappedByteBuffer\.force|force0)'),
    ('create, swap, rename segments and indexes', r'(createNewCleanedSegment|replaceSegments|OffsetIndex|TimeIndex|AbstractIndex|onBecomeInactiveSegment|TransactionIndex|LogSegment\.open)'),
    ('record write', r'(MemoryRecordsBuilder|DefaultRecord\.writeTo|MemoryRecords\.buildRetainedRecordsInto|DefaultRecordBatch\.(writeHeader|writeTo))'),
    ('record read', r'(DefaultRecord\.|DefaultRecordBatch|ByteUtils|RecordIterator|streamingIterator|ByteBufferLogInputStream|AbstractRecords|RecordBatchIterator)'),
    ('pick partition, checkpoint', r'(LogCleanerManager|OffsetCheckpointFile|CheckpointFile|deleteOldSegments)'),
    ('cleaner logic (rest)', r'(Cleaner|MemoryRecords|LogSegment|UnifiedLog)'),
]]


def frame(f):
    f = re.sub(r'_\[[a-zA-Z0-9]\]$', '', f).replace('/', '.')
    return re.sub(r'\$\$Lambda[.$]*(0x[0-9a-f]+)?', '$Lambda', f)


def category(frames):
    # Arrays.fill() is inlined into its callers, and some JVMs book the loop under the outermost one
    if frames and re.search(r'\.(buildOffsetMap|clear)$', frames[-1]):
        return 'map clear'
    for f in reversed(frames):
        for name, rx in CATEGORIES:
            if rx.search(f):
                return name
    return 'other'


def load_stacks(d, kind):
    """Stacks of the cleaner thread only: [(frames, value)], and the total of all other threads."""
    agg, other = collections.Counter(), 0
    for line in read(os.path.join(d, kind + '.collapsed')).splitlines():
        stack, _, v = line.rpartition(' ')
        if not v.isdigit():
            continue
        if stack.startswith('[cleaner'):
            agg[stack.split('];', 1)[-1] if '];' in stack else stack.split(';', 1)[-1]] += int(v)
        else:
            other += int(v)
    return [([frame(f) for f in s.split(';')], v) for s, v in agg.items()], other


def phase_of(frames):
    text = ';'.join(frames)
    if category(frames) == 'map clear':
        return 'clear'
    if '.clear;' in text + ';' and 'SkimpyOffsetMap.clear' in text:
        return 'clear'
    if 'buildOffsetMap' in text:
        return 'map'
    if 'cleanSegments' in text:
        return 'clean'
    return 'other'


def med(xs):
    return statistics.median(xs) if xs else 0


def summarize(d):
    """Everything the tables need from one direct case."""
    r = json.loads(read(os.path.join(d, 'result.json')))
    m = json.loads(read(os.path.join(d, 'meta.json')))
    it = [x for x in r['iterations'] if x['kind'] == 'measure']
    x0 = it[0]
    walls = [x['wall'] / 1e9 for x in it]
    ph = {n: med([x['p_wall'][i] for x in it]) / 1e9 for i, n in enumerate(r['phases'])}
    cpu = {n: med([x['p_cpu'][i] for x in it]) / 1e9 for i, n in enumerate(r['phases'])}
    s = dict(r=r, meta=m, it=it, wall=med(walls), spread=(max(walls) - min(walls)) / med(walls), ph=ph, pcpu=cpu,
             cpu=med([x['cpu'] for x in it]) / 1e9, mb=r['log_bytes'] / MB, records=r['records'], x=x0,
             alloc=med([x['alloc'] for x in it]), gc_ms=med([x['gc_ms'] for x in it]), gc=med([x['gc_count'] for x in it]))
    s['mbs'] = s['mb'] / s['wall']
    s['rps'] = s['records'] / s['wall']
    s['map_ns'] = ph['map'] * 1e9 / max(1, x0['map_records'])
    s['clean_ns'] = ph['clean'] * 1e9 / max(1, x0['read_records'])
    stacks, other = load_stacks(d, 'cpu')
    tot = sum(v for _, v in stacks)
    cats, cp = collections.Counter(), collections.defaultdict(collections.Counter)
    for fr, v in stacks:
        c = category(fr)
        cats[c] += v
        cp[c][phase_of(fr)] += v
    s.update(stacks=stacks, samples=tot, other=other, cats=cats, cp=cp)
    return s


def share(s, *names):
    return 100.0 * sum(s['cats'][n] for n in names) / s['samples'] if s['samples'] else 0


def table(rows, head):
    w = [max(len(str(r[i])) for r in [head] + rows) for i in range(len(head))]
    fmt = lambda r: '  ' + '  '.join(str(v).ljust(w[i]) if i == 0 else str(v).rjust(w[i]) for i, v in enumerate(r)).rstrip()
    return [fmt(head), '  ' + '-' * (sum(w) + 2 * (len(w) - 1))] + [fmt(r) for r in rows]


def build_report(rundir):
    run = json.loads(read(os.path.join(rundir, 'run.json')) or '{}')
    L = ['kcompact report: Kafka log cleaner', 'run %s, started %s, data dir %s (%s), measured JVM on cpus %s' % (
        os.path.basename(rundir), run.get('started'), run.get('data'), run.get('fs'), run.get('cpus')), 'command: ' + ' '.join(run.get('args', []))]
    if run.get('quick') or run.get('scale', 1) != 1:
        L.append('*** quick or scaled down run: it only shows that the script works. Do not read the numbers. ***')
    L += ['', 'MACHINE'] + run.get('machine', []) + ['']
    order = list(parse_cases(os.path.join(HERE, 'cases.conf')))
    names = sorted((n for n in os.listdir(rundir) if os.path.exists(os.path.join(rundir, n, 'meta.json'))),
                   key=lambda n: (order.index(n) if n in order else 999, n))
    S, broker, errors = collections.OrderedDict(), None, []
    for n in names:
        meta = json.loads(read(os.path.join(rundir, n, 'meta.json')))
        if meta.get('error'):
            errors.append((n, meta['error']))
        elif meta['case']['kind'] == 'broker':
            broker = (n, meta, json.loads(read(os.path.join(rundir, n, 'result.json'))))
        else:
            S[n] = summarize(os.path.join(rundir, n))
    if errors:
        L += ['FAILED CASES'] + ['  %s: %s' % (n, e.strip().replace('\n', '\n    ')) for n, e in errors] + ['']
    L += ['HOW TO READ', '  MB/s and records/s: size of the whole log (before cleaning) / wall time of the cleaner thread. 1 MB = 1048576 bytes, compressed size.',
          '  A log that needs several passes is counted once, so extra passes make it slower. Median of the measured iterations, no profiler attached.',
          '  spread: (slowest - fastest) / median. A difference between two cases that is not clearly larger than this means nothing.',
          '  clear: zero-filling the offset map. map: reading the dirty part and filling the map. clean: reading everything and copying what survives.',
          '  other: choosing the partition, grouping segments, writing the checkpoint.',
          '  map ns/rec, clean ns/rec: wall time of that phase per record it read.',
          '  Every direct case was checked: exactly the last record of every key was left, byte for byte.', '']
    if S:
        rows = []
        for n, s in S.items():
            p, w = s['ph'], s['wall']
            rows.append([n, '%.1f' % s['mbs'], '%.2fM' % (s['rps'] / 1e6), '%.2f' % w, '%.0f%%' % (100 * s['spread']), '%.0f%%' % (100 * p['clear'] / w),
                         '%.0f%%' % (100 * p['map'] / w), '%.0f%%' % (100 * p['clean'] / w), '%.0f%%' % (100 * (p['select'] + p['plan'] + p['finish']) / w),
                         '%.0f' % s['map_ns'], '%.0f' % s['clean_ns'], '%.0f' % (s['alloc'] / s['records']), '%.0f%%' % (100 * s['cpu'] / w)])
        L += ['SUMMARY'] + table(rows, ['case', 'MB/s', 'rec/s', 'wall s', 'spread', 'clear', 'map', 'clean', 'other', 'map ns/rec', 'clean ns/rec',
                                       'alloc B/rec', 'on cpu']) + ['']
        rows = [[n] + ['%.0f%%' % share(s, c) for c in ('MD5', 'map lookup (random memory access)', 'map clear', 'decompress', 'compress', 'CRC32C')]
                + ['%.0f%%' % share(s, 'record read'), '%.0f%%' % share(s, 'record write'), '%.0f%%' % share(s, 'file read', 'file write', 'fsync / flush'),
                   '%.0f%%' % share(s, 'create, swap, rename segments and indexes', 'pick partition, checkpoint'),
                   '%.0f%%' % share(s, 'cleaner logic (rest)', 'other')] for n, s in S.items()]
        L += ['WHERE THE CPU TIME OF THE CLEANER THREAD GOES (profile iterations)'] + table(
            rows, ['case', 'MD5', 'map lookup', 'map clear', 'decompr', 'compress', 'CRC32C', 'rec read', 'rec write', 'file io', 'seg/ckpt', 'rest']) + ['']
        L += questions(S)
    if broker:
        n, meta, b = broker
        rows = [[x['log'], 'warm-up' if i < b['warm'] else 'measured', '%.1f' % x['mb'], '%.1f' % x['secs'], '%.1f' % x['mbs'], '%.0f%%' % x['map_pct'],
                 '{:,}'.format(x['left'])] for i, x in enumerate(b['broker'])]
        L += ['CROSS-CHECK WITH A REAL BROKER (%s: %s)' % (n, describe(meta['case'])), '  From the broker\'s own log-cleaner.log. MB/s is computed the same way.'
              ] + table(rows, ['log', '', 'MB', 'seconds', 'MB/s', 'map phase', 'records left'])
        bm = med([x['mbs'] for x in b['broker'][b['warm']:]])
        if 'base' in S:
            L.append('  broker %.1f MB/s, direct harness (base) %.1f MB/s: the harness is %+.0f%% against the broker.' % (
                bm, S['base']['mbs'], 100 * (S['base']['mbs'] / bm - 1)))
        L += ['  Checked with a consumer: exactly the last record of every key was left.', '']
    for n, s in S.items():
        L += detail(n, s, os.path.join(rundir, n))
    path = os.path.join(rundir, 'kcompact-report.txt')
    with open(path, 'w') as f:
        f.write('\n'.join(L) + '\n')
    return path


def questions(S):
    L = ['THE FOUR QUESTIONS']
    g = S.get
    rows = []
    for n in ('size-100', 'base', 'size-1k', 'size-10k'):
        if g(n):
            s = S[n]
            md5 = s['cp']['MD5']
            t = max(1, s['samples'])
            rows.append([n, s['meta']['case']['size'], '%.1f' % s['mbs'], '%.0f%%' % share(s, 'MD5'), '%.0f%%' % (100.0 * md5['map'] / t), '%.0f%%' % (100.0 * md5['clean'] / t),
                         '%.0f' % (share(s, 'MD5') / 100 * s['cpu'] * 1e9 / (s['x']['map_records'] + s['x']['read_records'])),
                         '%.0f%%' % share(s, 'map lookup (random memory access)')])
    if rows:
        L += ['1. MD5: how much of the CPU time, and in which phase?'] + table(
            rows, ['case', 'bytes/rec', 'MB/s', 'MD5 total', 'in map', 'in clean', 'est. ns per hash', 'map lookup']) + ['']
    rows = []
    for n in ('base', 'dup-0', 'lz4', 'lz4-keep', 'snappy', 'zstd', 'zstd-keep', 'gzip'):
        if g(n):
            s = S[n]
            rows.append([n, s['meta']['case']['comp'], '%.2f' % (s['r']['raw_bytes'] / s['r']['log_bytes']), '%.1f' % s['mbs'], '%.2fM' % (s['rps'] / 1e6),
                         '%.0f' % s['map_ns'], '%.0f' % s['clean_ns'], '%.0f%%' % share(s, 'decompress'), '%.0f%%' % share(s, 'compress')])
    if rows:
        L += ['2. Decompress and recompress: compare records/s, not MB/s (MB is the compressed size). *-keep removes nothing, so nothing is recompressed.'
              ] + table(rows, ['case', 'codec', 'ratio', 'MB/s', 'rec/s', 'map ns/rec', 'clean ns/rec', 'decompress', 'compress']) + ['']
    rows = []
    for n in ('parts-1', 'parts-1000', 'parts-1000-buf8'):
        if g(n):
            s, p = S[n], S[n]['ph']
            k = max(1, s['x']['cleans'])
            rows.append([n, k, s['x']['clears'], '%.2f' % s['wall']] + ['%.2f' % (1000 * p[x] / k) for x in ('clear', 'map', 'clean')]
                        + ['%.2f' % (1000 * (p['select'] + p['plan'] + p['finish']) / k), '%.0f%%' % (100 * p['clear'] / s['wall'])])
    if rows:
        L += ['3. Many small partitions: what does each clean cost, in ms?'] + table(
            rows, ['case', 'cleans', 'zero-fills', 'wall s', 'clear', 'map', 'clean', 'pick+checkpoint', 'clear share']) + ['']
    rows = []
    for n in ('keys-12m', 'keys-12m-bigbuf'):
        if g(n):
            s, x = S[n], S[n]['x']
            rows.append([n, '{:,}'.format(s['r']['keys']), '{:,}'.format(int(s['r']['slots'] * 0.9)), x['cleans'], '%.2f' % s['wall'],
                         '%.2fx' % (x['read_bytes'] / s['r']['log_bytes']), '%.2fx' % (x['written_bytes'] / s['r']['log_bytes']),
                         '%.0f%%' % (100 * x['utilization']), '%.1f' % s['mbs'], '%.0f' % s['map_ns'], '%.0f' % s['clean_ns']])
    if rows:
        L += ['4. More keys than the buffer holds: how many passes, and how much is read and written again?'] + table(
            rows, ['case', 'keys', 'fit per pass', 'passes', 'wall s', 'read in clean', 'written', 'max map use', 'MB/s', 'map ns/rec', 'clean ns/rec']) + ['']
    return L if len(L) > 1 else []


def detail(n, s, d):
    m, x, t = s['meta'], s['x'], max(1, s['samples'])
    L = ['=' * 100, 'CASE %s: %s' % (n, describe(m['case']))]
    L.append('  log %.1f MB, %s records, %s keys; %d clean(s) per iteration; read %.1f MB for the map, %.1f MB for cleaning, wrote %.1f MB; map at most %.0f%% full' % (
        s['mb'], '{:,}'.format(s['records']), '{:,}'.format(s['r']['keys']), x['cleans'], x['map_bytes'] / MB, x['read_bytes'] / MB, x['written_bytes'] / MB,
        100 * x['utilization']))
    L.append('  iterations (s): ' + '  '.join('%s %.2f' % (i['kind'], i['wall'] / 1e9) for i in s['r']['iterations']))
    L.append('  phase wall / cpu (s): ' + '  '.join('%s %.3f / %.3f' % (p, s['ph'][p], s['pcpu'][p]) for p in s['r']['phases']))
    L.append('  allocated %.0f MB per iteration (%.0f bytes per record), %d GC(s), %d ms of GC pauses and cycles' % (s['alloc'] / MB, s['alloc'] / s['records'], s['gc'], s['gc_ms']))
    L.append('  load average before / after: %.1f / %.1f   steal: %.1f%%   other Kafka related processes: %d' % (
        m['load_before'], m['load_after'], 100 * m['steal'], m['others']))
    if not s['samples']:
        return L + ['  (no CPU samples)', '']
    L.append('  CPU profile of the cleaner thread, %d samples (other threads, mostly JIT and GC: %d)' % (s['samples'], s['other']))
    rows = [[c, '%.1f%%' % (100.0 * v / t)] + ['%.1f%%' % (100.0 * s['cp'][c][p] / t) for p in ('clear', 'map', 'clean', 'other')] for c, v in s['cats'].most_common()]
    L += ['  ' + r for r in table(rows, ['category', 'total', 'in clear', 'in map', 'in clean', 'in other'])]
    for kind in ('cpu', 'alloc'):
        stacks = s['stacks'] if kind == 'cpu' else load_stacks(d, 'alloc')[0]
        tot = max(1, sum(v for _, v in stacks))
        leaf, incl, callers = collections.Counter(), collections.Counter(), collections.defaultdict(collections.Counter)
        for fr, v in stacks:
            leaf[fr[-1]] += v
            callers[fr[-1]][' <- '.join(reversed(fr[-5:-1]))] += v
            for f in set(fr):
                if 'kafka' in f and 'CompactionBench' not in f:
                    incl[f] += v
        L.append('  %s:' % ('hottest frames (self)' if kind == 'cpu' else 'allocated types'))
        for i, (f, v) in enumerate(leaf.most_common(22 if kind == 'cpu' else 10)):
            L.append('    %5.1f%%  %s' % (100.0 * v / tot, f[:120]))
            if i < 8:
                for ch, cv in callers[f].most_common(2):
                    L.append('             %5.1f%% <- %s' % (100.0 * cv / tot, ch[:260]))
        if kind == 'cpu':
            L.append('  Kafka frames (inclusive):')
            L += ['    %5.1f%%  %s' % (100.0 * v / tot, f[:120]) for f, v in incl.most_common(25)]
    return L + ['']


def latest():
    runs = [os.path.join(RESULTS, r) for r in os.listdir(RESULTS)] if os.path.isdir(RESULTS) else []
    runs = [r for r in runs if os.path.exists(os.path.join(r, 'run.json'))]
    if not runs:
        die('no runs in ' + RESULTS)
    return max(runs, key=lambda r: os.path.getmtime(os.path.join(r, 'run.json')))


def cmd_report(args):
    print(build_report(os.path.join(RESULTS, args.run) if args.run else latest()))


def cmd_drill(args):
    d = os.path.join(os.path.join(RESULTS, args.run) if args.run else latest(), args.case)
    stacks, _ = load_stacks(d, args.kind)
    tot = max(1, sum(v for _, v in stacks))
    hits = [(fr, v) for fr, v in stacks if any(re.search(args.regex, f) for f in fr)]
    print('%s: %.1f%% of the %s samples contain /%s/' % (args.case, 100.0 * sum(v for _, v in hits) / tot, args.kind, args.regex))
    for fr, v in sorted(hits, key=lambda x: -x[1])[:args.top]:
        i = max(j for j, f in enumerate(fr) if re.search(args.regex, f))
        print('%5.1f%%  %s' % (100.0 * v / tot, ' > '.join(fr[max(0, i - 6):])))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest='cmd')
    sub.add_parser('preflight')
    p = sub.add_parser('setup')
    p.add_argument('--rebuild', action='store_true')
    p = sub.add_parser('run')
    p.add_argument('case', nargs='*')
    p.add_argument('--name', help='name of the run directory (default: a timestamp)')
    p.add_argument('--cases', default=os.path.join(HERE, 'cases.conf'))
    p.add_argument('--iters', type=int, default=5, help='measured iterations per case (default 5)')
    p.add_argument('--scale', type=float, default=1.0, help='multiply data size and partition count')
    p.add_argument('--quick', action='store_true', help='few and short iterations: only to check that everything works')
    p.add_argument('--skip-done', action='store_true', help='with --name: keep the cases of that run that finished')
    p.add_argument('--bg', action='store_true', help='run in the background; survives a closed terminal')
    p.add_argument('--no-profile', action='store_true', help='skip the profile iterations; the report then has no CPU tables')
    p = sub.add_parser('patched')
    p.add_argument('patch')
    p.add_argument('--to', default='dist-patched', help='name of the build below KCOMPACT_HOME (default dist-patched)')
    p = sub.add_parser('compare')
    p.add_argument('case', nargs='*')
    p.add_argument('--before', default='dist', help='name of the build below KCOMPACT_HOME (default dist)')
    p.add_argument('--after', default='dist-patched')
    p.add_argument('--rounds', type=int, default=3, help='how often to run the whole set on both sides (default 3)')
    p.add_argument('--name')
    p.add_argument('--cases', default=os.path.join(HERE, 'cases.conf'))
    p.add_argument('--iters', type=int, default=5)
    p.add_argument('--scale', type=float, default=1.0)
    p.add_argument('--quick', action='store_true')
    p.add_argument('--bg', action='store_true')
    p = sub.add_parser('report')
    p.add_argument('run', nargs='?')
    p = sub.add_parser('drill')
    p.add_argument('case')
    p.add_argument('regex')
    p.add_argument('--kind', default='cpu', choices=['cpu', 'alloc'])
    p.add_argument('--run')
    p.add_argument('--top', type=int, default=15)
    sub.add_parser('stop')
    p = sub.add_parser('_evict')
    p.add_argument('dir')
    args = ap.parse_args()
    if not args.cmd:
        ap.print_help()
        return 1
    if args.cmd != 'preflight':
        os.makedirs(HOME, exist_ok=True)
    return {'preflight': cmd_preflight, 'setup': cmd_setup, 'run': cmd_run, 'report': cmd_report, 'drill': cmd_drill, 'stop': cmd_stop,
            'patched': cmd_patched, 'compare': cmd_compare,
            '_evict': cmd_evict}[args.cmd](args) or 0


if __name__ == '__main__':
    sys.exit(main())
