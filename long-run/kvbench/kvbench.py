#!/usr/bin/env python3
"""kvbench: compare Kafka releases and JDK versions with the same workloads on one machine.

  kvbench.py preflight                 show the machine, the CPU split and what every variant resolves to
  kvbench.py setup [EXP ...]           download / build the Kafka distributions, compile the load generator
  kvbench.py check [EXP ...]           start every variant once and push a few seconds of load through it
  kvbench.py run EXP [case ...]        run one experiment from matrix.conf, then write the report
  kvbench.py report [RUN]              rebuild kvbench-report.txt for a run (default: latest)
  kvbench.py stop                      stop a run and anything it left behind

A variant is written RELEASE@JDK[+TAG...], for example 4.4@21 or 4.4@25+coh. Releases, JDKs, tags and
experiments are listed in matrix.conf, workloads in cases.conf. Only python3 (3.8+), taskset and the JDKs are
needed. Everything lives under KVBENCH_HOME (~/kvbench).
"""
import argparse
import base64
import collections
import configparser
import datetime
import glob
import hashlib
import json
import os
import platform
import re
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import threading
import time
import urllib.request
import zipfile

HERE = os.path.dirname(os.path.abspath(__file__))
HOME = os.path.abspath(os.path.expanduser(os.environ.get('KVBENCH_HOME', '~/kvbench')))
DATA = os.path.abspath(os.path.expanduser(os.environ.get('KVBENCH_DATA', os.path.join(HOME, 'data'))))
RESULTS = os.path.join(HOME, 'results')
PIDFILE = os.path.join(HOME, 'run.pid')
RUNLOG = os.path.join(HOME, 'run.log')
APACHE = ['https://downloads.apache.org/kafka', 'https://archive.apache.org/dist/kafka']
CONTROLLER_PORT = 29093
BROKER_PORT = 29092          # broker i listens on BROKER_PORT + 10 * i
JMX_PORT = 29990             # broker i exposes JMX on JMX_PORT + i (localhost only)
CLK = os.sysconf('SC_CLK_TCK')
PROCS = []                   # every child we started, so a crash or Ctrl-C can clean up
ENV_DROP = ('JAVA_TOOL_OPTIONS', '_JAVA_OPTIONS', 'JDK_JAVA_OPTIONS', 'KAFKA_OPTS', 'KAFKA_HEAP_OPTS',
            'KAFKA_JVM_PERFORMANCE_OPTS', 'KAFKA_GC_LOG_OPTS', 'KAFKA_JMX_OPTS', 'JMX_PORT', 'KAFKA_LOG4J_OPTS',
            'CLASSPATH', 'KAFKA_DEBUG', 'LOG_DIR')


def log(msg):
    try:
        print(time.strftime('%H:%M:%S ') + msg, flush=True)
    except OSError:              # the terminal is gone (dropped ssh): keep going so the cleanup still happens
        pass


class Fail(Exception):
    """One measurement could not be done; the run goes on with the next one."""


def die(msg):
    log('ERROR: ' + msg)
    kill_all()
    sys.exit(1)


def now_ms():
    return int(time.time() * 1000)


# ---------------------------------------------------------------- machine

def cpulist(cpus):
    out, cpus = [], sorted(cpus)
    i = 0
    while i < len(cpus):
        j = i
        while j + 1 < len(cpus) and cpus[j + 1] == cpus[j] + 1:
            j += 1
        out.append(str(cpus[i]) if i == j else '%d-%d' % (cpus[i], cpus[j]))
        i = j + 1
    return ','.join(out)


def parse_cpulist(s):
    out = []
    for part in s.split(','):
        if '-' in part:
            a, b = part.split('-')
            out.extend(range(int(a), int(b) + 1))
        elif part.strip():
            out.append(int(part))
    return out


def cpu_layout():
    """Split the CPUs we may use into (server, client). Hyperthreads of one core stay together."""
    allowed = sorted(os.sched_getaffinity(0))
    if os.environ.get('KVBENCH_SERVER_CPUS') and os.environ.get('KVBENCH_CLIENT_CPUS'):
        return parse_cpulist(os.environ['KVBENCH_SERVER_CPUS']), parse_cpulist(os.environ['KVBENCH_CLIENT_CPUS'])
    cores = collections.OrderedDict()
    try:
        out = subprocess.run(['lscpu', '-p=CPU,CORE,SOCKET,NODE'], capture_output=True, text=True).stdout
        rows = []
        for line in out.splitlines():
            if line.startswith('#') or not line.strip():
                continue
            f = line.split(',')
            cpu = int(f[0])
            node = f[3] if len(f) > 3 and f[3] != '' else '0'
            if cpu in allowed:
                rows.append((int(node or 0), int(f[2] or 0), int(f[1] or 0), cpu))
        for node, sock, core, cpu in sorted(rows):
            cores.setdefault((node, sock, core), []).append(cpu)
    except Exception:
        pass
    if not cores:
        cores = collections.OrderedDict(((0, 0, c), [c]) for c in allowed)
    groups = list(cores.values())
    if len(groups) < 2:
        return allowed, allowed
    share = float(os.environ.get('KVBENCH_SERVER_SHARE', '0.5'))
    nb = min(len(groups) - 1, max(1, int(round(len(groups) * share))))
    return sorted(c for g in groups[:nb] for c in g), sorted(c for g in groups[nb:] for c in g)


def mem_gb():
    with open('/proc/meminfo') as f:
        for line in f:
            if line.startswith('MemTotal'):
                return int(line.split()[1]) / 1048576.0
    return 0


def fs_type(path):
    best, kind = '', ''
    path = os.path.realpath(path)
    try:
        with open('/proc/mounts') as f:
            for line in f:
                p = line.split()
                if (path == p[1] or path.startswith(p[1].rstrip('/') + '/')) and len(p[1]) > len(best):
                    best, kind = p[1], p[2]
    except OSError:
        pass
    return kind


def heap_default(frac, cap_gb):
    mb = int(min(cap_gb * 1024, mem_gb() * 1024 * frac))
    return '%dm' % max(512, mb)


def pin(cpus, cmd):
    if cpus and shutil.which('taskset'):
        return ['taskset', '-c', cpulist(cpus)] + cmd
    return cmd


def base_env():
    e = dict(os.environ)
    for k in ENV_DROP:
        e.pop(k, None)
    return e


# ---------------------------------------------------------------- processes

def spawn(cmd, out_path, env=None, cpus=None, err_path=None):
    e = base_env()
    if env:
        e.update(env)
    out = open(out_path, 'ab')
    err = open(err_path, 'ab') if err_path else subprocess.STDOUT
    p = subprocess.Popen(pin(cpus, cmd), stdout=out, stderr=err, stdin=subprocess.DEVNULL, env=e, start_new_session=True)
    out.close()
    if err_path:
        err.close()
    PROCS.append(p)
    return p


def run_tool(cmd, cpus=None, env=None, timeout=300, check=True):
    e = base_env()
    if env:
        e.update(env)
    try:
        r = subprocess.run(pin(cpus, cmd), capture_output=True, text=True, env=e, timeout=timeout)
    except subprocess.TimeoutExpired:
        raise Fail('%s timed out after %ds' % (' '.join(cmd[-4:])[:120], timeout))
    if check and r.returncode != 0:
        raise Fail('%s failed (%d): %s' % (' '.join(cmd[-4:])[:120], r.returncode, (r.stderr or r.stdout)[-600:]))
    return r


def stop_procs(procs):
    for p in procs:
        if p.poll() is None:
            try:
                os.killpg(p.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
    for p in procs:
        try:
            p.wait(30)
        except subprocess.TimeoutExpired:
            pass
        if p in PROCS and p.poll() is not None:
            PROCS.remove(p)


def kill_all():
    stop_procs(list(PROCS))


def wait_port(port, procs, timeout=120):
    end = time.time() + timeout
    while time.time() < end:
        if any(p.poll() is not None for p in procs):
            return False
        try:
            socket.create_connection(('127.0.0.1', port), 1).close()
            return True
        except OSError:
            time.sleep(0.5)
    return False


def tree_ticks(pid):
    """utime + stime of a process and its descendants, in clock ticks."""
    total, todo = 0, [pid]
    while todo:
        p = todo.pop()
        try:
            with open('/proc/%d/stat' % p) as f:
                rest = f.read().rsplit(')', 1)[1].split()
            total += int(rest[11]) + int(rest[12])
            for tid in os.listdir('/proc/%d/task' % p):
                try:
                    with open('/proc/%d/task/%s/children' % (p, tid)) as f:
                        todo.extend(int(c) for c in f.read().split())
                except OSError:
                    pass
        except (OSError, IndexError, ValueError):
            pass
    return total


def sys_ticks():
    with open('/proc/stat') as f:
        v = [int(x) for x in f.readline().split()[1:]]
    idle = v[3] + (v[4] if len(v) > 4 else 0)
    return sum(v[:8]) - idle, sum(v[:8])


class Sampler(threading.Thread):
    """Once a second: CPU ticks of every process group we care about, plus the whole machine."""

    def __init__(self, path, groups):
        super().__init__(daemon=True)
        self.path, self.groups, self.stop_ev = path, groups, threading.Event()

    def run(self):
        with open(self.path, 'a') as f:
            while not self.stop_ev.is_set():
                busy, total = sys_ticks()
                g = {name: sum(tree_ticks(p.pid) for p in list(procs) if p.poll() is None)
                     for name, procs in list(self.groups.items())}
                f.write(json.dumps({'t': now_ms(), 'busy': busy, 'total': total, 'g': g}) + '\n')
                f.flush()
                self.stop_ev.wait(1.0)

    def stop(self):
        self.stop_ev.set()
        self.join(5)


# ---------------------------------------------------------------- matrix.conf: releases, JDKs, variants

class Conf:
    def __init__(self, path):
        cp = configparser.ConfigParser(delimiters=('=',), comment_prefixes=('#',), interpolation=None)
        cp.optionxform = str
        if not cp.read(path):
            die('cannot read ' + path)
        self.kafka = dict(cp['kafka']) if cp.has_section('kafka') else {}
        self.jdk = dict(cp['jdk']) if cp.has_section('jdk') else {}
        self.jvm = dict(cp['jvm']) if cp.has_section('jvm') else {}
        self.exps = collections.OrderedDict()
        for sec in cp.sections():
            if sec.startswith('exp '):
                d = dict(cp[sec])
                name = sec[4:].strip()
                if d.get('axis') not in ('server', 'client'):
                    die('[%s] needs axis = server or axis = client' % sec)
                self.exps[name] = {'axis': d['axis'], 'variants': d.get('variants', '').split(), 'fixed': d.get('fixed'),
                                   'cases': d.get('cases', '').split(), 'about': d.get('about', '')}
                if len(self.exps[name]['variants']) < 1 or not self.exps[name]['fixed']:
                    die('[%s] needs variants = ... and fixed = ...' % sec)
        self._homes = {}

    def exp(self, name):
        if name not in self.exps:
            die('no experiment "%s" in matrix.conf (have: %s)' % (name, ', '.join(self.exps)))
        return self.exps[name]

    def java_home(self, name):
        if name in self._homes:
            return self._homes[name]
        val = os.environ.get('KVBENCH_JDK_' + name) or self.jdk.get(name)
        if val is None:
            die('JDK "%s" is not listed under [jdk] in matrix.conf' % name)
        home = None
        if val != 'auto':
            home = os.path.abspath(os.path.expanduser(val))
            if not os.path.exists(os.path.join(home, 'bin', 'java')):
                die('[jdk] %s = %s: no bin/java there' % (name, val))
        else:
            pats = ['/usr/lib/jvm/*', '~/.sdkman/candidates/java/*', '~/.jdks/*', '~/jdks/*', '~/jdk/*', '/opt/*jdk*',
                    '/opt/java/*', '/usr/java/*', '/usr/local/*jdk*', os.path.join(HOME, 'jdks', '*')]
            for pat in pats:
                for cand in sorted(glob.glob(os.path.expanduser(pat))):
                    if os.path.islink(cand) and os.path.basename(cand) in ('current', 'default', 'latest'):
                        continue
                    if java_major(cand) == name and os.path.exists(os.path.join(cand, 'bin', 'javac')):
                        home = os.path.realpath(cand)
                        break
                if home:
                    break
        self._homes[name] = home
        return home


def java_major(home):
    """'21' for a JDK home, read from its release file (no JVM start)."""
    try:
        with open(os.path.join(home, 'release')) as f:
            m = re.search(r'JAVA_VERSION="([^"]+)"', f.read())
        parts = m.group(1).split('.')
        return parts[1] if parts[0] == '1' else parts[0]
    except Exception:
        return None


def java_version_line(home):
    try:
        out = subprocess.run([os.path.join(home, 'bin', 'java'), '-version'], capture_output=True, text=True, env=base_env()).stderr
        lines = [l.strip() for l in out.splitlines() if l.strip()]
        return ' | '.join(lines[:3])
    except Exception as e:
        return 'java -version failed: %s' % e


class Variant:
    def __init__(self, spec, conf):
        m = re.match(r'^([A-Za-z0-9._-]+)@([A-Za-z0-9._-]+)((?:\+[A-Za-z0-9_-]+)*)$', spec)
        if not m:
            die('bad variant "%s": write RELEASE@JDK or RELEASE@JDK+TAG, for example 4.4@21 or 4.4@25+coh' % spec)
        self.spec, self.kafka, self.jdk = spec, m.group(1), m.group(2)
        self.tags = [t for t in m.group(3).split('+') if t]
        if self.kafka not in conf.kafka:
            die('variant %s: release "%s" is not listed under [kafka] in matrix.conf' % (spec, self.kafka))
        self.source = conf.kafka[self.kafka]
        self.dist = (os.path.abspath(os.path.expanduser(self.source[4:])) if self.source.startswith('dir:')
                     else os.path.join(HOME, 'dists', self.kafka))
        self.classes = os.path.join(HOME, 'classes', self.kafka)
        self.home = conf.java_home(self.jdk)
        self.opts, self.gc, self.broker_conf, self.features = [], None, [], []
        for t in self.tags:
            if t not in conf.jvm:
                die('variant %s: tag "+%s" is not listed under [jvm] in matrix.conf' % (spec, t))
            v = conf.jvm[t].strip()
            if v.startswith('gc:'):
                self.gc = v[3:].strip()
            elif v.startswith('conf:'):         # broker settings instead of JVM options
                self.broker_conf += v[5:].split()
            elif v.startswith('feat:'):         # feature levels given to kafka-storage format, e.g. transaction.version=1
                self.features += v[5:].split()
            else:
                self.opts += v.split()

    def ready(self):
        return bool(self.home) and os.path.exists(os.path.join(self.dist, 'bin', 'kafka-server-start.sh')) \
            and os.path.exists(os.path.join(self.classes, 'KvLoad.class'))

    def version(self):
        for name in os.listdir(os.path.join(self.dist, 'libs')):
            m = re.match(r'kafka-clients-(\d+)\.(\d+)\.(\d+)', name)
            if m:
                return tuple(int(x) for x in m.groups()), name[len('kafka-clients-'):-len('.jar')]
        return (0, 0, 0), '?'

    def commit(self):
        try:
            return open(os.path.join(self.dist, 'kv-commit.txt')).read().strip()
        except OSError:
            return ''

    def has_share(self):
        return os.path.exists(os.path.join(self.classes, 'KvShare.class'))

    def java(self, name='java'):
        return os.path.join(self.home, 'bin', name)

    def server_env(self, heap, logdir, jmx_port=None):
        e = {'JAVA_HOME': self.home, 'KAFKA_HEAP_OPTS': '-Xms%s -Xmx%s' % (heap, heap), 'LOG_DIR': logdir,
             'KAFKA_OPTS': ' '.join(['-XX:+AlwaysPreTouch', '-XX:+ExitOnOutOfMemoryError'] + self.opts)}
        if self.gc:      # replaces Kafka's default "-XX:+UseG1GC -XX:MaxGCPauseMillis=20 -XX:InitiatingHeapOccupancyPercent=35"
            e['KAFKA_JVM_PERFORMANCE_OPTS'] = ('-server %s -XX:+ExplicitGCInvokesConcurrent -XX:MaxInlineLevel=15 '
                                               '-Djava.awt.headless=true' % self.gc)
        if jmx_port:
            e['JMX_PORT'] = str(jmx_port)
            e['KAFKA_JMX_OPTS'] = ('-Dcom.sun.management.jmxremote=true -Dcom.sun.management.jmxremote.authenticate=false '
                                   '-Dcom.sun.management.jmxremote.ssl=false -Dcom.sun.management.jmxremote.host=127.0.0.1 '
                                   '-Djava.rmi.server.hostname=127.0.0.1')
        return e

    def client_cmd(self, cls, mode, args, heap, props=None, tagged=True):
        cmd = [self.java(), '-Xms' + heap, '-Xmx' + heap]
        if tagged:
            cmd += ([self.gc] if self.gc else []) + self.opts
        for prop, name in (('log4j.configuration', 'tools-log4j.properties'), ('log4j2.configurationFile', 'tools-log4j2.yaml')):
            path = os.path.join(self.dist, 'config', name)
            if os.path.exists(path):
                cmd.append('-D%s=%s%s' % (prop, 'file:' if prop == 'log4j.configuration' else '', path))
        cmd += ['-cp', self.classes + os.pathsep + os.path.join(self.dist, 'libs', '*'), cls, mode]
        cmd += ['%s=%s' % (k, v) for k, v in args.items()]
        cmd += ['prop.%s=%s' % (k, v) for k, v in (props or {}).items()]
        return cmd


def variants_of(conf, names):
    """Every distinct variant (spec -> Variant) the named experiments use."""
    out = collections.OrderedDict()
    for n in names:
        e = conf.exp(n)
        for spec in e['variants'] + [e['fixed']]:
            if spec not in out:
                out[spec] = Variant(spec, conf)
    return out


# ---------------------------------------------------------------- setup

def fetch(url, dest=None, timeout=120):
    with urllib.request.urlopen(url, timeout=timeout) as r:
        if dest is None:
            return r.read()
        with open(dest + '.part', 'wb') as f:
            shutil.copyfileobj(r, f, 1 << 20)
    os.replace(dest + '.part', dest)


def get_release(version, dist):
    """Download kafka_2.13-VERSION.tgz from Apache, check its SHA-512, unpack into dist."""
    name = 'kafka_2.13-%s.tgz' % version
    dl = os.path.join(HOME, 'dl')
    os.makedirs(dl, exist_ok=True)
    tgz = os.path.join(dl, name)
    last = None
    for base in APACHE:
        try:
            want = fetch('%s/%s/%s.sha512' % (base, version, name)).decode()
            want = re.sub(r'[^0-9a-f]', '', want.split(':', 1)[-1].lower() if ':' in want else want.split()[0].lower())
            if not os.path.exists(tgz):
                log('downloading %s from %s' % (name, base))
                fetch('%s/%s/%s' % (base, version, name), tgz, timeout=1800)
            h = hashlib.sha512()
            with open(tgz, 'rb') as f:
                for chunk in iter(lambda: f.read(1 << 20), b''):
                    h.update(chunk)
            if h.hexdigest() != want:
                os.remove(tgz)
                raise IOError('SHA-512 of %s does not match the one Apache publishes' % name)
            break
        except Exception as e:
            last = e
    else:
        die('cannot get Kafka %s: %s' % (version, last))
    unpack(tgz, dist)
    with open(os.path.join(dist, 'kv-commit.txt'), 'w') as f:
        f.write('release %s (Apache download, SHA-512 checked)\n' % version)


def unpack(tgz, dist):
    shutil.rmtree(dist, ignore_errors=True)
    os.makedirs(dist)
    subprocess.check_call(['tar', '-xzf', tgz, '-C', dist, '--strip-components=1'])


def build_ref(name, ref, dist, conf):
    """Clone (or update) apache/kafka at a branch or tag, build releaseTarGz, unpack into dist."""
    src = os.path.join(HOME, 'src', name)
    repo = os.environ.get('KVBENCH_GIT_URL', 'https://github.com/apache/kafka.git')
    if not os.path.isdir(os.path.join(src, '.git')):
        log('cloning %s %s into %s' % (repo, ref, src))
        subprocess.check_call(['git', 'init', '-q', src])              # fetch takes a branch, a tag or a full commit id
        subprocess.check_call(['git', '-C', src, 'remote', 'add', 'origin', repo])
    subprocess.check_call(['git', '-C', src, 'fetch', '--depth', '1', 'origin', ref])
    subprocess.check_call(['git', '-C', src, 'checkout', '-q', 'FETCH_HEAD'])
    if os.environ.get('KVBENCH_GRADLE_MIRROR'):
        init = os.path.expanduser('~/.gradle/init.d')
        os.makedirs(init, exist_ok=True)
        shutil.copy(os.path.join(HERE, 'gradle-mirror.init.gradle'), init)
    bj = os.environ.get('KVBENCH_BUILD_JDK', '21' if '21' in conf.jdk else '17')
    env = base_env()
    env['JAVA_HOME'] = conf.java_home(bj) or die('no JDK %s to build %s with (set KVBENCH_BUILD_JDK)' % (bj, name))
    blog = os.path.join(HOME, 'build-%s.log' % name)
    log('building %s with JDK %s (releaseTarGz); the first build downloads dependencies and takes a while' % (name, bj))
    for attempt in range(3):
        with open(blog, 'ab') as f:
            rc = subprocess.call(['./gradlew', '--no-daemon', '-q', 'releaseTarGz', '-x', 'javadoc', '-x', 'scaladoc',
                                  '-x', 'siteDocsTar'], cwd=src, stdout=f, stderr=subprocess.STDOUT, env=env)
        if rc == 0:
            break
        log('build failed (attempt %d), see %s; if it says 429 Too Many Requests, run setup again with '
            'KVBENCH_GRADLE_MIRROR=1' % (attempt + 1, blog))
        time.sleep(60)
    else:
        die('building %s failed three times' % name)
    dd = os.path.join(src, 'core', 'build', 'distributions')
    tgz = [os.path.join(dd, n) for n in sorted(os.listdir(dd)) if n.startswith('kafka_') and n.endswith('.tgz') and 'site-docs' not in n][-1]
    unpack(tgz, dist)
    head = subprocess.run(['git', '-C', src, 'log', '-1', '--format=%H %cI %s'], capture_output=True, text=True).stdout.strip()
    with open(os.path.join(dist, 'kv-commit.txt'), 'w') as f:
        f.write('%s %s\n' % (ref, head))
    log('built ' + head)


def compile_helper(v, conf):
    """Compile KvLoad (and KvShare where the client library has share consumers) against this distribution."""
    os.makedirs(v.classes, exist_ok=True)
    javac = None
    for name in sorted(conf.jdk, key=lambda s: -int(s) if s.isdigit() else 0):
        h = conf.java_home(name)
        if h and os.path.exists(os.path.join(h, 'bin', 'javac')):
            javac = os.path.join(h, 'bin', 'javac')
            break
    if not javac:
        die('no JDK with javac found; set the paths under [jdk] in matrix.conf')
    cp = os.path.join(v.dist, 'libs', '*')
    r = subprocess.run([javac, '--release', '11', '-nowarn', '-cp', cp, '-d', v.classes, os.path.join(HERE, 'KvLoad.java')],
                       capture_output=True, text=True, env=base_env())
    if r.returncode != 0:
        die('compiling KvLoad.java against %s failed: %s' % (v.kafka, r.stderr[-1500:]))
    jar = glob.glob(os.path.join(v.dist, 'libs', 'kafka-clients-*.jar'))[0]
    with zipfile.ZipFile(jar) as z:
        share = 'org/apache/kafka/clients/consumer/KafkaShareConsumer.class' in z.namelist()
    stale = os.path.join(v.classes, 'KvShare.class')
    if os.path.exists(stale):
        os.remove(stale)
    if share:
        r = subprocess.run([javac, '--release', '11', '-nowarn', '-cp', cp + os.pathsep + v.classes, '-d', v.classes,
                            os.path.join(HERE, 'KvShare.java')], capture_output=True, text=True, env=base_env())
        if r.returncode != 0:
            log('note: KvShare.java does not compile against %s, share cases are skipped for it: %s'
                % (v.kafka, r.stderr.strip().splitlines()[0][:200] if r.stderr.strip() else ''))


def text_payload(path, n=4000, size=1024):
    """Log-like JSON lines, about `size` bytes each, deterministic. Random bytes do not compress like real data."""
    import random
    rnd = random.Random(42)
    words = ('order payment shipment customer account inventory request response timeout retry success failure '
             'warehouse region gateway session token profile checkout refund invoice ledger balance transfer '
             'pending approved rejected created updated deleted service endpoint latency upstream downstream').split()
    hosts = ['api-%02d.prod.example.internal' % i for i in range(24)]
    with open(path, 'w') as f:
        for i in range(n):
            rec = {'ts': '2026-12-%02dT%02d:%02d:%02d.%03dZ' % (rnd.randint(1, 28), rnd.randint(0, 23), rnd.randint(0, 59),
                                                               rnd.randint(0, 59), rnd.randint(0, 999)),
                   'level': rnd.choice(['INFO', 'INFO', 'INFO', 'WARN', 'ERROR', 'DEBUG']),
                   'host': rnd.choice(hosts), 'service': rnd.choice(words) + '-service',
                   'trace_id': '%032x' % rnd.getrandbits(128), 'user_id': rnd.randint(1, 5000000),
                   'status': rnd.choice([200, 200, 200, 201, 204, 400, 404, 500, 503]),
                   'duration_ms': round(rnd.expovariate(1 / 40.0), 2), 'msg': ''}
            base = len(json.dumps(rec, separators=(',', ':')))
            msg = []
            while base + sum(len(w) + 1 for w in msg) < size - 12:
                msg.append(rnd.choice(words) if rnd.random() < 0.85 else str(rnd.randint(0, 99999)))
            rec['msg'] = ' '.join(msg)
            f.write(json.dumps(rec, separators=(',', ':')) + '\n')


def payload_file():
    path = os.path.join(HOME, 'payload-text.txt')
    if not os.path.exists(path):
        text_payload(path)
    return path


def exp_names(conf, given):
    names = given or list(conf.exps)
    for n in names:
        conf.exp(n)
    return names


def cmd_setup(args):
    conf = Conf(args.conf)
    os.makedirs(HOME, exist_ok=True)
    vs = variants_of(conf, exp_names(conf, args.exps))
    missing = sorted({v.jdk for v in vs.values() if not v.home})
    if missing:
        die('no JDK found for: %s. Put the JAVA_HOME paths under [jdk] in matrix.conf (or export KVBENCH_JDK_<name>=PATH)'
            % ', '.join(missing))
    done = set()
    for v in vs.values():
        if v.kafka in done:
            continue
        done.add(v.kafka)
        have = os.path.exists(os.path.join(v.dist, 'bin', 'kafka-server-start.sh'))
        if v.source.startswith('dir:'):
            if not have:
                die('[kafka] %s = %s is not an unpacked Kafka distribution' % (v.kafka, v.source))
        elif v.source.startswith('git:'):
            if args.no_build and not have:
                log('%-8s not built yet (--no-build): run setup again without it' % v.kafka)
                continue
            if not have or args.rebuild:
                build_ref(v.kafka, v.source[4:], v.dist, conf)
        elif not have:
            get_release(v.source, v.dist)
        compile_helper(v, conf)
        log('%-8s %s  %s' % (v.kafka, v.version()[1], v.commit()))
    payload_file()
    log('setup done')


# ---------------------------------------------------------------- cluster

def kafka_uuid():
    while True:
        u = base64.urlsafe_b64encode(os.urandom(16)).decode().rstrip('=')
        if not u.startswith('-'):
            return u


class Cluster:
    """One controller and n brokers of the server variant, pinned to the server CPUs, on a fresh data directory."""

    def __init__(self, sv, cv, nbrokers, rundir, lay, o):
        self.sv, self.cv, self.n, self.rundir, self.o = sv, cv, nbrokers, rundir, o
        self.bcpus, self.ccpus = lay
        self.brokers, self.controller = [], None
        per = max(1, len(self.bcpus) // nbrokers)
        self.cpus = ([self.bcpus[i * per:(i + 1) * per] for i in range(nbrokers)] if len(self.bcpus) >= nbrokers
                     else [self.bcpus] * nbrokers)
        self.bootstrap = ','.join('127.0.0.1:%d' % (BROKER_PORT + 10 * i) for i in range(nbrokers))
        self.logs = os.path.join(rundir, 'logs')
        self.threads = {}

    def sbin(self, name):
        return os.path.join(self.sv.dist, 'bin', name)

    def _write(self, name, lines):
        path = os.path.join(self.rundir, 'conf', name)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, 'w') as f:
            f.write('\n'.join(lines) + '\n')
        return path

    def start(self, disk_budget):
        shutil.rmtree(DATA, ignore_errors=True)
        os.makedirs(DATA, exist_ok=True)
        ver = self.sv.version()[0]
        rf = min(3, self.n)
        quorum = ['controller.quorum.voters=1000@127.0.0.1:%d' % CONTROLLER_PORT, 'controller.listener.names=CONTROLLER']
        cconf = self._write('controller.properties', [
            'process.roles=controller', 'node.id=1000', 'listeners=CONTROLLER://127.0.0.1:%d' % CONTROLLER_PORT,
            'listener.security.protocol.map=CONTROLLER:PLAINTEXT', 'log.dirs=%s/controller' % DATA] + quorum)
        confs = []
        for i in range(self.n):
            ncpu = len(self.cpus[i])
            net = self.o.get('network_threads') or max(3, int(ncpu * 0.4))
            io = self.o.get('io_threads') or max(8, int(ncpu * 0.8))
            self.threads = {'num.network.threads': net, 'num.io.threads': io}
            addr = 'PLAINTEXT://127.0.0.1:%d' % (BROKER_PORT + 10 * i)
            lines = ['process.roles=broker', 'node.id=%d' % i, 'listeners=' + addr, 'advertised.listeners=' + addr,
                     'inter.broker.listener.name=PLAINTEXT',
                     'listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT',
                     'log.dirs=%s/broker-%d' % (DATA, i),
                     'num.network.threads=%d' % net, 'num.io.threads=%d' % io,
                     'num.replica.fetchers=%d' % (4 if self.n > 1 else 1),
                     'auto.create.topics.enable=false',
                     'offsets.topic.replication.factor=%d' % rf, 'offsets.topic.num.partitions=50',
                     'transaction.state.log.replication.factor=%d' % rf, 'transaction.state.log.min.isr=%d' % min(2, rf),
                     'group.initial.rebalance.delay.ms=0',
                     'log.retention.check.interval.ms=1000', 'log.segment.delete.delay.ms=1000',
                     'log.initial.task.delay.ms=1000',     # default 30 s: until then nothing is deleted and the data dir overflows
                     'log.retention.bytes=%d' % max(64 << 20, disk_budget // 200),
                     'replica.lag.time.max.ms=30000']
            if ver >= (4, 1, 0):
                lines += ['share.coordinator.state.topic.replication.factor=%d' % rf,
                          'share.coordinator.state.topic.min.isr=%d' % min(2, rf)]
            confs.append(self._write('broker-%d.properties' % i, lines + quorum + self.sv.broker_conf))
        cid = kafka_uuid()
        fenv = {'JAVA_HOME': self.sv.home, 'KAFKA_HEAP_OPTS': '-Xmx256m', 'LOG_DIR': os.path.join(self.logs, 'format')}
        feats = [x for f in self.sv.features for x in ('--feature', f)]
        for conf in [cconf] + confs:
            run_tool([self.sbin('kafka-storage.sh'), 'format', '-t', cid, '-c', conf] + feats, self.ccpus, env=fenv)
        os.makedirs(os.path.join(self.logs, 'controller'), exist_ok=True)
        # the controller is nearly idle in the load cases, so it sits with the clients; the admin case moves it
        ccpus = self.bcpus if self.o.get('controller_on_server_cpus') else self.ccpus
        self.controller = spawn([self.sbin('kafka-server-start.sh'), cconf], os.path.join(self.logs, 'controller', 'stdout.log'),
                                env=self.sv.server_env('512m', os.path.join(self.logs, 'controller')), cpus=ccpus)
        if not wait_port(CONTROLLER_PORT, [self.controller]):
            raise Fail('controller did not start: ' + self.tail('controller'))
        heap = self.o['heap']
        for i, conf in enumerate(confs):
            ld = os.path.join(self.logs, 'broker-%d' % i)
            os.makedirs(ld, exist_ok=True)
            self.brokers.append(spawn([self.sbin('kafka-server-start.sh'), conf], os.path.join(ld, 'stdout.log'),
                                      env=self.sv.server_env(heap, ld, JMX_PORT + i), cpus=self.cpus[i]))
        for i in range(self.n):
            if not wait_port(BROKER_PORT + 10 * i, [self.brokers[i]]):
                raise Fail('broker %d did not start: %s' % (i, self.tail('broker-%d' % i)))
        r = self.tool('wait', {'brokers': self.n, 'timeout': 120}, check=False)
        if r.returncode != 0:
            raise Fail('brokers did not become ready: ' + (r.stdout + r.stderr)[-300:])

    def tail(self, who):
        try:
            with open(os.path.join(self.logs, who, 'stdout.log'), errors='replace') as f:
                lines = [l.strip() for l in f.read().splitlines() if l.strip()]
            bad = [l for l in lines if 'ERROR' in l or 'Exception' in l or 'Error' in l or 'Unrecognized' in l or 'nsupported' in l]
            return ' / '.join((bad or lines)[-3:])[-500:]
        except OSError:
            return '(no log)'

    def tool(self, mode, args, check=True, timeout=900, cfg=None):
        a = {'bootstrap': self.bootstrap}
        a.update(args)
        cmd = self.cv.client_cmd('KvLoad', mode, a, '256m', tagged=False)
        cmd += ['cfg.%s=%s' % (k, v) for k, v in (cfg or {}).items()]
        return run_tool(cmd, self.ccpus, timeout=timeout, check=check)

    def cmdline(self):
        try:
            with open('/proc/%d/cmdline' % self.brokers[0].pid, 'rb') as f:
                argv = f.read().decode(errors='replace').split('\0')
            return ' '.join(a for a in argv if (a.startswith('-X') or a.startswith('-server')) and not a.startswith('-Xlog'))
        except (OSError, IndexError):
            return ''

    def stop(self):
        """Kill the cluster and throw its data away (no clean shutdown: flushing the logs can take minutes)."""
        procs = [p for p in self.brokers + [self.controller] if p]
        for p in procs:
            if p.poll() is None:
                try:
                    os.killpg(p.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
        shutil.rmtree(DATA, ignore_errors=True)
        for p in procs:
            try:
                p.wait(180)
            except subprocess.TimeoutExpired:
                pass
            if p in PROCS and p.poll() is not None:
                PROCS.remove(p)
        self.brokers, self.controller = [], None
        shutil.rmtree(DATA, ignore_errors=True)


JMX_QUERIES = [
    'kafka.server:type=BrokerTopicMetrics,name=BytesInPerSec',
    'kafka.server:type=BrokerTopicMetrics,name=BytesOutPerSec',
    'kafka.server:type=BrokerTopicMetrics,name=MessagesInPerSec',
    'kafka.server:type=KafkaRequestHandlerPool,name=RequestHandlerAvgIdlePercent',
    'kafka.network:type=SocketServer,name=NetworkProcessorAvgIdlePercent',
    'kafka.network:type=RequestMetrics,name=*,request=Produce',
    'kafka.network:type=RequestMetrics,name=*,request=FetchConsumer',
    'kafka.network:type=RequestMetrics,name=*,request=FetchFollower',
    'kafka.network:type=RequestMetrics,name=*,request=OffsetCommit',
    'kafka.network:type=RequestMetrics,name=*,request=EndTxn',
    'kafka.network:type=RequestMetrics,name=*,request=ShareFetch',
    'java.lang:type=GarbageCollector,name=*',
]
REQ_OF = {'produce': 'Produce', 'tail': 'Produce', 'catchup': 'FetchConsumer', 'commits': 'OffsetCommit', 'share': 'ShareFetch'}


# ---------------------------------------------------------------- reading what a measurement wrote

def read_jsonl(path):
    out = []
    try:
        with open(path, errors='replace') as f:
            for line in f:
                if line.startswith('{'):
                    try:
                        out.append(json.loads(line))
                    except ValueError:
                        pass            # a line cut off by the kill at the end
    except OSError:
        pass
    return out


def bucket_value(idx):
    """Middle of a KvLoad histogram bucket, in microseconds."""
    if idx < 64:
        return float(idx)
    e, sub = (idx - 64) // 32 + 6, (idx - 64) % 32
    return ((32 + sub) << (e - 5)) + (1 << (e - 5)) / 2.0


def hist_add(total, text):
    if text:
        for item in text.split(','):
            i, c = item.split(':')
            total[int(i)] += int(c)


def hist_pcts(h, prefix):
    n = sum(h.values())
    if not n:
        return {}
    out, want = {}, [('p50', 0.5), ('p95', 0.95), ('p99', 0.99), ('p999', 0.999)]
    acc, wi = 0, 0
    for idx in sorted(h):
        acc += h[idx]
        while wi < len(want) and acc >= want[wi][1] * n:
            out[prefix + want[wi][0]] = bucket_value(idx) / 1000.0
            wi += 1
    out[prefix + 'max'] = bucket_value(max(h)) / 1000.0
    out[prefix + 'mean'] = sum(bucket_value(i) * c for i, c in h.items()) / n / 1000.0
    return out


def client_window(path, t0, t1):
    """Sum the once-a-second lines of a load process that fall inside [t0, t1] (epoch ms)."""
    rows = [r for r in read_jsonl(path) if 't' in r and t0 + 1000 <= r['t'] <= t1]
    if not rows:
        return None
    secs = float(len(rows))
    h, h2 = collections.Counter(), collections.Counter()
    for r in rows:
        hist_add(h, r.get('h'))
        hist_add(h2, r.get('h2'))
    per = sorted(r['n'] for r in rows)
    out = {'secs': secs, 'rps': sum(r['n'] for r in rows) / secs, 'mbps': sum(r['b'] for r in rows) / secs / 1e6,
           'errors': sum(r.get('e', 0) for r in rows), 'n2ps': sum(r.get('n2', 0) for r in rows) / secs,
           'rps_min_sec': per[0], 'rps_max_sec': per[-1]}
    out.update(hist_pcts(h, ''))
    out.update(hist_pcts(h2, 'c_'))
    return out


def cpu_window(path, t0, t1):
    rows = read_jsonl(path)
    if len(rows) < 2:
        return {}
    a = min(rows, key=lambda r: abs(r['t'] - t0))
    b = min(rows, key=lambda r: abs(r['t'] - t1))
    dt = (b['t'] - a['t']) / 1000.0
    if dt <= 0:
        return {}
    out = {name: (b['g'].get(name, 0) - a['g'].get(name, 0)) / CLK / dt for name in b['g']}
    out['machine_busy'] = (b['busy'] - a['busy']) / CLK / dt
    return out


GC_LINE = re.compile(r'^\[(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3})([+-]\d{4})\]\[([^\]]*)\]\s*(.*)$')
GC_HEAP = re.compile(r'(\d+)([KMG])(?:\(\d+%\))?->(\d+)([KMG])(?:\(\d+%\))?')
GC_PAUSE = re.compile(r'\bPause\b.*?(\d+(?:\.\d+)?)ms\s*$')
UNIT = {'K': 1 / 1024.0, 'M': 1.0, 'G': 1024.0}


def gc_events(path):
    """(epoch ms, pause ms or None, heap MB before or None, heap MB after or None) for each line that matters."""
    out = []
    try:
        f = open(path, errors='replace')
    except OSError:
        return out
    with f:
        for line in f:
            m = GC_LINE.match(line)
            if not m:
                continue
            tags = [t.strip() for t in m.group(3).split(',')]
            msg = m.group(4)
            if tags not in (['gc'], ['gc', 'phases']) or 'GC(' not in msg:
                continue
            pause = GC_PAUSE.search(msg)
            heap = GC_HEAP.search(msg) if tags == ['gc'] else None
            if not pause and not heap:
                continue
            try:
                t = datetime.datetime.strptime(m.group(1) + m.group(2), '%Y-%m-%dT%H:%M:%S.%f%z').timestamp() * 1000
            except ValueError:
                continue
            out.append((t, float(pause.group(1)) if pause else None,
                        float(heap.group(1)) * UNIT[heap.group(2)] if heap else None,
                        float(heap.group(3)) * UNIT[heap.group(4)] if heap else None))
    return out


def gc_window(paths, t0, t1):
    """GC pauses inside [t0, t1], and the allocation rate between the first and the last collection in it."""
    secs = (t1 - t0) / 1000.0
    pause_ms, pauses, max_pause, alloc_rate, after = 0.0, 0, 0.0, None, []
    seen = False
    for path in paths:
        prev_after, first_t, last_t, alloc = None, None, None, 0.0
        for t, pause, before, aft in gc_events(path):
            inside = t0 <= t <= t1
            seen = True
            if inside and pause is not None:
                pause_ms += pause
                pauses += 1
                max_pause = max(max_pause, pause)
            if before is not None:
                if inside:
                    if first_t is None:
                        first_t = t
                    elif prev_after is not None and before > prev_after:
                        alloc += before - prev_after
                    last_t = t
                    after.append(aft)
                prev_after = aft
        if first_t is not None and last_t - first_t >= 1000:
            alloc_rate = (alloc_rate or 0.0) + alloc / ((last_t - first_t) / 1000.0)
    if not seen:
        return {}
    return {'gc_pause_ms_s': pause_ms / secs, 'gc_pauses_s': pauses / secs, 'gc_max_pause_ms': max_pause,
            'alloc_mb_s': alloc_rate, 'heap_after_mb': statistics.median(after) if after else None}


def jmx_window(paths, t0, t1, req):
    """Handler idle and request times from the broker's own metrics, averaged over the brokers."""
    idle, net, vals = [], [], collections.defaultdict(list)
    for path in paths:
        rows = [r for r in read_jsonl(path) if t0 <= r.get('t', 0) <= t1 and r.get('v')]
        if len(rows) < 2:
            continue
        a, b = rows[0], rows[-1]

        def find(v, name, attr, request=None):
            for k, val in v.items():
                obj, at = k.rsplit('|', 1)
                if at == attr and ('name=%s,' % name in obj or obj.endswith('name=' + name)) and \
                        (request is None or 'request=%s,' % request in obj):
                    return val
            return None
        c0, c1 = find(a['v'], 'RequestHandlerAvgIdlePercent', 'Count'), find(b['v'], 'RequestHandlerAvgIdlePercent', 'Count')
        if c0 is not None and c1 is not None and b['t'] > a['t']:
            idle.append((c1 - c0) / ((b['t'] - a['t']) * 1e6))
        ns = [find(r['v'], 'NetworkProcessorAvgIdlePercent', 'Value') for r in rows]
        ns = [x for x in ns if x is not None]
        if ns:
            net.append(sum(ns) / len(ns))
        for name, key in (('TotalTimeMs', 'req_total'), ('LocalTimeMs', 'req_local'), ('RemoteTimeMs', 'req_remote'),
                          ('RequestQueueTimeMs', 'req_queue'), ('ResponseSendTimeMs', 'req_send')):
            for attr, suffix in (('Mean', '_ms'), ('99thPercentile', '_p99_ms')):
                v = find(b['v'], name, attr, req)
                if v is not None and (attr == 'Mean' or name == 'TotalTimeMs'):
                    vals[key + suffix].append(v)
    out = {k: sum(v) / len(v) for k, v in vals.items()}
    if idle:
        out['handler_idle'] = sum(idle) / len(idle)
    if net:
        out['network_idle'] = sum(net) / len(net)
    return out


# ---------------------------------------------------------------- cases

def parse_cases(path):
    cases = collections.OrderedDict()
    with open(path) as f:
        for line in f:
            line = line.split('#', 1)[0].strip()
            if not line:
                continue
            parts = line.split()
            case = {'name': parts[0], 'kind': parts[1]}
            for kv in parts[2:]:
                k, v = kv.split('=', 1)
                case[k] = v
            if case['kind'] not in ('produce', 'tail', 'catchup', 'commits', 'share', 'admin'):
                die('cases.conf: unknown kind "%s" in case %s' % (case['kind'], case['name']))
            cases[case['name']] = case
    return cases


def scaled(case, key, default, scale, lo=1):
    return max(lo, int(round(float(case.get(key, default)) * scale)))


def write_rate(path, rate):
    with open(path + '.tmp', 'w') as f:
        f.write('%s\n' % rate)
    os.replace(path + '.tmp', path)


def sig3(x):
    if x <= 0:
        return 0
    digits = max(0, len(str(int(x))) - 3)
    return int(round(x / 10 ** digits) * 10 ** digits)


class Measurement:
    """One case on one (server variant, client variant) pair: fresh cluster, load, measured windows, teardown."""

    def __init__(self, case, sv, cv, rdir, lay, o):
        self.case, self.sv, self.cv, self.rdir, self.lay, self.o = case, sv, cv, rdir, lay, o
        self.kind = case['kind']
        self.loads = collections.OrderedDict()      # role -> (process, jsonl path)
        self.groups = {'brokers': [], 'controller': [], 'clients': []}
        self.rate_file = os.path.join(rdir, 'rate')
        self.notes = []
        self.cluster = None

    def load(self, role, cls, mode, args, props=None):
        out = os.path.join(self.rdir, 'load-%s.jsonl' % role)
        a = {'bootstrap': self.cluster.bootstrap}
        a.update(args)
        p = spawn(self.cv.client_cmd(cls, mode, a, self.o['client_heap'], props), out, cpus=self.lay[1],
                  err_path=os.path.join(self.rdir, 'load-%s.err' % role))
        self.loads[role] = (p, out)
        self.groups['clients'].append(p)
        return p

    def stop_load(self, role):
        p, _ = self.loads[role]
        stop_procs([p])

    def alive(self):
        for role, (p, _) in self.loads.items():
            if p.poll() is not None:
                raise Fail('the %s load process died: %s' % (role, self.err_tail(role)))
        for i, p in enumerate(self.cluster.brokers):
            if p.poll() is not None:
                raise Fail('broker %d died: %s' % (i, self.cluster.tail('broker-%d' % i)))

    def err_tail(self, role):
        try:
            with open(os.path.join(self.rdir, 'load-%s.err' % role), errors='replace') as f:
                return ' / '.join(l.strip() for l in f.read().splitlines()[-3:])[-400:]
        except OSError:
            return ''

    def sleep(self, secs):
        end = time.time() + secs
        while time.time() < end:
            self.alive()
            time.sleep(min(1.0, max(0.05, end - time.time())))

    def window(self, name, secs):
        """Measure for secs seconds; returns the metrics of that window."""
        self.sleep(1.2)                 # let the load processes finish the second they are in
        t0 = now_ms()
        self.sleep(secs)
        t1 = now_ms()
        time.sleep(1.3)                 # the last per-second lines and samples reach the files
        w = {'t0': t0, 't1': t1}
        for role, (p, path) in self.loads.items():
            c = client_window(path, t0, t1)
            if c is None:
                raise Fail('the %s load process reported nothing during the %s window: %s' % (role, name, self.err_tail(role)))
            prefix = '' if role == 'prod' else role + '_'
            w.update({prefix + k: v for k, v in c.items()})
        cpu = cpu_window(os.path.join(self.rdir, 'sample.jsonl'), t0, t1)
        w['broker_cores'] = cpu.get('brokers')
        w['controller_cores'] = cpu.get('controller')
        w['client_cores'] = cpu.get('clients')
        w['machine_busy_cores'] = cpu.get('machine_busy')
        n = self.cluster.n
        w.update(gc_window([os.path.join(self.cluster.logs, 'broker-%d' % i, 'kafkaServer-gc.log') for i in range(n)], t0, t1))
        w.update(jmx_window([os.path.join(self.rdir, 'jmx-%d.jsonl' % i) for i in range(n)], t0, t1,
                            'EndTxn' if self.case.get('txn_ms') else REQ_OF.get(self.kind, 'Produce')))
        work = w.get('rps')
        if work and w.get('broker_cores') is not None:
            w['cores_per_mrps'] = w['broker_cores'] / (work / 1e6)
            if w.get('alloc_mb_s') is not None:
                w['alloc_b_rec'] = w['alloc_mb_s'] * 1048576.0 / work
        if w.get('mbps') and w.get('broker_cores') is not None:
            w['cores_per_gbps'] = w['broker_cores'] / (w['mbps'] / 1000.0)
        if w.get('errors'):
            self.notes.append('%s window: %d client errors (%s)' % (name, w['errors'], self.err_tail(list(self.loads)[0])))
        log('    %-5s %s' % (name, ', '.join('%s=%s' % (k, fnum(w.get(k))) for k in
                                           ('rps', 'cons_rps', 'p99', 'cons_p99', 'broker_cores', 'client_cores', 'gc_pause_ms_s')
                                           if w.get(k) is not None)))
        return w

    def run(self, fixed_rate, calibrate=False):
        case, kind, o = self.case, self.kind, self.o
        scale = o['scale']
        nb = int(case.get('brokers', 1))
        rf = int(case.get('rf', 1))
        parts = scaled(case, 'parts', 48, scale)
        if kind == 'share':
            if self.sv.version()[0] < (4, 2, 0):
                raise Fail('skip: share groups are not production-ready before 4.2 (server is %s)' % self.sv.version()[1])
            if not self.cv.has_share():
                raise Fail('skip: the client library of %s has no usable KafkaShareConsumer' % self.cv.kafka)
        if len(self.lay[0]) < nb:
            self.notes.append('%d brokers share %d server CPUs' % (nb, len(self.lay[0])))
        o2 = dict(o)
        o2['controller_on_server_cpus'] = kind == 'admin'
        self.cluster = cl = Cluster(self.sv, self.cv, nb, self.rdir, self.lay, o2)
        budget = o['disk_budget']
        sampler = Sampler(os.path.join(self.rdir, 'sample.jsonl'), self.groups)
        result = {'windows': {}, 'notes': self.notes}
        try:
            cl.start(budget)
            self.groups['brokers'] = cl.brokers
            self.groups['controller'] = [cl.controller]
            sampler.start()
            for i in range(nb):
                p = spawn(self.cv.client_cmd('KvLoad', 'jmx', {
                    'url': 'service:jmx:rmi:///jndi/rmi://127.0.0.1:%d/jmxrmi' % (JMX_PORT + i), 'interval_ms': 2000,
                    'attrs': 'Count,Value,Mean,99thPercentile,CollectionCount,CollectionTime'}, '128m', tagged=False)
                    + ['q=' + q for q in JMX_QUERIES], os.path.join(self.rdir, 'jmx-%d.jsonl' % i), cpus=self.lay[1],
                    err_path=os.path.join(self.rdir, 'jmx-%d.err' % i))
            result['meta'] = {'broker_jvm_flags': cl.cmdline(), 'threads': cl.threads, 'brokers': nb, 'parts': parts, 'rf': rf}
            if kind == 'admin':
                result['windows']['admin'] = self.admin(parts, rf, scale)
                return result
            per_part = int(budget * 0.6) // max(1, parts * rf)      # headroom: a segment more per partition, files being deleted
            seg = min(1 << 30, max(1 << 20, per_part // 4))         # 1 MB is the smallest segment 4.x accepts
            ret = per_part if per_part >= 4 * seg else 1            # very many partitions: keep only the active segment
            cfg = {'retention.bytes': ret, 'segment.bytes': seg}
            worst = parts * rf * ((ret if ret > 1 else 0) + 2 * seg)
            if worst > budget:
                self.notes.append('data can reach %.1f GB (%d replicas with %d MB segments), more than the %.1f GB budget'
                                  % (worst / (1 << 30), parts * rf, seg >> 20, budget / (1 << 30)))
            if 'minisr' in case:
                cfg['min.insync.replicas'] = case['minisr']
            if kind == 'catchup':
                cfg['retention.bytes'] = -1
                cfg['segment.bytes'] = 256 << 20
            cl.tool('topic', {'topic': 'kv', 'parts': parts, 'rf': rf}, cfg=cfg)
            if parts * rf >= 1000:      # let every broker take its replicas first, or 3.9 to 4.4 lose the first batches (KAFKA-15591)
                time.sleep(15)
            ncc = len(self.lay[1])
            producers = scaled(case, 'producers', max(1, min(8, int(round(ncc * 0.67)))), scale if 'producers' in case else 1)
            props = {'acks': case.get('acks', 'all'), 'batch.size': case.get('batch', '65536'), 'linger.ms': case.get('linger', '5'),
                     'compression.type': case.get('comp', 'none')}
            pargs = {'topic': 'kv', 'producers': producers, 'size': case.get('size', '1024'), 'rate_file': self.rate_file}
            if case.get('payload') == 'text':
                pargs['payload'] = payload_file()
            if case.get('txn_ms'):
                pargs['txn_ms'] = case['txn_ms']
            result['meta'].update({'producers': producers, 'fixed_rate': fixed_rate})
            write_rate(self.rate_file, 0)
            consumers = scaled(case, 'consumers', max(1, min(8, ncc // 2)), scale if 'consumers' in case else 1)
            cprops = {'group.protocol': case['protocol']} if case.get('protocol') else {}
            if kind == 'produce':
                self.load('prod', 'KvLoad', 'produce', pargs, props)
            elif kind == 'tail':
                self.load('prod', 'KvLoad', 'produce', pargs, props)
                self.load('cons', 'KvLoad', 'consume', {'topic': 'kv', 'consumers': consumers, 'group': 'kv-tail', 'from': 'latest'}, cprops)
                result['meta']['consumers'] = consumers
            elif kind == 'share':
                self.load('prod', 'KvLoad', 'produce', pargs, props)
                self.load('cons', 'KvShare', 'consume', {'topic': 'kv', 'consumers': consumers, 'group': 'kv-share'})
                result['meta']['consumers'] = consumers
            elif kind == 'commits':
                n = scaled(case, 'consumers', 200, scale)
                self.load('prod', 'KvLoad', 'commits', {'topic': 'kv', 'consumers': n, 'threads': case.get('threads', max(1, min(n, ncc * 4))),
                                                         'rate_file': self.rate_file}, cprops)
                result['meta']['consumers'] = n
            elif kind == 'catchup':
                self.preload(pargs, props, float(case.get('preload_gb', 4)) * scale, budget)
                self.load('prod', 'KvLoad', 'consume', {'topic': 'kv', 'consumers': consumers, 'group': 'kv-catchup',
                                                         'from': 'earliest', 'loop': 1}, cprops)
                result['meta']['consumers'] = consumers
            fixed_first = kind in ('tail', 'share') and fixed_rate and not calibrate
            if fixed_first:
                write_rate(self.rate_file, fixed_rate)
            self.sleep(o['warmup'] if not calibrate else max(10, o['warmup'] // 2))
            if calibrate:
                result['windows']['max'] = self.window('calib', max(10, o['measure'] // 3))
                return result
            if fixed_first:
                # consumers that fall behind in a flat-out window would carry the backlog into the latency numbers
                result['windows']['fixed'] = self.fixed_window(fixed_rate)
                write_rate(self.rate_file, 0)
                self.sleep(o['settle'])
                result['windows']['max'] = self.window('max', o['measure'])
            else:
                result['windows']['max'] = self.window('max', o['measure'])
                if kind != 'catchup' and fixed_rate:
                    write_rate(self.rate_file, fixed_rate)
                    self.sleep(o['settle'])
                    result['windows']['fixed'] = self.fixed_window(fixed_rate)
            return result
        finally:
            sampler.stop()
            kill_all()
            if self.cluster:
                self.cluster.stop()

    def fixed_window(self, fixed_rate):
        w = self.window('fixed', self.o['measure'])
        w['target_rps'] = fixed_rate
        if w.get('rps', 0) < 0.97 * fixed_rate:
            self.notes.append('fixed window: only %.0f of the %d per second asked for were done, so its latency is '
                              'that of an overloaded system' % (w.get('rps', 0), fixed_rate))
        if w.get('cons_rps') is not None and w['cons_rps'] < 0.97 * w.get('rps', 0):
            self.notes.append('fixed window: the consumers read %.0f/s while %.0f/s were written, so they were falling behind'
                              % (w['cons_rps'], w.get('rps', 0)))
        return w

    def preload(self, pargs, props, gb, budget):
        gb = min(gb, budget / 2.0 / (1 << 30))
        p = self.load('pre', 'KvLoad', 'produce', pargs, props)
        path = self.loads['pre'][1]
        end = time.time() + 1800
        while True:
            self.sleep(2)
            done = sum(r.get('b', 0) for r in read_jsonl(path))
            if done >= gb * (1 << 30):
                break
            if time.time() > end:
                raise Fail('preloading %.1f GB did not finish in 30 minutes (%.1f GB done)' % (gb, done / (1 << 30)))
        stop_procs([p])
        del self.loads['pre']
        self.groups['clients'].remove(p)
        self.notes.append('preloaded %.1f GB' % gb)
        time.sleep(3)

    def admin(self, parts, rf, scale):
        topics = scaled(self.case, 'topics', 200, scale)
        t0 = now_ms()
        r = self.cluster.tool('admin', {'topics': topics, 'parts': parts, 'rf': rf, 'batch': self.case.get('batch', 20),
                                        'rounds': self.case.get('rounds', 3)}, timeout=3600)
        t1 = now_ms()
        time.sleep(1.3)
        rows = [json.loads(l) for l in r.stdout.splitlines() if l.startswith('{') and 'create_ms' in l]
        if not rows:
            raise Fail('the admin load printed nothing: ' + (r.stderr or r.stdout)[-300:])
        w = {'t0': t0, 't1': t1, 'topics': topics, 'parts': parts}
        for k in ('create_ms', 'ready_ms', 'describe_ms', 'delete_ms'):
            w[k] = statistics.median(row[k] for row in rows)
        cpu = cpu_window(os.path.join(self.rdir, 'sample.jsonl'), t0, t1)
        secs = (t1 - t0) / 1000.0
        w['server_cpu_s'] = ((cpu.get('brokers') or 0) + (cpu.get('controller') or 0)) * secs
        log('    admin create=%sms ready=%sms delete=%sms' % (w['create_ms'], w['ready_ms'], w['delete_ms']))
        return w


def fnum(v):
    if v is None:
        return 'n/a'
    if isinstance(v, str):
        return v
    a = abs(v)
    if a >= 100000:
        return '{:,.0f}'.format(v)
    if a >= 100:
        return '%.0f' % v
    if a >= 10:
        return '%.1f' % v
    if a >= 1:
        return '%.2f' % v
    return '%.3f' % v


# ---------------------------------------------------------------- run

def options(args):
    quick = getattr(args, 'quick', False)
    probe = DATA
    while not os.path.exists(probe) and os.path.dirname(probe) != probe:      # the data dir may not exist yet
        probe = os.path.dirname(probe)
    free = shutil.disk_usage(probe).free
    budget = min(int(float(os.environ.get('KVBENCH_DISK_GB', '40')) * (1 << 30)), free // 2)
    if fs_type(DATA) == 'tmpfs':        # data in memory: leave room for the heaps and the page cache
        budget = min(budget, int(mem_gb() * 0.25 * (1 << 30)))
    return {
        'scale': args.scale,
        'warmup': args.warmup or (8 if quick else 45),
        'measure': args.measure or (8 if quick else 60),
        'settle': 3 if quick else 10,
        'heap': os.environ.get('KVBENCH_BROKER_HEAP') or heap_default(1 / 8.0, 8),
        'client_heap': os.environ.get('KVBENCH_CLIENT_HEAP') or heap_default(1 / 16.0, 4),
        'io_threads': args.io_threads, 'network_threads': args.network_threads,
        'disk_budget': budget,
    }


def pair(exp, v, fixed):
    """(server variant, client variant) for a variant of the experiment."""
    return (v, fixed) if exp['axis'] == 'server' else (fixed, v)


def done_ok(path):
    """--skip-done: a measurement counts as done when it worked (or was skipped on purpose); a failed one runs again."""
    try:
        r = json.load(open(path))
    except (OSError, ValueError):
        return False
    return bool(r.get('ok') or r.get('skip'))


def measure(case, sv, cv, rdir, lay, o, fixed_rate, calibrate=False, extra=None):
    shutil.rmtree(rdir, ignore_errors=True)
    os.makedirs(rdir)
    m = Measurement(case, sv, cv, rdir, lay, o)
    t0 = time.time()
    try:
        res = m.run(fixed_rate, calibrate)
        res['ok'] = True
    except Fail as e:
        res = {'ok': False, 'error': str(e), 'notes': m.notes, 'skip': str(e).startswith('skip:')}
        log('    %s' % e)
    except subprocess.CalledProcessError as e:
        res = {'ok': False, 'error': str(e), 'notes': m.notes}
        log('    FAILED: %s' % e)
    res.update({'case': case['name'], 'kind': case['kind'], 'server': sv.spec, 'client': cv.spec, 'seconds': round(time.time() - t0, 1)})
    res.update(extra or {})
    # the per-second files and broker logs are only needed again when something looks wrong
    with open(os.path.join(rdir, 'result.json'), 'w') as f:
        json.dump(res, f, indent=1)
    return res


def running_pid():
    try:
        with open(PIDFILE) as f:
            info = json.load(f)
        os.kill(info['pid'], 0)
        with open('/proc/%d/cmdline' % info['pid'], 'rb') as f:
            if b'kvbench' not in f.read():
                return None
        return info
    except (OSError, ValueError, KeyError):
        return None


def cmd_run(args):
    conf = Conf(args.conf)
    exp = conf.exp(args.exp)
    if args.bg:
        if running_pid():
            die('a run is already going (pid %d); "kvbench.py stop" ends it' % running_pid()['pid'])
        argv = [a for a in sys.argv[1:] if a != '--bg']
        os.makedirs(HOME, exist_ok=True)
        with open(RUNLOG, 'ab') as f:
            p = subprocess.Popen([sys.executable, os.path.abspath(__file__)] + argv, stdout=f, stderr=subprocess.STDOUT,
                                 stdin=subprocess.DEVNULL, start_new_session=True)
        print('started in the background (pid %d). Progress: tail -f %s' % (p.pid, RUNLOG))
        return
    if running_pid():
        die('a run is already going (pid %d); "kvbench.py stop" ends it' % running_pid()['pid'])
    vs = variants_of(conf, [args.exp])
    for v in vs.values():
        if not v.ready():
            die('variant %s is not set up (JDK %s, distribution %s): run "kvbench.py setup %s" first'
                % (v.spec, v.home or 'not found', v.dist, args.exp))
    all_cases = parse_cases(args.cases_file)
    names = args.cases or exp['cases'] or [n for n, c in all_cases.items() if c.get('default', '1') != '0']
    for n in names:
        if n not in all_cases:
            die('no case "%s" in %s (have: %s)' % (n, args.cases_file, ', '.join(all_cases)))
    lay = cpu_layout()
    o = options(args)
    rounds = args.rounds
    name = args.name or args.exp
    rundir = os.path.join(RESULTS, name)
    os.makedirs(rundir, exist_ok=True)
    with open(PIDFILE, 'w') as f:
        json.dump({'pid': os.getpid(), 'data': DATA}, f)

    def on_signal(*a):
        log('stopping: killing the cluster and the load processes')
        kill_all()
        shutil.rmtree(DATA, ignore_errors=True)
        try:
            os.remove(PIDFILE)
        except OSError:
            pass
        os._exit(130)
    for s in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        signal.signal(s, on_signal)
    fixed = vs[exp['fixed']]
    order = [vs[s] for s in exp['variants']]
    info = {'exp': args.exp, 'axis': exp['axis'], 'about': exp['about'], 'variants': exp['variants'], 'fixed': exp['fixed'],
            'baseline': exp['variants'][0], 'rounds': rounds, 'options': o, 'quick': bool(args.quick),
            'server_cpus': cpulist(lay[0]), 'client_cpus': cpulist(lay[1]), 'data': DATA, 'machine': machine_info(),
            'started': time.strftime('%Y-%m-%d %H:%M:%S %z'), 'cases': names,
            'variant_info': {s: {'kafka': v.version()[1], 'commit': v.commit(), 'java': java_version_line(v.home),
                                 'java_home': v.home, 'jvm_opts': ' '.join(([v.gc] if v.gc else []) + v.opts + v.broker_conf + v.features)}
                             for s, v in vs.items()}}
    with open(os.path.join(rundir, 'run.json'), 'w') as f:
        json.dump(info, f, indent=1)
    log('run %s: experiment %s (%s axis), %d variant(s) x %d round(s) x %d case(s); server cpus %s, client cpus %s'
        % (name, args.exp, exp['axis'], len(order), rounds, len(names), cpulist(lay[0]), cpulist(lay[1])))
    longest = 0
    for cname in names:
        case = all_cases[cname]
        cdir = os.path.join(rundir, cname)
        os.makedirs(cdir, exist_ok=True)
        rate = None
        if case['kind'] not in ('catchup', 'admin'):
            cpath = os.path.join(cdir, 'calib.json')
            if 'rate' in case:
                rate = scaled(case, 'rate', 0, o['scale'])
            elif os.path.exists(cpath) and args.skip_done:
                rate = json.load(open(cpath)).get('rate')
            else:
                sv, cv = pair(exp, order[0], fixed)
                log('%s: finding the load level on %s' % (cname, order[0].spec))
                res = measure(case, sv, cv, os.path.join(cdir, 'calib'), lay, o, None, calibrate=True)
                if res['ok']:
                    wm = res['windows']['max']
                    top = min(wm['rps'], wm.get('cons_rps') or wm['rps'])
                    rate = sig3(top * args.fixed_share)
                    json.dump({'rate': rate, 'max_rps': top}, open(cpath, 'w'))
                    log('%s: fixed-rate windows will run at %s per second (%d%% of what %s did flat out)'
                        % (cname, '{:,}'.format(rate), args.fixed_share * 100, order[0].spec))
                elif not res.get('skip'):
                    log('%s: could not find the load level on %s; only the flat-out window will run' % (cname, order[0].spec))
        for rnd in range(1, rounds + 1):
            seq = order if rnd % 2 == 1 else list(reversed(order))      # mirrored, so slow drift cancels out
            for v in seq:
                rdir = os.path.join(cdir, v.spec, 'r%d' % rnd)
                if args.skip_done and done_ok(os.path.join(rdir, 'result.json')):
                    continue
                if args.until and time.time() + longest > args.until:
                    log('no time left before the deadline: stopping here (--skip-done continues)')
                    build_report(rundir)
                    return
                t_begin = time.time()
                sv, cv = pair(exp, v, fixed)
                log('%s  %s  round %d/%d' % (cname, v.spec, rnd, rounds))
                measure(case, sv, cv, rdir, lay, o, rate, extra={'variant': v.spec, 'round': rnd})
                longest = max(longest, time.time() - t_begin)
                if not args.keep_raw:
                    for junk in glob.glob(os.path.join(rdir, 'load-*.jsonl')) + glob.glob(os.path.join(rdir, 'jmx-*.jsonl')) \
                            + [os.path.join(rdir, 'sample.jsonl')]:
                        try:
                            os.remove(junk)
                        except OSError:
                            pass
        build_report(rundir)
    path = build_report(rundir)
    try:
        os.remove(PIDFILE)
    except OSError:
        pass
    log('report: ' + path)


def cmd_check(args):
    """Every variant once: does the cluster start, does load go through. Numbers here mean nothing."""
    conf = Conf(args.conf)
    names = exp_names(conf, args.exps)
    vs = variants_of(conf, names)
    lay = cpu_layout()
    args.scale, args.warmup, args.measure, args.quick = min(args.scale, 0.25), 6, 6, True
    o = options(args)
    case = {'name': 'check', 'kind': 'tail', 'size': '1024', 'parts': '8', 'producers': '1', 'consumers': '1'}
    pairs = collections.OrderedDict()
    for n in names:
        e = conf.exp(n)
        for spec in e['variants']:
            sv, cv = pair(e, vs[spec], vs[e['fixed']])
            pairs[(sv.spec, cv.spec)] = (sv, cv)
    rundir = os.path.join(RESULTS, '_check')
    shutil.rmtree(rundir, ignore_errors=True)
    rows = []
    for (ss, cs), (sv, cv) in pairs.items():
        for v in (sv, cv):
            if not v.ready():
                die('variant %s is not set up: run "kvbench.py setup" first' % v.spec)
        log('check: server %s, client %s' % (ss, cs))
        res = measure(case, sv, cv, os.path.join(rundir, ss + '__' + cs), lay, o, 2000)
        w = res.get('windows', {}).get('max', {})
        rows.append((ss, cs, 'ok' if res['ok'] and w.get('rps', 0) > 0 and w.get('cons_rps', 0) > 0 else 'FAILED',
                     sv.version()[1], java_major(sv.home), res.get('meta', {}).get('broker_jvm_flags', ''),
                     res.get('error', '') or ('%s rec/s in, %s out' % (fnum(w.get('rps')), fnum(w.get('cons_rps'))))))
    print()
    print('%-16s %-12s %-7s %-16s %-4s %s' % ('server', 'client', 'result', 'kafka', 'java', 'detail'))
    for r in rows:
        print('%-16s %-12s %-7s %-16s %-4s %s' % (r[0], r[1], r[2], r[3], r[4], r[6]))
    print()
    for r in rows:
        print('%-16s broker JVM flags: %s' % (r[0], r[5]))
    bad = [r for r in rows if r[2] != 'ok']
    print('\n%d of %d combinations work.%s' % (len(rows) - len(bad), len(rows), '' if not bad else ' See the detail column.'))
    with open(os.path.join(rundir, 'check.json'), 'w') as f:
        json.dump(rows, f, indent=1)
    if bad:
        sys.exit(1)


# ---------------------------------------------------------------- report

# (window, key, label, which way is better)
METRICS = [
    ('max', 'rps', 'records/s', 'high'),
    ('max', 'mbps', 'MB/s', None),
    ('max', 'cons_rps', 'records/s consumed', 'high'),
    ('max', 'n2ps', 'transactions/s', 'high'),
    ('max', 'broker_cores', 'broker CPU cores used', None),
    ('max', 'cores_per_mrps', 'broker cores per 1M records/s', 'low'),
    ('max', 'cores_per_gbps', 'broker cores per GB/s', None),
    ('max', 'client_cores', 'client CPU cores used', None),
    ('max', 'handler_idle', 'request handler idle (0..1)', None),
    ('max', 'alloc_b_rec', 'broker bytes allocated per record', 'low'),
    ('max', 'gc_pause_ms_s', 'broker GC pause ms per second', 'low'),
    ('max', 'req_total_ms', 'request total time, mean ms (broker metric)', None),
    ('max', 'req_local_ms', 'request local time, mean ms (broker metric)', None),
    ('fixed', 'rps', 'records/s done (should equal the target)', None),
    ('fixed', 'p50', 'latency p50 ms', 'low'),
    ('fixed', 'p99', 'latency p99 ms', 'low'),
    ('fixed', 'p999', 'latency p99.9 ms', 'low'),
    ('fixed', 'cons_p50', 'end-to-end latency p50 ms', 'low'),
    ('fixed', 'cons_p99', 'end-to-end latency p99 ms', 'low'),
    ('fixed', 'cons_p999', 'end-to-end latency p99.9 ms', 'low'),
    ('fixed', 'c_p50', 'transaction commit p50 ms', 'low'),
    ('fixed', 'c_p99', 'transaction commit p99 ms', 'low'),
    ('fixed', 'broker_cores', 'broker CPU cores used', 'low'),
    ('fixed', 'client_cores', 'client CPU cores used', 'low'),
    ('fixed', 'alloc_b_rec', 'broker bytes allocated per record', 'low'),
    ('fixed', 'gc_pause_ms_s', 'broker GC pause ms per second', 'low'),
    ('fixed', 'gc_max_pause_ms', 'broker longest GC pause ms', None),
    ('fixed', 'heap_after_mb', 'broker heap after GC, MB', 'low'),
    ('admin', 'create_ms', 'create topics, ms', 'low'),
    ('admin', 'ready_ms', 'create topics until every partition has a leader, ms', 'low'),
    ('admin', 'describe_ms', 'list and describe topics, ms', 'low'),
    ('admin', 'delete_ms', 'delete topics, ms', 'low'),
    ('admin', 'server_cpu_s', 'broker + controller CPU seconds', 'low'),
]
CLIENT_AXIS_LOW = {'client_cores'}


def machine_info():
    info = {'host': platform.node(), 'kernel': platform.release(), 'mem_gb': round(mem_gb(), 1), 'cpus': len(os.sched_getaffinity(0))}
    try:
        out = subprocess.run(['lscpu'], capture_output=True, text=True).stdout
        for key in ('Model name', 'Socket(s)', 'Core(s) per socket', 'Thread(s) per core', 'NUMA node(s)', 'Hypervisor vendor'):
            m = re.search(r'^%s:\s*(.+)$' % re.escape(key), out, re.M)
            if m:
                info[key] = m.group(1).strip()
    except Exception:
        pass
    try:
        with open('/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor') as f:
            info['governor'] = f.read().strip()
    except OSError:
        pass
    try:
        info['loadavg'] = open('/proc/loadavg').read().split()[0]
    except OSError:
        pass
    return info


def verdict(base, mine, better):
    """How a variant's rounds compare with the baseline's. Returns (delta %, word)."""
    if not base or not mine:
        return None, ''
    mb, mv = statistics.median(base), statistics.median(mine)
    if mb == 0:
        return None, ''
    d = (mv - mb) / abs(mb) * 100.0
    if len(base) < 3 or len(mine) < 3:
        return d, 'too few rounds'
    overlap = not (min(mine) > max(base) or max(mine) < min(base))
    noise = max((max(base) - min(base)) / abs(mb), (max(mine) - min(mine)) / abs(mv) if mv else 0) * 100.0
    if overlap or abs(d) < 2.0:
        return d, 'noise'
    word = 'DIFFERENT' if abs(d) >= 1.5 * noise else 'probably different'
    if better:
        worse = (d < 0) if better == 'high' else (d > 0)
        word += ' (worse)' if worse else ' (better)'
    return d, word


def load_results(rundir):
    """case -> variant -> [result per round]"""
    out = collections.OrderedDict()
    info = json.load(open(os.path.join(rundir, 'run.json')))
    for cname in info['cases']:
        for spec in info['variants']:
            for path in sorted(glob.glob(os.path.join(rundir, cname, spec, 'r*', 'result.json'))):
                try:
                    out.setdefault(cname, collections.OrderedDict()).setdefault(spec, []).append(json.load(open(path)))
                except ValueError:
                    pass
    return info, out


BRIEF = {('max', 'rps'), ('max', 'cons_rps'), ('max', 'n2ps'), ('max', 'cores_per_mrps'), ('max', 'client_cores'),
         ('max', 'alloc_b_rec'), ('fixed', 'p50'), ('fixed', 'p99'), ('fixed', 'cons_p99'), ('fixed', 'c_p99'),
         ('fixed', 'broker_cores'), ('fixed', 'gc_pause_ms_s'), ('fixed', 'alloc_b_rec'), ('fixed', 'heap_after_mb'),
         ('admin', 'create_ms'), ('admin', 'ready_ms'), ('admin', 'delete_ms'), ('admin', 'server_cpu_s')}


def build_report(rundir, brief=False):
    info, results = load_results(rundir)
    base = info['baseline']
    L, summary = [], []
    low_extra = CLIENT_AXIS_LOW if info['axis'] == 'client' else set()
    kinds = {c: next((r.get('kind') for rs in byv.values() for r in rs), None) for c, byv in results.items()}
    for cname, byv in results.items():
        L.append('')
        L.append('=' * 100)
        L.append('CASE %s' % cname)
        if brief:
            L.append('%-5s %-46s %s' % ('', '', ' '.join('%-24s' % v for v in info['variants']).rstrip()))
        try:
            calib = json.load(open(os.path.join(rundir, cname, 'calib.json')))
            L.append('fixed-rate windows: %s per second (the baseline did %s flat out while the load level was looked for)'
                     % ('{:,}'.format(calib['rate']), fnum(calib['max_rps'])))
        except (OSError, ValueError):
            pass
        for spec, rs in byv.items():
            bad = [r for r in rs if not r.get('ok')]
            for r in bad:
                L.append('  %s round %s: %s' % (spec, r.get('round'), r.get('error')))
            for r in rs:
                for n in r.get('notes') or []:
                    L.append('  NOTE %s round %s: %s' % (spec, r.get('round'), n))
        for win, key, label, better in METRICS:
            if key in low_extra and not better:
                better = 'low'
            vals = collections.OrderedDict()
            for spec in info['variants']:
                xs = [r['windows'][win].get(key) for r in byv.get(spec, []) if r.get('ok') and win in r.get('windows', {})]
                xs = [x for x in xs if x is not None]
                if xs:
                    vals[spec] = xs
            if not vals or all(max(x) == 0 for x in vals.values()):
                continue
            unit = {'commits': 'commits', 'admin': 'topics'}.get(kinds.get(cname), 'records')
            label = label.replace('records', unit).replace('per record', 'per ' + unit[:-1])
            if brief and (win, key) not in BRIEF:
                # still judged, so the summary on top is complete, but the table is left out
                for spec, xs in vals.items():
                    if spec != base:
                        d, word = verdict(vals.get(base), xs, better)
                        if better and word.startswith(('DIFFERENT', 'probably')):
                            summary.append((abs(d), '%-16s %-6s %-44s %-16s %+7.1f%%  %s' % (cname, win, label, spec, d, word)))
                continue
            if brief:
                # one line per metric: median, change against the baseline, verdict mark, spread over the rounds
                cells = []
                for spec in info['variants']:
                    xs = vals.get(spec)
                    if not xs:
                        cells.append('%-24s' % 'n/a')
                        continue
                    med = statistics.median(xs)
                    spread = (max(xs) - min(xs)) / abs(med) * 100 if med else 0
                    if spec == base:
                        cells.append('%-24s' % ('%s (%.0f%%)' % (fnum(med), spread)))
                        continue
                    d, word = verdict(vals.get(base), xs, better)
                    mark = '!' if word.startswith('DIFFERENT') else '?' if word.startswith('probably') else ''
                    cells.append('%-24s' % ('%s %s%s (%.0f%%)' % (fnum(med), '' if d is None else '%+.1f%%' % d, mark, spread)))
                    if better and mark:
                        summary.append((abs(d), '%-16s %-6s %-44s %-16s %+7.1f%%  %s' % (cname, win, label, spec, d, word)))
                L.append('%-5s %-46s %s' % (win, label[:46] + {'high': ' ^', 'low': ' v'}.get(better, ''), ' '.join(cells).rstrip()))
                continue
            L.append('')
            L.append('%s / %s window / %s%s' % (cname, win, label, {'high': '  (higher is better)', 'low': '  (lower is better)'}.get(better, '')))
            L.append('  %-18s %12s %25s %8s %10s  %s' % ('variant', 'median', 'min .. max', 'spread', 'vs ' + base, ''))
            for spec, xs in vals.items():
                med = statistics.median(xs)
                spread = (max(xs) - min(xs)) / abs(med) * 100 if med else 0
                d, word = (None, 'baseline') if spec == base else verdict(vals.get(base), xs, better)
                L.append('  %-18s %12s %25s %7.1f%% %10s  %s' % (spec, fnum(med), '%s .. %s' % (fnum(min(xs)), fnum(max(xs))), spread,
                                                                 '' if d is None else '%+.1f%%' % d, word))
                if better and word.startswith(('DIFFERENT', 'probably')):
                    summary.append((abs(d), '%-16s %-6s %-44s %-16s %+7.1f%%  %s' % (cname, win, label, spec, d, word)))
    H = ['kvbench report: %s' % os.path.basename(rundir), '']
    H.append('experiment : %s (%s axis)  %s' % (info['exp'], info['axis'], info.get('about', '')))
    H.append('variants   : %s' % ' '.join(info['variants']))
    H.append('baseline   : %s (first in the list)' % base)
    H.append('%-11s: %s' % ('clients' if info['axis'] == 'server' else 'servers', info['fixed'] + ' in every measurement'))
    H.append('rounds     : %d per variant, order mirrored every other round; every measurement on a fresh cluster' % info['rounds'])
    o = info['options']
    H.append('timing     : warm-up %ds, each window %ds%s' % (o['warmup'], o['measure'], '   ** QUICK TRIAL: the numbers below are not meaningful **' if info.get('quick') else ''))
    H.append('sizing     : scale %s, broker heap %s, client heap %s, server cpus %s, client cpus %s'
             % (o['scale'], o['heap'], o['client_heap'], info['server_cpus'], info['client_cpus']))
    H.append('data dir   : %s' % info['data'])
    H.append('machine    : %s' % ', '.join('%s=%s' % kv for kv in info['machine'].items()))
    H.append('started    : %s' % info['started'])
    H.append('')
    H.append('VARIANTS')
    for spec, vi in info['variant_info'].items():
        H.append('  %-16s kafka %s  [%s]' % (spec, vi['kafka'], vi['commit']))
        H.append('  %-16s %s  %s' % ('', vi['java'], ('extra options: ' + vi['jvm_opts']) if vi['jvm_opts'] else ''))
    H.append('')
    H.append('HOW TO READ')
    H.append('  max window   : the load runs flat out. Throughput, and how much broker CPU one unit of work costs.')
    H.append('  fixed window : every variant gets the same rate, so latency, CPU and GC can be compared directly.')
    H.append('                 Latency is counted from the moment a record was due, so a stalled broker shows up.')
    H.append('  spread       : (max - min) / median over the rounds of one variant: the noise of this machine.')
    H.append('  verdict      : "noise" when the rounds of the two variants overlap or the medians differ by less than 2%.')
    H.append('                 "DIFFERENT" when they do not overlap and the gap is at least 1.5 times the larger spread.')
    H.append('  If client cores are close to the number of client CPUs, the max window measured the clients, not the broker.')
    H.append('')
    H.append('DIFFERENCES THAT LOOK REAL (largest first)')
    if summary:
        H.append('  %-16s %-6s %-44s %-16s %8s' % ('case', 'window', 'metric', 'variant', 'vs base'))
        for _, line in sorted(summary, key=lambda x: -x[0]):
            H.append('  ' + line)
    else:
        H.append('  none' + (' (fewer than 3 rounds: no verdicts)' if info['rounds'] < 3 else ''))
    if brief:
        H.insert(1, '(brief: the summary covers every metric, the tables only the main ones; the full report is kvbench-report.txt)')
        H.insert(2, '(a cell is: median, change against the baseline, ! = DIFFERENT, ? = probably different, and in brackets the spread '
                    'over the rounds; ^ higher is better, v lower is better)')
    path = os.path.join(rundir, 'kvbench-brief.txt' if brief else 'kvbench-report.txt')
    with open(path, 'w') as f:
        f.write('\n'.join(H + L) + '\n')
    return path


def latest_run():
    runs = [d for d in glob.glob(os.path.join(RESULTS, '*')) if os.path.exists(os.path.join(d, 'run.json'))]
    if not runs:
        die('no runs under ' + RESULTS)
    return max(runs, key=os.path.getmtime)


def cmd_report(args):
    rundir = os.path.join(RESULTS, args.run) if args.run else latest_run()
    print(build_report(rundir))
    if args.brief:
        print(build_report(rundir, brief=True))


# ---------------------------------------------------------------- preflight, stop

def cmd_preflight(args):
    conf = Conf(args.conf)
    lay = cpu_layout()
    print('machine     : %s' % ', '.join('%s=%s' % kv for kv in machine_info().items()))
    print('server cpus : %s (%d)   client cpus: %s (%d)' % (cpulist(lay[0]), len(lay[0]), cpulist(lay[1]), len(lay[1])))
    o = options(args)
    print('heaps       : broker %s, clients %s' % (o['heap'], o['client_heap']))
    print('data dir    : %s (%s, %.1f GB budget per measurement)' % (DATA, fs_type(DATA) or '?', o['disk_budget'] / (1 << 30)))
    print('home        : %s' % HOME)
    print()
    print('JDKs')
    for name in conf.jdk:
        h = conf.java_home(name)
        print('  %-4s %s' % (name, ('%s   %s' % (h, java_version_line(h))) if h else 'NOT FOUND: set the path under [jdk] in matrix.conf'))
    print()
    print('Kafka distributions')
    for name, src in conf.kafka.items():
        d = os.path.abspath(os.path.expanduser(src[4:])) if src.startswith('dir:') else os.path.join(HOME, 'dists', name)
        print('  %-6s %-12s %s' % (name, src, 'ready' if os.path.exists(os.path.join(d, 'bin', 'kafka-server-start.sh')) else 'not there yet (setup gets it)'))
    print()
    print('Experiments')
    for name, e in conf.exps.items():
        print('  %-16s %s axis: %s   (the other side: %s)' % (name, e['axis'], ' '.join(e['variants']), e['fixed']))
    others = []
    for p in glob.glob('/proc/[0-9]*/cmdline'):
        try:
            cmd = open(p, 'rb').read().decode(errors='replace').replace('\0', ' ')
        except OSError:
            continue
        if ('kafka.Kafka' in cmd or 'gradle' in cmd.lower() or 'ducktape' in cmd) and 'kvbench' not in cmd:
            others.append(cmd[:110])
    if others:
        print('\nWARNING: other work is running on this machine; it will distort the numbers:')
        for c in others[:8]:
            print('  ' + c)
    if not shutil.which('taskset'):
        print('\nWARNING: taskset not found: brokers and clients will not be pinned to separate CPUs')


def cmd_stop(args):
    info = running_pid()
    if info:
        try:
            os.kill(info['pid'], signal.SIGTERM)
        except OSError:
            pass
        for _ in range(100):
            if not running_pid():
                break
            time.sleep(0.3)
    marker = os.path.join(HOME, '')
    killed = 0
    for p in glob.glob('/proc/[0-9]*/cmdline'):
        pid = int(p.split('/')[2])
        if pid == os.getpid():
            continue
        try:
            cmd = open(p, 'rb').read().decode(errors='replace')
        except OSError:
            continue
        if marker in cmd and ('kafka.Kafka' in cmd or 'KvLoad' in cmd or 'KvShare' in cmd):
            try:
                os.kill(pid, signal.SIGKILL)
                killed += 1
            except OSError:
                pass
    shutil.rmtree(DATA, ignore_errors=True)
    try:
        os.remove(PIDFILE)
    except OSError:
        pass
    print('stopped' + (' (%d leftover processes killed)' % killed if killed else ''))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--conf', default=os.path.join(HERE, 'matrix.conf'), help='releases, JDKs and experiments (default: matrix.conf)')
    ap.add_argument('--cases-file', default=os.path.join(HERE, 'cases.conf'))
    sub = ap.add_subparsers(dest='cmd')

    def sizing(p):
        p.add_argument('--scale', type=float, default=1.0, help='multiply partitions, clients and data sizes (small machines)')
        p.add_argument('--warmup', type=int, help='seconds of load before the first window (default 45)')
        p.add_argument('--measure', type=int, help='seconds per measured window (default 60)')
        p.add_argument('--io-threads', type=int)
        p.add_argument('--network-threads', type=int)
        p.add_argument('--quick', action='store_true', help='8 second phases: only to see that things run')
    p = sub.add_parser('preflight')
    sizing(p)
    p = sub.add_parser('setup')
    p.add_argument('exps', nargs='*')
    p.add_argument('--rebuild', action='store_true', help='fetch and build the git: releases again')
    p.add_argument('--no-build', action='store_true', help='only download and compile; leave the git: releases for later')
    p = sub.add_parser('check')
    p.add_argument('exps', nargs='*')
    sizing(p)
    p = sub.add_parser('run')
    p.add_argument('exp')
    p.add_argument('cases', nargs='*')
    p.add_argument('--name', help='name of the result directory (default: the experiment name)')
    p.add_argument('--rounds', type=int, default=3)
    p.add_argument('--fixed-share', type=float, default=0.5, help='fixed-rate windows run at this share of the baseline maximum')
    p.add_argument('--skip-done', action='store_true', help='continue an interrupted run')
    p.add_argument('--keep-raw', action='store_true', help='keep the per-second files of every measurement')
    p.add_argument('--bg', action='store_true', help='run in the background, log to ~/kvbench/run.log')
    p.add_argument('--until', type=float, help='epoch seconds: start no measurement that would end after this')
    sizing(p)
    p = sub.add_parser('report')
    p.add_argument('run', nargs='?')
    p.add_argument('--brief', action='store_true', help='also write kvbench-brief.txt: the summary and the main tables only')
    sub.add_parser('stop')
    args = ap.parse_args()
    if not args.cmd:
        ap.print_help()
        return
    try:
        {'preflight': cmd_preflight, 'setup': cmd_setup, 'check': cmd_check, 'run': cmd_run, 'report': cmd_report,
         'stop': cmd_stop}[args.cmd](args)
    except KeyboardInterrupt:
        kill_all()
        shutil.rmtree(DATA, ignore_errors=True)
        sys.exit(130)
    finally:
        kill_all()


if __name__ == '__main__':
    main()
