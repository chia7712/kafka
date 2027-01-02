"""Tables for run.sh: `compare.py cleaner DIR` (seconds per clean, median of each round) and `compare.py memory DIR`."""
import collections
import glob
import os
import re
import statistics as st
import sys

what, top = sys.argv[1:3]
if what == 'cleaner':
    found = collections.defaultdict(list)
    for path in sorted(glob.glob(os.path.join(top, 'compaction-*-*-?.log'))):
        side, case = os.path.basename(path).split('-')[2], None
        for line in open(path):
            if m := re.search(r'\[\d+/\d+\] ([\w-]+): ', line):
                case = m[1]
            if m := re.search(r'measure +\d+: ([\d.]+) s', line) or re.search(r'kc\d+-0: .* in ([\d.]+) s,(?!.*warm-up)', line):
                found[case, side, path].append(float(m[1]))
    print('log cleaner, seconds, one number per round (median of the round)')
    for case in dict.fromkeys(k[0] for k in found):
        r = {s: [st.median(v) for k, v in sorted(found.items()) if k[:2] == (case, s)] for s in ('off', 'thp')}
        if all(r.values()):
            a, b = (st.median(r[s]) for s in ('off', 'thp'))
            print(f"  {case:10} off {r['off']} thp {r['thp']}  time {100 * (b / a - 1):+.1f}%")
elif what == 'disk':
    # /proc/diskstats every 10 s: time, sectors read, sectors written, ms busy
    rows = [list(map(int, l.split())) for l in open(os.path.join(top, 'disk.txt'))]
    start = int(open(os.path.join(top, 'kvbench-start')).read())
    for name, part in (('cleaner', [r for r in rows if r[0] < start]), ('kvbench', [r for r in rows if r[0] >= start])):
        if len(part) > 1:
            a, b = part[0], part[-1]
            secs = b[0] - a[0]
            print(f'disk during {name}: read {(b[1] - a[1]) * 512 / 1e6 / secs:.0f} MB/s, written {(b[2] - a[2]) * 512 / 1e6 / secs:.0f} MB/s, '
                  f'busy {(b[3] - a[3]) / 10 / secs:.0f}% of {secs} s')
else:
    seen = collections.defaultdict(list)
    for line in open(os.path.join(top, 'memory.txt')):
        p = line.split()
        if len(p) == 4:
            seen[p[0], p[1]].append((int(p[2]), int(p[3])))
    print('memory, MB: process and max heap, side, samples, resident median and highest, huge pages median and highest')
    for (kind, side), v in sorted(seen.items()):
        rss, huge = zip(*v)
        print(f'  {kind:18} {side:4} {len(v):5}  {st.median(rss):7.0f} {max(rss):6}  {st.median(huge):7.0f} {max(huge):6}')
