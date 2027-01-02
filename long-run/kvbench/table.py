"""把目前量到的結果濃縮成一張表，寫進 check run 的進度：機器中途被關掉也還看得到數字。用法: table.py <results 目錄>"""
import glob
import json
import os
import statistics
import sys

COLS = (('max', 'rps'), ('max', 'cores_per_mrps'), ('max', 'client_cores'), ('max', 'alloc_b_rec'), ('fixed', 'p50'), ('fixed', 'p99'),
        ('fixed', 'p999'), ('fixed', 'broker_cores'), ('fixed', 'gc_pause_ms_s'), ('fixed', 'heap_after_mb'))
rows = {}
for path in glob.glob(os.path.join(sys.argv[1], '*', '*', '*', 'r*', 'result.json')):
    exp, case, variant = path.split(os.sep)[-5:-2]
    if exp.startswith('_') or case == 'calib':
        continue
    try:
        r = json.load(open(path))
    except (OSError, ValueError):
        continue
    rows.setdefault((exp, case, variant), []).append((os.path.getmtime(path), r))
if rows:
    print('每格是中位數，全速筆數後面的括號是各輪的最小到最大\n')
    print('| 負載 | 版本 | 輪 | 全速 /s | broker 核/百萬 | client 核 | bytes/筆 | p50 | p99 | p99.9 | broker 核 | GC ms/s | heap MB |')
    print('|' + '---|' * 13)
order = sorted(rows, key=lambda k: min(t for t, _ in rows[k]))
seen = {}
for k in order:
    seen.setdefault(k[:2], len(seen))
for k in sorted(order, key=lambda k: (seen[k[:2]], order.index(k))):
    ok = [r for _, r in rows[k] if r.get('ok')]
    cells = []
    for win, col in COLS:
        v = [r['windows'][win][col] for r in ok if (r.get('windows', {}).get(win) or {}).get(col) is not None]
        c = '%.4g' % statistics.median(v) if v and col != 'rps' else '%.0f' % statistics.median(v) if v else '-'
        cells.append(c + (' (%.0f..%.0f)' % (min(v), max(v)) if v and col == 'rps' else ''))
    if any(r.get('windows', {}).get('admin') for r in ok):
        a = [r['windows']['admin'] for r in ok]
        cells = [' '.join('%s=%.4g' % (c, statistics.median(x[c] for x in a)) for c in a[0] if c not in ('t0', 't1') and all(isinstance(x.get(c), (int, float)) for x in a))]
    print('| %s | %s | %d/%d | %s |' % (k[1], k[2], len(ok), len(rows[k]), ' | '.join(cells)))
