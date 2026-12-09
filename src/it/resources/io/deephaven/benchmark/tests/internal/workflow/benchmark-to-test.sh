#!/bin/bash

# This script takes nightly sets (like those stored in the GCloud bucket under nightly/deephaven) and minimizes them
# into the PublishTest data that is checked into the project. Each night's runs are merged into one run, and only the
# results and platform files are kept, since publish.py doesn't load metrics.
#
# Usage: benchmark-to-test.sh <nightly-deephaven-dir>
# ex. benchmark-to-test.sh /data/Deephaven/deephaven-edge/data/deephaven-benchmark/nightly/deephaven

set -o errexit
set -o pipefail

if [[ $# != 1 ]]; then
  echo "$0: Missing nightly directory argument"
  exit 1
fi

SRC=$1
DST=$(dirname "$0")/it-deephaven-benchmark/nightly/deephaven

rm -rf "${DST}"
python3 - "${SRC}" "${DST}" <<'PY'
import csv, gzip, glob, os, sys
src, dst = sys.argv[1], sys.argv[2]
nights = ['2026-11-%02d' % d for d in range(16, 24)]  # 43.0-SNAPSHOT until 11-20, 44.0-SNAPSHOT from 11-21
every = ['Where- 2 Filters -Static', 'WhereOneOf- 2 Filters -Inc', 'WhereNotIn- 1 Filter Col -Static', 'ParquetWrite- Lz4Raw Multi Col -Static',
    'S3ParquetRead- No Codec Multi Col -Static', 'AsOfJoin- Join On 2 Cols -Static', 'ReverseAsOfJoin- Join On 2 Cols -Static',
    'VarBy- 2 Groups 10K Unique Combos -Static', 'SelectDistinct- 2 Groups 10K Unique Combos -Static', 'Vector- 5 Calcs 1M Groups Dense Data -Static',
    'CumCombo- 6 Ops No Groups -Static', 'MedianBy- No Groups -Static', 'RollingGroupTick- 2 Groups 10K Unique Combos -Inc']
# Benchmarks kept only on some nights to stage obsolete, new, and new since the release
staged = {'CumSum- No Groups 1 Col -Static': nights[:7], 'SelectDistinct- 1 Group 100 Unique Vals -Static': nights[7:],
    'VarBy- 1 Group 100 Unique Vals -Static': nights[5:]}
# Merge each night's runs (one for single-run benchmarks, five for Iterate ones) into one run, named after the first
for n in nights:
    runs = sorted(glob.glob(f'{src}/{n}/run-*'))
    header, sel = None, []
    for r in runs:
        res = list(csv.reader(gzip.open(f'{r}/benchmark-results.csv.gz', 'rt')))
        header = header or res[0]
        sel += [x for x in res[1:] if x[0] in every or n in staged.get(x[0], [])]
    out = f'{dst}/{n}/{os.path.basename(runs[0])}'
    os.makedirs(out, exist_ok=True)
    with open(f'{out}/benchmark-results.csv', 'w', newline='') as f: csv.writer(f, lineterminator='\n').writerows([header] + sel)
    with open(f'{out}/benchmark-platform.csv', 'w') as f: f.write(gzip.open(f'{runs[0]}/benchmark-platform.csv.gz', 'rt').read())
PY
echo "Wrote $(find "${DST}" -name 'run-*' -type d | wc -l) runs to ${DST}"
