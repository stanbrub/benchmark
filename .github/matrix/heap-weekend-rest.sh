# Remaining rows of heap-weekend.sh, after GitHub stopped run 47437431933 at row 7 ("repository invocation blocked")
#
# Rows 1-6 (passes 1 and 2) finished and uploaded. This runs passes 3-5 of the same matrix: same image, options and
# labels, so the results add to the existing heap_*_1204 sets and each ends up with 5 full passes. The set order
# continues the original rotation from row 7. About 36 hours.
#
# See heap-weekend.sh for what the sets test.
#
# TSV columns: run_type, run_label, docker_image, test_package, test_class_list,
#              test_iterations, scale_row_count, distribution, config_options
EXPECTED_COMBOS=9

RTYP='adhoc'
IMG=ghcr.io/deephaven/server@sha256:c50eb0e7a70bbb380c532b6e38ae3131493bf5108bf091d7a60c7ba9eb4ff425
PKG=io.deephaven.benchmark.tests.standard
CLS='*'
ITERS=1
ROWSM=10
DIST=random
BASE='-Xmx24g -XX:MaxGCPauseMillis=100 -XX:+UseStringDeduplication'

LABELS=(heap_plain_1204 heap_xms_1204 heap_xmspre_1204)
OPTS=("$BASE" "$BASE -Xms24g" "$BASE -Xms24g -XX:+AlwaysPreTouch")

# emit <label> <config options>
row() { echo -e "$RTYP\t$1\t$IMG\t$PKG\t$CLS\t$ITERS\t$ROWSM\t$DIST\t$2"; }

# passes 3-5 (0-based 2-4) of heap-weekend.sh
for i in 2 3 4; do
  for j in 0 1 2; do
    k=$(( (i + j) % 3 ))
    row "${LABELS[$k]}" "${OPTS[$k]}"
  done
done
