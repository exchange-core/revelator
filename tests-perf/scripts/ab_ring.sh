#!/bin/bash
# A/B of how the ring is read on Revelator 0.7: a long[] (baseline: main), Ring through Unsafe over a long[] on the heap
# or memory off it (ring-heap, ring-native), Ring through FFM with its checks (ffm-heap, ffm-native) and through FFM
# with a constant segment over all memory off the heap and unaligned access (ffmall-heap, ffmall-native).
# Usage: ab_ring.sh <out>, next to baseline/lib, ring/lib, ffm/lib and ffmall/lib (all jars of tests-perf each).
# Defaults are CPUs as on rhel-lat with HT on: JVM on 1,3 and memory of node 1, threads on the isolated 5..15.
#   VARIANTS   the variants to run (default: those whose lib is here); a variant ending in +tf runs with
#              -XX:+TrustFinalNonStaticFields, so the JIT takes final fields of constant objects for constants
#   JAVA       the java binary (default: java on the PATH)
#   JVM_OPTS   extra JVM options, Epsilon for example: -XX:+UnlockExperimentalVMOptions -XX:+UseEpsilonGC
#   HEAP       -Xms/-Xmx (default 4g)
#   PIN        what the JVM runs under (default: taskset -c 1,3 numactl --membind=1)
#   CPUS2      publisher and consumer of UNICAST and PIPELINE3_1T (default 5,7)
#   CPUS6      publisher and five consumers of SHARDED4 and MULTICAST (default 5,7,9,11,13,15)
#   REPS       repetitions (default 3)
#   SCENARIOS  the scenarios to run (default: UNICAST PIPELINE3_1T SHARDED4 MULTICAST)
# Summary: python3 ab_summarize.py <out>/results.csv baseline ring-heap ring-native ffm-heap ffm-native ...
cd "$(dirname "$0")"
OUT=${1:-results}
JAVA=${JAVA:-java}
HEAP=${HEAP:-4g}
PIN=${PIN:-"taskset -c 1,3 numactl --membind=1"}
CPUS2=${CPUS2:-5,7}
CPUS6=${CPUS6:-5,7,9,11,13,15}
REPS=${REPS:-3}
SCENARIOS=${SCENARIOS:-"UNICAST PIPELINE3_1T SHARDED4 MULTICAST"}
mkdir -p "$OUT"
if [ -z "$VARIANTS" ]; then
  VARIANTS=""
  [ -d baseline/lib ] && VARIANTS="$VARIANTS baseline"
  for l in ring ffm ffmall; do
    [ -d $l/lib ] && VARIANTS="$VARIANTS $l-heap $l-native"
  done
fi
"$JAVA" -version 2>&1 | head -1 > "$OUT/java.txt"
echo "VARIANTS=$VARIANTS JVM_OPTS=$JVM_OPTS HEAP=$HEAP PIN=$PIN CPUS2=$CPUS2 CPUS6=$CPUS6 SCENARIOS=$SCENARIOS" >> "$OUT/java.txt"
run() { # variant label scenario cpus extra...
  local v=$1 label=$2 sc=$3 cpus=$4; shift 4
  [[ " $SCENARIOS " == *" $sc "* ]] || return 0
  local base=${v%+tf} extra=""
  [ "$base" != "$v" ] && extra="-XX:+UnlockExperimentalVMOptions -XX:+TrustFinalNonStaticFields"
  local lib=${base%%-*} ring=${base#*-}
  [ "$base" = baseline ] && ring=heap
  $PIN "$JAVA" --enable-native-access=ALL-UNNAMED \
    --add-opens java.base/jdk.internal.misc=ALL-UNNAMED -Xms$HEAP -Xmx$HEAP -XX:+AlwaysPreTouch $JVM_OPTS $extra \
    -Dperf.impl=revelator -Dperf.ring=$ring -Dperf.cpus=$cpus -Dperf.scenario=$sc \
    -Dperf.seconds=3 -Dperf.bursts=3 -Dperf.burst=5000000 -Dperf.label=$v-$label -Dperf.out=$OUT/results.csv "$@" \
    -cp "$lib/lib/*" exchange.core2.revelator.perf.PerfMain > $OUT/$v-$label-$sc.log 2>&1
  echo "$(date +%T) $v $label $sc exit=$?"
}
read -r -a VS <<< "$VARIANTS"
for ((rep = 0; rep < REPS; rep++)); do
  # a different variant goes first in every repetition
  for ((k = 0; k < ${#VS[@]}; k++)); do
    v=${VS[(k + rep) % ${#VS[@]}]}
    run $v cursor UNICAST $CPUS2 -Dperf.publication=cursor -Dperf.batch=1 -Dperf.rates=1,5,10
    run $v cursor PIPELINE3_1T $CPUS2 -Dperf.publication=cursor -Dperf.batch=1 -Dperf.rates=1,5,10,15
    run $v cursor SHARDED4 $CPUS6 -Dperf.publication=cursor -Dperf.batch=1 -Dperf.rates=1,5
    run $v bypass SHARDED4 $CPUS6 -Dperf.publication=cursor -Dperf.batch=1 -Dperf.rates=1,5 -Dperf.bypass=true
    run $v hdr16 SHARDED4 $CPUS6 -Dperf.publication=header -Dperf.frames=aligned -Dperf.batch=16 -Dperf.rates=5,10,20
    run $v hdr1 MULTICAST $CPUS6 -Dperf.publication=header -Dperf.frames=aligned -Dperf.batch=1 -Dperf.readers=5 -Dperf.rates=5,10
  done
done
echo ab-done
