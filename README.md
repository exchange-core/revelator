# Revelator framework

[![][license img]][license]

Revelator is a **low latency messages processing** framework in Java (experimental): one producer writes
variable-size messages into a ring of longs, processors read them in place.

### Features

* With the original Disruptor design, EventHandler is dealing with each incoming message independently by performing
complete piece work over it. With Revelator it is possible to easily handle different processing stages on the same
core, depending on how other cores are progressing (relying on relevant memory fences). This design allows to utilize L1
and L2 caches much more efficiently, and avoid unnecessary cache coherency traffic. It is also possible to do as much as
possible work when receiving batches of messages - Revelator operates as a Kanban-style processor - refer to the
PipelinedFlowProcessor.java for more details.

* To combine N multiple fences into a single sequential constraint, Disruptor only has a min-aggregation rule
(SequenceGroup.java), where the handler always makes N volatile reads and then processes all available messages up to
a less progressing predecessor. There is no simple way to conditionally wait for specific sequence barriers. For
latency-critical services, Revelator offers a more flexible design to improve mean latency - it is possible to define a
function that maps message properties (such as account id) into a relevant fence, therefore avoiding unnecessary
volatile reads.

* In the Disruptor - message handlers are not batch-aware. There is no way to break a large spike batch into smaller
pieces, so that the follower can start catching up earlier, before the batch is completed. The Revelator offers such
functionality to provide optimal balance between latency and throughput.

* One thread can run two dependent phases of a message with another stage between them, for example risk before and
after matching (TwoStepFlowProcessor).

* Processors busy-spin by default; yielding, backoff and blocking wait strategies are for threads that share cores.

* Messages that do not share keys with a message stuck behind a slow dependency can go ahead of it
(ReorderingFlowProcessor, experimental).

* Readers can wait on commit words in the message headers instead of a shared cursor (HEADER_COMMIT, experimental).

### Modules

| Module | Contents |
|---|---|
| `revelator` | ring, fences, flow processors (simple, pipelined, two-step, reordering) |
| `revelator-examples` | BasicExample, CooperativeExample |
| `tests-common` | latency measurement helpers |
| `tests-perf` | Revelator vs LMAX Disruptor benchmarks, see [tests-perf/README.md](tests-perf/README.md) |

RAFT, the scalable processors and the old payments/primes examples were removed in 0.5, see
[docs/HISTORY.md](docs/HISTORY.md).

### Installation

Java 25 or newer. Add the following Maven dependency to your project's `pom.xml`:

```
<dependency>
    <groupId>exchange.core2</groupId>
    <artifactId>revelator</artifactId>
    <version>0.7.0</version>
</dependency>
```

Up to 0.5.0 the artifact was `revelator-core`. Since 0.7.0 handlers get a `Ring` instead of a `long[]`: `buffer[i]`
becomes `buffer.get(i)`, see [RELEASE_NOTES.md](RELEASE_NOTES.md).

Thread pinning (AffinityThreadFactory) needs `--enable-native-access=ALL-UNNAMED`. To build from sources: `mvn install`.

### Usage

```java
long[] sum = {0};
try (Revelator r = Revelator.create(1024,
        ProcessorsFactories.single((buffer, index, size, timestamp, position, id, type) ->
                sum[0] += buffer.get(index)),
        Thread::new)) {
    r.start();
    long payload = r.claimSingleMessage(1, System.nanoTime(), 1, (byte) 1);
    r.writeLongData(payload, 0, 42);
    r.publish(payload + 1);
}
// close() has drained the ring and joined the processor thread: sum[0] == 42
```

The ring is a `Ring` over a `long[]` on the heap here, or over memory passed to `create(MemorySegment, ...)`, off-heap
for example. Sizes and positions are in longs. One thread claims, writes and publishes; a claim has to be filled before
the next one. Handlers must not keep references to the buffer after they return. A handler exception stops the whole
ring (`state()` becomes FAILED, `failure()` holds the cause). Stop the producer and publish its last batch before
`close()`. The full contract is in [docs/API.md](docs/API.md), changes in [RELEASE_NOTES.md](RELEASE_NOTES.md).

### Contributing

Revelator is an open-source project and contributions are welcome!

[license]:LICENSE
[license img]:https://img.shields.io/badge/License-Apache%202-blue.svg
