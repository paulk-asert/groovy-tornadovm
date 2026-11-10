# Groovy on the GPU with TornadoVM

Companion code for the Apache Groovy blog posts
[Running Groovy on the GPU with TornadoVM](https://groovy.apache.org/blog/groovy-tornadovm) and
[Whiskey Clustering with Groovy and Apache Flink](https://groovy.apache.org/blog/groovy-flink).

It shows Groovy code compiled to GPU kernels by [TornadoVM](https://www.tornadovm.org) 8.0.0:

* a vector add and a Mandelbrot renderer written with TornadoVM's `KernelContext` API,
  which work with Groovy 6.0.0 today
* the same programs written with TornadoVM's `@Parallel` loop annotation, which need
  the Groovy fixes [GROOVY-12540](https://issues.apache.org/jira/browse/GROOVY-12540),
  [GROOVY-12541](https://issues.apache.org/jira/browse/GROOVY-12541) and
  [GROOVY-12542](https://issues.apache.org/jira/browse/GROOVY-12542)
* `@GpuKernel`, a small AST transformation that makes float arithmetic in a kernel
  method compile the way javac would compile it

## Layout

| Path | What |
|---|---|
| `gpukernel/` | the `@GpuKernel` AST transformation |
| `examples/` | `VectorAdd` and `Mandelbrot` using `KernelContext` (Groovy 6.0.0) |
| `parallel/` | `VectorAddParallel` and `MandelbrotParallel` using `@Parallel` loops (needs the fixes above) |
| `flink/` | K-means clustering of whisky flavour profiles on Apache Flink 2.3, with the assignment step on the CPU or the GPU |

## Setup

Requires JDK 21 (used via a Gradle toolchain) and a TornadoVM 8.0.0 SDK for your platform,
from the [TornadoVM releases page](https://github.com/beehive-lab/TornadoVM/releases/tag/v8.0.0).
The examples were developed on an Apple M4 Pro with the `jdk21` SDKs for macOS:

```
mkdir -p sdk && cd sdk
gh release download v8.0.0 -R beehive-lab/TornadoVM \
    -p 'tornadovm-8.0.0-jdk21-metal-mac-aarch64.tar.gz' \
    -p 'tornadovm-8.0.0-jdk21-opencl-mac-aarch64.tar.gz'
for f in *.tar.gz; do tar xzf $f; done
```

On Windows, use the `jdk21` OpenCL SDK, `tornadovm-8.0.0-jdk21-opencl-windows-amd64.zip`,
unzipped into `sdk/` (giving `sdk/tornadovm-8.0.0-opencl`).

The build uses `TORNADOVM_HOME` if set, otherwise `sdk/tornadovm-8.0.0-metal`.
Check that TornadoVM can see your GPU with `$TORNADOVM_HOME/bin/tornado --devices`.

## Running

```
./gradlew :examples:runVectorAdd
./gradlew :examples:runMandelbrot          # writes examples/build/mandelbrot.png
TORNADOVM_HOME=$PWD/sdk/tornadovm-8.0.0-opencl ./gradlew :examples:runMandelbrot
./gradlew :examples:runMandelbrot -PtornadoFlags=--printKernel   # show the generated kernel
```

The `@Parallel` examples are only built with `-PwithParallel`. Groovy 6.0.0 fails to compile them
(GROOVY-12540). Until a Groovy release with the fixes is available, use a snapshot build. For a
`-SNAPSHOT` version, the build also looks in the
[Apache snapshots repository](https://repository.apache.org/content/groups/snapshots/org/apache/groovy/groovy/):

```
./gradlew -PwithParallel -PgroovyVersion=6.0.1-SNAPSHOT \
    :parallel:runVectorAddParallel :parallel:runMandelbrotParallel
```

Once 6.0.1 is released, `-PwithParallel -PgroovyVersion=6.0.1` will do. To use a local Groovy build
instead, pass `-PgroovyHome=/path/to/groovy/subprojects/groovy-binary/build/install`.

## Intel GPUs on Windows

The examples also run on Windows 11 with an Intel Arc B390 integrated GPU (Core Ultra X7 358H),
using the OpenCL SDK above. From Git Bash:

```
export TORNADOVM_HOME=$PWD/sdk/tornadovm-8.0.0-opencl
./gradlew :examples:runVectorAdd -PtornadoFlags=--devices   # lists the Intel GPU
./gradlew :examples:runVectorAdd :examples:runMandelbrot
```

The Mandelbrot kernel took about 9 ms per 3840×3200 image (13.9 ms for the `@Parallel` version,
built with a Groovy 6.0.1-SNAPSHOT), against about 2.4 s for a parallel stream on the 16 CPU cores.
Unlike Apple GPUs, this GPU accepts double-precision kernels. A `double` version of the
Mandelbrot kernel ran, but about 9.5× slower than the `float` one.
The Flink K-means below also runs there unchanged, with `runWhiskeyKMeansGpu` giving the same
clusters as `runWhiskeyKMeansCpu`.

## Whisky clustering with Apache Flink

The `flink` subproject clusters the flavour profiles of 86 Scotch whiskies with a hand-written
K-means on the Flink 2.3 DataStream API, running on a local Flink mini cluster.
Each iteration is a bounded (batch) job. The parsed profiles are cached with `DataStream.cache()`
after the first job, so later iterations don't re-read the file. A small custom operator, `AssignOperator`, buffers the
profiles reaching each parallel instance and assigns them to their nearest centroid in one batch,
using either `CpuAssigner` or `GpuAssigner`, a TornadoVM `KernelContext` kernel written with `@GpuKernel`.

```
./gradlew :flink:runWhiskeyKMeansCpu       # plain Flink application, no TornadoVM needed
./gradlew :flink:runWhiskeyKMeansGpu       # same job, assignment step on the GPU
```

To try something bigger, generate a synthetic data set (4 million jittered copies of the real
profiles, in 4 files) and time the assignment step:

```
./gradlew :flink:generateWhiskies
./gradlew :flink:runWhiskeyKMeansCpu -Pdata=build/whiskies -Ptiming -Piterations=4
./gradlew :flink:runWhiskeyKMeansGpu -Pdata=build/whiskies -Ptiming -Piterations=4 -Pk=50
```

Add `-Pnocache` to re-read and parse the data in every iteration instead.

A few things in the code work around problems found along the way:

* `WhiskeyKMeans` starts one `MiniCluster` and submits every job to it. A cached stream only
  survives between jobs run on the same cluster, but local execution starts a new mini cluster
  for each job, so the cache would silently be rebuilt every iteration.
* The source's parallelism is set explicitly. On a small input Flink infers a parallelism of 1 for
  the source, so the cache is written as one partition, and the next job, at parallelism 4, fails
  with `ClusterDatasetCorruptedException`.
* `AssignOperator` is used instead of `fullWindowPartition().mapPartition(...)`. In Flink 2.x,
  `MapPartitionOperator` calls the user function on a separate thread, and records it emits
  can race with the task thread when written to the network. With the local mini cluster that gave
  corrupted records, `IllegalArgumentException: Cannot append empty data` failures and hangs.
* `AssignOperator` copies `batch*.f1` with a plain loop. Under `@CompileStatic`, Groovy 6.0.0
  compiles the spread-dot operator into a loop that leaves the result list on the operand stack,
  and HotSpot can't compile such a loop on-stack (`COMPILE SKIPPED: OSR starts with non-empty stack`).
  In a method that runs once over a large list, the loop stays interpreted, about 10 times slower.

## NVIDIA GPUs on Colab

[`notebooks/tornadovm-cuda-colab.ipynb`](notebooks/tornadovm-cuda-colab.ipynb) runs the examples
on TornadoVM's CUDA backend in a Google Colab GPU runtime, using `bash` cells from the normal Python runtime:
it installs JDK 21 and the `jdk21-cuda-linux-amd64` SDK, then runs the Gradle tasks above.
[Open it in Colab](https://colab.research.google.com/github/paulk-asert/groovy-tornadovm/blob/main/notebooks/tornadovm-cuda-colab.ipynb).
It has been run on a Colab Tesla T4 runtime (CUDA 13.0), where the `KernelContext` examples work unchanged.

## License

Apache License 2.0, see [LICENSE](LICENSE).
