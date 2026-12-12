/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import groovy.transform.CompileStatic
import uk.ac.manchester.tornado.api.GridScheduler
import uk.ac.manchester.tornado.api.KernelContext
import uk.ac.manchester.tornado.api.TaskGraph
import uk.ac.manchester.tornado.api.TornadoExecutionPlan
import uk.ac.manchester.tornado.api.WorkerGrid2D
import uk.ac.manchester.tornado.api.types.arrays.IntArray

import static uk.ac.manchester.tornado.api.enums.DataTransferMode.EVERY_EXECUTION

/**
 * The Mandelbrot kernel in double precision, for comparison with the float one in Mandelbrot.
 * It doesn't need @GpuKernel, but does need a GPU that supports doubles, which Apple GPUs don't.
 */
@CompileStatic
class MandelbrotDouble {
    static void mandel(KernelContext ctx, IntArray out, int w, int h) {
        int px = ctx.globalIdx
        int py = ctx.globalIdy
        double cx = -2.0d + px * 3.0d / w
        double cy = -1.25d + py * 2.5d / h
        double x = 0.0d, y = 0.0d
        int n = 0
        while (n < 1000 && x * x + y * y <= 4.0d) {
            double xt = x * x - y * y + cx
            y = 2.0d * x * y + cy
            x = xt
            n++
        }
        out.set(py * w + px, n)
    }

    static void main(String[] args) {
        int w = 3840, h = 3200
        def out = new IntArray(w * h)
        def graph = new TaskGraph('s0')
            .task('t0', MandelbrotDouble::mandel, new KernelContext(), out, w, h)
            .transferToHost(EVERY_EXECUTION, out)
        def grid = new GridScheduler('s0.t0', new WorkerGrid2D(w, h).tap { setLocalWork(16, 16, 1) })
        try (def plan = new TornadoExecutionPlan(graph.snapshot()).withGridScheduler(grid)) {
            plan.execute() // warm up: includes kernel compilation
            long t0 = System.nanoTime()
            5.times { plan.execute() }
            printf 'GPU (double): %.1f ms/frame%n', (System.nanoTime() - t0) / 5e6
        }
        long total = 0
        for (int i = 0; i < w * h; i++) total += out.get(i)
        println "total iterations: $total"
    }
}
