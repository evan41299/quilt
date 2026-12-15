# quilt

A single-header (STB-style) task scheduler for game engines: recurring tasks with frequencies and
priorities, a dependency graph between them, one-shot jobs, fork/join task groups, `parallel_for`,
per-task timing stats with optional auto-priority, and double-buffered state helpers.

```cpp
#define QUILT_IMPLEMENTATION // in exactly one .cpp
#include "quilt.h"

quilt::Scheduler sched;
sched.init(); // CPU cores - 1 workers; the calling thread helps whenever it waits

auto phys = sched.add_task("Physics", quilt::Priority::HIGH, 120.0, [](quilt::TaskContext& ctx) { step(ctx.dt); });
auto anim = sched.add_task("Animation", quilt::Priority::NORMAL, 60.0, [](quilt::TaskContext& ctx) { blend(ctx.dt); });
sched.add_dependency(anim, phys);

while (running) {
    sched.tick(frame_dt); // starts the tasks due this frame
    sched.wait_idle();    // optional: tasks may also run across frames (see the threading model)
}

// Fork/join from any thread, including inside tasks: the waiting thread runs queued jobs.
quilt::TaskGroup group;
sched.dispatch(quilt::Priority::HIGH, [](quilt::TaskContext&) { /* ... */ }, &group);
sched.wait(group);

sched.parallel_for(0, count, 256, [&](uint32_t begin, uint32_t end, quilt::TaskContext&) { /* ... */ });
```

## Threading model

- `tick()` and the graph queries belong to one thread. `add_task`, `remove_task`, `set_task_*` and
  the dependency calls work from any thread: they're buffered and applied in order at the next tick.
- A recurring task never overlaps itself. If it's still running when it comes due, that run is
  skipped and its time keeps accumulating (`ctx.dt` covers the gap).
- Two tasks joined by a dependency never run at the same time. Within a frame the dependent waits
  for its dependencies due that frame; across frames neither side starts while the other is still
  running.
- Structural changes (adding/removing tasks, editing dependencies) apply when no task is in flight.
  If tasks are running, `tick()` starts nothing new that frame so they can apply next tick.
- Work is never dropped: full queues spill to an overflow list.
- `wait()`, `wait_idle()` and `wait_priority()` run queued jobs on the waiting thread, so nested
  fork/join (a job waiting on its own sub-jobs) can't deadlock on a busy pool.

## Tests

```bash
cmake -B build -G Ninja && cmake --build build && ctest --test-dir build --output-on-failure
```

`quilt_tests` covers the threading model, the regressions fixed in 2.1, task groups, nested
`parallel_for`, a Box3D-style spinning-solver pattern and a DAG stress run. `quilt_tests_tsan` is the
same suite under ThreadSanitizer, which fails on any data race (`-DQUILT_TSAN=OFF` to skip it).

## Using it from CMake

```cmake
add_subdirectory(extern/quilt) # header-only target quilt::quilt
target_link_libraries(my_game PRIVATE quilt::quilt)
```

License: MIT or public domain (see the end of `quilt.h`).
