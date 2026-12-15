/*
 * quilt.h - v2.1 - STB-style single-header multithreading scheduler
 *
 * DAG-driven, priority-aware task scheduler with Vyukov MPMC queues,
 * double-buffered shared state, job batching, task groups, parallel_for,
 * and ECS-compatible parallel dispatch for game engines.
 *
 * USAGE:
 *   In exactly ONE .cpp file in your project, do:
 *     #define QUILT_IMPLEMENTATION
 *     #include "quilt.h"
 *
 *   In all other files that need the API, just:
 *     #include "quilt.h"
 *
 * OPTIONS (define before including):
 *   #define QUILT_MAX_THREADS      16
 *   #define QUILT_MAX_TASKS        512
 *   #define QUILT_MAX_DEPS         8       // max dependencies (and dependents) per task
 *   #define QUILT_QUEUE_CAP        1024    // MPMC queue capacity (power of 2); overflow spills, never drops
 *   #define QUILT_HISTORY_DEPTH    64
 *   #define QUILT_AMORTIZE_BUDGET  0.8
 *   #define QUILT_STAT_BUFFER_CAP  256     // per-worker stat ring buffer
 *   #define QUILT_RENDER_CMD_CAP   4096    // render command buffer capacity
 *   #define QUILT_SPIN_US          50      // how long an idle worker keeps looking before sleeping
 *   #define QUILT_ASSERT(x)        assert(x)
 *   #define QUILT_MALLOC(sz)       malloc(sz)
 *   #define QUILT_FREE(p)          free(p)
 *   #define QUILT_LOG(fmt, ...)    printf(fmt, ##__VA_ARGS__)
 *
 * QUICK START:
 *   quilt::Scheduler sched;
 *   sched.init();                         // CPU cores - 1 workers; the main thread helps when it waits
 *
 *   auto phys = sched.add_task("Physics", quilt::Priority::HIGH, 120.0,
 *       [](quilt::TaskContext& ctx) { step_physics(ctx.dt); });
 *   auto anim = sched.add_task("Animation", quilt::Priority::NORMAL, 60.0,
 *       [](quilt::TaskContext& ctx) { blend_anims(ctx.dt); });
 *   sched.add_dependency(anim, phys);     // anim waits for physics (when both run that frame)
 *
 *   while (running) {
 *       sched.tick(target_frame_dt);      // starts this frame's due tasks
 *       ...                               // main-thread work
 *       sched.wait_idle();                // or let tasks run across frames (see THREADING MODEL)
 *   }
 *   sched.shutdown();
 *
 *   // Fork/join from anywhere (also inside tasks): the waiting thread runs queued jobs meanwhile.
 *   quilt::TaskGroup group;
 *   sched.dispatch(quilt::Priority::HIGH, [](quilt::TaskContext&) { ... }, &group);
 *   sched.wait(group);
 *
 *   sched.parallel_for(0, count, 64, [&](uint32_t begin, uint32_t end, quilt::TaskContext&) { ... });
 *
 * THREADING MODEL:
 *   - tick(), the DAG setters/queries and the task setters' *effects* belong to one thread (the
 *     main thread). add_task, remove_task, set_task_..., add_dependency etc. may be called from any
 *     thread: they are buffered and applied in order at the next tick().
 *   - A recurring task never overlaps itself: if it's still running when it comes due again, that
 *     run is skipped (its time keeps accumulating, so ctx.dt covers the gap).
 *   - Tasks joined by a dependency never run at the same time: within a frame the dependent waits
 *     for its dependencies that are due that frame, and neither side starts while the other is
 *     still running from an earlier frame. (A lower-frequency dependency that isn't due this frame
 *     doesn't hold its dependent back.)
 *   - Structural changes (adding/removing tasks, editing dependencies) apply when no task is in
 *     flight; if tasks are still running, tick() starts nothing new until they finish (one frame).
 *   - dispatch() and wait() are safe from any thread, including inside tasks.
 *
 * CHANGES IN 2.1 (from 2.0):
 *   - Compiles (2.0 copy-assigned a struct holding std::atomic).
 *   - Every field shared by tick() and the workers is atomic, or written only while no task can
 *     read it, or passed to the worker inside the work item; clean under ThreadSanitizer.
 *   - Dependencies added before the first tick survive; dependencies hold across frames.
 *   - Full queues spill to an overflow list instead of dropping work (2.0 dropped it, and a
 *     dropped recurring task stayed "pending" forever).
 *   - One-shot add_task tasks free their slot after running (2.0 leaked it and, after
 *     QUILT_MAX_TASKS of them, indexed tasks[UINT32_MAX]). O(1) slot reuse via a free list.
 *   - Removing a task unlinks its edges; dependency cycles are refused.
 *   - wait_idle()/wait_priority() count work from submission, not from pop, and help run jobs.
 *   - Workers sleep on a condition variable when idle (2.0 woke every 100 us), after looking for
 *     work for QUILT_SPIN_US first so bursts of small jobs don't pay a wake-up each.
 *   - New: TaskGroup + wait() (fork/join that helps), parallel_for, current_thread_index().
 *   - Auto-priority never demotes CRITICAL or HIGH tasks (they "must/should complete this frame").
 *   - init() defaults to CPU cores - 1 workers: the calling thread is the other one.
 *
 * LICENSE: MIT / Public Domain - see end of file
 */

#ifndef QUILT_H
#define QUILT_H

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <new>
#include <type_traits>

// ============================================================================
// Configuration defaults
// ============================================================================
#ifndef QUILT_MAX_THREADS
#define QUILT_MAX_THREADS 16
#endif
#ifndef QUILT_MAX_TASKS
#define QUILT_MAX_TASKS 512
#endif
#ifndef QUILT_MAX_DEPS
#define QUILT_MAX_DEPS 8
#endif
#ifndef QUILT_QUEUE_CAP
#define QUILT_QUEUE_CAP 1024
#endif
#ifndef QUILT_HISTORY_DEPTH
#define QUILT_HISTORY_DEPTH 64
#endif
#ifndef QUILT_AMORTIZE_BUDGET
#define QUILT_AMORTIZE_BUDGET 0.8
#endif
#ifndef QUILT_STAT_BUFFER_CAP
#define QUILT_STAT_BUFFER_CAP 256
#endif
#ifndef QUILT_RENDER_CMD_CAP
#define QUILT_RENDER_CMD_CAP 4096
#endif
#ifndef QUILT_SPIN_US
#define QUILT_SPIN_US 50
#endif

#ifndef QUILT_ASSERT
#include <cassert>
#define QUILT_ASSERT(x) assert(x)
#endif
#ifndef QUILT_MALLOC
#include <cstdlib>
#define QUILT_MALLOC(sz) malloc(sz)
#define QUILT_FREE(p)    free(p)
#endif
#ifndef QUILT_LOG
#define QUILT_LOG(fmt, ...) (void)0
#endif

// ============================================================================
// Public API
// ============================================================================
namespace quilt {

enum class Priority : uint8_t {
    CRITICAL = 0,   // must complete this frame (input, sync)
    HIGH     = 1,   // should complete this frame (physics, collision)
    NORMAL   = 2,   // standard game systems (AI, animation)
    LOW      = 3,   // deferrable (pathfinding, LOD)
    IDLE     = 4,   // only when budget remains (analytics, prefetch)
    COUNT_
};

using TaskID = uint32_t;
constexpr TaskID INVALID_TASK = UINT32_MAX;

struct TaskContext {
    double   dt;               // seconds since this task last ran (recurring), else the frame budget
    double   frame_dt;         // the frame budget
    double   budget_remain;    // seconds left in the frame's budget when this run started
    uint32_t thread_index;     // 0..thread_count-1 on workers; thread_count on any other thread
    TaskID   id;               // INVALID_TASK for dispatched jobs
    bool     should_amortize;  // the frame is mostly spent: do less this run if you can
};

using TaskFn = std::function<void(TaskContext&)>;

// NOTE: std::function heap-allocates for captures > ~16-24 bytes.
// TODO: replace with a fixed-size type-erased callable (fn ptr + void* ctx)
//       for zero-allocation hot-path dispatch once profiling confirms this
//       is a bottleneck.

struct TaskStats {
    double   avg_us;
    double   max_us;
    double   min_us;
    double   variance_us;
    double   duty_cycle;
    uint64_t run_count;
    uint64_t amortized_count;
};

struct TaskDesc {
    const char* name          = nullptr;
    Priority    priority      = Priority::NORMAL;
    double      frequency_hz  = 0;      // <= 0: one-shot (runs once, then its slot is freed)
    TaskFn      fn;
    uint32_t    group         = 0;
    TaskID      dependencies[QUILT_MAX_DEPS]{};
    uint32_t    dep_count     = 0;
};

/// Jobs dispatched into a group; wait() on it returns when all of them have finished.
/// Reusable once it's been waited on. Must outlive the jobs dispatched into it.
struct TaskGroup {
    std::atomic<uint32_t> pending{0};
    [[nodiscard]] bool done() const noexcept { return pending.load(std::memory_order_acquire) == 0; }
};

// ============================================================================
// Double-buffered shared state (lock-free frame-boundary swap)
//
// Game systems write() during simulation, render thread reads() the
// previous frame's snapshot. Call swap() at the frame boundary when
// neither side is active. No mutexes needed.
// ============================================================================
template <typename T>
struct DoubleBuffer {
    T& write()             { return buffers_[write_idx_]; }
    const T& read() const  { return buffers_[1 - write_idx_]; }
    void swap()            { write_idx_ = 1 - write_idx_; }
private:
    T   buffers_[2]{};
    int write_idx_ = 0;
};

// ============================================================================
// Render command buffer (isolated render thread communication)
//
// Game thread pushes commands, swap() at frame boundary, render thread
// iterates the read buffer. Zero contention.
// ============================================================================
template <typename Cmd, uint32_t Cap = QUILT_RENDER_CMD_CAP>
struct RenderCommandBuffer {
    bool push(const Cmd& cmd) {
        auto& buf = buffers_[write_idx_];
        if (buf.count >= Cap) return false;
        buf.data[buf.count++] = cmd;
        return true;
    }

    void swap() {
        write_idx_ = 1 - write_idx_;
        buffers_[write_idx_].count = 0;
    }

    uint32_t   read_count() const          { return buffers_[1 - write_idx_].count; }
    const Cmd& read_at(uint32_t i) const   { return buffers_[1 - write_idx_].data[i]; }
    const Cmd* read_begin() const          { return buffers_[1 - write_idx_].data; }
    const Cmd* read_end() const            { auto& b = buffers_[1 - write_idx_]; return b.data + b.count; }

private:
    struct Buffer { Cmd data[Cap]; uint32_t count = 0; };
    Buffer buffers_[2]{};
    int    write_idx_ = 0;
};

// ============================================================================
// Job batch builder (coalesce small work < ~10us into one dispatch)
// ============================================================================
struct Scheduler;

struct BatchBuilder {
    void add(TaskFn fn) {
        if (count_ < max_batch) fns_[count_++] = std::move(fn);
    }

    void flush(Scheduler& sched, Priority pri = Priority::NORMAL, TaskGroup* group = nullptr);

    void clear() { count_ = 0; }
    uint32_t size() const { return count_; }

    static constexpr uint32_t max_batch = 64;
private:
    TaskFn   fns_[max_batch];
    uint32_t count_ = 0;
};

// ============================================================================
// Scheduler
// ============================================================================
struct SchedulerImpl;

struct Scheduler {
    /// thread_count == 0: CPU cores - 1 (at least 1). Pass 1+ for an exact count.
    void init(uint32_t thread_count = 0);
    void shutdown();
    [[nodiscard]] bool initialized() const noexcept { return impl_ != nullptr; }

    // --- recurring tasks (buffered: applied in order at the next tick) ---
    TaskID add_task(const char* name, Priority pri, double freq_hz, TaskFn fn, uint32_t group = 0);
    TaskID add_task(const TaskDesc& desc);
    void   remove_task(TaskID id);
    void   set_task_enabled(TaskID id, bool enabled);
    void   set_task_frequency(TaskID id, double freq_hz);
    void   set_task_priority(TaskID id, Priority pri);

    // --- DAG dependencies (buffered) ---
    void add_dependency(TaskID task, TaskID depends_on);
    void remove_dependency(TaskID task, TaskID depends_on);
    void clear_dependencies(TaskID task);

    // --- DAG query (main thread; reflects changes applied by the last tick) ---
    uint32_t      get_active_task_ids(TaskID* out, uint32_t max) const;
    uint32_t      get_dependency_count(TaskID task) const;
    uint32_t      get_dependent_count(TaskID task) const;
    const TaskID* get_dependencies(TaskID task) const;
    const TaskID* get_dependents(TaskID task) const;

    // --- one-shot dispatch (any thread) ---
    void dispatch(Priority pri, TaskFn fn, TaskGroup* group = nullptr);
    /// Blocks until every job in `group` has finished, running queued jobs on this thread meanwhile.
    void wait(TaskGroup& group);

    /// Runs fn(begin, end, ctx) over [first, last) in chunks of `grain`, on the workers and the
    /// calling thread; returns when all chunks are done. Safe to nest and to call from tasks.
    template <typename F>
    void parallel_for(uint32_t first, uint32_t last, uint32_t grain, F&& fn, Priority pri = Priority::HIGH);

    // --- frame driver (main thread) ---
    void tick(double frame_dt);

    // --- synchronization (help run jobs while waiting) ---
    void wait_idle();
    void wait_priority(Priority p);

    // --- profiling ---
    TaskStats   get_stats(TaskID id) const;
    double      get_frame_utilization() const;
    uint32_t    get_thread_count() const;
    const char* get_task_name(TaskID id) const;
    /// 0..thread_count-1 on this scheduler's workers, thread_count on any other thread.
    uint32_t    current_thread_index() const;

    // --- tuning ---
    void set_frame_budget(double seconds);
    void set_amortize_threshold(double fraction);
    void enable_auto_priority(bool enable);

    Scheduler();
    ~Scheduler();
    Scheduler(const Scheduler&) = delete;
    Scheduler& operator=(const Scheduler&) = delete;

private:
    SchedulerImpl* impl_;
};

template <typename F>
void Scheduler::parallel_for(uint32_t first, uint32_t last, uint32_t grain, F&& fn, Priority pri) {
    if (last <= first) return;
    grain = grain ? grain : 1;
    struct Shared {
        std::atomic<uint32_t> next{0};
        uint32_t first, last, grain, chunks;
        std::remove_reference_t<F>* fn;
    } s;
    s.first = first, s.last = last, s.grain = grain, s.chunks = (last - first + grain - 1) / grain, s.fn = &fn;
    const auto run = [&s](TaskContext& ctx) {
        for (uint32_t c; (c = s.next.fetch_add(1, std::memory_order_relaxed)) < s.chunks;) {
            const uint32_t a = s.first + c * s.grain;
            (*s.fn)(a, a + s.grain < s.last ? a + s.grain : s.last, ctx);
        }
    };
    TaskGroup group;
    const uint32_t helpers = std::min(s.chunks - 1, impl_ ? get_thread_count() : 0u);
    for (uint32_t i = 0; i < helpers; ++i) dispatch(pri, run, &group);
    TaskContext ctx{};
    ctx.thread_index = impl_ ? current_thread_index() : 0;
    ctx.id = INVALID_TASK;
    run(ctx);  // the caller takes chunks too: progress even with every worker busy
    if (helpers) wait(group);
}

// ============================================================================
// ECS INTEGRATION NOTES
//
// 1. COMPONENT STORAGE: DoubleBuffer<ComponentArray<T>> for render-read data.
// 2. ARCHETYPE CHUNKS: independently processable; use parallel_for.
// 3. SYSTEM ORDERING: map to DAG via add_dependency().
// 4. WRITE ISOLATION: each system owns its output components exclusively.
// 5. EVENT QUEUES: DoubleBuffer<EventQueue> for cross-system messaging.
// ============================================================================

} // namespace quilt

#endif // QUILT_H

// ============================================================================
//                          IMPLEMENTATION
// ============================================================================
#ifdef QUILT_IMPLEMENTATION
#ifndef QUILT_IMPLEMENTATION_GUARD_
#define QUILT_IMPLEMENTATION_GUARD_

#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstring>
#include <deque>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

namespace quilt {
namespace detail {

// ============================================================================
// Vyukov bounded MPMC queue
//
// Correct for any number of concurrent producers and consumers.
// Cap must be power of 2. Lock-free; try operations never block.
// ============================================================================
template <typename T, uint32_t Cap>
struct MPMCQueue {
    static_assert((Cap & (Cap - 1)) == 0, "Cap must be power of 2");

    MPMCQueue() {
        for (uint32_t i = 0; i < Cap; ++i)
            cells_[i].sequence.store(i, std::memory_order_relaxed);
    }

    /// Moves from `val` only on success.
    bool try_push(T& val) {
        Cell* cell;
        uint64_t pos = enqueue_.load(std::memory_order_relaxed);
        for (;;) {
            cell = &cells_[pos & (Cap - 1)];
            uint64_t seq = cell->sequence.load(std::memory_order_acquire);
            auto diff = static_cast<int64_t>(seq) - static_cast<int64_t>(pos);
            if (diff == 0) {
                if (enqueue_.compare_exchange_weak(pos, pos + 1,
                        std::memory_order_relaxed)) break;
            } else if (diff < 0) {
                return false;
            } else {
                pos = enqueue_.load(std::memory_order_relaxed);
            }
        }
        cell->data = std::move(val);
        cell->sequence.store(pos + 1, std::memory_order_release);
        return true;
    }

    bool try_pop(T& out) {
        Cell* cell;
        uint64_t pos = dequeue_.load(std::memory_order_relaxed);
        for (;;) {
            cell = &cells_[pos & (Cap - 1)];
            uint64_t seq = cell->sequence.load(std::memory_order_acquire);
            auto diff = static_cast<int64_t>(seq) - static_cast<int64_t>(pos + 1);
            if (diff == 0) {
                if (dequeue_.compare_exchange_weak(pos, pos + 1,
                        std::memory_order_relaxed)) break;
            } else if (diff < 0) {
                return false;
            } else {
                pos = dequeue_.load(std::memory_order_relaxed);
            }
        }
        out = std::move(cell->data);
        cell->data = T{}; // release captures now, not when the slot is next overwritten
        cell->sequence.store(pos + Cap, std::memory_order_release);
        return true;
    }

private:
    struct Cell {
        std::atomic<uint64_t> sequence;
        T data;
    };

    alignas(64) std::atomic<uint64_t> enqueue_{0};
    alignas(64) std::atomic<uint64_t> dequeue_{0};
    Cell cells_[Cap];
};

// ============================================================================
// Rolling statistics (main-thread-only reads/writes, no races)
// ============================================================================
struct RollingStats {
    double   samples[QUILT_HISTORY_DEPTH]{};
    uint32_t head  = 0;
    uint32_t count = 0;

    void clear() { head = count = 0; }

    void push(double v) {
        samples[head] = v;
        head = (head + 1) % QUILT_HISTORY_DEPTH;
        if (count < QUILT_HISTORY_DEPTH) ++count;
    }

    double avg() const {
        if (!count) return 0;
        double s = 0;
        for (uint32_t i = 0; i < count; ++i) s += samples[i];
        return s / count;
    }

    double max_val() const {
        double m = 0;
        for (uint32_t i = 0; i < count; ++i) m = std::max(m, samples[i]);
        return m;
    }

    double min_val() const {
        if (!count) return 0;
        double m = samples[0];
        for (uint32_t i = 1; i < count; ++i) m = std::min(m, samples[i]);
        return m;
    }

    double variance() const {
        if (count < 2) return 0;
        double a = avg(), s = 0;
        for (uint32_t i = 0; i < count; ++i) {
            double d = samples[i] - a;
            s += d * d;
        }
        return s / (count - 1);
    }
};

// ============================================================================
// Per-thread stat ring (single producer -> main thread drain). Full: the
// sample is dropped (stats are best-effort; never overwrite unread entries).
// ============================================================================
struct StatEntry {
    TaskID task_id;
    double elapsed_us;
};

struct StatRing {
    StatEntry entries[QUILT_STAT_BUFFER_CAP];
    std::atomic<uint32_t> write_pos{0};
    std::atomic<uint32_t> read_pos{0};

    void push(TaskID id, double us) {
        uint32_t w = write_pos.load(std::memory_order_relaxed);
        uint32_t next = (w + 1) % QUILT_STAT_BUFFER_CAP;
        if (next == read_pos.load(std::memory_order_acquire)) return;
        entries[w] = {id, us};
        write_pos.store(next, std::memory_order_release);
    }

    template <typename F>
    void drain(F&& callback) {
        uint32_t w = write_pos.load(std::memory_order_acquire);
        uint32_t r = read_pos.load(std::memory_order_relaxed);
        while (r != w) {
            callback(entries[r]);
            r = (r + 1) % QUILT_STAT_BUFFER_CAP;
        }
        read_pos.store(r, std::memory_order_release);
    }
};

// ============================================================================
// Clock helpers
// ============================================================================
using Clock     = std::chrono::steady_clock;
using TimePoint = Clock::time_point;

inline double elapsed_us(TimePoint a, TimePoint b) {
    return std::chrono::duration<double, std::micro>(b - a).count();
}
inline double elapsed_s(TimePoint a, TimePoint b) {
    return std::chrono::duration<double>(b - a).count();
}
inline TimePoint now() { return Clock::now(); }

// ============================================================================
// Internal task representation
//
// Main-thread-only: everything except the atomics. Workers read fn and the
// dependents list, which only change while no task is in flight.
// ============================================================================
struct InternalTask {
    char        name[64]{};
    TaskFn      fn;
    Priority    priority       = Priority::NORMAL;
    Priority    base_priority  = Priority::NORMAL;
    double      interval_s     = 0;
    double      accumulator    = 0;
    uint32_t    group          = 0;
    TaskID      id             = INVALID_TASK;
    bool        active         = false;
    bool        enabled        = true;
    bool        one_shot       = false;
    bool        due            = false; // this tick (main thread scratch)
    RollingStats stats;

    // --- DAG ---
    TaskID   dependencies[QUILT_MAX_DEPS]{};
    uint32_t dep_count = 0;
    TaskID   dependents[QUILT_MAX_DEPS]{};
    uint32_t dependent_count = 0;

    // --- shared with workers ---
    std::atomic<bool>     pending{false};        // scheduled or running
    std::atomic<bool>     finished{false};       // one-shot ran: free the slot
    std::atomic<uint64_t> scheduled_frame{0};    // the tick that scheduled the current run
    std::atomic<uint32_t> unmet_deps{0};
    std::atomic<uint64_t> run_count{0};
    std::atomic<uint64_t> amortized_count{0};
    double                run_dt = 0;            // written before the run is published
    Priority              run_priority = Priority::NORMAL;

    void reset() {
        name[0] = '\0';
        fn = nullptr;
        priority = base_priority = run_priority = Priority::NORMAL;
        interval_s = accumulator = run_dt = 0;
        group = 0;
        id = INVALID_TASK;
        active = one_shot = due = false;
        enabled = true;
        stats.clear();
        dep_count = dependent_count = 0;
        pending.store(false, std::memory_order_relaxed);
        finished.store(false, std::memory_order_relaxed);
        scheduled_frame.store(0, std::memory_order_relaxed);
        unmet_deps.store(0, std::memory_order_relaxed);
        run_count.store(0, std::memory_order_relaxed);
        amortized_count.store(0, std::memory_order_relaxed);
    }
};

// ============================================================================
// Work item for MPMC queues: everything a worker needs, so it never reads
// main-thread state that tick() may be changing.
// ============================================================================
struct WorkItem {
    TaskID     task_id  = INVALID_TASK;
    TaskFn     fn;
    TaskGroup* group    = nullptr;
    Priority   priority = Priority::NORMAL;
    uint64_t   frame    = 0;
    double     dt       = 0;
    double     frame_budget = 0;
    double     amortize_thresh = 0;
    TimePoint  frame_start{};
};

// ============================================================================
// Buffered task operation (applied in order at tick)
// ============================================================================
enum class PendingOp : uint8_t { ADD, REMOVE, SET_ENABLED, SET_FREQ, SET_PRI, ADD_DEP, REMOVE_DEP, CLEAR_DEPS };

struct PendingTaskOp {
    PendingOp op;
    TaskDesc  desc;
    TaskID    id = INVALID_TASK;
    TaskID    other = INVALID_TASK;
    bool      bool_val = false;
    double    double_val = 0;
    Priority  pri_val = Priority::NORMAL;

    bool structural() const {
        return op == PendingOp::ADD || op == PendingOp::REMOVE || op == PendingOp::ADD_DEP ||
               op == PendingOp::REMOVE_DEP || op == PendingOp::CLEAR_DEPS;
    }
};

inline thread_local const void* tls_owner = nullptr; // the scheduler whose worker this thread is
inline thread_local uint32_t    tls_index = 0;

} // namespace detail

// ============================================================================
// SchedulerImpl
// ============================================================================
struct SchedulerImpl {
    static constexpr uint32_t kPri = static_cast<uint32_t>(Priority::COUNT_);

    // --- thread pool ---
    std::thread workers[QUILT_MAX_THREADS];
    detail::MPMCQueue<detail::WorkItem, QUILT_QUEUE_CAP> queues[kPri];
    std::mutex                  overflow_mutex;
    std::deque<detail::WorkItem> overflow[kPri];          // when a queue is full
    std::atomic<uint32_t>       overflow_count[kPri]{};
    uint32_t                    thread_count = 0;
    std::atomic<bool>           running{false};

    // --- sleeping / waking ---
    std::mutex              wake_mutex;
    std::condition_variable wake_cv;
    std::atomic<int64_t>    queued{0};    // pushed and not yet popped
    std::atomic<int32_t>    sleepers{0};

    // --- completion tracking (counted from submission) ---
    std::atomic<uint32_t>   outstanding{0};
    std::atomic<uint32_t>   outstanding_pri[kPri]{};
    std::atomic<uint32_t>   graph_in_flight{0};       // scheduled task runs not yet finished
    std::mutex              idle_mutex;
    std::condition_variable idle_cv;

    // --- per-thread stat rings (the last one is for non-worker threads) ---
    detail::StatRing stat_rings[QUILT_MAX_THREADS + 1];
    std::mutex       external_stats_mutex;

    // --- task registry ---
    detail::InternalTask tasks[QUILT_MAX_TASKS];
    std::vector<TaskID>  free_slots;                  // guarded by pending_mutex
    uint64_t             frame = 0;

    // --- buffered operations ---
    std::mutex                          pending_mutex;
    std::vector<detail::PendingTaskOp>  pending_ops;  // guarded by pending_mutex
    std::vector<detail::PendingTaskOp>  deferred_ops; // main thread: waiting for no task in flight

    // --- frame state (main thread) ---
    double                frame_budget      = 1.0 / 60.0;
    double                amortize_thresh   = QUILT_AMORTIZE_BUDGET;
    double                frame_utilization = 0.0;
    bool                  auto_priority     = true;

    SchedulerImpl() {
        free_slots.reserve(QUILT_MAX_TASKS);
        for (uint32_t i = QUILT_MAX_TASKS; i-- > 0;) free_slots.push_back(i);
    }

    uint32_t thread_index() const {
        return detail::tls_owner == this ? detail::tls_index : thread_count;
    }

    // ========================================================================
    // Queueing
    // ========================================================================
    void push(detail::WorkItem&& item) {
        const uint32_t p = static_cast<uint32_t>(item.priority);
        outstanding.fetch_add(1, std::memory_order_relaxed);
        outstanding_pri[p].fetch_add(1, std::memory_order_relaxed);
        queued.fetch_add(1, std::memory_order_seq_cst);
        if (!queues[p].try_push(item)) {
            std::lock_guard<std::mutex> lk(overflow_mutex);
            overflow[p].push_back(std::move(item));
            overflow_count[p].fetch_add(1, std::memory_order_release);
        }
        wake_one();
    }

    void wake_one() {
        // Paired with the worker's sleepers++ then queued check (both seq_cst): either it sees
        // the new work, or we see it sleeping and take the lock so the notify can't slip past.
        if (sleepers.load(std::memory_order_seq_cst) > 0) {
            { std::lock_guard<std::mutex> lk(wake_mutex); }
            wake_cv.notify_one();
        }
    }

    bool pop(detail::WorkItem& out) {
        for (uint32_t p = 0; p < kPri; ++p) {
            if (queues[p].try_pop(out)) {
                queued.fetch_sub(1, std::memory_order_relaxed);
                return true;
            }
            if (overflow_count[p].load(std::memory_order_acquire) > 0) {
                std::lock_guard<std::mutex> lk(overflow_mutex);
                if (!overflow[p].empty()) {
                    out = std::move(overflow[p].front());
                    overflow[p].pop_front();
                    overflow_count[p].fetch_sub(1, std::memory_order_relaxed);
                    queued.fetch_sub(1, std::memory_order_relaxed);
                    return true;
                }
            }
        }
        return false;
    }

    /// Runs one queued job on the calling thread, if there is one.
    bool help_one() {
        detail::WorkItem item;
        if (!pop(item)) return false;
        execute_item(item, thread_index());
        return true;
    }

    // ========================================================================
    // Worker loop
    // ========================================================================
    void worker_fn(uint32_t idx) {
        detail::tls_owner = this;
        detail::tls_index = idx;
        while (running.load(std::memory_order_acquire)) {
            // Fork/join work (a physics step) comes in bursts microseconds apart: keep looking for a
            // moment before sleeping, since waking a sleeping thread costs tens of microseconds.
            detail::WorkItem item;
            bool got = pop(item);
            if (!got) {
                const auto until = detail::now() + std::chrono::microseconds(QUILT_SPIN_US);
                while (!(got = pop(item)) && detail::now() < until) std::this_thread::yield();
            }
            if (got) {
                execute_item(item, idx);
                continue;
            }
            std::unique_lock<std::mutex> lk(wake_mutex);
            sleepers.fetch_add(1, std::memory_order_seq_cst);
            wake_cv.wait(lk, [this] {
                return queued.load(std::memory_order_seq_cst) > 0 || !running.load(std::memory_order_acquire);
            });
            sleepers.fetch_sub(1, std::memory_order_relaxed);
        }
    }

    // ========================================================================
    // Execute a single work item
    // ========================================================================
    void execute_item(detail::WorkItem& item, uint32_t thread_idx) {
        const uint32_t pi = static_cast<uint32_t>(item.priority);
        detail::InternalTask* t = item.task_id != INVALID_TASK ? &tasks[item.task_id] : nullptr;

        TaskContext ctx{};
        ctx.frame_dt      = item.frame_budget;
        ctx.budget_remain = item.frame_budget - detail::elapsed_s(item.frame_start, detail::now());
        ctx.thread_index  = thread_idx;
        ctx.id            = item.task_id;
        ctx.dt            = t ? item.dt : item.frame_budget;
        ctx.should_amortize = t && ctx.budget_remain < item.frame_budget * (1.0 - item.amortize_thresh);

        const auto start = detail::now();
        if (item.fn)         item.fn(ctx);
        else if (t && t->fn) t->fn(ctx);
        const double elapsed = detail::elapsed_us(start, detail::now());
        item.fn = nullptr; // drop captures before signalling completion

        if (t) {
            if (thread_idx < thread_count) {
                stat_rings[thread_idx].push(item.task_id, elapsed);
            } else {
                std::lock_guard<std::mutex> lk(external_stats_mutex);
                stat_rings[thread_count].push(item.task_id, elapsed);
            }
            t->run_count.fetch_add(1, std::memory_order_relaxed);
            if (ctx.should_amortize) t->amortized_count.fetch_add(1, std::memory_order_relaxed);

            // --- DAG: release dependents scheduled in the same tick (the dependents list only
            //     changes while nothing is in flight, so reading it here is safe) ---
            for (uint32_t i = 0; i < t->dependent_count; ++i) {
                auto& dep = tasks[t->dependents[i]];
                if (dep.scheduled_frame.load(std::memory_order_acquire) != item.frame) continue;
                if (dep.unmet_deps.fetch_sub(1, std::memory_order_acq_rel) == 1) {
                    detail::WorkItem wi;
                    wi.task_id      = dep.id;
                    wi.priority     = dep.run_priority;
                    wi.frame        = item.frame;
                    wi.dt           = dep.run_dt;
                    wi.frame_budget = item.frame_budget;
                    wi.amortize_thresh = item.amortize_thresh;
                    wi.frame_start  = item.frame_start;
                    push(std::move(wi));
                }
            }
            if (t->one_shot) t->finished.store(true, std::memory_order_release);
            t->pending.store(false, std::memory_order_release);
            graph_in_flight.fetch_sub(1, std::memory_order_acq_rel);
        }
        if (item.group) item.group->pending.fetch_sub(1, std::memory_order_acq_rel);

        outstanding_pri[pi].fetch_sub(1, std::memory_order_acq_rel);
        if (outstanding.fetch_sub(1, std::memory_order_acq_rel) == 1) {
            std::lock_guard<std::mutex> lk(idle_mutex);
            idle_cv.notify_all();
        }
    }

    // ========================================================================
    // Structural operations (main thread, nothing in flight)
    // ========================================================================
    bool reaches(TaskID from, TaskID to) const { // is `to` among `from`'s dependencies, transitively?
        if (from == to) return true;
        const auto& t = tasks[from];
        for (uint32_t i = 0; i < t.dep_count; ++i)
            if (reaches(t.dependencies[i], to)) return true;
        return false;
    }

    void link(TaskID task, TaskID parent) {
        auto& t = tasks[task];
        auto& p = tasks[parent];
        if (task >= QUILT_MAX_TASKS || parent >= QUILT_MAX_TASKS || !t.active || !p.active) return;
        for (uint32_t i = 0; i < t.dep_count; ++i)
            if (t.dependencies[i] == parent) return;
        if (reaches(parent, task)) {
            QUILT_LOG("[quilt] refused dependency '%s' -> '%s': it would make a cycle\n", t.name, p.name);
            return;
        }
        if (t.dep_count >= QUILT_MAX_DEPS || p.dependent_count >= QUILT_MAX_DEPS) {
            QUILT_ASSERT(false && "QUILT_MAX_DEPS reached");
            return;
        }
        t.dependencies[t.dep_count++] = parent;
        p.dependents[p.dependent_count++] = task;
    }

    void unlink(TaskID task, TaskID parent) {
        auto& t = tasks[task];
        auto& p = tasks[parent];
        for (uint32_t i = 0; i < t.dep_count; ++i)
            if (t.dependencies[i] == parent) { t.dependencies[i] = t.dependencies[--t.dep_count]; break; }
        for (uint32_t i = 0; i < p.dependent_count; ++i)
            if (p.dependents[i] == task) { p.dependents[i] = p.dependents[--p.dependent_count]; break; }
    }

    void free_task(TaskID id) {
        auto& t = tasks[id];
        if (!t.active) return;
        while (t.dep_count) unlink(id, t.dependencies[0]);
        while (t.dependent_count) unlink(t.dependents[0], id);
        t.reset();
        std::lock_guard<std::mutex> lk(pending_mutex);
        free_slots.push_back(id);
    }

    void alloc_task(const TaskDesc& desc, TaskID slot) {
        auto& t = tasks[slot];
        t.reset();
        if (desc.name) {
            std::strncpy(t.name, desc.name, sizeof(t.name) - 1);
            t.name[sizeof(t.name) - 1] = '\0';
        }
        t.fn            = desc.fn;
        t.priority      = desc.priority;
        t.base_priority = desc.priority;
        t.interval_s    = (desc.frequency_hz > 0) ? (1.0 / desc.frequency_hz) : 0;
        t.group         = desc.group;
        t.id            = slot;
        t.active        = true;
        t.one_shot      = (desc.frequency_hz <= 0);
        for (uint32_t i = 0; i < desc.dep_count && i < QUILT_MAX_DEPS; ++i) link(slot, desc.dependencies[i]);
    }

    void apply(const detail::PendingTaskOp& op) {
        if (op.id >= QUILT_MAX_TASKS) return;
        auto& t = tasks[op.id];
        switch (op.op) {
            case detail::PendingOp::ADD:         alloc_task(op.desc, op.id); break;
            case detail::PendingOp::REMOVE:      free_task(op.id); break;
            case detail::PendingOp::SET_ENABLED: t.enabled = op.bool_val; break;
            case detail::PendingOp::SET_FREQ:    t.interval_s = op.double_val > 0 ? 1.0 / op.double_val : 0; break;
            case detail::PendingOp::SET_PRI:     t.priority = t.base_priority = op.pri_val; break;
            case detail::PendingOp::ADD_DEP:     if (op.other < QUILT_MAX_TASKS) link(op.id, op.other); break;
            case detail::PendingOp::REMOVE_DEP:  if (op.other < QUILT_MAX_TASKS) unlink(op.id, op.other); break;
            case detail::PendingOp::CLEAR_DEPS:  while (t.dep_count) unlink(op.id, t.dependencies[0]); break;
        }
    }

    /// Applies buffered operations in order. Structural ones wait until nothing is in flight; so
    /// does everything after them (order is kept). Returns true if some are still waiting.
    bool apply_pending_ops() {
        {
            std::lock_guard<std::mutex> lk(pending_mutex);
            for (auto& op : pending_ops) deferred_ops.push_back(std::move(op));
            pending_ops.clear();
        }
        const bool quiet = graph_in_flight.load(std::memory_order_acquire) == 0;
        size_t i = 0;
        for (; i < deferred_ops.size(); ++i) {
            if (deferred_ops[i].structural() && !quiet) break;
            apply(deferred_ops[i]);
        }
        deferred_ops.erase(deferred_ops.begin(), deferred_ops.begin() + static_cast<std::ptrdiff_t>(i));
        if (quiet) // finished one-shots give their slots back
            for (uint32_t s = 0; s < QUILT_MAX_TASKS; ++s)
                if (tasks[s].active && tasks[s].one_shot && tasks[s].finished.load(std::memory_order_acquire)) free_task(s);
        return !deferred_ops.empty();
    }

    TaskID reserve_slot() { // pending_mutex held
        if (free_slots.empty()) {
            QUILT_ASSERT(false && "QUILT_MAX_TASKS exceeded");
            return INVALID_TASK;
        }
        TaskID id = free_slots.back();
        free_slots.pop_back();
        return id;
    }

    void enqueue_op(detail::PendingTaskOp&& op) {
        std::lock_guard<std::mutex> lk(pending_mutex);
        pending_ops.push_back(std::move(op));
    }

    // ========================================================================
    // Tick: called once per frame from the main thread
    // ========================================================================
    void tick(double frame_dt) {
        const auto frame_start = detail::now();
        frame_budget = frame_dt > 0 ? frame_dt : frame_budget;

        // 1. drain stat rings
        for (uint32_t w = 0; w <= thread_count; ++w) {
            stat_rings[w].drain([this](const detail::StatEntry& e) {
                if (e.task_id < QUILT_MAX_TASKS && tasks[e.task_id].active) tasks[e.task_id].stats.push(e.elapsed_us);
            });
        }

        // 2. buffered add/remove/modify; a structural change waiting for in-flight tasks holds new
        //    scheduling back this frame so it can apply next tick
        const bool hold = apply_pending_ops();

        // 3. which tasks are due (never one that's still running, or whose dependency is)
        for (uint32_t i = 0; i < QUILT_MAX_TASKS; ++i) {
            auto& t = tasks[i];
            t.due = false;
            if (!t.active || !t.enabled) continue;
            if (t.one_shot) {
                t.due = !hold && !t.pending.load(std::memory_order_acquire) && !t.finished.load(std::memory_order_acquire) &&
                        t.run_count.load(std::memory_order_relaxed) == 0;
                continue;
            }
            t.accumulator += frame_dt;
            if (hold || t.pending.load(std::memory_order_acquire)) continue;
            if (t.interval_s > 0 && t.accumulator < t.interval_s) continue;
            // Neither side of an edge may still be running from an earlier frame: a dependent reads
            // what its dependency writes, so the two never overlap in either direction.
            bool blocked = false;
            for (uint32_t d = 0; d < t.dep_count && !blocked; ++d)
                blocked = tasks[t.dependencies[d]].pending.load(std::memory_order_acquire);
            for (uint32_t d = 0; d < t.dependent_count && !blocked; ++d)
                blocked = tasks[t.dependents[d]].pending.load(std::memory_order_acquire);
            if (blocked) continue;
            t.run_dt      = t.accumulator;
            t.accumulator = (t.interval_s > 0) ? std::fmod(t.accumulator, t.interval_s) : 0;
            t.due         = true;
        }
        // A one-shot's dt is the frame
        for (uint32_t i = 0; i < QUILT_MAX_TASKS; ++i)
            if (tasks[i].due && tasks[i].one_shot) tasks[i].run_dt = frame_dt;

        // 4. auto-priority: demote heavy deferrable tasks, restore light ones (never CRITICAL/HIGH)
        if (auto_priority) {
            for (uint32_t i = 0; i < QUILT_MAX_TASKS; ++i) {
                auto& t = tasks[i];
                if (!t.due || t.stats.count < 4 || t.base_priority <= Priority::HIGH) continue;
                double duty = (t.stats.avg() * 1e-6) / frame_budget;
                if (duty > 0.25 && t.priority < Priority::LOW) {
                    t.priority = static_cast<Priority>(static_cast<uint8_t>(t.priority) + 1);
                    QUILT_LOG("[quilt] auto-demoted '%s' to priority %u\n", t.name, static_cast<unsigned>(t.priority));
                } else if (duty < 0.10 && t.priority != t.base_priority) {
                    t.priority = t.base_priority;
                }
            }
        }

        // 5. schedule: unmet dependency counts, then publish (everything a worker reads is
        //    written before the first push, which releases it)
        ++frame;
        uint32_t scheduled = 0;
        for (uint32_t i = 0; i < QUILT_MAX_TASKS; ++i) {
            auto& t = tasks[i];
            if (!t.due) continue;
            uint32_t unmet = 0;
            for (uint32_t d = 0; d < t.dep_count; ++d)
                if (tasks[t.dependencies[d]].due) ++unmet;
            t.run_priority = t.priority;
            t.unmet_deps.store(unmet, std::memory_order_relaxed);
            t.pending.store(true, std::memory_order_relaxed);
            t.scheduled_frame.store(frame, std::memory_order_release);
            ++scheduled;
        }
        graph_in_flight.fetch_add(scheduled, std::memory_order_acq_rel);
        for (uint32_t i = 0; i < QUILT_MAX_TASKS; ++i) {
            auto& t = tasks[i];
            if (!t.due || t.unmet_deps.load(std::memory_order_relaxed) != 0) continue;
            detail::WorkItem wi;
            wi.task_id      = t.id;
            wi.priority     = t.run_priority;
            wi.frame        = frame;
            wi.dt           = t.run_dt;
            wi.frame_budget = frame_budget;
            wi.amortize_thresh = amortize_thresh;
            wi.frame_start  = frame_start;
            push(std::move(wi));
        }

        // 6. utilization
        double total_us = 0;
        for (uint32_t i = 0; i < QUILT_MAX_TASKS; ++i)
            if (tasks[i].active) total_us += tasks[i].stats.avg();
        frame_utilization = (total_us * 1e-6) / frame_budget;
    }

    // ========================================================================
    // Synchronization: help run jobs, then sleep briefly
    // ========================================================================
    template <typename Done>
    void wait_until(Done&& done) {
        while (!done()) {
            if (help_one()) continue;
            std::unique_lock<std::mutex> lk(idle_mutex);
            idle_cv.wait_for(lk, std::chrono::microseconds(200), [&] { return done() || queued.load(std::memory_order_acquire) > 0; });
        }
    }

    void wait_idle() { wait_until([this] { return outstanding.load(std::memory_order_acquire) == 0; }); }

    void wait_priority(Priority p) {
        wait_until([this, p] { return outstanding_pri[static_cast<uint32_t>(p)].load(std::memory_order_acquire) == 0; });
    }

    void wait_group(TaskGroup& g) {
        // Spin-help (no sleeping on idle_cv: a group's last job may finish while others remain).
        uint32_t idle = 0;
        while (!g.done()) {
            if (help_one()) { idle = 0; continue; }
            if (++idle > 64) std::this_thread::yield();
        }
    }
};

namespace detail {
// SchedulerImpl holds alignas(64) members: allocate with that alignment through QUILT_MALLOC.
inline void* aligned_alloc_impl(size_t size, size_t align) {
    void* raw = QUILT_MALLOC(size + align + sizeof(void*));
    if (!raw) return nullptr;
    const uintptr_t p = (reinterpret_cast<uintptr_t>(raw) + sizeof(void*) + align - 1) & ~static_cast<uintptr_t>(align - 1);
    reinterpret_cast<void**>(p)[-1] = raw;
    return reinterpret_cast<void*>(p);
}
inline void aligned_free_impl(void* p) {
    if (p) QUILT_FREE(static_cast<void**>(p)[-1]);
}
} // namespace detail

// ============================================================================
// Public Scheduler methods
// ============================================================================
Scheduler::Scheduler() : impl_(nullptr) {}
Scheduler::~Scheduler() { shutdown(); }

void Scheduler::init(uint32_t thread_count) {
    QUILT_ASSERT(!impl_);
    void* mem = detail::aligned_alloc_impl(sizeof(SchedulerImpl), alignof(SchedulerImpl));
    QUILT_ASSERT(mem);
    impl_ = new (mem) SchedulerImpl();

    if (thread_count == 0) {
        const uint32_t hw = std::thread::hardware_concurrency();
        thread_count = hw > 1 ? hw - 1 : 1;
    }
    thread_count = std::min(thread_count, static_cast<uint32_t>(QUILT_MAX_THREADS));

    impl_->thread_count = thread_count;
    impl_->running.store(true, std::memory_order_release);

    for (uint32_t i = 0; i < thread_count; ++i)
        impl_->workers[i] = std::thread(&SchedulerImpl::worker_fn, impl_, i);

    QUILT_LOG("[quilt] initialized with %u threads\n", thread_count);
}

void Scheduler::shutdown() {
    if (!impl_) return;
    impl_->wait_idle(); // finish what was submitted: jobs may reference the caller's stack
    {
        std::lock_guard<std::mutex> lk(impl_->wake_mutex);
        impl_->running.store(false, std::memory_order_release);
    }
    impl_->wake_cv.notify_all();
    for (uint32_t i = 0; i < impl_->thread_count; ++i)
        if (impl_->workers[i].joinable()) impl_->workers[i].join();
    impl_->~SchedulerImpl();
    detail::aligned_free_impl(impl_);
    impl_ = nullptr;
}

TaskID Scheduler::add_task(const char* name, Priority pri, double freq_hz,
                           TaskFn fn, uint32_t group)
{
    TaskDesc d{};
    d.name = name; d.priority = pri; d.frequency_hz = freq_hz;
    d.fn = std::move(fn); d.group = group;
    return add_task(d);
}

TaskID Scheduler::add_task(const TaskDesc& desc) {
    QUILT_ASSERT(impl_);
    std::lock_guard<std::mutex> lk(impl_->pending_mutex);
    const TaskID slot = impl_->reserve_slot();
    if (slot == INVALID_TASK) return INVALID_TASK;
    detail::PendingTaskOp op;
    op.op   = detail::PendingOp::ADD;
    op.desc = desc;
    op.id   = slot;
    impl_->pending_ops.push_back(std::move(op));
    return slot;
}

void Scheduler::remove_task(TaskID id) {
    QUILT_ASSERT(impl_ && id < QUILT_MAX_TASKS);
    detail::PendingTaskOp op;
    op.op = detail::PendingOp::REMOVE;
    op.id = id;
    impl_->enqueue_op(std::move(op));
}

void Scheduler::set_task_enabled(TaskID id, bool enabled) {
    QUILT_ASSERT(impl_ && id < QUILT_MAX_TASKS);
    detail::PendingTaskOp op;
    op.op = detail::PendingOp::SET_ENABLED;
    op.id = id;
    op.bool_val = enabled;
    impl_->enqueue_op(std::move(op));
}

void Scheduler::set_task_frequency(TaskID id, double freq_hz) {
    QUILT_ASSERT(impl_ && id < QUILT_MAX_TASKS);
    detail::PendingTaskOp op;
    op.op = detail::PendingOp::SET_FREQ;
    op.id = id;
    op.double_val = freq_hz;
    impl_->enqueue_op(std::move(op));
}

void Scheduler::set_task_priority(TaskID id, Priority pri) {
    QUILT_ASSERT(impl_ && id < QUILT_MAX_TASKS);
    detail::PendingTaskOp op;
    op.op = detail::PendingOp::SET_PRI;
    op.id = id;
    op.pri_val = pri;
    impl_->enqueue_op(std::move(op));
}

// --- DAG dependency management (buffered) ---

void Scheduler::add_dependency(TaskID task, TaskID depends_on) {
    QUILT_ASSERT(impl_ && task < QUILT_MAX_TASKS && depends_on < QUILT_MAX_TASKS);
    detail::PendingTaskOp op;
    op.op = detail::PendingOp::ADD_DEP;
    op.id = task;
    op.other = depends_on;
    impl_->enqueue_op(std::move(op));
}

void Scheduler::remove_dependency(TaskID task, TaskID depends_on) {
    QUILT_ASSERT(impl_ && task < QUILT_MAX_TASKS && depends_on < QUILT_MAX_TASKS);
    detail::PendingTaskOp op;
    op.op = detail::PendingOp::REMOVE_DEP;
    op.id = task;
    op.other = depends_on;
    impl_->enqueue_op(std::move(op));
}

void Scheduler::clear_dependencies(TaskID task) {
    QUILT_ASSERT(impl_ && task < QUILT_MAX_TASKS);
    detail::PendingTaskOp op;
    op.op = detail::PendingOp::CLEAR_DEPS;
    op.id = task;
    impl_->enqueue_op(std::move(op));
}

// --- DAG query ---

uint32_t Scheduler::get_active_task_ids(TaskID* out, uint32_t max) const {
    QUILT_ASSERT(impl_);
    uint32_t n = 0;
    for (uint32_t i = 0; i < QUILT_MAX_TASKS && n < max; ++i)
        if (impl_->tasks[i].active) out[n++] = i;
    return n;
}

uint32_t Scheduler::get_dependency_count(TaskID task) const { return impl_->tasks[task].dep_count; }
uint32_t Scheduler::get_dependent_count(TaskID task) const { return impl_->tasks[task].dependent_count; }
const TaskID* Scheduler::get_dependencies(TaskID task) const { return impl_->tasks[task].dependencies; }
const TaskID* Scheduler::get_dependents(TaskID task) const { return impl_->tasks[task].dependents; }

// --- one-shot dispatch ---

void Scheduler::dispatch(Priority pri, TaskFn fn, TaskGroup* group) {
    QUILT_ASSERT(impl_);
    if (group) group->pending.fetch_add(1, std::memory_order_relaxed);
    detail::WorkItem wi;
    wi.fn = std::move(fn);
    wi.group = group;
    wi.priority = pri;
    wi.frame_budget = impl_->frame_budget;
    wi.frame_start = detail::now();
    impl_->push(std::move(wi));
}

void Scheduler::wait(TaskGroup& group) { QUILT_ASSERT(impl_); impl_->wait_group(group); }

// --- frame driver ---

void Scheduler::tick(double frame_dt) {
    QUILT_ASSERT(impl_);
    impl_->tick(frame_dt);
}

void Scheduler::wait_idle() { QUILT_ASSERT(impl_); impl_->wait_idle(); }
void Scheduler::wait_priority(Priority p) { QUILT_ASSERT(impl_); impl_->wait_priority(p); }

// --- profiling ---

TaskStats Scheduler::get_stats(TaskID id) const {
    QUILT_ASSERT(impl_ && id < QUILT_MAX_TASKS);
    auto& t = impl_->tasks[id];
    return TaskStats{
        t.stats.avg(), t.stats.max_val(), t.stats.min_val(),
        t.stats.variance(),
        (t.stats.avg() * 1e-6) / impl_->frame_budget,
        t.run_count.load(std::memory_order_relaxed), t.amortized_count.load(std::memory_order_relaxed)
    };
}

double Scheduler::get_frame_utilization() const { return impl_ ? impl_->frame_utilization : 0; }
uint32_t Scheduler::get_thread_count() const { return impl_ ? impl_->thread_count : 0; }
uint32_t Scheduler::current_thread_index() const { return impl_ ? impl_->thread_index() : 0; }

const char* Scheduler::get_task_name(TaskID id) const {
    QUILT_ASSERT(impl_ && id < QUILT_MAX_TASKS);
    return impl_->tasks[id].name;
}

// --- tuning (main thread) ---

void Scheduler::set_frame_budget(double s) { QUILT_ASSERT(impl_); impl_->frame_budget = s; }
void Scheduler::set_amortize_threshold(double f) { QUILT_ASSERT(impl_); impl_->amortize_thresh = f; }
void Scheduler::enable_auto_priority(bool e) { QUILT_ASSERT(impl_); impl_->auto_priority = e; }

// --- batch builder ---

void BatchBuilder::flush(Scheduler& sched, Priority pri, TaskGroup* group) {
    if (count_ == 0) return;
    auto batch = std::make_shared<std::vector<TaskFn>>(std::make_move_iterator(fns_), std::make_move_iterator(fns_ + count_));
    sched.dispatch(pri, [batch](TaskContext& ctx) {
        for (auto& fn : *batch) fn(ctx);
    }, group);
    count_ = 0;
}

} // namespace quilt

#endif // QUILT_IMPLEMENTATION_GUARD_
#endif // QUILT_IMPLEMENTATION

/*
 * ----------------------------------------------------------------------------
 * MIT License
 *
 * Copyright (c) 2026
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND.
 * ----------------------------------------------------------------------------
 * ALTERNATIVELY, Public Domain (unlicense.org)
 * ----------------------------------------------------------------------------
 */
