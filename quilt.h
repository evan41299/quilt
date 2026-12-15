/*
 * quilt.h - v2.0 - STB-style single-header multithreading scheduler
 *
 * DAG-driven, priority-aware task scheduler with Vyukov MPMC queues,
 * render thread isolation, double-buffered shared state, job batching,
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
 *   #define QUILT_MAX_DEPS         8       // max dependencies per task
 *   #define QUILT_QUEUE_CAP        1024    // MPMC queue capacity (power of 2)
 *   #define QUILT_HISTORY_DEPTH    64
 *   #define QUILT_AMORTIZE_BUDGET  0.8
 *   #define QUILT_STAT_BUFFER_CAP  256     // per-worker stat ring buffer
 *   #define QUILT_RENDER_CMD_CAP   4096    // render command buffer capacity
 *   #define QUILT_ASSERT(x)        assert(x)
 *   #define QUILT_MALLOC(sz)       malloc(sz)
 *   #define QUILT_FREE(p)          free(p)
 *   #define QUILT_LOG(fmt, ...)    printf(fmt, ##__VA_ARGS__)
 *
 * QUICK START:
 *   quilt::Scheduler sched;
 *   sched.init(4);
 *
 *   auto phys = sched.add_task("Physics", quilt::Priority::HIGH, 120.0,
 *       [](quilt::TaskContext& ctx) { step_physics(ctx.dt); });
 *
 *   auto anim = sched.add_task("Animation", quilt::Priority::NORMAL, 60.0,
 *       [](quilt::TaskContext& ctx) { blend_anims(ctx.dt); });
 *
 *   sched.add_dependency(anim, phys); // anim waits for physics
 *
 *   quilt::DoubleBuffer<TransformArray> transforms;
 *   while (running) {
 *       sched.tick(target_frame_dt);
 *       transforms.swap();
 *       render();
 *   }
 *   sched.shutdown();
 *
 * LICENSE: MIT / Public Domain - see end of file
 */

#ifndef QUILT_H
#define QUILT_H

#include <cstdint>
#include <cstddef>
#include <functional>
#include <atomic>
#include <new>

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
    double   dt;
    double   frame_dt;
    double   budget_remain;
    uint32_t thread_index;
    TaskID   id;
    bool     should_amortize;
};

using TaskFn = std::function<void(TaskContext&)>;

// NOTE: std::function heap-allocates for captures > ~24 bytes.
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
    double      frequency_hz  = 0;
    TaskFn      fn;
    uint32_t    group         = 0;
    TaskID      dependencies[QUILT_MAX_DEPS]{};
    uint32_t    dep_count     = 0;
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
struct BatchBuilder {
    void add(TaskFn fn) {
        if (count_ < max_batch) fns_[count_++] = std::move(fn);
    }

    void flush(struct Scheduler& sched, Priority pri = Priority::NORMAL);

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
    void init(uint32_t thread_count = 0);
    void shutdown();

    // --- recurring tasks ---
    TaskID add_task(const char* name, Priority pri, double freq_hz, TaskFn fn, uint32_t group = 0);
    TaskID add_task(const TaskDesc& desc);
    void   remove_task(TaskID id);
    void   set_task_enabled(TaskID id, bool enabled);
    void   set_task_frequency(TaskID id, double freq_hz);
    void   set_task_priority(TaskID id, Priority pri);

    // --- DAG dependencies ---
    void add_dependency(TaskID task, TaskID depends_on);
    void remove_dependency(TaskID task, TaskID depends_on);
    void clear_dependencies(TaskID task);

    // --- DAG query (for ImGui node graph visualization) ---
    uint32_t      get_active_task_ids(TaskID* out, uint32_t max) const;
    uint32_t      get_dependency_count(TaskID task) const;
    uint32_t      get_dependent_count(TaskID task) const;
    const TaskID* get_dependencies(TaskID task) const;
    const TaskID* get_dependents(TaskID task) const;

    // --- one-shot dispatch ---
    void dispatch(Priority pri, TaskFn fn);

    // TODO: parallel_for(uint32_t begin, uint32_t end, uint32_t grain,
    //           Priority pri, std::function<void(uint32_t start, uint32_t end, TaskContext&)> fn);

    // --- frame driver ---
    void tick(double frame_dt);

    // --- synchronization ---
    void wait_idle();
    void wait_priority(Priority p);

    // --- profiling ---
    TaskStats   get_stats(TaskID id) const;
    double      get_frame_utilization() const;
    uint32_t    get_thread_count() const;
    const char* get_task_name(TaskID id) const;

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

// ============================================================================
// ECS INTEGRATION NOTES
//
// 1. COMPONENT STORAGE: DoubleBuffer<ComponentArray<T>> for render-read data.
// 2. ARCHETYPE CHUNKS: independently processable; use parallel_for (TODO).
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

#include <thread>
#include <mutex>
#include <condition_variable>
#include <algorithm>
#include <cstring>
#include <cmath>
#include <chrono>
#include <vector>
#include <memory>

namespace quilt {
namespace detail {

// ============================================================================
// Vyukov bounded MPMC queue
//
// Correct for any number of concurrent producers and consumers.
// Cap must be power of 2. Lock-free, wait-free for try operations.
// ============================================================================
template <typename T, uint32_t Cap>
struct MPMCQueue {
    static_assert((Cap & (Cap - 1)) == 0, "Cap must be power of 2");

    MPMCQueue() {
        for (uint32_t i = 0; i < Cap; ++i)
            cells_[i].sequence.store(i, std::memory_order_relaxed);
    }

    bool try_push(const T& val) {
        Cell* cell;
        uint64_t pos = enqueue_.load(std::memory_order_relaxed);
        for (;;) {
            cell = &cells_[pos & (Cap - 1)];
            uint64_t seq = cell->sequence.load(std::memory_order_acquire);
            auto diff = (int64_t)seq - (int64_t)pos;
            if (diff == 0) {
                if (enqueue_.compare_exchange_weak(pos, pos + 1,
                        std::memory_order_relaxed)) break;
            } else if (diff < 0) {
                return false;
            } else {
                pos = enqueue_.load(std::memory_order_relaxed);
            }
        }
        cell->data = val;
        cell->sequence.store(pos + 1, std::memory_order_release);
        return true;
    }

    bool try_pop(T& out) {
        Cell* cell;
        uint64_t pos = dequeue_.load(std::memory_order_relaxed);
        for (;;) {
            cell = &cells_[pos & (Cap - 1)];
            uint64_t seq = cell->sequence.load(std::memory_order_acquire);
            auto diff = (int64_t)seq - (int64_t)(pos + 1);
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
        cell->sequence.store(pos + Cap, std::memory_order_release);
        return true;
    }

    bool empty() const {
        uint64_t e = enqueue_.load(std::memory_order_relaxed);
        uint64_t d = dequeue_.load(std::memory_order_relaxed);
        return d >= e;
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
// Per-worker stat entry (lock-free worker → main thread drain)
// ============================================================================
struct StatEntry {
    TaskID task_id;
    double elapsed_us;
};

struct StatRing {
    StatEntry entries[QUILT_STAT_BUFFER_CAP];
    std::atomic<uint32_t> write_pos{0};
    uint32_t              read_pos = 0;

    void push(TaskID id, double us) {
        uint32_t w = write_pos.load(std::memory_order_relaxed);
        uint32_t next = (w + 1) % QUILT_STAT_BUFFER_CAP;
        entries[w] = {id, us};
        write_pos.store(next, std::memory_order_release);
    }

    template <typename F>
    void drain(F&& callback) {
        uint32_t w = write_pos.load(std::memory_order_acquire);
        while (read_pos != w) {
            callback(entries[read_pos]);
            read_pos = (read_pos + 1) % QUILT_STAT_BUFFER_CAP;
        }
    }
};

// ============================================================================
// Clock helpers
// ============================================================================
using Clock     = std::chrono::high_resolution_clock;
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
// ============================================================================
struct InternalTask {
    char        name[64]{};
    TaskFn      fn;
    Priority    priority       = Priority::NORMAL;
    Priority    base_priority  = Priority::NORMAL;
    double      interval_s     = 0;
    double      accumulator    = 0;
    double      last_dt        = 0;
    uint32_t    group          = 0;
    TaskID      id             = INVALID_TASK;
    bool        active         = false;
    bool        enabled        = true;
    bool        one_shot       = false;
    bool        pending        = false;
    bool        due_this_frame = false;
    RollingStats stats;
    uint64_t    run_count        = 0;
    uint64_t    amortized_count  = 0;

    // --- DAG ---
    TaskID   dependencies[QUILT_MAX_DEPS]{};
    uint32_t dep_count = 0;
    TaskID   dependents[QUILT_MAX_DEPS]{};
    uint32_t dependent_count = 0;
    std::atomic<uint32_t> unmet_deps{0};
};

// ============================================================================
// Work item for MPMC queues
// ============================================================================
struct WorkItem {
    TaskID   task_id  = INVALID_TASK;
    TaskFn   fn;
    Priority priority = Priority::NORMAL;
};

// ============================================================================
// Pending task operation (double-buffered add/remove)
// ============================================================================
enum class PendingOp : uint8_t { ADD, REMOVE, SET_ENABLED, SET_FREQ, SET_PRI };

struct PendingTaskOp {
    PendingOp op;
    TaskDesc  desc;
    TaskID    id;
    bool      bool_val;
    double    double_val;
    Priority  pri_val;
};

} // namespace detail

// ============================================================================
// SchedulerImpl
// ============================================================================
struct SchedulerImpl {
    // --- thread pool ---
    std::thread workers[QUILT_MAX_THREADS];
    detail::MPMCQueue<detail::WorkItem, QUILT_QUEUE_CAP> queues[(uint8_t)Priority::COUNT_];
    uint32_t                thread_count = 0;
    std::atomic<bool>       running{false};
    std::mutex              wake_mutex;
    std::condition_variable wake_cv;
    std::atomic<uint32_t>   active_jobs{0};
    std::atomic<uint32_t>   priority_active[(uint8_t)Priority::COUNT_]{};
    std::mutex              idle_mutex;
    std::condition_variable idle_cv;

    // --- per-worker stat rings ---
    detail::StatRing stat_rings[QUILT_MAX_THREADS];

    // --- task registry ---
    detail::InternalTask tasks[QUILT_MAX_TASKS];
    uint32_t             next_id = 0;

    // --- pending operations ---
    detail::PendingTaskOp pending_ops[QUILT_MAX_TASKS];
    std::atomic<uint32_t> pending_count{0};
    std::mutex            pending_mutex;

    // --- frame state ---
    double                frame_budget      = 1.0 / 60.0;
    double                amortize_thresh   = QUILT_AMORTIZE_BUDGET;
    detail::TimePoint     frame_start;
    double                frame_utilization = 0.0;

    // --- feature flags ---
    bool auto_priority = true;

    // ========================================================================
    // Worker loop
    // ========================================================================
    void worker_fn(uint32_t idx) {
        while (running.load(std::memory_order_relaxed)) {
            detail::WorkItem item;
            bool got = false;

            for (uint8_t p = 0; p < (uint8_t)Priority::COUNT_; ++p) {
                if (queues[p].try_pop(item)) { got = true; break; }
            }

            if (got) {
                execute_item(item, idx);
            } else {
                std::unique_lock<std::mutex> lk(wake_mutex);
                wake_cv.wait_for(lk, std::chrono::microseconds(100));
            }
        }
    }

    // ========================================================================
    // Execute a single work item
    // ========================================================================
    void execute_item(detail::WorkItem& item, uint32_t thread_idx) {
        active_jobs.fetch_add(1, std::memory_order_relaxed);

        uint8_t pi = (uint8_t)item.priority;
        priority_active[pi].fetch_add(1, std::memory_order_relaxed);

        double budget_remain = frame_budget -
            detail::elapsed_s(frame_start, detail::now());

        TaskContext ctx{};
        ctx.frame_dt      = frame_budget;
        ctx.budget_remain = budget_remain;
        ctx.thread_index  = thread_idx;
        ctx.id            = item.task_id;

        detail::InternalTask* t = nullptr;
        if (item.task_id != INVALID_TASK) {
            t = &tasks[item.task_id];
            ctx.dt = t->last_dt > 0 ? t->last_dt : t->interval_s;
            ctx.should_amortize = (budget_remain < frame_budget * (1.0 - amortize_thresh));
        } else {
            ctx.dt = frame_budget;
            ctx.should_amortize = false;
        }

        auto start = detail::now();

        if (item.fn)         item.fn(ctx);
        else if (t && t->fn) t->fn(ctx);

        double elapsed = detail::elapsed_us(start, detail::now());

        if (t) {
            stat_rings[thread_idx].push(item.task_id, elapsed);
            t->run_count++;
            if (ctx.should_amortize) t->amortized_count++;
            t->pending = false;
        }

        // --- DAG: propagate completion to dependents ---
        if (t) {
            for (uint32_t i = 0; i < t->dependent_count; ++i) {
                TaskID dep_id = t->dependents[i];
                auto& dep = tasks[dep_id];
                if (!dep.active || !dep.due_this_frame) continue;
                uint32_t prev = dep.unmet_deps.fetch_sub(1, std::memory_order_acq_rel);
                if (prev == 1) {
                    detail::WorkItem wi;
                    wi.task_id  = dep_id;
                    wi.priority = dep.priority;
                    dep.pending = true;
                    queues[(uint8_t)dep.priority].try_push(wi);
                    wake_cv.notify_all();
                }
            }
        }

        priority_active[pi].fetch_sub(1, std::memory_order_relaxed);
        uint32_t prev = active_jobs.fetch_sub(1, std::memory_order_relaxed);
        if (prev == 1) {
            std::lock_guard<std::mutex> lk(idle_mutex);
            idle_cv.notify_all();
        }
    }

    // ========================================================================
    // Apply pending operations (called at start of tick)
    // ========================================================================
    void apply_pending_ops() {
        uint32_t n = pending_count.exchange(0, std::memory_order_acquire);
        for (uint32_t i = 0; i < n; ++i) {
            auto& op = pending_ops[i];
            switch (op.op) {
                case detail::PendingOp::ADD:
                    alloc_task_internal(op.desc, op.id);
                    break;
                case detail::PendingOp::REMOVE:
                    tasks[op.id].active = false;
                    break;
                case detail::PendingOp::SET_ENABLED:
                    tasks[op.id].enabled = op.bool_val;
                    break;
                case detail::PendingOp::SET_FREQ:
                    tasks[op.id].interval_s = op.double_val > 0 ? 1.0 / op.double_val : 0;
                    break;
                case detail::PendingOp::SET_PRI: {
                    auto& t = tasks[op.id];
                    t.priority = op.pri_val;
                    t.base_priority = op.pri_val;
                    break;
                }
            }
        }
    }

    // ========================================================================
    // Internal task allocation (main thread only, via apply_pending_ops)
    // ========================================================================
    void alloc_task_internal(const TaskDesc& desc, TaskID slot) {
        auto& t = tasks[slot];
        t = detail::InternalTask{};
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

        t.dep_count = desc.dep_count;
        for (uint32_t i = 0; i < desc.dep_count; ++i) {
            TaskID dep = desc.dependencies[i];
            t.dependencies[i] = dep;
            auto& parent = tasks[dep];
            QUILT_ASSERT(parent.dependent_count < QUILT_MAX_DEPS);
            parent.dependents[parent.dependent_count++] = slot;
        }

        if (t.one_shot) {
            if (desc.dep_count == 0) {
                detail::WorkItem wi;
                wi.task_id  = slot;
                wi.priority = desc.priority;
                t.pending   = true;
                queues[(uint8_t)desc.priority].try_push(wi);
                wake_cv.notify_all();
            } else {
                t.due_this_frame = true;
                t.unmet_deps.store(desc.dep_count, std::memory_order_relaxed);
            }
        }
    }

    // ========================================================================
    // Reserve a free task slot
    // ========================================================================
    TaskID reserve_slot() {
        // TODO: maintain a free list for O(1) allocation
        for (uint32_t i = 0; i < QUILT_MAX_TASKS; ++i) {
            uint32_t idx = (next_id + i) % QUILT_MAX_TASKS;
            if (!tasks[idx].active) {
                next_id = idx + 1;
                return idx;
            }
        }
        QUILT_ASSERT(false && "QUILT_MAX_TASKS exceeded");
        return INVALID_TASK;
    }

    // ========================================================================
    // Tick — called once per frame from main thread
    // ========================================================================
    void tick(double frame_dt) {
        frame_start  = detail::now();
        frame_budget = frame_dt > 0 ? frame_dt : frame_budget;

        // 1. drain per-worker stat rings
        for (uint32_t w = 0; w < thread_count; ++w) {
            stat_rings[w].drain([this](const detail::StatEntry& e) {
                if (e.task_id < QUILT_MAX_TASKS && tasks[e.task_id].active)
                    tasks[e.task_id].stats.push(e.elapsed_us);
            });
        }

        // 2. apply buffered add/remove/modify ops
        apply_pending_ops();

        // 3. determine which recurring tasks are due
        for (uint32_t i = 0; i < QUILT_MAX_TASKS; ++i) {
            auto& t = tasks[i];
            t.due_this_frame = false;
            if (!t.active || !t.enabled || t.one_shot || t.pending) continue;

            t.accumulator += frame_dt;
            if (t.interval_s > 0 && t.accumulator < t.interval_s) continue;

            t.last_dt     = t.accumulator;
            t.accumulator = (t.interval_s > 0) ? std::fmod(t.accumulator, t.interval_s) : 0;
            t.due_this_frame = true;
        }

        // 4. compute unmet dep counts
        for (uint32_t i = 0; i < QUILT_MAX_TASKS; ++i) {
            auto& t = tasks[i];
            if (!t.due_this_frame) continue;

            uint32_t unmet = 0;
            for (uint32_t d = 0; d < t.dep_count; ++d) {
                if (tasks[t.dependencies[d]].due_this_frame)
                    ++unmet;
            }
            t.unmet_deps.store(unmet, std::memory_order_relaxed);
        }

        // 5. auto-priority demotion
        if (auto_priority) {
            for (uint32_t i = 0; i < QUILT_MAX_TASKS; ++i) {
                auto& t = tasks[i];
                if (!t.active || !t.due_this_frame || t.stats.count < 4) continue;

                double duty = (t.stats.avg() * 1e-6) / frame_budget;
                if (duty > 0.25 && (uint8_t)t.priority < (uint8_t)Priority::LOW) {
                    t.priority = (Priority)((uint8_t)t.priority + 1);
                    QUILT_LOG("[quilt] auto-demoted '%s' to priority %u\n",
                              t.name, (uint8_t)t.priority);
                } else if (duty < 0.10 && t.priority != t.base_priority) {
                    t.priority = t.base_priority;
                }
            }
        }

        // 6. enqueue tasks with zero unmet dependencies
        for (uint32_t i = 0; i < QUILT_MAX_TASKS; ++i) {
            auto& t = tasks[i];
            if (!t.due_this_frame || t.pending) continue;
            if (t.unmet_deps.load(std::memory_order_relaxed) != 0) continue;

            detail::WorkItem wi;
            wi.task_id  = t.id;
            wi.priority = t.priority;
            t.pending   = true;
            queues[(uint8_t)t.priority].try_push(wi);
        }

        wake_cv.notify_all();

        // 7. compute utilization
        double total_us = 0;
        for (uint32_t i = 0; i < QUILT_MAX_TASKS; ++i) {
            if (tasks[i].active) total_us += tasks[i].stats.avg();
        }
        frame_utilization = (total_us * 1e-6) / frame_budget;
    }

    // ========================================================================
    // Synchronization
    // ========================================================================
    void wait_idle() {
        for (;;) {
            bool empty = true;
            for (uint8_t p = 0; p < (uint8_t)Priority::COUNT_; ++p)
                if (!queues[p].empty()) { empty = false; break; }
            if (empty && active_jobs.load(std::memory_order_relaxed) == 0) break;
            std::unique_lock<std::mutex> lk(idle_mutex);
            idle_cv.wait_for(lk, std::chrono::microseconds(50));
        }
    }

    void wait_priority(Priority p) {
        uint8_t pi = (uint8_t)p;
        while (!queues[pi].empty() ||
               priority_active[pi].load(std::memory_order_relaxed) > 0)
        {
            std::unique_lock<std::mutex> lk(idle_mutex);
            idle_cv.wait_for(lk, std::chrono::microseconds(50));
        }
    }
};

// ============================================================================
// Public Scheduler methods
// ============================================================================
Scheduler::Scheduler() : impl_(nullptr) {}
Scheduler::~Scheduler() { shutdown(); }

void Scheduler::init(uint32_t thread_count) {
    QUILT_ASSERT(!impl_);
    impl_ = (SchedulerImpl*)QUILT_MALLOC(sizeof(SchedulerImpl));
    new (impl_) SchedulerImpl();

    if (thread_count == 0)
        thread_count = std::max(2u, std::thread::hardware_concurrency());
    thread_count = std::min(thread_count, (uint32_t)QUILT_MAX_THREADS);

    impl_->thread_count = thread_count;
    impl_->running.store(true, std::memory_order_relaxed);
    impl_->frame_start = detail::now();

    for (uint32_t i = 0; i < thread_count; ++i)
        impl_->workers[i] = std::thread(&SchedulerImpl::worker_fn, impl_, i);

    QUILT_LOG("[quilt] initialized with %u threads\n", thread_count);
}

void Scheduler::shutdown() {
    if (!impl_) return;
    impl_->running.store(false, std::memory_order_relaxed);
    impl_->wake_cv.notify_all();
    for (uint32_t i = 0; i < impl_->thread_count; ++i)
        if (impl_->workers[i].joinable()) impl_->workers[i].join();
    impl_->~SchedulerImpl();
    QUILT_FREE(impl_);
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
    TaskID slot = impl_->reserve_slot();

    uint32_t idx = impl_->pending_count.load(std::memory_order_relaxed);
    QUILT_ASSERT(idx < QUILT_MAX_TASKS);
    auto& op = impl_->pending_ops[idx];
    op.op   = detail::PendingOp::ADD;
    op.desc = desc;
    op.id   = slot;
    impl_->pending_count.store(idx + 1, std::memory_order_release);

    impl_->tasks[slot].active = true;
    return slot;
}

void Scheduler::remove_task(TaskID id) {
    QUILT_ASSERT(impl_ && id < QUILT_MAX_TASKS);
    std::lock_guard<std::mutex> lk(impl_->pending_mutex);
    uint32_t idx = impl_->pending_count.load(std::memory_order_relaxed);
    auto& op = impl_->pending_ops[idx];
    op.op = detail::PendingOp::REMOVE;
    op.id = id;
    impl_->pending_count.store(idx + 1, std::memory_order_release);
}

void Scheduler::set_task_enabled(TaskID id, bool enabled) {
    QUILT_ASSERT(impl_ && id < QUILT_MAX_TASKS);
    std::lock_guard<std::mutex> lk(impl_->pending_mutex);
    uint32_t idx = impl_->pending_count.load(std::memory_order_relaxed);
    auto& op = impl_->pending_ops[idx];
    op.op = detail::PendingOp::SET_ENABLED;
    op.id = id;
    op.bool_val = enabled;
    impl_->pending_count.store(idx + 1, std::memory_order_release);
}

void Scheduler::set_task_frequency(TaskID id, double freq_hz) {
    QUILT_ASSERT(impl_ && id < QUILT_MAX_TASKS);
    std::lock_guard<std::mutex> lk(impl_->pending_mutex);
    uint32_t idx = impl_->pending_count.load(std::memory_order_relaxed);
    auto& op = impl_->pending_ops[idx];
    op.op = detail::PendingOp::SET_FREQ;
    op.id = id;
    op.double_val = freq_hz;
    impl_->pending_count.store(idx + 1, std::memory_order_release);
}

void Scheduler::set_task_priority(TaskID id, Priority pri) {
    QUILT_ASSERT(impl_ && id < QUILT_MAX_TASKS);
    std::lock_guard<std::mutex> lk(impl_->pending_mutex);
    uint32_t idx = impl_->pending_count.load(std::memory_order_relaxed);
    auto& op = impl_->pending_ops[idx];
    op.op = detail::PendingOp::SET_PRI;
    op.id = id;
    op.pri_val = pri;
    impl_->pending_count.store(idx + 1, std::memory_order_release);
}

// --- DAG dependency management ---

void Scheduler::add_dependency(TaskID task, TaskID depends_on) {
    QUILT_ASSERT(impl_ && task < QUILT_MAX_TASKS && depends_on < QUILT_MAX_TASKS);
    auto& t = impl_->tasks[task];
    auto& parent = impl_->tasks[depends_on];

    for (uint32_t i = 0; i < t.dep_count; ++i)
        if (t.dependencies[i] == depends_on) return;

    QUILT_ASSERT(t.dep_count < QUILT_MAX_DEPS && "dependency limit reached");
    QUILT_ASSERT(parent.dependent_count < QUILT_MAX_DEPS && "dependent limit reached");

    t.dependencies[t.dep_count++] = depends_on;
    parent.dependents[parent.dependent_count++] = task;
}

void Scheduler::remove_dependency(TaskID task, TaskID depends_on) {
    QUILT_ASSERT(impl_ && task < QUILT_MAX_TASKS && depends_on < QUILT_MAX_TASKS);
    auto& t = impl_->tasks[task];
    auto& parent = impl_->tasks[depends_on];

    for (uint32_t i = 0; i < t.dep_count; ++i) {
        if (t.dependencies[i] == depends_on) {
            t.dependencies[i] = t.dependencies[--t.dep_count];
            break;
        }
    }
    for (uint32_t i = 0; i < parent.dependent_count; ++i) {
        if (parent.dependents[i] == task) {
            parent.dependents[i] = parent.dependents[--parent.dependent_count];
            break;
        }
    }
}

void Scheduler::clear_dependencies(TaskID task) {
    QUILT_ASSERT(impl_ && task < QUILT_MAX_TASKS);
    auto& t = impl_->tasks[task];
    for (uint32_t i = 0; i < t.dep_count; ++i) {
        auto& parent = impl_->tasks[t.dependencies[i]];
        for (uint32_t j = 0; j < parent.dependent_count; ++j) {
            if (parent.dependents[j] == task) {
                parent.dependents[j] = parent.dependents[--parent.dependent_count];
                break;
            }
        }
    }
    t.dep_count = 0;
}

// --- DAG query ---

uint32_t Scheduler::get_active_task_ids(TaskID* out, uint32_t max) const {
    QUILT_ASSERT(impl_);
    uint32_t n = 0;
    for (uint32_t i = 0; i < QUILT_MAX_TASKS && n < max; ++i)
        if (impl_->tasks[i].active) out[n++] = i;
    return n;
}

uint32_t Scheduler::get_dependency_count(TaskID task) const {
    return impl_->tasks[task].dep_count;
}

uint32_t Scheduler::get_dependent_count(TaskID task) const {
    return impl_->tasks[task].dependent_count;
}

const TaskID* Scheduler::get_dependencies(TaskID task) const {
    return impl_->tasks[task].dependencies;
}

const TaskID* Scheduler::get_dependents(TaskID task) const {
    return impl_->tasks[task].dependents;
}

// --- one-shot dispatch ---

void Scheduler::dispatch(Priority pri, TaskFn fn) {
    QUILT_ASSERT(impl_);
    detail::WorkItem wi;
    wi.fn = std::move(fn);
    wi.priority = pri;
    impl_->queues[(uint8_t)pri].try_push(wi);
    impl_->wake_cv.notify_all();
}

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
        t.run_count, t.amortized_count
    };
}

double Scheduler::get_frame_utilization() const {
    return impl_ ? impl_->frame_utilization : 0;
}

uint32_t Scheduler::get_thread_count() const {
    return impl_ ? impl_->thread_count : 0;
}

const char* Scheduler::get_task_name(TaskID id) const {
    QUILT_ASSERT(impl_ && id < QUILT_MAX_TASKS);
    return impl_->tasks[id].name;
}

// --- tuning ---

void Scheduler::set_frame_budget(double s) {
    QUILT_ASSERT(impl_);
    impl_->frame_budget = s;
}

void Scheduler::set_amortize_threshold(double f) {
    QUILT_ASSERT(impl_);
    impl_->amortize_thresh = f;
}

void Scheduler::enable_auto_priority(bool e) {
    QUILT_ASSERT(impl_);
    impl_->auto_priority = e;
}

// --- batch builder ---

void BatchBuilder::flush(Scheduler& sched, Priority pri) {
    if (count_ == 0) return;
    auto batch = std::make_shared<std::vector<TaskFn>>(fns_, fns_ + count_);
    sched.dispatch(pri, [batch](TaskContext& ctx) {
        for (auto& fn : *batch) fn(ctx);
    });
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
