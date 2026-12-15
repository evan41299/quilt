// quilt tests: behaviour, regressions from 2.0, and stress. Build with -fsanitize=thread too
// (see CMakeLists.txt): every test must pass and TSan must stay silent.
#define QUILT_IMPLEMENTATION
#include "../quilt.h"

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <random>
#include <thread>
#include <unistd.h>
#include <vector>

using namespace std::chrono_literals;
using quilt::Priority;
using quilt::TaskContext;

namespace {

int failures = 0;
void check(bool ok, const char* what) {
    std::printf("%s %s\n", ok ? "PASS" : "FAIL", what);
    failures += ok ? 0 : 1;
}

void sleepUs(int us) { std::this_thread::sleep_for(std::chrono::microseconds(us)); }

// 2.0: a dependency added right after add_task (before the first tick) was wiped.
void dependencyBeforeFirstTick() {
    quilt::Scheduler s;
    s.init(4);
    std::atomic<bool> physDone{false};
    std::atomic<int> early{0}, animRuns{0};
    auto phys = s.add_task("Physics", Priority::HIGH, 60.0, [&](TaskContext&) {
        physDone = false;
        sleepUs(2000);
        physDone = true;
    });
    auto anim = s.add_task("Animation", Priority::NORMAL, 60.0, [&](TaskContext&) {
        if (!physDone) ++early;
        ++animRuns;
    });
    s.add_dependency(anim, phys);
    for (int f = 0; f < 60; ++f) {
        s.tick(1.0 / 60.0);
        s.wait_idle();
    }
    check(s.get_dependency_count(anim) == 1 && s.get_dependent_count(phys) == 1, "dependency added before the first tick is kept");
    check(animRuns == 60 && early == 0, "a dependent always runs after its dependency within the frame");
}

// 2.0: a slow dependency still running from the last frame didn't hold its dependent back.
void dependencyAcrossFrames() {
    quilt::Scheduler s;
    s.init(4);
    std::atomic<int> physRunning{0}, overlap{0}, selfOverlap{0}, animRuns{0}, physRuns{0};
    auto phys = s.add_task("Physics", Priority::HIGH, 60.0, [&](TaskContext&) {
        if (physRunning.fetch_add(1) != 0) ++selfOverlap;
        sleepUs(25000);
        ++physRuns;
        physRunning.fetch_sub(1);
    });
    auto anim = s.add_task("Animation", Priority::NORMAL, 60.0, [&](TaskContext&) {
        if (physRunning.load() != 0) ++overlap;
        ++animRuns;
    });
    s.add_dependency(anim, phys);
    for (int f = 0; f < 60; ++f) { // a game loop: never waits for the tasks
        s.tick(1.0 / 60.0);
        sleepUs(16000);
    }
    s.wait_idle();
    check(overlap == 0 && animRuns > 10, "a dependent never runs while its dependency is still running from an earlier frame");
    check(selfOverlap == 0 && physRuns > 10, "a recurring task never overlaps itself");
}

// 2.0: jobs past the queue's capacity were dropped silently.
void noDroppedJobs() {
    quilt::Scheduler s;
    s.init(2);
    std::atomic<int> ran{0};
    for (int i = 0; i < 100000; ++i) s.dispatch(Priority::NORMAL, [&](TaskContext&) { ran.fetch_add(1, std::memory_order_relaxed); });
    s.wait_idle();
    check(ran == 100000, "100k dispatched jobs all run (full queues spill over)");

    // A recurring task whose push lands in a full queue still runs (2.0 left it pending forever).
    std::atomic<int> recurring{0};
    s.add_task("Tick", Priority::LOW, 0.0 + 60.0, [&](TaskContext&) { ++recurring; });
    std::atomic<bool> block{true};
    s.dispatch(Priority::CRITICAL, [&](TaskContext&) { while (block) std::this_thread::yield(); });
    s.dispatch(Priority::CRITICAL, [&](TaskContext&) { while (block) std::this_thread::yield(); });
    for (int i = 0; i < 3 * QUILT_QUEUE_CAP; ++i) s.dispatch(Priority::LOW, [](TaskContext&) {});
    s.tick(1.0 / 60.0);
    block = false;
    s.wait_idle();
    s.tick(1.0 / 60.0);
    s.wait_idle();
    check(recurring == 2, "a recurring task queued behind a full queue still runs, and again next frame");
}

void waitIdleMeansDone() {
    quilt::Scheduler s;
    s.init(4);
    int early = 0;
    for (int i = 0; i < 2000; ++i) {
        std::atomic<bool> done{false};
        s.dispatch(Priority::NORMAL, [&](TaskContext&) {
            sleepUs(5);
            done = true;
        });
        s.wait_idle();
        if (!done) ++early;
        while (!done) std::this_thread::yield();
    }
    check(early == 0, "wait_idle returns only after submitted jobs finish");

    std::atomic<int> highDone{0};
    for (int i = 0; i < 50; ++i) s.dispatch(Priority::HIGH, [&](TaskContext&) { sleepUs(100); ++highDone; });
    s.dispatch(Priority::IDLE, [&](TaskContext&) { sleepUs(20000); });
    s.wait_priority(Priority::HIGH);
    check(highDone == 50, "wait_priority waits for that priority only");
}

// 2.0: one-shot add_task tasks never freed their slot; the 513th indexed tasks[UINT32_MAX].
void oneShotsFreeSlots() {
    quilt::Scheduler s;
    s.init(2);
    std::atomic<int> ran{0};
    for (int i = 0; i < 2000; ++i) {
        s.add_task("once", Priority::NORMAL, 0.0, [&](TaskContext&) { ++ran; });
        s.tick(1.0 / 60.0);
        s.wait_idle();
    }
    s.tick(1.0 / 60.0); // reclaims the last one
    quilt::TaskID ids[QUILT_MAX_TASKS];
    check(ran == 2000 && s.get_active_task_ids(ids, QUILT_MAX_TASKS) == 0, "2000 one-shot tasks run once each and free their slots");
}

void groupsAndParallelFor() {
    for (const uint32_t threads : {1u, 4u}) {
        quilt::Scheduler s;
        s.init(threads);
        std::vector<uint64_t> data(1 << 20);
        for (size_t i = 0; i < data.size(); ++i) data[i] = i;
        std::atomic<uint64_t> sum{0};
        s.parallel_for(0, static_cast<uint32_t>(data.size()), 4096, [&](uint32_t a, uint32_t b, TaskContext&) {
            uint64_t local = 0;
            for (uint32_t i = a; i < b; ++i) local += data[i];
            sum.fetch_add(local, std::memory_order_relaxed);
        });
        const uint64_t n = data.size();
        check(sum == n * (n - 1) / 2, threads == 1 ? "parallel_for sums correctly (1 worker)" : "parallel_for sums correctly (4 workers)");

        // Nested: parallel_for inside parallel_for, inside a dispatched job, waited on with a group.
        std::atomic<int> cells{0};
        quilt::TaskGroup group;
        for (int j = 0; j < 4; ++j)
            s.dispatch(Priority::NORMAL, [&](TaskContext&) {
                s.parallel_for(0, 16, 1, [&](uint32_t, uint32_t, TaskContext&) {
                    s.parallel_for(0, 16, 2, [&](uint32_t a, uint32_t b, TaskContext&) { cells.fetch_add(static_cast<int>(b - a)); });
                });
            }, &group);
        s.wait(group);
        check(cells == 4 * 16 * 16, threads == 1 ? "nested parallel_for in jobs, waited by group (1 worker)" : "nested parallel_for in jobs, waited by group (4 workers)");
    }
}

// Box3D's solver: N tasks, task 0 coordinates and the others spin until it signals; the caller
// also runs task 0 itself (whoever claims it first coordinates). Must finish on any thread count.
void spinningWorkersPattern() {
    for (const uint32_t threads : {1u, 3u}) {
        quilt::Scheduler s;
        s.init(threads);
        bool ok = true;
        for (int step = 0; step < 200 && ok; ++step) {
            std::atomic<int> claimed{0};
            std::atomic<int> stage{0};
            std::atomic<int> work{0};
            const auto task = [&](int index) {
                if (index == 0) {
                    if (claimed.exchange(1) != 0) return;
                    for (int st = 1; st <= 5; ++st) {
                        work.fetch_add(1);
                        stage.store(st, std::memory_order_release);
                    }
                    stage.store(-1, std::memory_order_release);
                    return;
                }
                while (stage.load(std::memory_order_acquire) != -1) std::this_thread::yield();
            };
            quilt::TaskGroup groups[8];
            for (int i = 0; i < 8; ++i) s.dispatch(Priority::HIGH, [&task, i](TaskContext&) { task(i); }, &groups[i]);
            task(0); // the stepping thread races for the coordinator slot
            for (auto& g : groups) s.wait(g);
            ok = work == 5;
        }
        check(ok, threads == 1 ? "Box3D-style spinning tasks finish (1 worker)" : "Box3D-style spinning tasks finish (3 workers)");
    }
}

void structuralChanges() {
    quilt::Scheduler s;
    s.init(4);
    std::atomic<int> a{0}, b{0};
    auto ta = s.add_task("A", Priority::NORMAL, 60.0, [&](TaskContext&) { sleepUs(3000); ++a; });
    auto tb = s.add_task("B", Priority::NORMAL, 60.0, [&](TaskContext&) { ++b; });
    s.add_dependency(tb, ta);
    s.add_dependency(ta, tb); // would be a cycle: refused
    s.tick(1.0 / 60.0);
    s.wait_idle();
    check(s.get_dependency_count(ta) == 0 && s.get_dependency_count(tb) == 1, "dependency cycles are refused");

    for (int f = 0; f < 5; ++f) s.tick(1.0 / 60.0); // A in flight
    s.remove_task(ta);                               // applied once nothing is in flight
    for (int f = 0; f < 20; ++f) {
        s.tick(1.0 / 60.0);
        sleepUs(1000);
    }
    s.wait_idle();
    const int aRuns = a;
    for (int f = 0; f < 10; ++f) {
        s.tick(1.0 / 60.0);
        s.wait_idle();
    }
    check(a == aRuns && s.get_dependency_count(tb) == 0, "a removed task stops and its edges go");
    check(b > 10, "its dependent keeps running");

    std::atomic<int> c{0};
    auto tc = s.add_task("C", Priority::NORMAL, 60.0, [&](TaskContext&) { ++c; });
    s.tick(1.0 / 60.0);
    s.wait_idle();
    check(c == 1 && std::string(s.get_task_name(tc)) == "C", "the freed slot is reused cleanly");

    s.set_task_enabled(tc, false);
    for (int f = 0; f < 5; ++f) {
        s.tick(1.0 / 60.0);
        s.wait_idle();
    }
    check(c == 1, "a disabled task doesn't run");
}

void frequencies() {
    quilt::Scheduler s;
    s.init(2);
    std::atomic<int> runs{0};
    std::atomic<double> lastDt{0};
    s.add_task("Half", Priority::NORMAL, 30.0, [&](TaskContext& ctx) {
        ++runs;
        lastDt = ctx.dt;
    });
    for (int f = 0; f < 120; ++f) {
        s.tick(1.0 / 60.0);
        s.wait_idle();
    }
    check(runs >= 59 && runs <= 61 && std::abs(lastDt - 1.0 / 30.0) < 1e-3, "a 30 Hz task runs every other 60 Hz frame with dt = 1/30");
}

// Many tasks in a DAG with random run times and priorities, ticking without waiting, plus
// unrelated jobs and frequency changes: two tasks joined by an edge must never run at once.
void dagStress() {
    quilt::Scheduler s;
    s.init(4);
    constexpr size_t N = 24;
    std::atomic<int> running[N]{};
    std::atomic<int> violations{0}, runs{0};
    quilt::TaskID ids[N];
    std::vector<std::vector<size_t>> related(N), deps(N);
    std::mt19937 rng(7);
    for (size_t i = 0; i < N; ++i)
        for (size_t j = 0; j < i; ++j)
            if (rng() % 5 == 0 && deps[i].size() < 3) deps[i].push_back(j), related[i].push_back(j), related[j].push_back(i);
    for (size_t i = 0; i < N; ++i) {
        const int us = 50 + static_cast<int>(rng() % 800);
        ids[i] = s.add_task("T", static_cast<Priority>(rng() % 4), i % 3 == 0 ? 30.0 : 60.0, [&, i, us](TaskContext&) {
            running[i].fetch_add(1);
            for (size_t r : related[i])
                if (running[r].load() != 0) ++violations;
            sleepUs(us);
            ++runs;
            running[i].fetch_sub(1);
        });
    }
    for (size_t i = 0; i < N; ++i)
        for (size_t d : deps[i]) s.add_dependency(ids[i], ids[d]);
    for (int f = 0; f < 300; ++f) {
        s.tick(1.0 / 60.0);
        for (int k = 0; k < 20; ++k) s.dispatch(Priority::IDLE, [](TaskContext&) { sleepUs(10); });
        if (f % 50 == 0) s.set_task_frequency(ids[static_cast<size_t>(f) % N], 60.0);
        sleepUs(1500);
    }
    s.wait_idle();
    check(violations == 0 && runs > 1000, "DAG stress: 300 frames, 24 tasks, related tasks never overlap");
}

} // namespace

int main() {
    std::setvbuf(stdout, nullptr, _IONBF, 0);
    std::signal(SIGALRM, [](int) {
        static const char msg[] = "FAIL deadlock: tests took over 120 s\n";
        (void)!write(1, msg, sizeof msg - 1);
        std::_Exit(2);
    });
    alarm(120);
    dependencyBeforeFirstTick();
    dependencyAcrossFrames();
    noDroppedJobs();
    waitIdleMeansDone();
    oneShotsFreeSlots();
    groupsAndParallelFor();
    spinningWorkersPattern();
    structuralChanges();
    frequencies();
    dagStress();
    std::printf("%s (%d failed)\n", failures ? "FAILED" : "OK", failures);
    return failures ? 1 : 0;
}
