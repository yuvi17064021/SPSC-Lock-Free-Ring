# SPSC Lock-Free Ring

Implement `SpscRing<T>`, a lock-free bounded FIFO for one producer thread and one consumer thread.

In a trading system, exactly one thread (the feed handler) pushes, exactly one thread (the strategy) pops, and neither takes a lock or makes a syscall. The two-thread restriction makes a correct implementation possible with just two atomic indices.

## Problem Statement

`SpscRing<T>` has these members:

- `explicit SpscRing(std::size_t capacity)`: allocates all storage once, here. The ring must be able to hold exactly `capacity` elements. `capacity >= 1`.
- `bool try_push(const T& value)`: called only by the producer thread. Appends and returns `true`, or returns `false` without side effects when the ring is full. Never blocks, never waits.
- `std::optional<T> try_pop()`: called only by the consumer thread. Removes and returns the head, or `std::nullopt` when empty. Never blocks, never waits.

### Rules of the Game

1. No mutex, no spinlock, no CAS loop. The only synchronisation allowed is two `std::atomic<std::size_t>` indices (`head` and `tail`) with `memory_order_acquire` / `memory_order_release` (and `relaxed` where a thread reads its own index). No `seq_cst` operations: the point is to place the weakest sufficient orderings deliberately.
2. Each index is written by exactly one thread: the producer owns the `tail`, the consumer owns the `head`.
3. FIFO order must hold exactly: the consumer receives values in the order they were pushed, with nothing lost, duplicated, or torn.

## Examples

```cpp
[]{ SpscRing<int> ring(2); std::vector<int> out; out.push_back(ring.try_push(1)); out.push_back(ring.try_push(2)); out.push_back(ring.try_push(3)); out.push_back(ring.try_pop().value_or(-1)); out.push_back(ring.try_push(4)); out.push_back(ring.try_pop().value_or(-1)); out.push_back(ring.try_pop().value_or(-1)); out.push_back(ring.try_pop().has_value()); return out; }()
// [1, 1, 0, 1, 1, 2, 4, 0]  (full rejects, wrap preserves FIFO)

[]{
    SpscRing<long long> ring(1024);
    std::atomic<bool> done{false};
    std::atomic<bool> gaveUp{false};
    std::thread producer([&] {
        for (long long i = 0; i < 500000; ++i) {
            long long spins = 0;
            while (!ring.try_push(i)) {
                if (++spins > 2000000LL) { gaveUp.store(true); done.store(true); return; }
                std::this_thread::yield();
            }
        }
        done.store(true);
    });
    long long count = 0, sum = 0, violations = 0, next = 0;
    auto consume = [&](long long v) { if (v != next) ++violations; ++next; ++count; sum += v; };
    std::thread consumer([&] {
        for (;;) {
            if (auto v = ring.try_pop()) { consume(*v); }
            else if (done.load()) { if (auto last = ring.try_pop()) consume(*last); else break; }
            else std::this_thread::yield();
        }
    });
    producer.join();
    consumer.join();
    return std::tuple<long long, long long, long long, bool>(count, sum, violations, gaveUp.load());
}()
// (500000, 124999750000, 0, false)  (all 500k values, in order, none torn)
```

## Constraints

- `capacity` up to 2²⁰; the stress tests move 5 × 10⁵ sequential values through the ring, including one run at capacity 2 where every push and pop contends on the wrap.
- All operations O(1); no allocation after the constructor.
- The stress drivers bound their retry spins only so that a broken ring fails fast instead of hanging; a correct ring never comes near the bound.
- The judge verifies functional behaviour under contention: counts, sums, and order violations after both threads join, which are invariant under interleavings. Passing does not prove your memory orders are minimal or even correct on weaker hardware; run ThreadSanitizer locally for that (see the editorial).

## Solution (C++)

```cpp
#include <atomic>
#include <cstddef>
#include <optional>
#include <thread>
#include <tuple>
#include <vector>

using namespace std;

// Bounded single-producer single-consumer ring. The producer thread is the
// only caller of try_push and the only writer of the tail index; the
// consumer thread is the only caller of try_pop and the only writer of the
// head index. Synchronise the two sides with acquire/release on the
// indices; no mutex, no CAS, no seq_cst.
template <typename T>
class SpscRing {
public:
    explicit SpscRing(size_t capacity) {
        // Your code here: allocate storage once. Decide how you resolve
        // the full-versus-empty ambiguity (spare slot or otherwise) while
        // still holding exactly `capacity` elements.
        m_bufferSize = capacity + 1;
        m_storage = vector<T>(m_bufferSize);
        m_head.store(0, memory_order_relaxed);
        m_tail.store(0, memory_order_relaxed);
    }

    bool try_push(const T& value) {
        // Your code here (producer thread only).
        size_t current_tail = m_tail.load(memory_order_relaxed);
        size_t current_head = m_head.load(memory_order_acquire);

        size_t next_tail = current_tail + 1;
        if (next_tail == m_bufferSize) {
            next_tail = 0;
        }

        if (next_tail == current_head) {
            return false;
        }

        m_storage[current_tail] = value;
        m_tail.store(next_tail, memory_order_release);
        return true;
    }

    optional<T> try_pop() {
        // Your code here (consumer thread only).
        size_t current_head = m_head.load(memory_order_relaxed);
        size_t current_tail = m_tail.load(memory_order_acquire);

        if (current_head == current_tail) {
            return nullopt;
        }

        T value = m_storage[current_head];
        
        size_t next_head = current_head + 1;
        if (next_head == m_bufferSize) {
            next_head = 0;
        }

        m_head.store(next_head, memory_order_release);
        return value;
    }

private:
    // Your state here: storage plus two atomic indices. Consider what
    // false sharing does to two hot indices on one cache line.
    size_t m_bufferSize;
    vector<T> m_storage;

    alignas(64) atomic<size_t> m_head;
    alignas(64) atomic<size_t> m_tail;
};
```
