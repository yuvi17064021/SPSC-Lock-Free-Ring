# MPMC Queue

Implement `MpmcQueue<T>`, a bounded FIFO queue safe for any number of producer and consumer threads, built from one mutex and two condition variables.

This is the baseline design behind many order gateways and job systems, and the one a lock-free queue is benchmarked against. Its blocking and shutdown semantics are easy to get wrong.

## Problem Statement

The interface:

- `explicit MpmcQueue(std::size_t capacity)`: holds at most `capacity` elements. `capacity >= 1`.
- `bool push(const T& value)`: blocks while the queue is full. Returns `true` once the value is enqueued, or `false` (without enqueuing) if the queue is closed. A `push` that is blocked when `close()` arrives returns `false`.
- `std::optional<T> pop()`: blocks while the queue is empty and not closed. Returns the head in FIFO order, or `std::nullopt` once the queue is closed and drained. Items buffered at close time must still be delivered.
- `void close()`: idempotent. Wakes every blocked producer and consumer.

### Requirements

1. Global FIFO: elements are delivered in the order they were enqueued. With multiple producers this implies each producer's own items reach the consumers in that producer's submission order.
2. Blocking means sleeping on a condition variable inside a predicate loop. Busy-waiting, `sleep_for`, or timed polling are all rejected designs.
3. Use two condition variables (not-full and not-empty). A single CV "works" here and the editorial discusses why it is still wrong.
4. No element may be lost or duplicated, including during shutdown.

## Examples

```cpp
[]{
    MpmcQueue<long long> queue(1024);
    std::vector<std::thread> producers;
    for (int p = 0; p < 3; ++p) {
        producers.emplace_back([&queue, p] {
            for (long long i = 0; i < 100000; ++i) queue.push(p * 1000000LL + i);
        });
    }
    std::atomic<long long> count{0}, sum{0}, violations{0};
    std::vector<std::thread> consumers;
    for (int c = 0; c < 2; ++c) {
        consumers.emplace_back([&queue, &count, &sum, &violations] {
            long long lastSeen[3] = {-1, -1, -1};
            long long localCount = 0, localSum = 0, localViolations = 0;
            while (auto v = queue.pop()) {
                const long long producer = *v / 1000000LL;
                const long long seq = *v % 1000000LL;
                if (seq <= lastSeen[producer]) ++localViolations;
                lastSeen[producer] = seq;
                ++localCount;
                localSum += *v;
            }
            count += localCount; sum += localSum; violations += localViolations;
        });
    }
    for (auto& t : producers) t.join();
    queue.close();
    for (auto& t : consumers) t.join();
    return std::tuple<long long, long long, long long>(count.load(), sum.load(), violations.load());
}()
// (300000, 314999850000, 0)  (every item delivered once, per-producer order intact)

[]{ MpmcQueue<long long> queue(4); std::vector<long long> out; out.push_back(queue.push(7)); out.push_back(queue.push(8)); out.push_back(queue.push(9)); out.push_back(queue.pop().value_or(-1)); out.push_back(queue.push(10)); out.push_back(queue.pop().value_or(-1)); out.push_back(queue.pop().value_or(-1)); out.push_back(queue.pop().value_or(-1)); queue.close(); out.push_back(queue.push(11)); out.push_back(queue.pop().has_value()); return out; }()
// [1, 1, 1, 7, 1, 8, 9, 10, 0, 0]  (FIFO; push and pop refuse after close-and-drain)
```

## Constraints

- Up to 3 producers and 2 consumers; up to 3 × 10⁵ items per test, with one hidden test at capacity 2 where nearly every operation blocks.
- All waiting is on condition variables; a correct solution's CPU time is a small multiple of its item count.
- Per-producer order is checked at the consumers: for each producer, the sequence numbers any single consumer receives from that producer must be strictly increasing. That is a theorem about global FIFO plus one-at-a-time dequeues; if your queue violates it, your locking is broken.
- The judge verifies counts, sums, and order invariants after all threads join. It cannot see a missed-wakeup bug that this particular scheduler happened not to trigger; run ThreadSanitizer and a loop of stress runs locally before you trust the design.

## Solution (C++)

```cpp
#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <mutex>
#include <optional>
#include <queue> // Switched to queue
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

using namespace std;

// Bounded multi-producer multi-consumer FIFO queue: one mutex, two
// condition variables (not-full, not-empty), a closed flag. push blocks
// while full (returns false once closed); pop blocks while empty and open
// (returns nullopt once closed AND drained); close wakes everyone.
template <typename T>
class MpmcQueue {
private:
    // Your state here: mutex, two condition_variables, container,
    // capacity, closed flag.
    int m_capacity;
    queue<T> m_buffer; 
    bool m_closed;

    mutex m_mutex;
    condition_variable m_cv_not_full;
    condition_variable m_cv_not_empty;

public:
    explicit MpmcQueue(int capacity) {
        // Your code here.
        m_capacity = capacity;
        m_closed = false;
    }

    bool push(const T& value) {
        // Your code here: wait in a predicate loop while full and open.
        unique_lock<mutex> lock(m_mutex);
        
        while (static_cast<int>(m_buffer.size()) >= m_capacity && !m_closed) {
            m_cv_not_full.wait(lock);
        }

        if (m_closed) {
            return false;
        }

        m_buffer.push(value); // Updated interface for std::queue
        m_cv_not_empty.notify_one();
        return true;
    }

    optional<T> pop() {
        // Your code here: wait in a predicate loop while empty and open;
        // drain buffered items even after close.
        unique_lock<mutex> lock(m_mutex);

        while (m_buffer.empty() && !m_closed) {
            m_cv_not_empty.wait(lock);
        }

        if (m_buffer.empty() && m_closed) {
            return nullopt;
        }

        T value = m_buffer.front();
        m_buffer.pop(); // Updated interface for std::queue

        m_cv_not_full.notify_one();
        return value;
    }

    void close() {
        // Your code here: set closed, notify all waiters on both CVs.
        unique_lock<mutex> lock(m_mutex);
        if (m_closed) {
            return;
        }
        
        m_closed = true;
        m_cv_not_empty.notify_all();
        m_cv_not_full.notify_all();
    }
};
```
