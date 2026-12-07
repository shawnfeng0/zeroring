#include <atomic>
#include <chrono>
#include <iostream>
#include <string>
#include <thread>

#include "zeroring/mpmc_ring.h"

// Demonstrates Kafka-style hybrid Consumer Groups + mixed kStrict / kBestEffort Subscribers on one MpmcRing:
// - Group 0 ("workers", kStrict): 2 competing Consumers share the workload (each event processed ONCE by Group 0).
// - Group 1 ("analytics", kStrict): 1 Consumer independently receives EVERY event with zero loss.
// - Subscriber ("audit", kStrict): independent broadcast reader receives EVERY event.
// - Subscriber ("live_ui", kBestEffort + ConsumePolicy::kLatest): jumps straight to newest event, never blocks.

struct OrderEvent {
  uint32_t order_id;
  std::string symbol;

  OrderEvent() = delete;
  OrderEvent(uint32_t id, std::string sym) : order_id(id), symbol(std::move(sym)) {}
};

int main() {
  zeroring::MpmcOptions opt;
  opt.capacity = 64;
  opt.overflow_policy = zeroring::OverflowPolicy::kWaitAllReaders;
  opt.retention_policy = zeroring::RetentionPolicy::kAtLeastOneConsumed;

  using Ring = zeroring::MpmcRing<OrderEvent>;
  auto ring = Ring::Create(opt);

  constexpr uint32_t kOrders = 20;

  // Register Group 0 (2 competing strict workers), Group 1 (strict analytics), strict Audit Subscriber,
  // and a best-effort ConsumePolicy::kLatest live UI subscriber on the exact same ring.
  Ring::Consumer worker_a(ring, /*group_id=*/0);
  Ring::Consumer worker_b(ring, /*group_id=*/0);
  Ring::Consumer analytics(ring, /*group_id=*/1);
  Ring::Subscriber audit(ring, zeroring::SubscribeStart::kOldestAvailable);
  zeroring::SubscriberOptions ui_opt{zeroring::SubscribeStart::kOldestAvailable, zeroring::DeliveryMode::kBestEffort,
                                     zeroring::ConsumePolicy::kLatest};
  Ring::Subscriber live_ui(ring, ui_opt);

  Ring::Producer prod(ring);
  for (uint32_t i = 1; i <= kOrders; ++i) {
    if (!prod.try_emplace(i, (i % 2 == 0) ? "ETH" : "BTC")) {
      return 1;
    }
  }
  ring->close();

  std::atomic<uint32_t> group0_total{0};
  auto run_worker = [&](Ring::Consumer& cons, const char* name) {
    uint32_t local = 0;
    while (auto b = cons.read_for(std::chrono::milliseconds(50))) {
      while (auto ch = b.next()) {
        local += static_cast<uint32_t>(ch.size);
      }
      b.release();
    }
    group0_total.fetch_add(local, std::memory_order_relaxed);
    std::cout << "  [Group 0 / " << name << "] processed " << local << " orders\n";
  };

  std::thread t_a(run_worker, std::ref(worker_a), "worker_a");
  std::thread t_b(run_worker, std::ref(worker_b), "worker_b");
  t_a.join();
  t_b.join();

  uint32_t analytics_count = 0;
  while (auto b = analytics.try_read()) {
    while (auto ch = b.next()) analytics_count += static_cast<uint32_t>(ch.size);
    b.release();
  }

  uint32_t audit_count = 0;
  while (auto b = audit.try_read()) {
    while (auto ch = b.next()) audit_count += static_cast<uint32_t>(ch.size);
    b.release();
  }

  uint32_t ui_latest_id = 0;
  if (auto b = live_ui.try_read()) {
    if (auto ch = b.next()) ui_latest_id = ch.data[0].order_id;
    b.release();
  }

  std::cout << "[KafkaHybrid] Group0 total=" << group0_total.load() << "/" << kOrders
            << ", Group1(analytics)=" << analytics_count << "/" << kOrders << ", Audit(strict)=" << audit_count << "/"
            << kOrders << ", LiveUI(kLatest)=" << ui_latest_id << " (skipped=" << live_ui.dropped_frames() << ")\n";
  return 0;
}
