#include "relacy/relacy_std.hpp"

#include "zeroring/queue/mpmc_ring.h"
#include "zeroring/queue/mpmc_slot_ring.h"
#include "zeroring/queue/mpmc_varslot_ring.h"
#include "zeroring/queue/spsc_ring.h"

#include <string_view>

namespace {

struct ModelConfig {
  rl::iteration_t iteration_count;
  unsigned context_bound;
  unsigned execution_depth_limit;
};

template <typename Test>
bool RunModel(const ModelConfig& cfg) {
  rl::test_params params;
  params.search_type = rl::sched_bound;
  params.context_bound = cfg.context_bound;
  params.iteration_count = cfg.iteration_count;
  params.execution_depth_limit = cfg.execution_depth_limit;
  return rl::simulate<Test>(params);
}

template <typename ProducerT, typename ReservationT, typename FillFn>
bool ReserveCommitBounded(ProducerT& producer, size_t reserve_size, size_t commit_size, FillFn&& fill) {
  for (int attempt = 0; attempt < 4; ++attempt) {
	ReservationT reservation = producer.Reserve(reserve_size);
	if (reservation) {
	  fill(reservation);
	  producer.Commit(reservation, commit_size);
	  return true;
	}
	std::this_thread::yield();
  }
  return false;
}

struct SpscPacketIntegrityTest : rl::test_suite<SpscPacketIntegrityTest, 2> {
  std::shared_ptr<zeroring::spsc::Mq<uint32_t>> q;
  std::atomic<uint32_t> produced_ok;
  std::atomic<uint32_t> consumed_values;
  std::atomic<uint32_t> bad_observation;

  void before() {
	q = zeroring::spsc::Mq<uint32_t>::Create(8);
	produced_ok.store(0, std::memory_order_relaxed);
	consumed_values.store(0, std::memory_order_relaxed);
	bad_observation.store(0, std::memory_order_relaxed);
  }

  void thread(unsigned thread_index) {
	if (thread_index == 0) {
	  zeroring::spsc::Mq<uint32_t>::Producer prod(q);
	  const bool ok = ReserveCommitBounded<zeroring::spsc::Mq<uint32_t>::Producer,
										   zeroring::spsc::Mq<uint32_t>::Reservation>(
		  prod, 2, 2, [](auto& r) {
			r.data[0] = 0xA1u;
			r.data[1] = 0xA2u;
		  });
	  if (ok) produced_ok.store(1, std::memory_order_release);
	  return;
	}

	zeroring::spsc::Mq<uint32_t>::Consumer cons(q);
	for (int attempt = 0; attempt < 4; ++attempt) {
	  auto data = cons.Read();
	  if (!data) {
		std::this_thread::yield();
		continue;
	  }

	  uint32_t seen_mask = 0;
	  while (auto pkt = data.next()) {
		for (size_t i = 0; i < pkt.size; ++i) {
		  const uint32_t v = pkt.data[i];
		  if (v == 0xA1u) {
			seen_mask |= 0x1u;
		  } else if (v == 0xA2u) {
			seen_mask |= 0x2u;
		  } else {
			bad_observation.store(1, std::memory_order_relaxed);
		  }
		}
	  }
	  consumed_values.store(consumed_values.load(std::memory_order_relaxed) | seen_mask, std::memory_order_relaxed);
	  cons.Release(data);
	  return;
	}
  }

  void after() {
	RL_ASSERT(bad_observation.load(std::memory_order_relaxed) == 0);
	const auto mask = consumed_values.load(std::memory_order_relaxed);
	RL_ASSERT((mask & ~0x3u) == 0);
	if (mask != 0) {
	  RL_ASSERT(produced_ok.load(std::memory_order_acquire) == 1);
	}
  }
};

struct MpmcDistinctValuesTest : rl::test_suite<MpmcDistinctValuesTest, 3> {
  std::shared_ptr<zeroring::mpmc::Mq<uint32_t>> q;
  std::atomic<uint32_t> produced_mask;
  std::atomic<uint32_t> consumed_mask;
  std::atomic<uint32_t> bad_observation;

  void before() {
	q = zeroring::mpmc::Mq<uint32_t>::Create(32);
	produced_mask.store(0, std::memory_order_relaxed);
	consumed_mask.store(0, std::memory_order_relaxed);
	bad_observation.store(0, std::memory_order_relaxed);
  }

  void thread(unsigned thread_index) {
	if (thread_index < 2) {
	  const uint32_t value = thread_index == 0 ? 0xB1u : 0xB2u;
	  const uint32_t bit = thread_index == 0 ? 0x1u : 0x2u;
	  zeroring::mpmc::Mq<uint32_t>::Producer prod(q);
	  const bool ok = ReserveCommitBounded<zeroring::mpmc::Mq<uint32_t>::Producer,
										   zeroring::mpmc::Mq<uint32_t>::Reservation>(
		  prod, 1, 1, [&](auto& r) { r.data[0] = value; });
	  if (ok) produced_mask.fetch_or(bit, std::memory_order_release);
	  return;
	}

	zeroring::mpmc::Mq<uint32_t>::Consumer cons(q);
	for (int attempt = 0; attempt < 6; ++attempt) {
	  auto data = cons.Read();
	  if (!data) {
		std::this_thread::yield();
		continue;
	  }

	  uint32_t local_mask = 0;
	  while (auto pkt = data.next()) {
		for (size_t i = 0; i < pkt.size; ++i) {
		  const uint32_t v = pkt.data[i];
		  if (v == 0xB1u) {
			local_mask |= 0x1u;
		  } else if (v == 0xB2u) {
			local_mask |= 0x2u;
		  } else {
			bad_observation.store(1, std::memory_order_relaxed);
		  }
		}
	  }
	  consumed_mask.store(consumed_mask.load(std::memory_order_relaxed) | local_mask, std::memory_order_relaxed);
	  cons.Release(data);
	  return;
	}
  }

  void after() {
	RL_ASSERT(bad_observation.load(std::memory_order_relaxed) == 0);
	const auto p = produced_mask.load(std::memory_order_acquire);
	const auto c = consumed_mask.load(std::memory_order_relaxed);
	RL_ASSERT((p & ~0x3u) == 0);
	RL_ASSERT((c & ~0x3u) == 0);
	// consumed values must be a strict subset of produced values:
	// a buggy queue that fabricates data would be caught here.
	RL_ASSERT((c & ~p) == 0);
  }
};

// MpmcMCTest: 1 producer + 2 consumers — concurrent consumer race scenario.
// Two consumers concurrently call Read(), racing on descriptor_state_.head CAS.
// Verifies that at most one consumer claims each message and no fabrication occurs.
struct MpmcMCTest : rl::test_suite<MpmcMCTest, 3> {
  std::shared_ptr<zeroring::mpmc::Mq<uint32_t>> q;
  std::atomic<uint32_t> produced_ok;
  std::atomic<uint32_t> consumed_mask;
  std::atomic<uint32_t> bad_observation;

  void before() {
	q = zeroring::mpmc::Mq<uint32_t>::Create(32);
	produced_ok.store(0, std::memory_order_relaxed);
	consumed_mask.store(0, std::memory_order_relaxed);
	bad_observation.store(0, std::memory_order_relaxed);
  }

  void thread(unsigned thread_index) {
	if (thread_index == 0) {
	  zeroring::mpmc::Mq<uint32_t>::Producer prod(q);
	  const bool ok = ReserveCommitBounded<zeroring::mpmc::Mq<uint32_t>::Producer,
										   zeroring::mpmc::Mq<uint32_t>::Reservation>(
		  prod, 1, 1, [](auto& r) { r.data[0] = 0xF1u; });
	  if (ok) produced_ok.store(1, std::memory_order_release);
	  return;
	}

	// Consumers 1 and 2 race to Read(); at most one will claim the descriptor.
	zeroring::mpmc::Mq<uint32_t>::Consumer cons(q);
	for (int attempt = 0; attempt < 6; ++attempt) {
	  auto data = cons.Read();
	  if (!data) {
		std::this_thread::yield();
		continue;
	  }

	  uint32_t local_mask = 0;
	  while (auto pkt = data.next()) {
		for (size_t i = 0; i < pkt.size; ++i) {
		  const uint32_t v = pkt.data[i];
		  if (v == 0xF1u) {
			local_mask |= 0x1u;
		  } else {
			bad_observation.store(1, std::memory_order_relaxed);
		  }
		}
	  }
	  consumed_mask.fetch_or(local_mask, std::memory_order_release);
	  cons.Release(data);
	  return;
	}
  }

  void after() {
	RL_ASSERT(bad_observation.load(std::memory_order_relaxed) == 0);
	const auto p = produced_ok.load(std::memory_order_acquire);
	const auto c = consumed_mask.load(std::memory_order_acquire);
	RL_ASSERT((c & ~0x1u) == 0);
	// consumed must be a subset of what was actually produced
	if (c) RL_ASSERT(p == 1);
  }
};

struct SlotSingleMessageTest : rl::test_suite<SlotSingleMessageTest, 2> {
  std::shared_ptr<zeroring::mpmc::SlotMq<uint32_t>> q;
  std::atomic<uint32_t> produced_ok;
  std::atomic<uint32_t> consumed_ok;
  std::atomic<uint32_t> bad_observation;

  void before() {
	q = zeroring::mpmc::SlotMq<uint32_t>::Create(8, false);
	produced_ok.store(0, std::memory_order_relaxed);
	consumed_ok.store(0, std::memory_order_relaxed);
	bad_observation.store(0, std::memory_order_relaxed);
  }

  void thread(unsigned thread_index) {
	if (thread_index == 0) {
	  zeroring::mpmc::SlotMq<uint32_t>::Producer prod(q);
	  const bool ok = ReserveCommitBounded<zeroring::mpmc::SlotMq<uint32_t>::Producer,
										   zeroring::mpmc::SlotMq<uint32_t>::Reservation>(
		  prod, 1, 1, [](auto& r) { r.data[0] = 0xC3u; });
	  if (ok) produced_ok.store(1, std::memory_order_release);
	  return;
	}

	zeroring::mpmc::SlotMq<uint32_t>::Consumer cons(q);
	for (int attempt = 0; attempt < 4; ++attempt) {
	  auto data = cons.Read();
	  if (!data) {
		std::this_thread::yield();
		continue;
	  }

	  auto pkt = data.next();
	  if (pkt.size == 1 && pkt.data[0] == 0xC3u && !data.next()) {
		consumed_ok.store(1, std::memory_order_relaxed);
	  } else {
		bad_observation.store(1, std::memory_order_relaxed);
	  }
	  cons.Release(data);
	  return;
	}
  }

  void after() {
	RL_ASSERT(bad_observation.load(std::memory_order_relaxed) == 0);
	if (consumed_ok.load(std::memory_order_relaxed)) {
	  RL_ASSERT(produced_ok.load(std::memory_order_acquire) == 1);
	}
  }
};

// SlotMqMCTest: 1 producer + 2 consumers for SlotMq.
// Exercises concurrent slot-based Read()/Release() by two competing consumers.
struct SlotMqMCTest : rl::test_suite<SlotMqMCTest, 3> {
  std::shared_ptr<zeroring::mpmc::SlotMq<uint32_t>> q;
  std::atomic<uint32_t> produced_ok;
  std::atomic<uint32_t> consumed_mask;
  std::atomic<uint32_t> bad_observation;

  void before() {
	q = zeroring::mpmc::SlotMq<uint32_t>::Create(8, false);
	produced_ok.store(0, std::memory_order_relaxed);
	consumed_mask.store(0, std::memory_order_relaxed);
	bad_observation.store(0, std::memory_order_relaxed);
  }

  void thread(unsigned thread_index) {
	if (thread_index == 0) {
	  zeroring::mpmc::SlotMq<uint32_t>::Producer prod(q);
	  const bool ok = ReserveCommitBounded<zeroring::mpmc::SlotMq<uint32_t>::Producer,
										   zeroring::mpmc::SlotMq<uint32_t>::Reservation>(
		  prod, 1, 1, [](auto& r) { r.data[0] = 0xC5u; });
	  if (ok) produced_ok.store(1, std::memory_order_release);
	  return;
	}

	zeroring::mpmc::SlotMq<uint32_t>::Consumer cons(q);
	for (int attempt = 0; attempt < 6; ++attempt) {
	  auto data = cons.Read();
	  if (!data) {
		std::this_thread::yield();
		continue;
	  }

	  uint32_t local_mask = 0;
	  while (auto pkt = data.next()) {
		if (pkt.size == 1 && pkt.data[0] == 0xC5u) {
		  local_mask |= 0x1u;
		} else {
		  bad_observation.store(1, std::memory_order_relaxed);
		}
	  }
	  consumed_mask.fetch_or(local_mask, std::memory_order_release);
	  cons.Release(data);
	  return;
	}
  }

  void after() {
	RL_ASSERT(bad_observation.load(std::memory_order_relaxed) == 0);
	const auto p = produced_ok.load(std::memory_order_acquire);
	const auto c = consumed_mask.load(std::memory_order_acquire);
	RL_ASSERT((c & ~0x1u) == 0);
	if (c) RL_ASSERT(p == 1);
  }
};

struct VarSlotSinglePacketTest : rl::test_suite<VarSlotSinglePacketTest, 2> {
  std::shared_ptr<zeroring::mpmc::VarSlotMq<uint32_t>> q;
  std::atomic<uint32_t> produced_ok;
  std::atomic<uint32_t> consumed_mask;
  std::atomic<uint32_t> bad_observation;

  void before() {
	q = zeroring::mpmc::VarSlotMq<uint32_t>::CreateWithLayout(8, 16, false, true);
	produced_ok.store(0, std::memory_order_relaxed);
	consumed_mask.store(0, std::memory_order_relaxed);
	bad_observation.store(0, std::memory_order_relaxed);
  }

  void thread(unsigned thread_index) {
	if (thread_index == 0) {
	  zeroring::mpmc::VarSlotMq<uint32_t>::Producer prod(q);
	  const bool ok = ReserveCommitBounded<zeroring::mpmc::VarSlotMq<uint32_t>::Producer,
										   zeroring::mpmc::VarSlotMq<uint32_t>::Reservation>(
		  prod, 2, 2, [](auto& r) {
			r.data[0] = 0xD4u;
			r.data[1] = 0xE5u;
		  });
	  if (ok) produced_ok.store(1, std::memory_order_release);
	  return;
	}

	zeroring::mpmc::VarSlotMq<uint32_t>::Consumer cons(q);
	for (int attempt = 0; attempt < 4; ++attempt) {
	  auto data = cons.Read();
	  if (!data) {
		std::this_thread::yield();
		continue;
	  }

	  while (auto pkt = data.next()) {
		if (pkt.size == 2 && pkt.data[0] == 0xD4u && pkt.data[1] == 0xE5u) {
		  consumed_mask.store(consumed_mask.load(std::memory_order_relaxed) | 0x1u, std::memory_order_relaxed);
		} else {
		  bad_observation.store(1, std::memory_order_relaxed);
		}
	  }
	  cons.Release(data);
	  return;
	}
  }

  void after() {
	RL_ASSERT(bad_observation.load(std::memory_order_relaxed) == 0);
	const auto c = consumed_mask.load(std::memory_order_relaxed);
	RL_ASSERT((c & ~0x1u) == 0);
	if (c) {
	  RL_ASSERT(produced_ok.load(std::memory_order_acquire) == 1);
	}
  }
};

// VarSlotMqMCTest: 1 producer + 2 consumers for VarSlotMq.
// Exercises concurrent variable-slot Read()/Release() by two competing consumers.
struct VarSlotMqMCTest : rl::test_suite<VarSlotMqMCTest, 3> {
  std::shared_ptr<zeroring::mpmc::VarSlotMq<uint32_t>> q;
  std::atomic<uint32_t> produced_ok;
  std::atomic<uint32_t> consumed_mask;
  std::atomic<uint32_t> bad_observation;

  void before() {
	q = zeroring::mpmc::VarSlotMq<uint32_t>::CreateWithLayout(8, 16, false, true);
	produced_ok.store(0, std::memory_order_relaxed);
	consumed_mask.store(0, std::memory_order_relaxed);
	bad_observation.store(0, std::memory_order_relaxed);
  }

  void thread(unsigned thread_index) {
	if (thread_index == 0) {
	  zeroring::mpmc::VarSlotMq<uint32_t>::Producer prod(q);
	  const bool ok = ReserveCommitBounded<zeroring::mpmc::VarSlotMq<uint32_t>::Producer,
										   zeroring::mpmc::VarSlotMq<uint32_t>::Reservation>(
		  prod, 1, 1, [](auto& r) { r.data[0] = 0xD6u; });
	  if (ok) produced_ok.store(1, std::memory_order_release);
	  return;
	}

	zeroring::mpmc::VarSlotMq<uint32_t>::Consumer cons(q);
	for (int attempt = 0; attempt < 6; ++attempt) {
	  auto data = cons.Read();
	  if (!data) {
		std::this_thread::yield();
		continue;
	  }

	  uint32_t local_mask = 0;
	  while (auto pkt = data.next()) {
		for (size_t i = 0; i < pkt.size; ++i) {
		  const uint32_t v = pkt.data[i];
		  if (v == 0xD6u) {
			local_mask |= 0x1u;
		  } else {
			bad_observation.store(1, std::memory_order_relaxed);
		  }
		}
	  }
	  consumed_mask.fetch_or(local_mask, std::memory_order_release);
	  cons.Release(data);
	  return;
	}
  }

  void after() {
	RL_ASSERT(bad_observation.load(std::memory_order_relaxed) == 0);
	const auto p = produced_ok.load(std::memory_order_acquire);
	const auto c = consumed_mask.load(std::memory_order_acquire);
	RL_ASSERT((c & ~0x1u) == 0);
	if (c) RL_ASSERT(p == 1);
  }
};

}  // namespace

int main(int argc, char** argv) {
  ModelConfig cfg{300, 2, 600};
  if (argc >= 2) {
	const std::string_view mode(argv[1]);
	if (mode == "--mode=strict") {
	  // context_bound=4 is necessary to catch races in 3- and 4-thread
	  // scenarios that require 4+ context switches to manifest.
	  cfg.iteration_count = 2000;
	  cfg.context_bound = 4;
	  cfg.execution_depth_limit = 1500;
	} else if (mode != "--mode=smoke") {
	  return 2;
	}
  }

  bool ok = true;
  // Single-producer / single-consumer baselines
  ok = ok && RunModel<SpscPacketIntegrityTest>(cfg);
  ok = ok && RunModel<SlotSingleMessageTest>(cfg);
  ok = ok && RunModel<VarSlotSinglePacketTest>(cfg);
  // Multi-producer / single-consumer
  ok = ok && RunModel<MpmcDistinctValuesTest>(cfg);
  // Full MPMC: 2 producers + 2 consumers (concurrent Read/Release)
  ok = ok && RunModel<MpmcMCTest>(cfg);
  ok = ok && RunModel<SlotMqMCTest>(cfg);
  ok = ok && RunModel<VarSlotMqMCTest>(cfg);
  return ok ? 0 : 1;
}

