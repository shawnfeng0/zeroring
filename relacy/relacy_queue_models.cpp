#include "relacy/relacy_std.hpp"

#include "zeroring/queue/mpmc_slot_ring.h"
#ifndef ZERORING_RELACY_MODE
#include "zeroring/queue/mpmc_varslot_ring.h"
#endif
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
  if (cfg.context_bound == 0) {
      params.search_type = rl::sched_random;
  } else {
      params.search_type = rl::sched_bound;
  }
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

#ifndef ZERORING_RELACY_MODE
struct VarSlotSinglePacketTest : rl::test_suite<VarSlotSinglePacketTest, 2> {
  std::shared_ptr<zeroring::mpmc::VarSlotMq<uint32_t>> q;
  std::atomic<uint32_t> produced_ok;
  std::atomic<uint32_t> consumed_mask;
  std::atomic<uint32_t> bad_observation;

  void before() {
	q = zeroring::mpmc::VarSlotMq<uint32_t>::Create(8, 16, false, true);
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
	q = zeroring::mpmc::VarSlotMq<uint32_t>::Create(8, 16, false, true);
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
#endif

// Lock-free protocol exploration model for VarSlotMq:
// - Producer claims sequence via fetch_add
// - Descriptor transitions FREE -> RESERVED -> PUBLISHED
// - Payload space is claimed separately via payload_head CAS
// - Consumer advances strictly in sequence order and releases payload_tail
struct VarSlotLockFreeReservePublishModel : rl::test_suite<VarSlotLockFreeReservePublishModel, 3> {
  static constexpr size_t kMaxSeq = 2;
  static constexpr size_t kPayloadCapacity = 2;

  std::atomic<size_t> prod_seq;
  std::atomic<size_t> cons_seq;
  std::atomic<size_t> payload_head;
  std::atomic<size_t> payload_tail;

  // 0=FREE, 1=RESERVED, 2=PUBLISHED
  std::atomic<int> descriptor_state[kMaxSeq];
  std::atomic<int> descriptor_claimed[kMaxSeq];
  std::atomic<int> descriptor_token[kMaxSeq];

  // Publication history for post-run overlap checks.
  std::atomic<int> published_begin[kMaxSeq];
  std::atomic<int> published_end[kMaxSeq];
  std::atomic<int> was_published[kMaxSeq];

  std::atomic<uint32_t> produced_mask;
  std::atomic<uint32_t> consumed_mask;
  std::atomic<uint32_t> bad_observation;

  void before() {
	prod_seq.store(0, std::memory_order_relaxed);
	cons_seq.store(0, std::memory_order_relaxed);
	payload_head.store(0, std::memory_order_relaxed);
	payload_tail.store(0, std::memory_order_relaxed);

	for (size_t i = 0; i < kMaxSeq; ++i) {
	  descriptor_state[i].store(0, std::memory_order_relaxed);
	  descriptor_claimed[i].store(0, std::memory_order_relaxed);
	  descriptor_token[i].store(0, std::memory_order_relaxed);
	  published_begin[i].store(-1, std::memory_order_relaxed);
	  published_end[i].store(-1, std::memory_order_relaxed);
	  was_published[i].store(0, std::memory_order_relaxed);
	}

	produced_mask.store(0, std::memory_order_relaxed);
	consumed_mask.store(0, std::memory_order_relaxed);
	bad_observation.store(0, std::memory_order_relaxed);
  }

  void thread(unsigned thread_index) {
	if (thread_index < 2) {
	  const int token = thread_index == 0 ? 0x11 : 0x22;

	  const auto sequence = prod_seq.fetch_add(1, std::memory_order_acq_rel);
	  RL_ASSERT(sequence < kMaxSeq);

	  int expected = 0;
	  RL_ASSERT(descriptor_state[sequence].compare_exchange_strong(expected, 1, std::memory_order_acq_rel,
																   std::memory_order_acquire));

	  bool published = false;
	  for (int attempt = 0; attempt < 3; ++attempt) {
		auto head = payload_head.load(std::memory_order_acquire);
		const auto tail = payload_tail.load(std::memory_order_acquire);
		const auto used = head - tail;
		if (used >= kPayloadCapacity) {
		  std::this_thread::yield();
		  continue;
		}

		if (payload_head.compare_exchange_weak(head, head + 1, std::memory_order_acq_rel, std::memory_order_acquire)) {
		  descriptor_claimed[sequence].store(1, std::memory_order_relaxed);
		  descriptor_token[sequence].store(token, std::memory_order_relaxed);
		  published_begin[sequence].store(static_cast<int>(head), std::memory_order_relaxed);
		  published_end[sequence].store(static_cast<int>(head + 1), std::memory_order_relaxed);
		  was_published[sequence].store(1, std::memory_order_relaxed);
		  descriptor_state[sequence].store(2, std::memory_order_release);
		  produced_mask.fetch_or(static_cast<uint32_t>(token), std::memory_order_release);
		  published = true;
		  break;
		}
	  }

	  if (!published) {
		// Cancellation path: sequence was claimed but publish failed. Keep state reusable.
		descriptor_state[sequence].store(0, std::memory_order_release);
	  }
	  return;
	}

	for (int attempt = 0; attempt < 6; ++attempt) {
	  auto sequence = cons_seq.load(std::memory_order_acquire);
	  const auto produced = prod_seq.load(std::memory_order_acquire);
	  if (sequence >= produced) {
		std::this_thread::yield();
		continue;
	  }

	  if (descriptor_state[sequence].load(std::memory_order_acquire) != 2) {
		// In-order consumer cannot skip unpublished reserved descriptors.
		std::this_thread::yield();
		continue;
	  }

	  auto expected = sequence;
	  if (!cons_seq.compare_exchange_weak(expected, sequence + 1, std::memory_order_acq_rel, std::memory_order_acquire)) {
		continue;
	  }

	  const int token = descriptor_token[sequence].load(std::memory_order_relaxed);
	  if (token != 0x11 && token != 0x22) {
		bad_observation.store(1, std::memory_order_relaxed);
	  } else {
		consumed_mask.fetch_or(static_cast<uint32_t>(token), std::memory_order_release);
	  }

	  const int claimed = descriptor_claimed[sequence].load(std::memory_order_relaxed);
	  if (claimed <= 0) {
		bad_observation.store(1, std::memory_order_relaxed);
	  } else {
		payload_tail.fetch_add(static_cast<size_t>(claimed), std::memory_order_release);
	  }
	  descriptor_state[sequence].store(0, std::memory_order_release);
	}
  }

  void after() {
	RL_ASSERT(bad_observation.load(std::memory_order_relaxed) == 0);

	const auto produced = produced_mask.load(std::memory_order_acquire);
	const auto consumed = consumed_mask.load(std::memory_order_acquire);
	RL_ASSERT((produced & ~(0x11u | 0x22u)) == 0);
	RL_ASSERT((consumed & ~(0x11u | 0x22u)) == 0);
	// Consumer must never fabricate tokens.
	RL_ASSERT((consumed & ~produced) == 0);

	// Payload release must never run ahead of payload claim.
	RL_ASSERT(payload_tail.load(std::memory_order_acquire) <= payload_head.load(std::memory_order_acquire));

	// Any two published payload spans must be disjoint.
	for (size_t i = 0; i < kMaxSeq; ++i) {
	  if (!was_published[i].load(std::memory_order_relaxed)) continue;
	  const int b1 = published_begin[i].load(std::memory_order_relaxed);
	  const int e1 = published_end[i].load(std::memory_order_relaxed);
	  RL_ASSERT(b1 >= 0 && e1 > b1);
	  for (size_t j = i + 1; j < kMaxSeq; ++j) {
		if (!was_published[j].load(std::memory_order_relaxed)) continue;
		const int b2 = published_begin[j].load(std::memory_order_relaxed);
		const int e2 = published_end[j].load(std::memory_order_relaxed);
		RL_ASSERT(e1 <= b2 || e2 <= b1);
	  }
	}
  }
};

// HOL model: sequence 0 stays RESERVED while sequence 1 is already PUBLISHED.
// In-order consumer must not skip 0 to consume 1.
struct VarSlotLockFreeHolBlockingModel : rl::test_suite<VarSlotLockFreeHolBlockingModel, 1> {
  static constexpr size_t kMaxSeq = 2;

  std::atomic<size_t> prod_seq;
  std::atomic<size_t> cons_seq;
  std::atomic<int> descriptor_state[kMaxSeq];  // 0=FREE, 1=RESERVED, 2=PUBLISHED
  std::atomic<int> descriptor_token[kMaxSeq];
  std::atomic<uint32_t> consumed_mask;

  void before() {
	// Producer-side observable frontier already reached 2 descriptors.
	prod_seq.store(2, std::memory_order_relaxed);
	cons_seq.store(0, std::memory_order_relaxed);

	// seq0 is stuck in RESERVED, seq1 is already published.
	descriptor_state[0].store(1, std::memory_order_relaxed);
	descriptor_state[1].store(2, std::memory_order_relaxed);
	descriptor_token[0].store(0, std::memory_order_relaxed);
	descriptor_token[1].store(0x33, std::memory_order_relaxed);

	consumed_mask.store(0, std::memory_order_relaxed);
  }

  void thread(unsigned) {
	for (int attempt = 0; attempt < 6; ++attempt) {
	  auto sequence = cons_seq.load(std::memory_order_acquire);
	  const auto produced = prod_seq.load(std::memory_order_acquire);
	  if (sequence >= produced) {
		std::this_thread::yield();
		continue;
	  }

	  if (descriptor_state[sequence].load(std::memory_order_acquire) != 2) {
		// Must not skip seq0 while it is RESERVED.
		std::this_thread::yield();
		continue;
	  }

	  auto expected = sequence;
	  if (!cons_seq.compare_exchange_weak(expected, sequence + 1, std::memory_order_acq_rel, std::memory_order_acquire)) {
		continue;
	  }

	  consumed_mask.fetch_or(static_cast<uint32_t>(descriptor_token[sequence].load(std::memory_order_relaxed)),
							 std::memory_order_release);
	}
  }

  void after() {
	// Consumer must stay blocked at seq0; consuming seq1 would violate in-order semantics.
	RL_ASSERT(cons_seq.load(std::memory_order_acquire) == 0);
	RL_ASSERT(consumed_mask.load(std::memory_order_acquire) == 0);
  }
};

// Cancellation recovery model:
// - seq0 is reserved then cancelled (payload claim fails)
// - seq1 is successfully published
// - consumer must advance past cancelled seq0 and still consume seq1
struct VarSlotLockFreeCancelRecoveryModel : rl::test_suite<VarSlotLockFreeCancelRecoveryModel, 2> {
  static constexpr size_t kMaxSeq = 2;

  std::atomic<size_t> prod_seq;
  std::atomic<size_t> cons_seq;
  std::atomic<size_t> payload_head;
  std::atomic<size_t> payload_tail;

  // 0=FREE, 1=RESERVED, 2=PUBLISHED, 3=CANCELLED
  std::atomic<int> descriptor_state[kMaxSeq];
  std::atomic<int> descriptor_claimed[kMaxSeq];
  std::atomic<int> descriptor_token[kMaxSeq];

  std::atomic<uint32_t> consumed_mask;
  std::atomic<uint32_t> bad_observation;

  void before() {
	prod_seq.store(0, std::memory_order_relaxed);
	cons_seq.store(0, std::memory_order_relaxed);
	payload_head.store(0, std::memory_order_relaxed);
	payload_tail.store(0, std::memory_order_relaxed);

	for (size_t i = 0; i < kMaxSeq; ++i) {
	  descriptor_state[i].store(0, std::memory_order_relaxed);
	  descriptor_claimed[i].store(0, std::memory_order_relaxed);
	  descriptor_token[i].store(0, std::memory_order_relaxed);
	}

	consumed_mask.store(0, std::memory_order_relaxed);
	bad_observation.store(0, std::memory_order_relaxed);
  }

  void thread(unsigned thread_index) {
	if (thread_index == 0) {
	  // seq0: claim then cancel.
	  const auto seq0 = prod_seq.fetch_add(1, std::memory_order_acq_rel);
	  RL_ASSERT(seq0 == 0);
	  int expected = 0;
	  RL_ASSERT(descriptor_state[seq0].compare_exchange_strong(expected, 1, std::memory_order_acq_rel,
										   std::memory_order_acquire));
	  descriptor_state[seq0].store(3, std::memory_order_release);

	  // seq1: normal reserve/publish path.
	  const auto seq1 = prod_seq.fetch_add(1, std::memory_order_acq_rel);
	  RL_ASSERT(seq1 == 1);
	  expected = 0;
	  RL_ASSERT(descriptor_state[seq1].compare_exchange_strong(expected, 1, std::memory_order_acq_rel,
										   std::memory_order_acquire));
	  auto head = payload_head.load(std::memory_order_acquire);
	  RL_ASSERT(payload_head.compare_exchange_strong(head, head + 1, std::memory_order_acq_rel,
									  std::memory_order_acquire));
	  descriptor_claimed[seq1].store(1, std::memory_order_relaxed);
	  descriptor_token[seq1].store(0x44, std::memory_order_relaxed);
	  descriptor_state[seq1].store(2, std::memory_order_release);
	  return;
	}

	for (int attempt = 0; attempt < 10; ++attempt) {
	  const auto sequence = cons_seq.load(std::memory_order_acquire);
	  const auto produced = prod_seq.load(std::memory_order_acquire);
	  if (sequence >= produced) {
		std::this_thread::yield();
		continue;
	  }

	  const int state = descriptor_state[sequence].load(std::memory_order_acquire);
	  if (state == 3) {
		// Drain cancelled reservations in-order to avoid HOL deadlock.
		auto expected = sequence;
		if (cons_seq.compare_exchange_strong(expected, sequence + 1, std::memory_order_acq_rel,
									  std::memory_order_acquire)) {
		  descriptor_state[sequence].store(0, std::memory_order_release);
		}
		continue;
	  }
	  if (state != 2) {
		std::this_thread::yield();
		continue;
	  }

	  auto expected = sequence;
	  if (!cons_seq.compare_exchange_strong(expected, sequence + 1, std::memory_order_acq_rel,
								   std::memory_order_acquire)) {
		continue;
	  }

	  const int token = descriptor_token[sequence].load(std::memory_order_relaxed);
	  if (token != 0x44) {
		bad_observation.store(1, std::memory_order_relaxed);
	  } else {
		consumed_mask.fetch_or(0x44u, std::memory_order_release);
	  }
	  const int claimed = descriptor_claimed[sequence].load(std::memory_order_relaxed);
	  if (claimed != 1) {
		bad_observation.store(1, std::memory_order_relaxed);
	  } else {
		payload_tail.fetch_add(1, std::memory_order_release);
	  }
	  descriptor_state[sequence].store(0, std::memory_order_release);
	}
  }

  void after() {
	RL_ASSERT(bad_observation.load(std::memory_order_relaxed) == 0);
	RL_ASSERT(consumed_mask.load(std::memory_order_acquire) == 0x44u);
	RL_ASSERT(cons_seq.load(std::memory_order_acquire) == 2);
	RL_ASSERT(payload_tail.load(std::memory_order_acquire) == 1);
	RL_ASSERT(payload_tail.load(std::memory_order_acquire) <= payload_head.load(std::memory_order_acquire));
	for (size_t i = 0; i < kMaxSeq; ++i) {
	  RL_ASSERT(descriptor_state[i].load(std::memory_order_acquire) == 0);
	}
  }
};

struct VarSlotOnlineGrowOverlapModel : rl::test_suite<VarSlotOnlineGrowOverlapModel, 2> {
  std::atomic<uint32_t> topology_epoch;
  std::atomic<uint32_t> operations_inflight;
  std::atomic<int> active_claimed;
  std::atomic<int> claim_offset;
  std::atomic<int> claim_limit;
  std::atomic<int> claim_bytes;
  std::atomic<int> payload_frontier;
  std::atomic<int> grow_rejected_overlap;
  std::atomic<int> bad_growth;

  static bool overlaps(int begin, int end, int offset, int limit, int bytes) {
	const int first_end = offset + bytes < limit ? offset + bytes : limit;
	if (offset < end && begin < first_end) return true;
	if (offset + bytes > limit) {
	  const int second_end = offset + bytes - limit;
	  if (begin < second_end) return true;
	}
	return false;
  }

  void before() {
	topology_epoch.store(0, std::memory_order_relaxed);
	operations_inflight.store(0, std::memory_order_relaxed);
	active_claimed.store(0, std::memory_order_relaxed);
	claim_offset.store(0, std::memory_order_relaxed);
	claim_limit.store(0, std::memory_order_relaxed);
	claim_bytes.store(0, std::memory_order_relaxed);
	payload_frontier.store(8, std::memory_order_relaxed);
	grow_rejected_overlap.store(0, std::memory_order_relaxed);
	bad_growth.store(0, std::memory_order_relaxed);
  }

  void thread(unsigned thread_index) {
	if (thread_index == 0) {
	  const auto epoch = topology_epoch.load(std::memory_order_seq_cst);
	  if ((epoch & 1u) != 0) return;
	  operations_inflight.fetch_add(1, std::memory_order_seq_cst);
	  if (topology_epoch.load(std::memory_order_seq_cst) != epoch) {
		operations_inflight.fetch_sub(1, std::memory_order_seq_cst);
		return;
	  }
	  if (payload_frontier.load(std::memory_order_acquire) != 8) {
		operations_inflight.fetch_sub(1, std::memory_order_seq_cst);
		return;
	  }
	  claim_offset.store(6, std::memory_order_relaxed);
	  claim_limit.store(8, std::memory_order_relaxed);
	  claim_bytes.store(4, std::memory_order_relaxed);
	  active_claimed.store(1, std::memory_order_release);
	  operations_inflight.fetch_sub(1, std::memory_order_seq_cst);
	  return;
	}

	auto epoch = topology_epoch.load(std::memory_order_seq_cst);
	if ((epoch & 1u) != 0) return;
	if (!topology_epoch.compare_exchange_strong(epoch, epoch + 1, std::memory_order_seq_cst,
												std::memory_order_seq_cst)) {
	  return;
	}
	if (operations_inflight.load(std::memory_order_seq_cst) != 0) {
	  topology_epoch.store(epoch + 2, std::memory_order_seq_cst);
	  return;
	}

	const int new_frontier = 6;
	const int old_frontier = payload_frontier.load(std::memory_order_acquire);
	const bool active = active_claimed.load(std::memory_order_acquire) != 0;
	const bool overlap = active && overlaps(new_frontier, old_frontier,
											claim_offset.load(std::memory_order_acquire),
											claim_limit.load(std::memory_order_acquire),
											claim_bytes.load(std::memory_order_acquire));
	if (overlap) {
	  grow_rejected_overlap.store(1, std::memory_order_release);
	} else {
	  if (active) bad_growth.store(1, std::memory_order_release);
	  payload_frontier.store(new_frontier, std::memory_order_release);
	}
	topology_epoch.store(epoch + 2, std::memory_order_seq_cst);
  }

  void after() {
	RL_ASSERT(bad_growth.load(std::memory_order_acquire) == 0);
	if (active_claimed.load(std::memory_order_acquire)) {
	  RL_ASSERT(payload_frontier.load(std::memory_order_acquire) == 8 ||
				grow_rejected_overlap.load(std::memory_order_acquire) == 1);
	}
  }
};

struct VarSlotReleaseInflightBlocksTopologyChangeModel : rl::test_suite<VarSlotReleaseInflightBlocksTopologyChangeModel, 2> {
	std::atomic<uint32_t> topology_epoch;
	std::atomic<uint32_t> operations_inflight;
	std::atomic<uint32_t> release_operations_inflight;
	std::atomic<uint32_t> release_active;
	std::atomic<uint32_t> bad_overlap;

	void before() {
	  topology_epoch.store(0, std::memory_order_relaxed);
	  operations_inflight.store(0, std::memory_order_relaxed);
	  release_operations_inflight.store(0, std::memory_order_relaxed);
	  release_active.store(0, std::memory_order_relaxed);
	  bad_overlap.store(0, std::memory_order_relaxed);
	}

	void thread(unsigned thread_index) {
	  if (thread_index == 0) {
		auto epoch = topology_epoch.load(std::memory_order_seq_cst);
		if ((epoch & 1u) != 0) return;
		operations_inflight.fetch_add(1, std::memory_order_seq_cst);
		if (topology_epoch.load(std::memory_order_seq_cst) != epoch) {
		  operations_inflight.fetch_sub(1, std::memory_order_seq_cst);
		  return;
		}
		release_operations_inflight.fetch_add(1, std::memory_order_seq_cst);
		release_active.store(1, std::memory_order_release);
		std::this_thread::yield();
		release_active.store(0, std::memory_order_release);
		release_operations_inflight.fetch_sub(1, std::memory_order_seq_cst);
		operations_inflight.fetch_sub(1, std::memory_order_seq_cst);
		return;
	  }

	  if (release_operations_inflight.load(std::memory_order_seq_cst) != 0) {
		return;
	  }

	  auto epoch = topology_epoch.load(std::memory_order_seq_cst);
	  if ((epoch & 1u) != 0) return;
	  if (!topology_epoch.compare_exchange_strong(epoch, epoch + 1, std::memory_order_seq_cst,
											 std::memory_order_seq_cst)) {
		return;
	  }
	  if (operations_inflight.load(std::memory_order_seq_cst) == 0 &&
		  release_operations_inflight.load(std::memory_order_seq_cst) == 0) {
		if (release_active.load(std::memory_order_acquire) != 0) {
		  bad_overlap.store(1, std::memory_order_release);
		}
	  }
	  topology_epoch.store(epoch + 2, std::memory_order_seq_cst);
	}

	void after() {
	  RL_ASSERT(bad_overlap.load(std::memory_order_acquire) == 0);
	}
};

struct VarSlotReleaseCleanupFrontierRetuneModel : rl::test_suite<VarSlotReleaseCleanupFrontierRetuneModel, 2> {
	std::atomic<uint32_t> prod_seq;
	std::atomic<uint32_t> cons_seq;
	std::atomic<uint32_t> release_seq;
	std::atomic<uint32_t> release_cleanup_seq;
	std::atomic<uint32_t> topology_epoch;
	std::atomic<uint32_t> operations_inflight;
	std::atomic<uint32_t> payload_tail;
	std::atomic<uint32_t> metadata_cleared;
	std::atomic<uint32_t> retune_entered;
	std::atomic<uint32_t> bad_state;

	void before() {
	  prod_seq.store(1, std::memory_order_relaxed);
	  cons_seq.store(1, std::memory_order_relaxed);
	  release_seq.store(0, std::memory_order_relaxed);
	  release_cleanup_seq.store(0, std::memory_order_relaxed);
	  topology_epoch.store(0, std::memory_order_relaxed);
	  operations_inflight.store(0, std::memory_order_relaxed);
	  payload_tail.store(0, std::memory_order_relaxed);
	  metadata_cleared.store(0, std::memory_order_relaxed);
	  retune_entered.store(0, std::memory_order_relaxed);
	  bad_state.store(0, std::memory_order_relaxed);
	}

	void thread(unsigned thread_index) {
	  if (thread_index == 0) {
		auto epoch = topology_epoch.load(std::memory_order_seq_cst);
		if ((epoch & 1u) != 0) return;
		operations_inflight.fetch_add(1, std::memory_order_seq_cst);
		if (topology_epoch.load(std::memory_order_seq_cst) != epoch) {
		  operations_inflight.fetch_sub(1, std::memory_order_seq_cst);
		  return;
		}

		release_seq.store(1, std::memory_order_release);
		std::this_thread::yield();
		payload_tail.store(1, std::memory_order_release);
		metadata_cleared.store(1, std::memory_order_release);
		release_cleanup_seq.store(1, std::memory_order_release);
		operations_inflight.fetch_sub(1, std::memory_order_seq_cst);
		return;
	  }

	  const auto cleanup = release_cleanup_seq.load(std::memory_order_acquire);
	  if (prod_seq.load(std::memory_order_acquire) != cleanup ||
		  cons_seq.load(std::memory_order_acquire) != cleanup) {
		return;
	  }

	  auto epoch = topology_epoch.load(std::memory_order_seq_cst);
	  if ((epoch & 1u) != 0) return;
	  if (!topology_epoch.compare_exchange_strong(epoch, epoch + 1, std::memory_order_seq_cst,
											 std::memory_order_seq_cst)) {
		return;
	  }
	  if (operations_inflight.load(std::memory_order_seq_cst) == 0) {
		retune_entered.store(1, std::memory_order_release);
		if (payload_tail.load(std::memory_order_acquire) != cleanup ||
			metadata_cleared.load(std::memory_order_acquire) != 1 ||
			release_seq.load(std::memory_order_acquire) != cleanup) {
		  bad_state.store(1, std::memory_order_release);
		}
	  }
	  topology_epoch.store(epoch + 2, std::memory_order_seq_cst);
	}

	void after() {
	  RL_ASSERT(bad_state.load(std::memory_order_acquire) == 0);
	  if (retune_entered.load(std::memory_order_acquire) != 0) {
		RL_ASSERT(release_cleanup_seq.load(std::memory_order_acquire) == 1);
		RL_ASSERT(payload_tail.load(std::memory_order_acquire) == 1);
		RL_ASSERT(metadata_cleared.load(std::memory_order_acquire) == 1);
	  }
	}
};

struct VarSlotCleanupFrontierContiguousModel : rl::test_suite<VarSlotCleanupFrontierContiguousModel, 3> {
	std::atomic<uint32_t> release_seq;
	std::atomic<uint32_t> release_cleanup_seq;
	std::atomic<uint32_t> cleaned0;
	std::atomic<uint32_t> cleaned1;
	std::atomic<uint32_t> bad_frontier;

	void before() {
	  release_seq.store(2, std::memory_order_relaxed);
	  release_cleanup_seq.store(0, std::memory_order_relaxed);
	  cleaned0.store(0, std::memory_order_relaxed);
	  cleaned1.store(0, std::memory_order_relaxed);
	  bad_frontier.store(0, std::memory_order_relaxed);
	}

	void try_advance_cleanup() {
	  auto cleanup = release_cleanup_seq.load(std::memory_order_acquire);
	  while (cleanup < release_seq.load(std::memory_order_acquire)) {
		const uint32_t done = cleanup == 0 ? cleaned0.load(std::memory_order_acquire) : cleaned1.load(std::memory_order_acquire);
		if (done == 0) {
		  break;
		}
		auto expected = cleanup;
		if (!release_cleanup_seq.compare_exchange_strong(expected, cleanup + 1, std::memory_order_acq_rel,
											 std::memory_order_acquire)) {
		  cleanup = expected;
		  continue;
		}
		++cleanup;
	  }
	}

	void thread(unsigned thread_index) {
	  if (thread_index == 0) {
		std::this_thread::yield();
		cleaned0.store(1, std::memory_order_release);
		try_advance_cleanup();
		return;
	  }

	  if (thread_index == 1) {
		cleaned1.store(1, std::memory_order_release);
		try_advance_cleanup();
		if (release_cleanup_seq.load(std::memory_order_acquire) > 1 && cleaned0.load(std::memory_order_acquire) == 0) {
		  bad_frontier.store(1, std::memory_order_release);
		}
		return;
	  }

	  std::this_thread::yield();
	  const auto cleanup = release_cleanup_seq.load(std::memory_order_acquire);
	  if (cleanup == 2) {
		RL_ASSERT(cleaned0.load(std::memory_order_acquire) == 1);
		RL_ASSERT(cleaned1.load(std::memory_order_acquire) == 1);
	  }
	}

	void after() {
	  RL_ASSERT(bad_frontier.load(std::memory_order_acquire) == 0);
	  const auto cleanup = release_cleanup_seq.load(std::memory_order_acquire);
	  RL_ASSERT(cleanup <= 2);
	  if (cleanup == 2) {
		RL_ASSERT(cleaned0.load(std::memory_order_acquire) == 1);
		RL_ASSERT(cleaned1.load(std::memory_order_acquire) == 1);
	  }
	}
};

}  // namespace

int main(int argc, char** argv) {
  ModelConfig cfg{300, 0, 600};
  bool lockfree_only = false;
  if (argc >= 2) {
	const std::string_view mode(argv[1]);
	if (mode == "--mode=strict") {
	  cfg.iteration_count = 10000;
	  cfg.context_bound = 0;
	  cfg.execution_depth_limit = 1500;
  } else if (mode == "--mode=lockfree-fast") {
	// Quick iteration loop for lock-free protocol exploration models.
	cfg.iteration_count = 1;
	cfg.context_bound = 1;
	cfg.execution_depth_limit = 400;
	lockfree_only = true;
  } else if (mode == "--mode=strict-lockfree") {
	cfg.iteration_count = 20000;
	cfg.context_bound = 0;
	cfg.execution_depth_limit = 1500;
	lockfree_only = true;
  } else if (mode == "--mode=random-lockfree") {
	cfg.iteration_count = 100000;
	cfg.context_bound = 0;
	cfg.execution_depth_limit = 1000;
	lockfree_only = true;
	} else if (mode != "--mode=smoke") {
	  return 2;
	}
  }

  bool ok = true;
  if (!lockfree_only) {
	// Single-producer / single-consumer baselines
	ok = ok && RunModel<SpscPacketIntegrityTest>(cfg);
	ok = ok && RunModel<SlotSingleMessageTest>(cfg);
#ifndef ZERORING_RELACY_MODE
	ok = ok && RunModel<VarSlotSinglePacketTest>(cfg);
#endif
	ok = ok && RunModel<SlotMqMCTest>(cfg);
#ifndef ZERORING_RELACY_MODE
	ok = ok && RunModel<VarSlotMqMCTest>(cfg);
#endif
  }
  ok = ok && RunModel<VarSlotLockFreeReservePublishModel>(cfg);
  ok = ok && RunModel<VarSlotLockFreeHolBlockingModel>(cfg);
  ok = ok && RunModel<VarSlotLockFreeCancelRecoveryModel>(cfg);
  ok = ok && RunModel<VarSlotOnlineGrowOverlapModel>(cfg);
	ok = ok && RunModel<VarSlotReleaseInflightBlocksTopologyChangeModel>(cfg);
	ok = ok && RunModel<VarSlotReleaseCleanupFrontierRetuneModel>(cfg);
	ok = ok && RunModel<VarSlotCleanupFrontierContiguousModel>(cfg);
  return ok ? 0 : 1;
}

