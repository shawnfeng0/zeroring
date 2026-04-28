//
// Created by shawn on 24-11-17.
//

#pragma once
#include <chrono>
#ifndef ZERORING_RELACY_MODE
#include "detail/eventcount.h"
#endif

namespace zeroring {

/**
 * @brief Stable queue-facing notifier abstraction.
 *
 * In normal builds this wraps the internal detail::Eventcount backend; in
 * RELACY builds it degrades to a stub so model-checking code stays simple.
 */
class LiteNotifier {
 public:
#ifdef ZERORING_RELACY_MODE
  template <typename Predicate>
  void wait(Predicate pred) {
    (void)pred;
  }

  template <typename Timeout, typename Predicate>
  bool wait_for(const Timeout&, Predicate pred) {
    return pred();
  }

  void notify_all() {}

#else
  template <typename Predicate>
  void wait(Predicate pred) {
    eventcount_.wait(pred);
  }

  template <typename Rep, typename Period, typename Predicate>
  bool wait_for(const std::chrono::duration<Rep, Period>& timeout, Predicate pred) {
    return eventcount_.wait_for(timeout, pred);
  }

  void notify_all() { eventcount_.notify_all(); }

 private:
  detail::Eventcount eventcount_;
#endif
};

}  // namespace zeroring