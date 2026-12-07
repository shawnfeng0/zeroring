#pragma once

#include <chrono>
#include <cstddef>
#include <memory>
#include <type_traits>

#include "config.h"
#include "types.h"

namespace zeroring {

namespace detail {

template <typename Q, typename = void>
struct is_zeroring_queue_impl : std::false_type {};

template <typename Q>
struct is_zeroring_queue_impl<
    Q, std::void_t<
           typename Q::value_type, typename Q::Options, typename Q::Producer, typename Q::Consumer,
           typename Q::Reservation, typename Q::Batch, typename Q::Chunk, typename Q::RawBytes,
           decltype(Q::Create(std::declval<const typename Q::Options&>())), decltype(std::declval<Q&>().close()),
           decltype(std::declval<const Q&>().is_closed()), decltype(std::declval<const Q&>().stats()),
           decltype(std::declval<typename Q::Producer&>().try_reserve(size_t{})),
           decltype(std::declval<typename Q::Producer&>().reserve(size_t{})),
           decltype(std::declval<typename Q::Producer&>().reserve_for(size_t{}, std::chrono::nanoseconds{})),
           decltype(std::declval<typename Q::Producer&>().reserve_until(size_t{},
                                                                        std::chrono::steady_clock::time_point{})),
           decltype(std::declval<typename Q::Producer&>().flush(std::chrono::nanoseconds{})),
           decltype(std::declval<typename Q::Reservation&>().capacity()),
           decltype(std::declval<typename Q::Reservation&>().committed()),
           decltype(std::declval<typename Q::Reservation&>().contiguous()),
           decltype(std::declval<typename Q::Reservation&>().raw_bytes()),
           decltype(std::declval<typename Q::Reservation&>().raw_objects()),
           decltype(std::declval<typename Q::Reservation&>().commit(size_t{})),
           decltype(std::declval<typename Q::Reservation&>().cancel()),
           decltype(std::declval<typename Q::Consumer&>().try_read()),
           decltype(std::declval<typename Q::Consumer&>().read()),
           decltype(std::declval<typename Q::Consumer&>().read_for(std::chrono::nanoseconds{})),
           decltype(std::declval<typename Q::Consumer&>().read_until(std::chrono::steady_clock::time_point{})),
           decltype(std::declval<typename Q::Consumer&>().try_pop(std::declval<typename Q::value_type&>())),
           decltype(std::declval<typename Q::Consumer&>().pop_for(std::declval<typename Q::value_type&>(),
                                                                  std::chrono::nanoseconds{})),
           decltype(std::declval<typename Q::Batch&>().size()), decltype(std::declval<typename Q::Batch&>().next()),
           decltype(std::declval<typename Q::Batch&>().release())>>
    : std::bool_constant<noexcept(std::declval<Q&>().close()) && noexcept(std::declval<const Q&>().is_closed()) &&
                         noexcept(std::declval<typename Q::Reservation&>().commit(size_t{})) &&
                         noexcept(std::declval<typename Q::Reservation&>().cancel()) &&
                         noexcept(std::declval<typename Q::Batch&>().next()) &&
                         noexcept(std::declval<typename Q::Batch&>().release())> {};

}  // namespace detail

template <typename Q>
struct is_zeroring_queue : detail::is_zeroring_queue_impl<Q> {};

template <typename Q>
inline constexpr bool is_zeroring_queue_v = is_zeroring_queue<Q>::value;

#if ZERORING_HAS_CONCEPTS
template <typename Q>
concept ZeroringQueue = is_zeroring_queue_v<Q>;
#endif

}  // namespace zeroring
