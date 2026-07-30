#ifndef REDISX_ASIO_HPP
#define REDISX_ASIO_HPP

#include <atomic>
#include <memory>
#include <type_traits>

#include <boost/asio/associated_cancellation_slot.hpp>
#include <boost/asio/async_result.hpp>
#include <boost/asio/cancellation_signal.hpp>
#include <boost/asio/error.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/system/error_code.hpp>

#include "redisx.hpp"

namespace redisx {

/// 将 redisx callback 风格操作桥接为 asio 异步操作，支持 cancellation。
///
/// completion signature: void(boost::system::error_code, AsyncResult)
///   - error_code 只表示 asio 层面的错误（如 operation_aborted 表示取消）
///   - AsyncResult 内部的 has_error() / is_server_error() 表示 Redis 层面的错误
///
/// 底层命令不可撤回。取消语义：命令仍会执行完毕，但协程收到 operation_aborted，
/// AsyncResult 为空。
///
/// Op 签名: void(AsyncCb)
///
/// 用法 (协程, 抛异常模式):
///   auto ex = co_await boost::asio::this_coro::executor;
///   auto ar = co_await redisx::async_redis(ex, [&](AsyncCb cb) {
///       redis.get("key", std::move(cb));
///   });
///
/// 用法 (协程, 不抛异常):
///   auto [ec, ar] = co_await redisx::async_redis(ex, [&](AsyncCb cb) {
///       redis.get("key", std::move(cb));
///   }, boost::asio::as_tuple(boost::asio::use_awaitable));
///
/// 用法 (回调):
///   redisx::async_redis(ex, [&](AsyncCb cb) {
///       redis.get("key", std::move(cb));
///   }, [](boost::system::error_code ec, AsyncResult ar) { ... });
///

namespace detail_asio {

template <typename Executor, typename Op>
struct Initiation {
    Executor ex;
    Op op;

    template <typename Handler>
    void operator()(Handler&& handler) {
        auto cancelled = std::make_shared<std::atomic<bool>>(false);

        auto slot = boost::asio::get_associated_cancellation_slot(handler);
        if (slot.is_connected()) {
            slot.assign([cancelled](boost::asio::cancellation_type) {
                cancelled->store(true, std::memory_order_release);
            });
        }

        auto shared_handler = std::make_shared<std::decay_t<Handler>>(std::forward<Handler>(handler));

        op([ex = this->ex, cancelled, shared_handler](std::shared_ptr<AsyncResult> ar) mutable {
            boost::asio::post(ex,
                [cancelled, shared_handler, ar = std::move(ar)]() mutable {
                if (cancelled->load(std::memory_order_acquire)) {
                        std::move(*shared_handler)(
                            boost::system::error_code(
                                boost::asio::error::operation_aborted),
                            std::make_shared<AsyncResult>());
                    } else {
                        std::move(*shared_handler)(
                            boost::system::error_code{},
                            std::move(ar));
                    }
                });
        });
    }
};

} // namespace detail_asio

/// 三参数版本: 指定 CompletionToken (as_tuple, bind_cancellation_slot 等)
template <typename Executor, typename Op, typename CompletionToken>
auto async_redis(const Executor& ex, Op op, CompletionToken&& token) {
    return boost::asio::async_initiate<
        CompletionToken, void(boost::system::error_code, std::shared_ptr<AsyncResult>)>(
        detail_asio::Initiation<Executor, Op>{ex, std::move(op)},
        token);
}

/// 两参数版本: 默认使用 use_awaitable (协程 co_await, ec!=0 时抛异常)
template <typename Executor, typename Op>
auto async_redis(const Executor& ex, Op op) {
    auto token = boost::asio::use_awaitable;
    return boost::asio::async_initiate<
        decltype(token), void(boost::system::error_code, std::shared_ptr<AsyncResult>)>(
        detail_asio::Initiation<Executor, Op>{ex, std::move(op)},
        token);
}

} // namespace redisx

#endif // REDISX_ASIO_HPP
