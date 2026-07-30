#include <atomic>
#include <chrono>
#include <future>
#include <string>
#include <thread>

#include <boost/asio/as_tuple.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/bind_cancellation_slot.hpp>
#include <boost/asio/cancellation_signal.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/deferred.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/asio/experimental/awaitable_operators.hpp>

#include <fmt/format.h>
#include <gtest/gtest.h>

#include "redisx_asio.hpp"
#include "test_redisx_fixture.hpp"

namespace asio = boost::asio;

using namespace asio::experimental::awaitable_operators;

TEST_F(RedisxTest, AsTuple_SetGet) {
    run_coro([&]() -> asio::awaitable<void> {
        auto ex = co_await asio::this_coro::executor;


        auto res1 = co_await redisx::async_redis(ex, [&](AsyncCb cb) {
            redis().set("test:asio:astuple:k1", "v1", std::move(cb));
        }, asio::as_tuple(asio::use_awaitable));
        
        auto ec1 = std::get<0>(res1);
        auto ar1 = std::get<1>(res1);
        EXPECT_FALSE(ec1);
        EXPECT_EQ(ar1->try_get<std::string>(), "OK");

        auto res2 = co_await redisx::async_redis(ex, [&](AsyncCb cb) {
            redis().get("test:asio:astuple:k1", std::move(cb));
        }, asio::as_tuple(asio::use_awaitable));
        auto ec2 = std::get<0>(res2);
        auto ar2 = std::get<1>(res2);
        EXPECT_FALSE(ec2);
        EXPECT_EQ(ar2->try_get<std::string>(), "v1");
    });
}

TEST_F(RedisxTest, AsTuple_ServerError_EcClean) {
    // Redis server error 不污染 ec
    std::promise<std::shared_ptr<AsyncResult>> ps;
    redis().set("test:asio:astuple:str", "string_val", [&](std::shared_ptr<AsyncResult> ar) { ps.set_value(std::move(ar)); });
    ps.get_future().get();

    run_coro([&]() -> asio::awaitable<void> {
        auto ex = co_await asio::this_coro::executor;

        auto [ec, ar] = co_await redisx::async_redis(ex, [&](AsyncCb cb) {
            redis().lpush("test:asio:astuple:str", "oops", std::move(cb));
        }, asio::as_tuple(asio::use_awaitable));

        EXPECT_FALSE(ec);
        EXPECT_TRUE(ar->is_server_error());
        EXPECT_FALSE(ar->has_error());
    });
}

TEST_F(RedisxTest, AsTuple_Sequential) {
    run_coro([&]() -> asio::awaitable<void> {
        auto ex = co_await asio::this_coro::executor;

        for (int i = 0; i < 5; ++i) {
            auto key = fmt::format("test:asio:astuple:seq:{}", i);
            auto val = fmt::format("v{}", i);
            {
                auto [ec1, ar1] = co_await redisx::async_redis(ex, [&](AsyncCb cb) {
                    redis().set(key, val, std::move(cb));
                }, asio::as_tuple(asio::use_awaitable));
                EXPECT_FALSE(ec1);
            }
            auto [ec2, ar2] = co_await redisx::async_redis(ex, [&](AsyncCb cb) {
                redis().get(key, std::move(cb));
            }, asio::as_tuple(asio::use_awaitable));
            EXPECT_FALSE(ec2);
            EXPECT_EQ(ar2->try_get<std::string>(), val);
        }
    });
}

TEST_F(RedisxTest, AsTuple_Cancel_Or_Timer) {
    // awaitable_operators || 超时竞争
    run_coro([&]() -> asio::awaitable<void> {
        auto ex = co_await asio::this_coro::executor;

        asio::steady_timer timer(ex, std::chrono::seconds(5));

        auto result = co_await (
            redisx::async_redis(ex, [&](AsyncCb cb) {
                redis().set("test:asio:astuple:race", "fast", std::move(cb));
            }, asio::as_tuple(asio::use_awaitable))
            || timer.async_wait(asio::use_awaitable)
        );

        // redis 应先完成
        EXPECT_EQ(result.index(), 0u);
        auto& [ec, ar] = std::get<0>(result);
        EXPECT_FALSE(ec);
        EXPECT_EQ(ar->try_get<std::string>(), "OK");
    });
}

TEST_F(RedisxTest, Default_SetGet) {
    run_coro([&]() -> asio::awaitable<void> {
        auto ex = co_await asio::this_coro::executor;

        auto ar1 = co_await redisx::async_redis(ex, [&](AsyncCb cb) {
            redis().set("test:asio:default:k1", "hello", std::move(cb));
        });
        EXPECT_EQ(ar1->try_get<std::string>(), "OK");

        auto ar2 = co_await redisx::async_redis(ex, [&](AsyncCb cb) {
            redis().get("test:asio:default:k1", std::move(cb));
        });
        EXPECT_EQ(ar2->try_get<std::string>(), "hello");
    });
}

TEST_F(RedisxTest, Default_ServerError_NoThrow) {
    // Redis server error 不会让默认 token 抛异常 (ec == 0)
    std::promise<std::shared_ptr<AsyncResult>> ps;
    redis().set("test:asio:default:str", "string_val", [&](std::shared_ptr<AsyncResult> ar) { ps.set_value(std::move(ar)); });
    ps.get_future().get();

    run_coro([&]() -> asio::awaitable<void> {
        auto ex = co_await asio::this_coro::executor;

        auto ar = co_await redisx::async_redis(ex, [&](AsyncCb cb) {
            redis().lpush("test:asio:default:str", "oops", std::move(cb));
        });
        EXPECT_TRUE(ar->is_server_error());
        EXPECT_FALSE(ar->has_error());
    });
}

TEST_F(RedisxTest, Deferred_SetGet) {
    run_coro([&]() -> asio::awaitable<void> {
        auto ex = co_await asio::this_coro::executor;

        // deferred 返回一个可以稍后 co_await 的对象
        auto op1 = redisx::async_redis(ex, [&](AsyncCb cb) {
            redis().set("test:asio:deferred:k1", "dval", std::move(cb));
        }, asio::deferred);

        // 此时命令还未发起, co_await 时才真正执行
        auto ar1 = co_await std::move(op1);
        EXPECT_EQ(ar1->try_get<std::string>(), "OK");

        auto op2 = redisx::async_redis(ex, [&](AsyncCb cb) {
            redis().get("test:asio:deferred:k1", std::move(cb));
        }, asio::deferred);

        auto ar2 = co_await std::move(op2);
        EXPECT_EQ(ar2->try_get<std::string>(), "dval");
    });
}

// ============================================================
// 抛异常模式 (use_awaitable default token)
// 取消时 ec != 0 → 抛 boost::system::system_error
// ============================================================

TEST_F(RedisxTest, DefaultToken_Cancel_Throws) {
    // 立即取消，默认 token 应抛出 operation_aborted
    bool caught = false;
    run_coro([&]() -> asio::awaitable<void> {
        auto ex = co_await asio::this_coro::executor;

        asio::cancellation_signal sig;

        // 用一个超短 timer 让取消在命令回调之前触发
        // 但由于 redis 命令不可撤回，我们通过 || 竞争来模拟取消
        asio::steady_timer timer(ex, std::chrono::milliseconds(0));

        // timer 立即到期 → 取消 redis 操作 → redis 协程收到 operation_aborted
        try {
            auto result = co_await (
                redisx::async_redis(ex, [&](AsyncCb cb) {
                    // 模拟一个会延迟回调的命令 (blpop 超时 1s)
                    redis().command("BLPOP", {"test:asio:throw:nokey", "1"}, std::move(cb));
                })
                || timer.async_wait(asio::use_awaitable)
            );
            // 如果 timer 赢了, result.index() == 1, redis 侧被取消
            if (result.index() == 1) {
                // timer 先完成,  redis op 被取消 — 这是预期行为
                caught = true;
            }
        } catch (const boost::system::system_error& e) {
            // 如果取消以异常形式传播
            EXPECT_EQ(e.code(), asio::error::operation_aborted);
            caught = true;
        }
    });
    EXPECT_TRUE(caught);
}

TEST_F(RedisxTest, DefaultToken_Normal_NoThrow) {
    // 正常命令不抛异常，即使 redis 返回 server error
    run_coro([&]() -> asio::awaitable<void> {
        auto ex = co_await asio::this_coro::executor;

        // SET 一个 key 为 string 类型
        auto ar_set = co_await redisx::async_redis(ex, [&](AsyncCb cb) {
            redis().set("test:asio:throw:str", "val", std::move(cb));
        });
        EXPECT_EQ(ar_set->try_get<std::string>(), "OK");

        // LPUSH 对 string key → server error, 但不抛异常
        auto ar_err = co_await redisx::async_redis(ex, [&](AsyncCb cb) {
            redis().lpush("test:asio:throw:str", "oops", std::move(cb));
        });
        EXPECT_TRUE(ar_err->is_server_error());
        EXPECT_FALSE(ar_err->has_error());
    });
}

TEST_F(RedisxTest, DefaultToken_Sequential_NoThrow) {
    // 多次连续 co_await，正常路径不抛异常
    run_coro([&]() -> asio::awaitable<void> {
        auto ex = co_await asio::this_coro::executor;

        for (int i = 0; i < 3; ++i) {
            auto key = fmt::format("test:asio:throw:seq:{}", i);
            auto val = fmt::format("val{}", i);

            auto ar1 = co_await redisx::async_redis(ex, [&](AsyncCb cb) {
                redis().set(key, val, std::move(cb));
            });
            EXPECT_EQ(ar1->try_get<std::string>(), "OK");

            auto ar2 = co_await redisx::async_redis(ex, [&](AsyncCb cb) {
                redis().get(key, std::move(cb));
            });
            EXPECT_EQ(ar2->try_get<std::string>(), val);
        }
    });
}
