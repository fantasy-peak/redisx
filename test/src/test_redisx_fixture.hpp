#pragma once

#include <functional>
#include <memory>
#include <string>
#include <thread>

#include <boost/asio/awaitable.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/use_future.hpp>

#include <gtest/gtest.h>

#include "redisx.hpp"

using namespace redisx;

class RedisxTest : public ::testing::Test {
protected:
    static void SetUpTestSuite();
    static void TearDownTestSuite();
    static Redis& redis();
    static boost::asio::io_context& ioc();

    /// Run a coroutine on the shared io_context. Blocks until complete.
    template <typename F>
    void run_coro(F&& f) {
        auto fut = boost::asio::co_spawn(ioc(), std::forward<F>(f)(), boost::asio::use_future);
        fut.get();
    }

private:
    static std::unique_ptr<Redis> redis_;
    static std::unique_ptr<boost::asio::io_context> ioc_;
    static std::unique_ptr<boost::asio::executor_work_guard<boost::asio::io_context::executor_type>> work_;
    static std::unique_ptr<std::thread> ioc_thread_;
};
