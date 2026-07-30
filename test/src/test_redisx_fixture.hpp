#pragma once

#include <functional>
#include <memory>
#include <string>

#include <boost/asio/awaitable.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/use_future.hpp>

#include <gtest/gtest.h>

#include "redisx.hpp"

using namespace redisx;

class RedisxTest : public ::testing::Test {
protected:
    static void SetUpTestSuite();
    static void TearDownTestSuite();
    static Redis& redis();

    template <typename F>
    void run_coro(F&& f) {
        boost::asio::io_context ioc;
        auto fut = boost::asio::co_spawn(ioc, std::forward<F>(f)(), boost::asio::use_future);
        ioc.run();
        fut.get();
    }

private:
    static std::unique_ptr<Redis> redis_;
};
