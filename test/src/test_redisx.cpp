#include <atomic>
#include <cstdint>
#include <future>
#include <string>
#include <thread>
#include <vector>

#include <fmt/format.h>
#include <gtest/gtest.h>

#include "redisx.hpp"
#include "test_redisx_fixture.hpp"

// ============================================================
// Fixture implementation
// ============================================================

std::unique_ptr<Redis> RedisxTest::redis_;
std::unique_ptr<boost::asio::io_context> RedisxTest::ioc_;
std::unique_ptr<boost::asio::executor_work_guard<boost::asio::io_context::executor_type>> RedisxTest::work_;
std::unique_ptr<std::thread> RedisxTest::ioc_thread_;

void RedisxTest::SetUpTestSuite() {
    redis_ = std::make_unique<Redis>("redis://127.0.0.1:6379?pool_size=4");

    // Shared io_context with a dedicated thread — stays alive for all tests.
    ioc_ = std::make_unique<boost::asio::io_context>();
    work_ = std::make_unique<boost::asio::executor_work_guard<boost::asio::io_context::executor_type>>(
        boost::asio::make_work_guard(*ioc_));
    ioc_thread_ = std::make_unique<std::thread>([]() { ioc_->run(); });
}

void RedisxTest::TearDownTestSuite() {
    redis_.reset();
    work_.reset();           // release work guard → ioc.run() returns
    ioc_thread_->join();     // wait for ioc thread to finish
    ioc_.reset();
}

Redis& RedisxTest::redis() { return *redis_; }
boost::asio::io_context& RedisxTest::ioc() { return *ioc_; }

// ============================================================
// 1. STRING COMMANDS
// ============================================================
// 0. RedisConfig::from_url UNIT TESTS (no Redis connection needed)
// ============================================================

TEST(RedisConfigTest, BasicUrl) {
    auto cfg = RedisConfig::from_url("redis://127.0.0.1:6379");
    EXPECT_EQ(cfg.url, "redis://127.0.0.1:6379");
    EXPECT_EQ(cfg.mode, REDIS_MODE_STANDALONE);
    EXPECT_EQ(cfg.pool_size, 4u);
    EXPECT_EQ(cfg.worker_threads, 0u);
    EXPECT_EQ(cfg.connection_timeout_ms, 3000u);
    EXPECT_EQ(cfg.response_timeout_ms, 2000u);
    EXPECT_EQ(cfg.max_retries, 0u);
    EXPECT_EQ(cfg.max_retry_wait_ms, 0u);
}

TEST(RedisConfigTest, UrlWithPoolSize) {
    auto cfg = RedisConfig::from_url("redis://127.0.0.1:6379?pool_size=16");
    EXPECT_EQ(cfg.url, "redis://127.0.0.1:6379");
    EXPECT_EQ(cfg.pool_size, 16u);
}

TEST(RedisConfigTest, UrlWithMultipleParams) {
    auto cfg = RedisConfig::from_url("redis://localhost:6379?pool_size=8&worker_threads=4&connection_timeout_ms=5000&response_timeout_ms=10000");
    EXPECT_EQ(cfg.url, "redis://localhost:6379");
    EXPECT_EQ(cfg.pool_size, 8u);
    EXPECT_EQ(cfg.worker_threads, 4u);
    EXPECT_EQ(cfg.connection_timeout_ms, 5000u);
    EXPECT_EQ(cfg.response_timeout_ms, 10000u);
}

TEST(RedisConfigTest, UrlWithRetryParams) {
    auto cfg = RedisConfig::from_url("redis://localhost:6379?max_retries=3&max_retry_wait_ms=500");
    EXPECT_EQ(cfg.max_retries, 3u);
    EXPECT_EQ(cfg.max_retry_wait_ms, 500u);
}

TEST(RedisConfigTest, ExplicitClusterMode) {
    auto cfg = RedisConfig::from_url("redis://node1:6379?mode=cluster&pool_size=8");
    EXPECT_EQ(cfg.url, "redis://node1:6379");
    EXPECT_EQ(cfg.mode, REDIS_MODE_CLUSTER);
    EXPECT_EQ(cfg.pool_size, 8u);
}

TEST(RedisConfigTest, ExplicitStandaloneMode) {
    auto cfg = RedisConfig::from_url("redis://localhost:6379?mode=standalone");
    EXPECT_EQ(cfg.mode, REDIS_MODE_STANDALONE);
}

TEST(RedisConfigTest, AutoDetectClusterByComma) {
    auto cfg = RedisConfig::from_url("redis://n1:6379,redis://n2:6379,redis://n3:6379");
    EXPECT_EQ(cfg.url, "redis://n1:6379,redis://n2:6379,redis://n3:6379");
    EXPECT_EQ(cfg.mode, REDIS_MODE_CLUSTER);
}

TEST(RedisConfigTest, AutoDetectClusterWithParams) {
    auto cfg = RedisConfig::from_url("redis://n1:6379,redis://n2:6379?pool_size=16");
    EXPECT_EQ(cfg.url, "redis://n1:6379,redis://n2:6379");
    EXPECT_EQ(cfg.mode, REDIS_MODE_CLUSTER);
    EXPECT_EQ(cfg.pool_size, 16u);
}

TEST(RedisConfigTest, InvalidParamIgnored) {
    auto cfg = RedisConfig::from_url("redis://localhost:6379?unknown_param=999&pool_size=8");
    EXPECT_EQ(cfg.pool_size, 8u);
    // unknown params are silently ignored
}

TEST(RedisConfigTest, ParamWithoutValueIgnored) {
    auto cfg = RedisConfig::from_url("redis://localhost:6379?pool_size=8&bad_param&response_timeout_ms=4000");
    EXPECT_EQ(cfg.pool_size, 8u);
    EXPECT_EQ(cfg.response_timeout_ms, 4000u);
}

TEST(RedisConfigTest, ZeroPoolSizeKeepsDefault) {
    auto cfg = RedisConfig::from_url("redis://localhost:6379?pool_size=0");
    EXPECT_EQ(cfg.pool_size, 4u); // default, since 0 is invalid
}

// ============================================================
// 1. STRING COMMANDS
// ============================================================

TEST_F(RedisxTest, SetBasic) {
    std::promise<std::shared_ptr<AsyncResult>> p;
    redis().set("test:str:key1", "hello_world", [&](std::shared_ptr<AsyncResult> ar) { p.set_value(std::move(ar)); });
    auto ar = p.get_future().get();
    EXPECT_TRUE(ar->try_get<std::string_view>() == "OK");
}

TEST_F(RedisxTest, SetOverwrite) {
    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().set("test:str:key1", "overwritten", [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p2;
    redis().get("test:str:key1", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    auto ar = p2.get_future().get();
    EXPECT_TRUE(ar->try_get<std::string_view>() == "overwritten");
}

TEST_F(RedisxTest, SetEmptyValue) {
    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().set("test:str:empty", "", [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p2;
    redis().get("test:str:empty", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    auto ar = p2.get_future().get();
    EXPECT_TRUE(ar->try_get<std::string_view>() == "");
}

TEST_F(RedisxTest, SetLargeValue) {
    std::string large(1024 * 1024, 'X');
    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().set("test:str:large", large, [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p2;
    redis().get("test:str:large", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    auto ar = p2.get_future().get();
    auto v = ar->try_get<std::string_view>();
    ASSERT_TRUE(v);
    EXPECT_EQ(v->size(), 1024 * 1024);
}

TEST_F(RedisxTest, SetBinarySafe) {
    std::string special = "hello\x00world\x01\x02\xff";
    special.resize(14);
    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().set("test:str:special", special, [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p2;
    redis().get("test:str:special", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    auto ar = p2.get_future().get();
    auto v = ar->try_get<std::string_view>();
    ASSERT_TRUE(v);
    EXPECT_EQ(v->size(), 14);
}

TEST_F(RedisxTest, GetNonExisting) {
    std::promise<std::shared_ptr<AsyncResult>> p;
    redis().get("test:str:nonexistent_key_xyz", [&](std::shared_ptr<AsyncResult> ar) { p.set_value(std::move(ar)); });
    auto ar = p.get_future().get();
    EXPECT_TRUE(ar->is_nil());
}

TEST_F(RedisxTest, Setex) {
    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().setex("test:str:key_ex", 60, "expire_val", [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    auto ar1 = p1.get_future().get();
    EXPECT_TRUE(ar1->try_get<std::string_view>() == "OK");

    std::promise<std::shared_ptr<AsyncResult>> p2;
    redis().ttl("test:str:key_ex", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    auto ar2 = p2.get_future().get();
    auto v = ar2->try_get<int64_t>();
    ASSERT_TRUE(v);
    EXPECT_GT(*v, 0);
    EXPECT_LE(*v, 60);
}

TEST_F(RedisxTest, ExistsKey) {
    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().set("test:str:key1", "val", [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p2;
    redis().exists("test:str:key1", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    EXPECT_TRUE(p2.get_future().get()->try_get<int64_t>() == 1);
}

TEST_F(RedisxTest, ExistsNonExisting) {
    std::promise<std::shared_ptr<AsyncResult>> p;
    redis().exists("test:str:absolutely_not_here", [&](std::shared_ptr<AsyncResult> ar) { p.set_value(std::move(ar)); });
    EXPECT_TRUE(p.get_future().get()->try_get<int64_t>() == 0);
}

TEST_F(RedisxTest, Incr) {
    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().set("test:str:counter", "10", [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p2;
    redis().incr("test:str:counter", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    EXPECT_TRUE(p2.get_future().get()->try_get<int64_t>() == 11);
}

TEST_F(RedisxTest, IncrNonInteger) {
    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().set("test:str:not_int", "abc", [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p2;
    redis().incr("test:str:not_int", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    auto ar = p2.get_future().get();
    EXPECT_TRUE(ar->is_server_error());
}

TEST_F(RedisxTest, Decr) {
    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().set("test:str:counter", "12", [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p2;
    redis().decr("test:str:counter", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    EXPECT_TRUE(p2.get_future().get()->try_get<int64_t>() == 11);
}

TEST_F(RedisxTest, MsetMget) {
    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().mset({"test:str:m1", "val1", "test:str:m2", "val2", "test:str:m3", "val3"},
        [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p2;
    redis().mget({"test:str:m1", "test:str:m2", "test:str:m3"},
        [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    auto ar = p2.get_future().get();
    auto v = ar->try_get<std::vector<std::optional<std::string>>>();
    ASSERT_TRUE(v);
    ASSERT_EQ(v->size(), 3);
    EXPECT_EQ((*v)[0], "val1");
    EXPECT_EQ((*v)[1], "val2");
    EXPECT_EQ((*v)[2], "val3");
}

TEST_F(RedisxTest, MgetMixed) {
    std::promise<std::shared_ptr<AsyncResult>> p;
    redis().mget({"test:str:m1", "test:str:nonexist_x", "test:str:m3"},
        [&](std::shared_ptr<AsyncResult> ar) { p.set_value(std::move(ar)); });
    auto ar = p.get_future().get();
    auto v = ar->try_get<std::vector<std::optional<std::string>>>();
    ASSERT_TRUE(v);
    ASSERT_EQ(v->size(), 3);
    EXPECT_EQ((*v)[0], "val1");
    EXPECT_FALSE((*v)[1].has_value());
    EXPECT_EQ((*v)[2], "val3");
}

TEST_F(RedisxTest, Del) {
    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().set("test:str:key1", "val", [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p2;
    redis().del("test:str:key1", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    EXPECT_TRUE(p2.get_future().get()->try_get<int64_t>() == 1);

    std::promise<std::shared_ptr<AsyncResult>> p3;
    redis().get("test:str:key1", [&](std::shared_ptr<AsyncResult> ar) { p3.set_value(std::move(ar)); });
    EXPECT_TRUE(p3.get_future().get()->is_nil());
}

// ============================================================
// 2. HASH COMMANDS
// ============================================================

TEST_F(RedisxTest, HsetHget) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:hash:h1", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().hset("test:hash:h1", "field1", "value1", [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p2;
    redis().hget("test:hash:h1", "field1", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    EXPECT_TRUE(p2.get_future().get()->try_get<std::string>() == "value1");
}

TEST_F(RedisxTest, HgetNonExisting) {
    std::promise<std::shared_ptr<AsyncResult>> p;
    redis().hget("test:hash:h1", "no_such_field", [&](std::shared_ptr<AsyncResult> ar) { p.set_value(std::move(ar)); });
    EXPECT_TRUE(p.get_future().get()->is_nil());
}

TEST_F(RedisxTest, Hgetall) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:hash:h1", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p1, p2, p3;
    redis().hset("test:hash:h1", "f1", "v1", [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();
    redis().hset("test:hash:h1", "f2", "v2", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    p2.get_future().get();
    redis().hset("test:hash:h1", "f3", "v3", [&](std::shared_ptr<AsyncResult> ar) { p3.set_value(std::move(ar)); });
    p3.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> pg;
    redis().hgetall("test:hash:h1", [&](std::shared_ptr<AsyncResult> ar) { pg.set_value(std::move(ar)); });
    auto v = pg.get_future().get()->try_get<std::vector<std::pair<std::string, std::string>>>();
    ASSERT_TRUE(v);
    EXPECT_EQ(v->size(), 3);
}

TEST_F(RedisxTest, Hdel) {
    std::promise<std::shared_ptr<AsyncResult>> p;
    redis().hdel("test:hash:h1", "f1", [&](std::shared_ptr<AsyncResult> ar) { p.set_value(std::move(ar)); });
    EXPECT_TRUE(p.get_future().get()->try_get<int64_t>() == 1);

    std::promise<std::shared_ptr<AsyncResult>> p2;
    redis().hget("test:hash:h1", "f1", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    EXPECT_TRUE(p2.get_future().get()->is_nil());
}

// ============================================================
// 3. LIST COMMANDS
// ============================================================

TEST_F(RedisxTest, LpushRpushLlen) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:list:l1", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p1, p2, p3;
    redis().lpush("test:list:l1", "a", [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();
    redis().lpush("test:list:l1", "b", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    p2.get_future().get();
    redis().rpush("test:list:l1", "c", [&](std::shared_ptr<AsyncResult> ar) { p3.set_value(std::move(ar)); });
    p3.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> pl;
    redis().llen("test:list:l1", [&](std::shared_ptr<AsyncResult> ar) { pl.set_value(std::move(ar)); });
    EXPECT_TRUE(pl.get_future().get()->try_get<int64_t>() == 3);
}

TEST_F(RedisxTest, Lrange) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:list:l1", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p1, p2, p3;
    redis().rpush("test:list:l1", "a", [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();
    redis().rpush("test:list:l1", "b", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    p2.get_future().get();
    redis().rpush("test:list:l1", "c", [&](std::shared_ptr<AsyncResult> ar) { p3.set_value(std::move(ar)); });
    p3.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> pr;
    redis().lrange("test:list:l1", 0, -1, [&](std::shared_ptr<AsyncResult> ar) { pr.set_value(std::move(ar)); });
    auto v = pr.get_future().get()->try_get<std::vector<std::string>>();
    ASSERT_TRUE(v);
    ASSERT_EQ(v->size(), 3);
    EXPECT_EQ((*v)[0], "a");
    EXPECT_EQ((*v)[1], "b");
    EXPECT_EQ((*v)[2], "c");
}

TEST_F(RedisxTest, LpopRpop) {
    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().lpop("test:list:l1", [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    EXPECT_TRUE(p1.get_future().get()->try_get<std::string>() == "a");

    std::promise<std::shared_ptr<AsyncResult>> p2;
    redis().rpop("test:list:l1", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    EXPECT_TRUE(p2.get_future().get()->try_get<std::string>() == "c");
}

TEST_F(RedisxTest, LpopEmpty) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:list:empty", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p;
    redis().lpop("test:list:empty", [&](std::shared_ptr<AsyncResult> ar) { p.set_value(std::move(ar)); });
    EXPECT_TRUE(p.get_future().get()->is_nil());
}

// ============================================================
// 4. SET COMMANDS
// ============================================================

TEST_F(RedisxTest, SaddSismember) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:set:s1", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().sadd("test:set:s1", "member1", [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    EXPECT_TRUE(p1.get_future().get()->try_get<int64_t>() == 1);

    std::promise<std::shared_ptr<AsyncResult>> p2;
    redis().sismember("test:set:s1", "member1", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    EXPECT_TRUE(p2.get_future().get()->try_get<int64_t>() == 1);

    std::promise<std::shared_ptr<AsyncResult>> p3;
    redis().sismember("test:set:s1", "ghost", [&](std::shared_ptr<AsyncResult> ar) { p3.set_value(std::move(ar)); });
    EXPECT_TRUE(p3.get_future().get()->try_get<int64_t>() == 0);
}

TEST_F(RedisxTest, Smembers) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:set:s1", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p1, p2, p3;
    redis().sadd("test:set:s1", "a", [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();
    redis().sadd("test:set:s1", "b", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    p2.get_future().get();
    redis().sadd("test:set:s1", "c", [&](std::shared_ptr<AsyncResult> ar) { p3.set_value(std::move(ar)); });
    p3.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> ps;
    redis().smembers("test:set:s1", [&](std::shared_ptr<AsyncResult> ar) { ps.set_value(std::move(ar)); });
    auto v = ps.get_future().get()->try_get<std::vector<std::string>>();
    ASSERT_TRUE(v);
    EXPECT_EQ(v->size(), 3);
}

// ============================================================
// 5. PIPELINE
// ============================================================

TEST_F(RedisxTest, PipelineBasic) {
    auto pipe = std::make_unique<Redis::Pipeline>();
    pipe->set("test:pipe:k1", "pv1");
    pipe->set("test:pipe:k2", "pv2");
    pipe->get("test:pipe:k1");
    pipe->get("test:pipe:k2");

    std::promise<std::shared_ptr<Redis::PipelineResult>> p;
    redis().pipeline(std::move(pipe), [&](std::shared_ptr<Redis::PipelineResult> r) { p.set_value(std::move(r)); });
    auto resp = p.get_future().get();
    ASSERT_TRUE(resp->ok());
    ASSERT_EQ(resp->size(), 4);
    EXPECT_TRUE((*resp)[0] == "OK");
    EXPECT_TRUE((*resp)[1] == "OK");
    EXPECT_TRUE((*resp)[2] == "pv1");
    EXPECT_TRUE((*resp)[3] == "pv2");
}

TEST_F(RedisxTest, PipelineIncr) {
    auto pipe = std::make_unique<Redis::Pipeline>();
    pipe->cmd("DEL", {"test:pipe:counter"});
    pipe->cmd("INCR", {"test:pipe:counter"});
    pipe->cmd("INCR", {"test:pipe:counter"});
    pipe->cmd("INCR", {"test:pipe:counter"});
    pipe->cmd("GET", {"test:pipe:counter"});

    std::promise<std::shared_ptr<Redis::PipelineResult>> p;
    redis().pipeline(std::move(pipe), [&](std::shared_ptr<Redis::PipelineResult> r) { p.set_value(std::move(r)); });
    auto resp = p.get_future().get();
    ASSERT_TRUE(resp->ok());
    ASSERT_EQ(resp->size(), 5);
    EXPECT_EQ((*resp)[1].as_int(), 1);
    EXPECT_EQ((*resp)[2].as_int(), 2);
    EXPECT_EQ((*resp)[3].as_int(), 3);
    EXPECT_TRUE((*resp)[4] == "3");
}

TEST_F(RedisxTest, PipelinePartialError) {
    // Set a string key, then LPUSH to it in pipeline (WRONGTYPE)
    std::promise<std::shared_ptr<AsyncResult>> ps;
    redis().set("test:pipe:str_key", "i_am_string", [&](std::shared_ptr<AsyncResult> ar) { ps.set_value(std::move(ar)); });
    ps.get_future().get();

    auto pipe = std::make_unique<Redis::Pipeline>();
    pipe->cmd("LPUSH", {"test:pipe:str_key", "oops"});
    pipe->cmd("GET", {"test:pipe:str_key"});

    std::promise<std::shared_ptr<Redis::PipelineResult>> p;
    redis().pipeline(std::move(pipe), [&](std::shared_ptr<Redis::PipelineResult> r) { p.set_value(std::move(r)); });
    auto resp = p.get_future().get();
    // redis-rs treats any server error in pipeline as whole-pipeline failure
    EXPECT_TRUE(resp->has_error());
}

TEST_F(RedisxTest, PipelineLarge) {
    auto pipe = std::make_unique<Redis::Pipeline>();
    for (int i = 0; i < 100; ++i)
        pipe->set(fmt::format("test:pipe:bulk:{}", i), fmt::format("v{}", i));
    for (int i = 0; i < 100; ++i)
        pipe->get(fmt::format("test:pipe:bulk:{}", i));

    std::promise<std::shared_ptr<Redis::PipelineResult>> p;
    redis().pipeline(std::move(pipe), [&](std::shared_ptr<Redis::PipelineResult> r) { p.set_value(std::move(r)); });
    auto resp = p.get_future().get();
    ASSERT_TRUE(resp->ok());
    ASSERT_EQ(resp->size(), 200);
    EXPECT_TRUE((*resp)[100] == "v0");
    EXPECT_TRUE((*resp)[199] == "v99");
}

TEST_F(RedisxTest, PipelineAllNil) {
    auto pipe = std::make_unique<Redis::Pipeline>();
    pipe->get("test:pipe:nonexist_a");
    pipe->get("test:pipe:nonexist_b");
    pipe->get("test:pipe:nonexist_c");

    std::promise<std::shared_ptr<Redis::PipelineResult>> p;
    redis().pipeline(std::move(pipe), [&](std::shared_ptr<Redis::PipelineResult> r) { p.set_value(std::move(r)); });
    auto resp = p.get_future().get();
    ASSERT_TRUE(resp->ok());
    ASSERT_EQ(resp->size(), 3);
    EXPECT_TRUE((*resp)[0].is_nil());
    EXPECT_TRUE((*resp)[1].is_nil());
    EXPECT_TRUE((*resp)[2].is_nil());
}

// ============================================================
// 6. SORTED SET
// ============================================================

TEST_F(RedisxTest, ZaddZcard) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:zset:z1", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().zadd("test:zset:z1", 1.0, "alpha", [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    EXPECT_TRUE(p1.get_future().get()->try_get<int64_t>() == 1);

    std::promise<std::shared_ptr<AsyncResult>> p2;
    redis().zadd("test:zset:z1", {{2.5, "beta"}, {0.5, "gamma"}}, [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    p2.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p3;
    redis().zcard("test:zset:z1", [&](std::shared_ptr<AsyncResult> ar) { p3.set_value(std::move(ar)); });
    EXPECT_TRUE(p3.get_future().get()->try_get<int64_t>() == 3);
}

TEST_F(RedisxTest, ZrangeWithscores) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:zset:z1", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().zadd("test:zset:z1", {{1.0, "a"}, {2.0, "b"}, {3.0, "c"}}, [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p2;
    redis().zrange_withscores("test:zset:z1", 0, -1, [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    auto v = p2.get_future().get()->try_get<std::vector<ScoredMember>>();
    ASSERT_TRUE(v);
    EXPECT_EQ(v->size(), 3);
}

// ============================================================
// 7. STREAM COMMANDS
// ============================================================

TEST_F(RedisxTest, XaddXlen) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:stream:s1", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p1, p2;
    redis().xadd("test:stream:s1", "*", {"name", "alice"}, [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();
    redis().xadd("test:stream:s1", "*", {"name", "bob"}, [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    p2.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> pl;
    redis().xlen("test:stream:s1", [&](std::shared_ptr<AsyncResult> ar) { pl.set_value(std::move(ar)); });
    EXPECT_TRUE(pl.get_future().get()->try_get<int64_t>() == 2);
}

TEST_F(RedisxTest, Xrange) {
    std::promise<std::shared_ptr<AsyncResult>> p;
    redis().xrange("test:stream:s1", "-", "+", 0, [&](std::shared_ptr<AsyncResult> ar) { p.set_value(std::move(ar)); });
    auto v = p.get_future().get()->try_get<std::vector<StreamEntry>>();
    ASSERT_TRUE(v);
    EXPECT_EQ(v->size(), 2);
    EXPECT_FALSE((*v)[0].id.empty());
}

// ============================================================
// 8. KEY COMMANDS
// ============================================================

TEST_F(RedisxTest, Type) {
    std::promise<std::shared_ptr<AsyncResult>> ps;
    redis().set("test:key:typed", "val", [&](std::shared_ptr<AsyncResult> ar) { ps.set_value(std::move(ar)); });
    ps.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p;
    redis().type("test:key:typed", [&](std::shared_ptr<AsyncResult> ar) { p.set_value(std::move(ar)); });
    EXPECT_TRUE(p.get_future().get()->try_get<std::string>() == "string");
}

TEST_F(RedisxTest, Scan) {
    std::promise<std::shared_ptr<AsyncResult>> p;
    redis().scan(0, "test:key:*", 100, [&](std::shared_ptr<AsyncResult> ar) { p.set_value(std::move(ar)); });
    auto v = p.get_future().get()->try_get<ScanResult>();
    EXPECT_TRUE(v);
}

TEST_F(RedisxTest, PersistPttl) {
    std::promise<std::shared_ptr<AsyncResult>> ps;
    redis().set("test:key:ttl_test", "v", [&](std::shared_ptr<AsyncResult> ar) { ps.set_value(std::move(ar)); });
    ps.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> pe;
    redis().pexpire("test:key:ttl_test", 50000, [&](std::shared_ptr<AsyncResult> ar) { pe.set_value(std::move(ar)); });
    pe.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> pt;
    redis().pttl("test:key:ttl_test", [&](std::shared_ptr<AsyncResult> ar) { pt.set_value(std::move(ar)); });
    auto v = pt.get_future().get()->try_get<int64_t>();
    ASSERT_TRUE(v);
    EXPECT_GT(*v, 0);
    EXPECT_LE(*v, 50000);

    std::promise<std::shared_ptr<AsyncResult>> pp;
    redis().persist("test:key:ttl_test", [&](std::shared_ptr<AsyncResult> ar) { pp.set_value(std::move(ar)); });
    pp.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> pt2;
    redis().ttl("test:key:ttl_test", [&](std::shared_ptr<AsyncResult> ar) { pt2.set_value(std::move(ar)); });
    EXPECT_TRUE(pt2.get_future().get()->try_get<int64_t>() == -1);
}

// ============================================================
// 9. CONCURRENCY
// ============================================================

TEST_F(RedisxTest, ConcurrentGet) {
    const int N = 50;
    for (int i = 0; i < N; ++i) {
        std::promise<std::shared_ptr<AsyncResult>> p;
        redis().set(fmt::format("test:conc:{}", i), fmt::format("val{}", i),
            [&](std::shared_ptr<AsyncResult> ar) { p.set_value(std::move(ar)); });
        p.get_future().get();
    }

    std::atomic<int> completed{0};
    std::promise<void> all_done;
    auto all_future = all_done.get_future();

    for (int i = 0; i < N; ++i) {
        redis().get(fmt::format("test:conc:{}", i),
            [i, &completed, &all_done, N](std::shared_ptr<AsyncResult> ar) {
                auto v = ar->try_get<std::string_view>();
                EXPECT_TRUE(v);
                if (v) EXPECT_EQ(*v, fmt::format("val{}", i));
                if (completed.fetch_add(1) == N - 1) {
                    all_done.set_value();
                }
            });
    }
    all_future.wait();
    EXPECT_EQ(completed.load(), N);
}

// ============================================================
// 10. SERVER COMMANDS
// ============================================================

TEST_F(RedisxTest, Info) {
    std::promise<std::shared_ptr<AsyncResult>> p;
    redis().info("server", [&](std::shared_ptr<AsyncResult> ar) { p.set_value(std::move(ar)); });
    auto ar = p.get_future().get();
    auto v = ar->try_get<std::string_view>();
    ASSERT_TRUE(v);
    EXPECT_NE(v->find("redis_version"), std::string::npos);
}

TEST_F(RedisxTest, Dbsize) {
    std::promise<std::shared_ptr<AsyncResult>> p;
    redis().dbsize([&](std::shared_ptr<AsyncResult> ar) { p.set_value(std::move(ar)); });
    auto v = p.get_future().get()->try_get<int64_t>();
    ASSERT_TRUE(v);
    EXPECT_GE(*v, 0);
}

// ============================================================
// 11. LUA SCRIPTING
// ============================================================

TEST_F(RedisxTest, EvalSimple) {
    std::promise<std::shared_ptr<AsyncResult>> p;
    redis().eval("return 'hello'", {}, {}, [&](std::shared_ptr<AsyncResult> ar) { p.set_value(std::move(ar)); });
    auto ar = p.get_future().get();
    EXPECT_TRUE(ar->try_get<std::string_view>() == "hello");
}

TEST_F(RedisxTest, EvalWithKeys) {
    // SET via Lua
    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().eval("return redis.call('SET', KEYS[1], ARGV[1])",
        {"test:lua:k1"}, {"lua_val"},
        [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    EXPECT_TRUE(p1.get_future().get()->try_get<std::string>() == "OK");

    // GET via Lua
    std::promise<std::shared_ptr<AsyncResult>> p2;
    redis().eval("return redis.call('GET', KEYS[1])",
        {"test:lua:k1"}, {},
        [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    EXPECT_TRUE(p2.get_future().get()->try_get<std::string>() == "lua_val");
}

TEST_F(RedisxTest, EvalReturnInt) {
    std::promise<std::shared_ptr<AsyncResult>> p;
    redis().eval("return 42", {}, {}, [&](std::shared_ptr<AsyncResult> ar) { p.set_value(std::move(ar)); });
    EXPECT_TRUE(p.get_future().get()->try_get<int64_t>() == 42);
}

TEST_F(RedisxTest, EvalReturnArray) {
    std::promise<std::shared_ptr<AsyncResult>> p;
    redis().eval("return {'a', 'b', 'c'}", {}, {},
        [&](std::shared_ptr<AsyncResult> ar) { p.set_value(std::move(ar)); });
    auto v = p.get_future().get()->try_get<std::vector<std::string>>();
    ASSERT_TRUE(v);
    ASSERT_EQ(v->size(), 3);
    EXPECT_EQ((*v)[0], "a");
    EXPECT_EQ((*v)[1], "b");
    EXPECT_EQ((*v)[2], "c");
}

// 5-level nested array via Lua: validates recursive batch extraction across FFI.
// Structure: { "L1", { "L2", { "L3", { "L4", { "L5", 42 } } } } }
TEST_F(RedisxTest, EvalNestedArray5Levels) {
    const char* lua = R"(
        return { 'L1', { 'L2', { 'L3', { 'L4', { 'L5', 42 } } } } }
    )";

    std::promise<std::shared_ptr<AsyncResult>> p;
    redis().eval(lua, {}, {}, [&](std::shared_ptr<AsyncResult> ar) { p.set_value(std::move(ar)); });
    auto ar = p.get_future().get();
    ASSERT_TRUE(ar->ok());
    ASSERT_TRUE(ar->is_array());

    // Level 1: ["L1", <array>]
    auto& l1 = ar->as_array();
    ASSERT_EQ(l1.size(), 2);
    EXPECT_EQ(l1[0], "L1");
    ASSERT_TRUE(l1[1].is_array());

    // Level 2: ["L2", <array>]
    auto& l2 = l1[1].as_array();
    ASSERT_EQ(l2.size(), 2);
    EXPECT_EQ(l2[0], "L2");
    ASSERT_TRUE(l2[1].is_array());

    // Level 3: ["L3", <array>]
    auto& l3 = l2[1].as_array();
    ASSERT_EQ(l3.size(), 2);
    EXPECT_EQ(l3[0], "L3");
    ASSERT_TRUE(l3[1].is_array());

    // Level 4: ["L4", <array>]
    auto& l4 = l3[1].as_array();
    ASSERT_EQ(l4.size(), 2);
    EXPECT_EQ(l4[0], "L4");
    ASSERT_TRUE(l4[1].is_array());

    // Level 5: ["L5", 42]
    auto& l5 = l4[1].as_array();
    ASSERT_EQ(l5.size(), 2);
    EXPECT_EQ(l5[0], "L5");
    ASSERT_TRUE(l5[1].is_int());
    EXPECT_EQ(l5[1].as_int(), 42);
}

TEST_F(RedisxTest, EvalError) {
    std::promise<std::shared_ptr<AsyncResult>> p;
    redis().eval("return redis.call('INVALID_CMD')", {}, {},
        [&](std::shared_ptr<AsyncResult> ar) { p.set_value(std::move(ar)); });
    auto ar = p.get_future().get();
    EXPECT_TRUE(ar->is_server_error());
}

TEST_F(RedisxTest, ScriptLoadAndEvalsha) {
    const std::string script = "return redis.call('SET', KEYS[1], ARGV[1])";

    // SCRIPT LOAD
    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().script_load(script, [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    auto sha = p1.get_future().get()->try_get<std::string>();
    ASSERT_TRUE(sha);
    EXPECT_FALSE(sha->empty());

    // EVALSHA
    std::promise<std::shared_ptr<AsyncResult>> p2;
    redis().evalsha(*sha, {"test:lua:k2"}, {"sha_val"},
        [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    EXPECT_TRUE(p2.get_future().get()->try_get<std::string>() == "OK");

    // Verify
    std::promise<std::shared_ptr<AsyncResult>> p3;
    redis().get("test:lua:k2", [&](std::shared_ptr<AsyncResult> ar) { p3.set_value(std::move(ar)); });
    EXPECT_TRUE(p3.get_future().get()->try_get<std::string>() == "sha_val");
}

TEST_F(RedisxTest, ScriptExists) {
    const std::string script = "return 1";

    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().script_load(script, [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    auto ar1 = p1.get_future().get();
    auto sha = ar1->try_get<std::string_view>();
    ASSERT_TRUE(sha);

    std::promise<std::shared_ptr<AsyncResult>> p2;
    redis().script_exists({std::string{*sha}, "0000000000000000000000000000000000000000"},
        [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    auto ar2 = p2.get_future().get();
    auto v = ar2->try_get<std::vector<int64_t>>();
    ASSERT_TRUE(v);
    ASSERT_EQ(v->size(), 2);
    EXPECT_EQ((*v)[0], 1); // loaded script exists
    EXPECT_EQ((*v)[1], 0); // fake sha does not exist
}

TEST_F(RedisxTest, EvalshaNotLoaded) {
    std::promise<std::shared_ptr<AsyncResult>> p;
    redis().evalsha("0000000000000000000000000000000000000000", {}, {},
        [&](std::shared_ptr<AsyncResult> ar) { p.set_value(std::move(ar)); });
    auto ar = p.get_future().get();
    EXPECT_TRUE(ar->is_server_error());
}

// ============================================================
// 12. PUB/SUB
// ============================================================

TEST_F(RedisxTest, PublishNoSubscribers) {
    std::promise<std::shared_ptr<AsyncResult>> p;
    redis().publish("test:pubsub:ch_nobody", "msg",
        [&](std::shared_ptr<AsyncResult> ar) { p.set_value(std::move(ar)); });
    auto ar = p.get_future().get();
    // Returns 0 when no subscribers
    EXPECT_TRUE(ar->try_get<int64_t>() == 0);
}

TEST_F(RedisxTest, SubscribeReceiveMessage) {
    std::promise<std::pair<std::string, std::string>> msg_promise;
    auto msg_future = msg_promise.get_future();
    bool first = true;

    auto sub = Subscription::create(redis(), {"test:pubsub:ch1"},
        [&](std::string_view channel, std::string_view payload) {
            if (first) {
                first = false;
                msg_promise.set_value({std::string(channel), std::string(payload)});
            }
        });
    ASSERT_NE(sub, nullptr);

    // Give subscription time to establish
    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    // Publish a message
    std::promise<std::shared_ptr<AsyncResult>> pp;
    redis().publish("test:pubsub:ch1", "hello_sub",
        [&](std::shared_ptr<AsyncResult> ar) { pp.set_value(std::move(ar)); });
    auto pub_ar = pp.get_future().get();
    auto recv_count = pub_ar->try_get<int64_t>();
    ASSERT_TRUE(recv_count);
    EXPECT_GE(*recv_count, 1);

    // Wait for message delivery
    auto status = msg_future.wait_for(std::chrono::seconds(3));
    ASSERT_EQ(status, std::future_status::ready);
    auto [ch, payload] = msg_future.get();
    EXPECT_EQ(ch, "test:pubsub:ch1");
    EXPECT_EQ(payload, "hello_sub");
}

TEST_F(RedisxTest, SubscribeMultipleChannels) {
    std::atomic<int> count{0};
    std::promise<void> done;
    auto done_future = done.get_future();

    auto sub = Subscription::create(redis(), {"test:pubsub:multi_a", "test:pubsub:multi_b"},
        [&](std::string_view, std::string_view) {
            if (count.fetch_add(1) == 1) {
                done.set_value();
            }
        });
    ASSERT_NE(sub, nullptr);

    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    // Publish to both channels
    std::promise<std::shared_ptr<AsyncResult>> p1, p2;
    redis().publish("test:pubsub:multi_a", "msg_a", [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();
    redis().publish("test:pubsub:multi_b", "msg_b", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    p2.get_future().get();

    auto status = done_future.wait_for(std::chrono::seconds(3));
    ASSERT_EQ(status, std::future_status::ready);
    EXPECT_EQ(count.load(), 2);
}

TEST_F(RedisxTest, SubscriptionDestroyStopsMessages) {
    std::atomic<int> count{0};

    {
        auto sub = Subscription::create(redis(), {"test:pubsub:destroy_ch"},
            [&](std::string_view, std::string_view) {
                count.fetch_add(1);
            });
        ASSERT_NE(sub, nullptr);
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        // sub goes out of scope here, stopping subscription
    }

    // Wait for cleanup
    std::this_thread::sleep_for(std::chrono::milliseconds(300));

    // Publish after unsubscribe - should not be received
    std::promise<std::shared_ptr<AsyncResult>> p;
    redis().publish("test:pubsub:destroy_ch", "should_not_arrive",
        [&](std::shared_ptr<AsyncResult> ar) { p.set_value(std::move(ar)); });
    p.get_future().get();

    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    EXPECT_EQ(count.load(), 0);
}

// ============================================================
// 13. PSUBSCRIBE (pattern subscribe)
// ============================================================

TEST_F(RedisxTest, PsubscribeReceiveMessage) {
    std::promise<std::pair<std::string, std::string>> msg_promise;
    auto msg_future = msg_promise.get_future();
    bool first = true;

    auto psub = PSubscription::create(redis(), {"test:psub:*"},
        [&](std::string_view channel, std::string_view payload) {
            if (first) {
                first = false;
                msg_promise.set_value({std::string(channel), std::string(payload)});
            }
        });
    ASSERT_NE(psub, nullptr);

    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    std::promise<std::shared_ptr<AsyncResult>> pp;
    redis().publish("test:psub:events", "pattern_msg",
        [&](std::shared_ptr<AsyncResult> ar) { pp.set_value(std::move(ar)); });
    auto pub_ar = pp.get_future().get();
    auto recv_count = pub_ar->try_get<int64_t>();
    ASSERT_TRUE(recv_count);
    EXPECT_GE(*recv_count, 1);

    auto status = msg_future.wait_for(std::chrono::seconds(3));
    ASSERT_EQ(status, std::future_status::ready);
    auto [ch, payload] = msg_future.get();
    EXPECT_EQ(ch, "test:psub:events");
    EXPECT_EQ(payload, "pattern_msg");
}

TEST_F(RedisxTest, PsubscribeMultiplePatterns) {
    std::atomic<int> count{0};
    std::promise<void> done;
    auto done_future = done.get_future();

    auto psub = PSubscription::create(redis(), {"test:psub:a:*", "test:psub:b:*"},
        [&](std::string_view, std::string_view) {
            if (count.fetch_add(1) == 1) {
                done.set_value();
            }
        });
    ASSERT_NE(psub, nullptr);

    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    std::promise<std::shared_ptr<AsyncResult>> p1, p2;
    redis().publish("test:psub:a:hello", "m1", [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();
    redis().publish("test:psub:b:world", "m2", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    p2.get_future().get();

    auto status = done_future.wait_for(std::chrono::seconds(3));
    ASSERT_EQ(status, std::future_status::ready);
    EXPECT_EQ(count.load(), 2);
}

TEST_F(RedisxTest, PsubscribeNoMatchNoMessage) {
    std::atomic<int> count{0};

    auto psub = PSubscription::create(redis(), {"test:psub:nomatch:*"},
        [&](std::string_view, std::string_view) {
            count.fetch_add(1);
        });
    ASSERT_NE(psub, nullptr);

    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    // Publish to a channel that does NOT match the pattern
    std::promise<std::shared_ptr<AsyncResult>> p;
    redis().publish("test:psub:other:channel", "msg",
        [&](std::shared_ptr<AsyncResult> ar) { p.set_value(std::move(ar)); });
    p.get_future().get();

    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    EXPECT_EQ(count.load(), 0);
}

// ============================================================
// 13. TRANSACTION (MULTI/EXEC)
// ============================================================

TEST_F(RedisxTest, TransactionBasic) {
    // Clean up
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:txn:k1", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    auto txn = std::make_unique<Redis::Transaction>();
    txn->set("test:txn:k1", "txn_val1")
       .set("test:txn:k2", "txn_val2")
       .get("test:txn:k1")
       .get("test:txn:k2");

    std::promise<std::shared_ptr<Redis::TransactionResult>> p;
    redis().transaction(std::move(txn), [&](std::shared_ptr<Redis::TransactionResult> tr) { p.set_value(std::move(tr)); });
    auto tr = p.get_future().get();
    ASSERT_TRUE(tr->ok());
    ASSERT_EQ(tr->size(), 4);
    EXPECT_TRUE(tr->try_get<std::string_view>(0) == "OK");
    EXPECT_TRUE(tr->try_get<std::string_view>(1) == "OK");
    EXPECT_TRUE(tr->try_get<std::string_view>(2) == "txn_val1");
    EXPECT_TRUE(tr->try_get<std::string_view>(3) == "txn_val2");
}

TEST_F(RedisxTest, TransactionIncr) {
    // Set initial counter
    std::promise<std::shared_ptr<AsyncResult>> ps;
    redis().set("test:txn:counter", "10", [&](std::shared_ptr<AsyncResult> ar) { ps.set_value(std::move(ar)); });
    ps.get_future().get();

    auto txn = std::make_unique<Redis::Transaction>();
    txn->incr("test:txn:counter")
       .incr("test:txn:counter")
       .incr("test:txn:counter");

    std::promise<std::shared_ptr<Redis::TransactionResult>> p;
    redis().transaction(std::move(txn), [&](std::shared_ptr<Redis::TransactionResult> tr) { p.set_value(std::move(tr)); });
    auto tr = p.get_future().get();
    ASSERT_TRUE(tr->ok());
    ASSERT_EQ(tr->size(), 3);
    EXPECT_TRUE(tr->try_get<int64_t>(0) == 11);
    EXPECT_TRUE(tr->try_get<int64_t>(1) == 12);
    EXPECT_TRUE(tr->try_get<int64_t>(2) == 13);
}

TEST_F(RedisxTest, TransactionMixedCommands) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:txn:hash1", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    auto txn = std::make_unique<Redis::Transaction>();
    txn->set("test:txn:s1", "hello")
       .hset("test:txn:hash1", "f1", "v1")
       .hget("test:txn:hash1", "f1")
       .get("test:txn:s1");

    std::promise<std::shared_ptr<Redis::TransactionResult>> p;
    redis().transaction(std::move(txn), [&](std::shared_ptr<Redis::TransactionResult> tr) { p.set_value(std::move(tr)); });
    auto tr = p.get_future().get();
    ASSERT_TRUE(tr->ok());
    ASSERT_EQ(tr->size(), 4);
    EXPECT_TRUE(tr->try_get<std::string_view>(0) == "OK");
    EXPECT_TRUE(tr->try_get<int64_t>(1) == 1);
    EXPECT_TRUE(tr->try_get<std::string_view>(2) == "v1");
    EXPECT_TRUE(tr->try_get<std::string_view>(3) == "hello");
}

TEST_F(RedisxTest, TransactionWithGenericCmd) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:txn:list1", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    auto txn = std::make_unique<Redis::Transaction>();
    txn->cmd("RPUSH", {"test:txn:list1", "a"})
       .cmd("RPUSH", {"test:txn:list1", "b"})
       .cmd("RPUSH", {"test:txn:list1", "c"})
       .cmd("LRANGE", {"test:txn:list1", "0", "-1"});

    std::promise<std::shared_ptr<Redis::TransactionResult>> p;
    redis().transaction(std::move(txn), [&](std::shared_ptr<Redis::TransactionResult> tr) { p.set_value(std::move(tr)); });
    auto tr = p.get_future().get();
    ASSERT_TRUE(tr->ok());
    ASSERT_EQ(tr->size(), 4);
    EXPECT_TRUE(tr->try_get<int64_t>(0) == 1);
    EXPECT_TRUE(tr->try_get<int64_t>(1) == 2);
    EXPECT_TRUE(tr->try_get<int64_t>(2) == 3);
    auto list = tr->try_get<std::vector<std::string>>(3);
    ASSERT_TRUE(list);
    ASSERT_EQ(list->size(), 3);
    EXPECT_EQ((*list)[0], "a");
    EXPECT_EQ((*list)[1], "b");
    EXPECT_EQ((*list)[2], "c");
}

TEST_F(RedisxTest, TransactionEmpty) {
    // Transaction with no user commands (just MULTI + EXEC)
    auto txn = std::make_unique<Redis::Transaction>();

    std::promise<std::shared_ptr<Redis::TransactionResult>> p;
    redis().transaction(std::move(txn), [&](std::shared_ptr<Redis::TransactionResult> tr) { p.set_value(std::move(tr)); });
    auto tr = p.get_future().get();
    // EXEC on empty transaction returns an empty array
    EXPECT_FALSE(tr->has_error());
    EXPECT_EQ(tr->size(), 0);
}

TEST_F(RedisxTest, TransactionPartialError) {
    // One command in the transaction causes a server error (WRONGTYPE)
    std::promise<std::shared_ptr<AsyncResult>> ps;
    redis().set("test:txn:str_key", "i_am_string", [&](std::shared_ptr<AsyncResult> ar) { ps.set_value(std::move(ar)); });
    ps.get_future().get();

    auto txn = std::make_unique<Redis::Transaction>();
    txn->cmd("LPUSH", {"test:txn:str_key", "oops"})  // WRONGTYPE error
       .get("test:txn:str_key");                       // should still work

    std::promise<std::shared_ptr<Redis::TransactionResult>> p;
    redis().transaction(std::move(txn), [&](std::shared_ptr<Redis::TransactionResult> tr) { p.set_value(std::move(tr)); });
    auto tr = p.get_future().get();
    // The underlying redis-rs client treats any server error in the response as a whole failure,
    // similar to pipeline behavior-> The transaction reports has_error().
    EXPECT_TRUE(tr->has_error());
}

TEST_F(RedisxTest, TransactionAtomicity) {
    // Verify atomicity: set counter then read it in same transaction
    std::promise<std::shared_ptr<AsyncResult>> ps;
    redis().set("test:txn:atomic", "0", [&](std::shared_ptr<AsyncResult> ar) { ps.set_value(std::move(ar)); });
    ps.get_future().get();

    auto txn = std::make_unique<Redis::Transaction>();
    txn->cmd("INCRBY", {"test:txn:atomic", "5"})
       .cmd("INCRBY", {"test:txn:atomic", "3"})
       .get("test:txn:atomic");

    std::promise<std::shared_ptr<Redis::TransactionResult>> p;
    redis().transaction(std::move(txn), [&](std::shared_ptr<Redis::TransactionResult> tr) { p.set_value(std::move(tr)); });
    auto tr = p.get_future().get();
    ASSERT_TRUE(tr->ok());
    ASSERT_EQ(tr->size(), 3);
    EXPECT_TRUE(tr->try_get<int64_t>(0) == 5);
    EXPECT_TRUE(tr->try_get<int64_t>(1) == 8);
    EXPECT_TRUE(tr->try_get<std::string_view>(2) == "8");
}

TEST_F(RedisxTest, TransactionWithTimeout) {
    auto txn = std::make_unique<Redis::Transaction>();
    txn->set("test:txn:timeout_k", "tv")
       .get("test:txn:timeout_k");

    std::promise<std::shared_ptr<Redis::TransactionResult>> p;
    redis().transaction(std::move(txn), [&](std::shared_ptr<Redis::TransactionResult> tr) { p.set_value(std::move(tr)); }, 5000);
    auto tr = p.get_future().get();
    ASSERT_TRUE(tr->ok());
    ASSERT_EQ(tr->size(), 2);
    EXPECT_TRUE(tr->try_get<std::string_view>(0) == "OK");
    EXPECT_TRUE(tr->try_get<std::string_view>(1) == "tv");
}

TEST_F(RedisxTest, WatchTransactionNoConflict) {
    // Set up a key to watch
    std::promise<std::shared_ptr<AsyncResult>> ps;
    redis().set("test:txn:watch_k", "100", [&](std::shared_ptr<AsyncResult> ar) { ps.set_value(std::move(ar)); });
    ps.get_future().get();

    auto txn = std::make_unique<Redis::Transaction>();
    txn->cmd("INCRBY", {"test:txn:watch_k", "50"});

    std::promise<std::shared_ptr<Redis::TransactionResult>> p;
    redis().watch_transaction({"test:txn:watch_k"}, std::move(txn),
        [&](std::shared_ptr<Redis::TransactionResult> tr) { p.set_value(std::move(tr)); });
    auto tr = p.get_future().get();
    ASSERT_TRUE(tr->ok()) << "error: " << tr->error;
    ASSERT_EQ(tr->size(), 1);
    EXPECT_TRUE(tr->try_get<int64_t>(0) == 150);
}

TEST_F(RedisxTest, TransactionTryGetOutOfRange) {
    auto txn = std::make_unique<Redis::Transaction>();
    txn->set("test:txn:bounds", "v");

    std::promise<std::shared_ptr<Redis::TransactionResult>> p;
    redis().transaction(std::move(txn), [&](std::shared_ptr<Redis::TransactionResult> tr) { p.set_value(std::move(tr)); });
    auto tr = p.get_future().get();
    ASSERT_TRUE(tr->ok());
    ASSERT_EQ(tr->size(), 1);
    // Out of range access
    auto oob = tr->try_get<std::string_view>(5);
    EXPECT_FALSE(oob);
    EXPECT_EQ(oob.error(), ExtractError::Nil);
}

TEST_F(RedisxTest, TransactionTryGetNilValue) {
    // GET a nonexistent key inside a transaction returns nil
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:txn:nokey", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    auto txn = std::make_unique<Redis::Transaction>();
    txn->get("test:txn:nokey");

    std::promise<std::shared_ptr<Redis::TransactionResult>> p;
    redis().transaction(std::move(txn), [&](std::shared_ptr<Redis::TransactionResult> tr) { p.set_value(std::move(tr)); });
    auto tr = p.get_future().get();
    ASSERT_TRUE(tr->ok());
    ASSERT_EQ(tr->size(), 1);
    EXPECT_TRUE((*tr)[0].is_nil());
    auto v = tr->try_get<std::string_view>(0);
    EXPECT_FALSE(v);
    EXPECT_EQ(v.error(), ExtractError::Nil);
}

TEST_F(RedisxTest, TransactionConcurrent) {
    // Multiple transactions executing concurrently
    std::promise<std::shared_ptr<AsyncResult>> ps;
    redis().set("test:txn:conc", "0", [&](std::shared_ptr<AsyncResult> ar) { ps.set_value(std::move(ar)); });
    ps.get_future().get();

    const int N = 10;
    std::atomic<int> completed{0};
    std::promise<void> all_done;
    auto all_future = all_done.get_future();

    for (int i = 0; i < N; ++i) {
        auto txn = std::make_unique<Redis::Transaction>();
        txn->incr("test:txn:conc");
        redis().transaction(std::move(txn),
            [&completed, &all_done, N](std::shared_ptr<Redis::TransactionResult> tr) {
                EXPECT_TRUE(tr->ok());
                if (completed.fetch_add(1) == N - 1) {
                    all_done.set_value();
                }
            });
    }
    all_future.wait();
    EXPECT_EQ(completed.load(), N);

    // Verify final value
    std::promise<std::shared_ptr<AsyncResult>> pg;
    redis().get("test:txn:conc", [&](std::shared_ptr<AsyncResult> ar) { pg.set_value(std::move(ar)); });
    EXPECT_TRUE(pg.get_future().get()->try_get<std::string>() == "10");
}

TEST_F(RedisxTest, TransactionGetThrows) {
    auto txn = std::make_unique<Redis::Transaction>();
    txn->set("test:txn:throw", "val");

    std::promise<std::shared_ptr<Redis::TransactionResult>> p;
    redis().transaction(std::move(txn), [&](std::shared_ptr<Redis::TransactionResult> tr) { p.set_value(std::move(tr)); });
    auto tr = p.get_future().get();
    ASSERT_TRUE(tr->ok());
    // Valid get
    EXPECT_EQ(tr->get<std::string>(0), "OK");
    // Out of range should throw
    EXPECT_THROW(tr->get<std::string>(99), std::runtime_error);
}

TEST_F(RedisxTest, WatchTransactionMultipleKeys) {
    // Watch multiple keys
    std::promise<std::shared_ptr<AsyncResult>> p1, p2;
    redis().set("test:txn:wk1", "a", [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();
    redis().set("test:txn:wk2", "b", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    p2.get_future().get();

    auto txn = std::make_unique<Redis::Transaction>();
    txn->set("test:txn:wk1", "aa")
       .set("test:txn:wk2", "bb");

    std::promise<std::shared_ptr<Redis::TransactionResult>> p;
    redis().watch_transaction({"test:txn:wk1", "test:txn:wk2"}, std::move(txn),
        [&](std::shared_ptr<Redis::TransactionResult> tr) { p.set_value(std::move(tr)); });
    auto tr = p.get_future().get();
    ASSERT_TRUE(tr->ok()) << "error: " << tr->error;
    ASSERT_EQ(tr->size(), 2);
    EXPECT_TRUE(tr->try_get<std::string_view>(0) == "OK");
    EXPECT_TRUE(tr->try_get<std::string_view>(1) == "OK");

    // Verify values were set
    std::promise<std::shared_ptr<AsyncResult>> pg1, pg2;
    redis().get("test:txn:wk1", [&](std::shared_ptr<AsyncResult> ar) { pg1.set_value(std::move(ar)); });
    EXPECT_TRUE(pg1.get_future().get()->try_get<std::string>() == "aa");
    redis().get("test:txn:wk2", [&](std::shared_ptr<AsyncResult> ar) { pg2.set_value(std::move(ar)); });
    EXPECT_TRUE(pg2.get_future().get()->try_get<std::string>() == "bb");
}

// ============================================================
// 14. TimedRedis
// ============================================================

TEST_F(RedisxTest, TimedBasic) {
    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().timed(5000).set("test:timed:k1", "tv", [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    EXPECT_TRUE(p1.get_future().get()->try_get<std::string>() == "OK");

    std::promise<std::shared_ptr<AsyncResult>> p2;
    redis().timed(5000).get("test:timed:k1", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    EXPECT_TRUE(p2.get_future().get()->try_get<std::string>() == "tv");
}

// ============================================================
// 15. SET with Options (NX/XX/EX/PX)
// ============================================================

TEST_F(RedisxTest, SetWithNX) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:setopt:nx", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    // NX succeeds on non-existing key
    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().set("test:setopt:nx", "first", Redis::SetOptions{}.nx(), [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    EXPECT_TRUE(p1.get_future().get()->try_get<std::string>() == "OK");

    // NX fails on existing key (returns nil)
    std::promise<std::shared_ptr<AsyncResult>> p2;
    redis().set("test:setopt:nx", "second", Redis::SetOptions{}.nx(), [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    EXPECT_TRUE(p2.get_future().get()->is_nil());

    // Verify original value unchanged
    std::promise<std::shared_ptr<AsyncResult>> p3;
    redis().get("test:setopt:nx", [&](std::shared_ptr<AsyncResult> ar) { p3.set_value(std::move(ar)); });
    EXPECT_TRUE(p3.get_future().get()->try_get<std::string>() == "first");
}

TEST_F(RedisxTest, SetWithXX) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:setopt:xx", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    // XX fails on non-existing key
    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().set("test:setopt:xx", "val", Redis::SetOptions{}.xx(), [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    EXPECT_TRUE(p1.get_future().get()->is_nil());

    // Create the key first
    std::promise<std::shared_ptr<AsyncResult>> ps;
    redis().set("test:setopt:xx", "original", [&](std::shared_ptr<AsyncResult> ar) { ps.set_value(std::move(ar)); });
    ps.get_future().get();

    // XX succeeds on existing key
    std::promise<std::shared_ptr<AsyncResult>> p2;
    redis().set("test:setopt:xx", "updated", Redis::SetOptions{}.xx(), [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    EXPECT_TRUE(p2.get_future().get()->try_get<std::string>() == "OK");
}

TEST_F(RedisxTest, SetWithEX) {
    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().set("test:setopt:ex", "val", Redis::SetOptions{}.ex(120), [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    EXPECT_TRUE(p1.get_future().get()->try_get<std::string>() == "OK");

    std::promise<std::shared_ptr<AsyncResult>> p2;
    redis().ttl("test:setopt:ex", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    auto ttl = p2.get_future().get()->try_get<int64_t>();
    ASSERT_TRUE(ttl);
    EXPECT_GT(*ttl, 0);
    EXPECT_LE(*ttl, 120);
}

// ============================================================
// 16. INCRBY / DECRBY / INCRBYFLOAT
// ============================================================

TEST_F(RedisxTest, Incrby) {
    std::promise<std::shared_ptr<AsyncResult>> ps;
    redis().set("test:str:incrby", "10", [&](std::shared_ptr<AsyncResult> ar) { ps.set_value(std::move(ar)); });
    ps.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p;
    redis().incrby("test:str:incrby", 5, [&](std::shared_ptr<AsyncResult> ar) { p.set_value(std::move(ar)); });
    EXPECT_TRUE(p.get_future().get()->try_get<int64_t>() == 15);
}

TEST_F(RedisxTest, Decrby) {
    std::promise<std::shared_ptr<AsyncResult>> ps;
    redis().set("test:str:decrby", "20", [&](std::shared_ptr<AsyncResult> ar) { ps.set_value(std::move(ar)); });
    ps.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p;
    redis().decrby("test:str:decrby", 7, [&](std::shared_ptr<AsyncResult> ar) { p.set_value(std::move(ar)); });
    EXPECT_TRUE(p.get_future().get()->try_get<int64_t>() == 13);
}

TEST_F(RedisxTest, Incrbyfloat) {
    std::promise<std::shared_ptr<AsyncResult>> ps;
    redis().set("test:str:incrf", "10.5", [&](std::shared_ptr<AsyncResult> ar) { ps.set_value(std::move(ar)); });
    ps.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p;
    redis().incrbyfloat("test:str:incrf", 1.5, [&](std::shared_ptr<AsyncResult> ar) { p.set_value(std::move(ar)); });
    auto ar = p.get_future().get();
    auto v = ar->try_get<std::string_view>();
    ASSERT_TRUE(v);
    EXPECT_EQ(*v, "12");
}

// ============================================================
// 17. APPEND / STRLEN
// ============================================================

TEST_F(RedisxTest, AppendAndStrlen) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:str:append", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().append("test:str:append", "hello", [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    EXPECT_TRUE(p1.get_future().get()->try_get<int64_t>() == 5);

    std::promise<std::shared_ptr<AsyncResult>> p2;
    redis().append("test:str:append", " world", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    EXPECT_TRUE(p2.get_future().get()->try_get<int64_t>() == 11);

    std::promise<std::shared_ptr<AsyncResult>> p3;
    redis().strlen("test:str:append", [&](std::shared_ptr<AsyncResult> ar) { p3.set_value(std::move(ar)); });
    EXPECT_TRUE(p3.get_future().get()->try_get<int64_t>() == 11);
}

// ============================================================
// 18. EXPIRE / TTL (independent test)
// ============================================================

TEST_F(RedisxTest, ExpireAndTtl) {
    std::promise<std::shared_ptr<AsyncResult>> ps;
    redis().set("test:key:expire_test", "v", [&](std::shared_ptr<AsyncResult> ar) { ps.set_value(std::move(ar)); });
    ps.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> pe;
    redis().expire("test:key:expire_test", 300, [&](std::shared_ptr<AsyncResult> ar) { pe.set_value(std::move(ar)); });
    EXPECT_TRUE(pe.get_future().get()->try_get<int64_t>() == 1);

    std::promise<std::shared_ptr<AsyncResult>> pt;
    redis().ttl("test:key:expire_test", [&](std::shared_ptr<AsyncResult> ar) { pt.set_value(std::move(ar)); });
    auto ttl = pt.get_future().get()->try_get<int64_t>();
    ASSERT_TRUE(ttl);
    EXPECT_GT(*ttl, 0);
    EXPECT_LE(*ttl, 300);
}

TEST_F(RedisxTest, TtlNoExpire) {
    std::promise<std::shared_ptr<AsyncResult>> ps;
    redis().set("test:key:no_expire", "v", [&](std::shared_ptr<AsyncResult> ar) { ps.set_value(std::move(ar)); });
    ps.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> pt;
    redis().ttl("test:key:no_expire", [&](std::shared_ptr<AsyncResult> ar) { pt.set_value(std::move(ar)); });
    EXPECT_TRUE(pt.get_future().get()->try_get<int64_t>() == -1);
}

TEST_F(RedisxTest, TtlNonExistingKey) {
    std::promise<std::shared_ptr<AsyncResult>> p;
    redis().ttl("test:key:absolutely_nonexist_xyz", [&](std::shared_ptr<AsyncResult> ar) { p.set_value(std::move(ar)); });
    EXPECT_TRUE(p.get_future().get()->try_get<int64_t>() == -2);
}

// ============================================================
// 19. Hash 扩展: HMGET / HINCRBY / HLEN / HKEYS / HVALS / HSETNX / HEXISTS
// ============================================================

TEST_F(RedisxTest, HmgetBasic) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:hash:hmget", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().hset("test:hash:hmget", "f1", "v1", [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();
    std::promise<std::shared_ptr<AsyncResult>> p2;
    redis().hset("test:hash:hmget", "f2", "v2", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    p2.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> pm;
    redis().hmget("test:hash:hmget", {"f1", "f2", "f_missing"}, [&](std::shared_ptr<AsyncResult> ar) { pm.set_value(std::move(ar)); });
    auto v = pm.get_future().get()->try_get<std::vector<std::optional<std::string>>>();
    ASSERT_TRUE(v);
    ASSERT_EQ(v->size(), 3);
    EXPECT_EQ((*v)[0], "v1");
    EXPECT_EQ((*v)[1], "v2");
    EXPECT_FALSE((*v)[2].has_value());
}

TEST_F(RedisxTest, Hincrby) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:hash:hincrby", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().hset("test:hash:hincrby", "count", "10", [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p2;
    redis().hincrby("test:hash:hincrby", "count", 5, [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    EXPECT_TRUE(p2.get_future().get()->try_get<int64_t>() == 15);
}

TEST_F(RedisxTest, HlenAndHkeysHvals) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:hash:hlen", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p1, p2, p3;
    redis().hset("test:hash:hlen", "a", "1", [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();
    redis().hset("test:hash:hlen", "b", "2", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    p2.get_future().get();
    redis().hset("test:hash:hlen", "c", "3", [&](std::shared_ptr<AsyncResult> ar) { p3.set_value(std::move(ar)); });
    p3.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> pl;
    redis().hlen("test:hash:hlen", [&](std::shared_ptr<AsyncResult> ar) { pl.set_value(std::move(ar)); });
    EXPECT_TRUE(pl.get_future().get()->try_get<int64_t>() == 3);

    std::promise<std::shared_ptr<AsyncResult>> pk;
    redis().hkeys("test:hash:hlen", [&](std::shared_ptr<AsyncResult> ar) { pk.set_value(std::move(ar)); });
    auto keys = pk.get_future().get()->try_get<std::vector<std::string>>();
    ASSERT_TRUE(keys);
    EXPECT_EQ(keys->size(), 3);

    std::promise<std::shared_ptr<AsyncResult>> pv;
    redis().hvals("test:hash:hlen", [&](std::shared_ptr<AsyncResult> ar) { pv.set_value(std::move(ar)); });
    auto vals = pv.get_future().get()->try_get<std::vector<std::string>>();
    ASSERT_TRUE(vals);
    EXPECT_EQ(vals->size(), 3);
}

TEST_F(RedisxTest, Hsetnx) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:hash:hsetnx", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    // First HSETNX succeeds
    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().hsetnx("test:hash:hsetnx", "field", "first", [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    EXPECT_TRUE(p1.get_future().get()->try_get<int64_t>() == 1);

    // Second HSETNX fails (field exists)
    std::promise<std::shared_ptr<AsyncResult>> p2;
    redis().hsetnx("test:hash:hsetnx", "field", "second", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    EXPECT_TRUE(p2.get_future().get()->try_get<int64_t>() == 0);

    // Verify original value
    std::promise<std::shared_ptr<AsyncResult>> p3;
    redis().hget("test:hash:hsetnx", "field", [&](std::shared_ptr<AsyncResult> ar) { p3.set_value(std::move(ar)); });
    EXPECT_TRUE(p3.get_future().get()->try_get<std::string>() == "first");
}

TEST_F(RedisxTest, Hexists) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:hash:hexists", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().hset("test:hash:hexists", "f1", "v1", [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p2;
    redis().hexists("test:hash:hexists", "f1", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    EXPECT_TRUE(p2.get_future().get()->try_get<int64_t>() == 1);

    std::promise<std::shared_ptr<AsyncResult>> p3;
    redis().hexists("test:hash:hexists", "no_field", [&](std::shared_ptr<AsyncResult> ar) { p3.set_value(std::move(ar)); });
    EXPECT_TRUE(p3.get_future().get()->try_get<int64_t>() == 0);
}

// ============================================================
// 20. Set 扩展: SREM / SCARD / SPOP / SDIFF / SINTER / SUNION
// ============================================================

TEST_F(RedisxTest, SremAndScard) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:set:srem", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p1, p2, p3;
    redis().sadd("test:set:srem", "a", [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();
    redis().sadd("test:set:srem", "b", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    p2.get_future().get();
    redis().sadd("test:set:srem", "c", [&](std::shared_ptr<AsyncResult> ar) { p3.set_value(std::move(ar)); });
    p3.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> pc;
    redis().scard("test:set:srem", [&](std::shared_ptr<AsyncResult> ar) { pc.set_value(std::move(ar)); });
    EXPECT_TRUE(pc.get_future().get()->try_get<int64_t>() == 3);

    std::promise<std::shared_ptr<AsyncResult>> pr;
    redis().srem("test:set:srem", "b", [&](std::shared_ptr<AsyncResult> ar) { pr.set_value(std::move(ar)); });
    EXPECT_TRUE(pr.get_future().get()->try_get<int64_t>() == 1);

    std::promise<std::shared_ptr<AsyncResult>> pc2;
    redis().scard("test:set:srem", [&](std::shared_ptr<AsyncResult> ar) { pc2.set_value(std::move(ar)); });
    EXPECT_TRUE(pc2.get_future().get()->try_get<int64_t>() == 2);
}

TEST_F(RedisxTest, Spop) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:set:spop", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().sadd("test:set:spop", "only", [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> pp;
    redis().spop("test:set:spop", [&](std::shared_ptr<AsyncResult> ar) { pp.set_value(std::move(ar)); });
    EXPECT_TRUE(pp.get_future().get()->try_get<std::string>() == "only");

    // Set should now be empty
    std::promise<std::shared_ptr<AsyncResult>> pc;
    redis().scard("test:set:spop", [&](std::shared_ptr<AsyncResult> ar) { pc.set_value(std::move(ar)); });
    EXPECT_TRUE(pc.get_future().get()->try_get<int64_t>() == 0);
}

TEST_F(RedisxTest, SdiffSinterSunion) {
    std::promise<std::shared_ptr<AsyncResult>> pd1, pd2;
    redis().del("test:set:op_a", [&](std::shared_ptr<AsyncResult> ar) { pd1.set_value(std::move(ar)); });
    pd1.get_future().get();
    redis().del("test:set:op_b", [&](std::shared_ptr<AsyncResult> ar) { pd2.set_value(std::move(ar)); });
    pd2.get_future().get();

    // Set A = {a, b, c}
    for (auto m : {"a", "b", "c"}) {
        std::promise<std::shared_ptr<AsyncResult>> p;
        redis().sadd("test:set:op_a", m, [&](std::shared_ptr<AsyncResult> ar) { p.set_value(std::move(ar)); });
        p.get_future().get();
    }
    // Set B = {b, c, d}
    for (auto m : {"b", "c", "d"}) {
        std::promise<std::shared_ptr<AsyncResult>> p;
        redis().sadd("test:set:op_b", m, [&](std::shared_ptr<AsyncResult> ar) { p.set_value(std::move(ar)); });
        p.get_future().get();
    }

    // SDIFF A - B = {a}
    std::promise<std::shared_ptr<AsyncResult>> p_diff;
    redis().sdiff({"test:set:op_a", "test:set:op_b"}, [&](std::shared_ptr<AsyncResult> ar) { p_diff.set_value(std::move(ar)); });
    auto diff = p_diff.get_future().get()->try_get<std::vector<std::string>>();
    ASSERT_TRUE(diff);
    EXPECT_EQ(diff->size(), 1);
    EXPECT_EQ((*diff)[0], "a");

    // SINTER A ∩ B = {b, c}
    std::promise<std::shared_ptr<AsyncResult>> p_inter;
    redis().sinter({"test:set:op_a", "test:set:op_b"}, [&](std::shared_ptr<AsyncResult> ar) { p_inter.set_value(std::move(ar)); });
    auto inter = p_inter.get_future().get()->try_get<std::vector<std::string>>();
    ASSERT_TRUE(inter);
    EXPECT_EQ(inter->size(), 2);

    // SUNION A ∪ B = {a, b, c, d}
    std::promise<std::shared_ptr<AsyncResult>> p_union;
    redis().sunion({"test:set:op_a", "test:set:op_b"}, [&](std::shared_ptr<AsyncResult> ar) { p_union.set_value(std::move(ar)); });
    auto uni = p_union.get_future().get()->try_get<std::vector<std::string>>();
    ASSERT_TRUE(uni);
    EXPECT_EQ(uni->size(), 4);
}

// ============================================================
// 21. Sorted Set 扩展: ZSCORE / ZRANK / ZREM / ZRANGEBYSCORE / ZINCRBY
// ============================================================

TEST_F(RedisxTest, Zscore) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:zset:score", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().zadd("test:zset:score", 3.14, "pi", [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p2;
    redis().zscore("test:zset:score", "pi", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    auto ar2 = p2.get_future().get();
    auto v = ar2->try_get<std::string_view>();
    ASSERT_TRUE(v);
    // Redis returns score as string like "3.14..."
    EXPECT_NEAR(std::stod(std::string{*v}), 3.14, 0.001);
}

TEST_F(RedisxTest, ZscoreNonExisting) {
    std::promise<std::shared_ptr<AsyncResult>> p;
    redis().zscore("test:zset:score", "no_member", [&](std::shared_ptr<AsyncResult> ar) { p.set_value(std::move(ar)); });
    EXPECT_TRUE(p.get_future().get()->is_nil());
}

TEST_F(RedisxTest, Zrank) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:zset:rank", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().zadd("test:zset:rank", {{1.0, "a"}, {2.0, "b"}, {3.0, "c"}}, [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p2;
    redis().zrank("test:zset:rank", "b", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    EXPECT_TRUE(p2.get_future().get()->try_get<int64_t>() == 1); // 0-indexed

    std::promise<std::shared_ptr<AsyncResult>> p3;
    redis().zrevrank("test:zset:rank", "b", [&](std::shared_ptr<AsyncResult> ar) { p3.set_value(std::move(ar)); });
    EXPECT_TRUE(p3.get_future().get()->try_get<int64_t>() == 1); // middle element
}

TEST_F(RedisxTest, ZremAndZcard) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:zset:rem", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().zadd("test:zset:rem", {{1.0, "x"}, {2.0, "y"}, {3.0, "z"}}, [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> pr;
    redis().zrem("test:zset:rem", "y", [&](std::shared_ptr<AsyncResult> ar) { pr.set_value(std::move(ar)); });
    EXPECT_TRUE(pr.get_future().get()->try_get<int64_t>() == 1);

    std::promise<std::shared_ptr<AsyncResult>> pc;
    redis().zcard("test:zset:rem", [&](std::shared_ptr<AsyncResult> ar) { pc.set_value(std::move(ar)); });
    EXPECT_TRUE(pc.get_future().get()->try_get<int64_t>() == 2);
}

TEST_F(RedisxTest, Zrangebyscore) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:zset:byscore", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().zadd("test:zset:byscore", {{1.0, "a"}, {2.0, "b"}, {3.0, "c"}, {4.0, "d"}},
        [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p2;
    redis().zrangebyscore("test:zset:byscore", "2", "3", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    auto v = p2.get_future().get()->try_get<std::vector<std::string>>();
    ASSERT_TRUE(v);
    ASSERT_EQ(v->size(), 2);
    EXPECT_EQ((*v)[0], "b");
    EXPECT_EQ((*v)[1], "c");
}

TEST_F(RedisxTest, Zincrby) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:zset:zincrby", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().zadd("test:zset:zincrby", 10.0, "member", [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p2;
    redis().zincrby("test:zset:zincrby", 5.5, "member", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    auto ar2 = p2.get_future().get();
    auto v = ar2->try_get<std::string_view>();
    ASSERT_TRUE(v);
    EXPECT_NEAR(std::stod(std::string{*v}), 15.5, 0.001);
}

// ============================================================
// 22. List 扩展: LINDEX / LSET / LREM / LTRIM / LINSERT
// ============================================================

TEST_F(RedisxTest, Lindex) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:list:lindex", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p1, p2, p3;
    redis().rpush("test:list:lindex", "a", [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();
    redis().rpush("test:list:lindex", "b", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    p2.get_future().get();
    redis().rpush("test:list:lindex", "c", [&](std::shared_ptr<AsyncResult> ar) { p3.set_value(std::move(ar)); });
    p3.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> pi;
    redis().lindex("test:list:lindex", 1, [&](std::shared_ptr<AsyncResult> ar) { pi.set_value(std::move(ar)); });
    EXPECT_TRUE(pi.get_future().get()->try_get<std::string>() == "b");

    // Negative index
    std::promise<std::shared_ptr<AsyncResult>> pi2;
    redis().lindex("test:list:lindex", -1, [&](std::shared_ptr<AsyncResult> ar) { pi2.set_value(std::move(ar)); });
    EXPECT_TRUE(pi2.get_future().get()->try_get<std::string>() == "c");

    // Out of range
    std::promise<std::shared_ptr<AsyncResult>> pi3;
    redis().lindex("test:list:lindex", 99, [&](std::shared_ptr<AsyncResult> ar) { pi3.set_value(std::move(ar)); });
    EXPECT_TRUE(pi3.get_future().get()->is_nil());
}

TEST_F(RedisxTest, Lset) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:list:lset", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p1, p2;
    redis().rpush("test:list:lset", "old", [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();
    redis().rpush("test:list:lset", "keep", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    p2.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> ps;
    redis().lset("test:list:lset", 0, "new", [&](std::shared_ptr<AsyncResult> ar) { ps.set_value(std::move(ar)); });
    EXPECT_TRUE(ps.get_future().get()->try_get<std::string>() == "OK");

    std::promise<std::shared_ptr<AsyncResult>> pg;
    redis().lindex("test:list:lset", 0, [&](std::shared_ptr<AsyncResult> ar) { pg.set_value(std::move(ar)); });
    EXPECT_TRUE(pg.get_future().get()->try_get<std::string>() == "new");
}

TEST_F(RedisxTest, Lrem) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:list:lrem", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    for (auto v : {"a", "b", "a", "c", "a"}) {
        std::promise<std::shared_ptr<AsyncResult>> p;
        redis().rpush("test:list:lrem", v, [&](std::shared_ptr<AsyncResult> ar) { p.set_value(std::move(ar)); });
        p.get_future().get();
    }

    // Remove 2 occurrences of "a" from head
    std::promise<std::shared_ptr<AsyncResult>> pr;
    redis().lrem("test:list:lrem", 2, "a", [&](std::shared_ptr<AsyncResult> ar) { pr.set_value(std::move(ar)); });
    EXPECT_TRUE(pr.get_future().get()->try_get<int64_t>() == 2);

    std::promise<std::shared_ptr<AsyncResult>> pl;
    redis().llen("test:list:lrem", [&](std::shared_ptr<AsyncResult> ar) { pl.set_value(std::move(ar)); });
    EXPECT_TRUE(pl.get_future().get()->try_get<int64_t>() == 3); // b, c, a
}

TEST_F(RedisxTest, Ltrim) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:list:ltrim", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    for (auto v : {"a", "b", "c", "d", "e"}) {
        std::promise<std::shared_ptr<AsyncResult>> p;
        redis().rpush("test:list:ltrim", v, [&](std::shared_ptr<AsyncResult> ar) { p.set_value(std::move(ar)); });
        p.get_future().get();
    }

    // Keep only elements [1, 3] => b, c, d
    std::promise<std::shared_ptr<AsyncResult>> pt;
    redis().ltrim("test:list:ltrim", 1, 3, [&](std::shared_ptr<AsyncResult> ar) { pt.set_value(std::move(ar)); });
    EXPECT_TRUE(pt.get_future().get()->try_get<std::string>() == "OK");

    std::promise<std::shared_ptr<AsyncResult>> pr;
    redis().lrange("test:list:ltrim", 0, -1, [&](std::shared_ptr<AsyncResult> ar) { pr.set_value(std::move(ar)); });
    auto v = pr.get_future().get()->try_get<std::vector<std::string>>();
    ASSERT_TRUE(v);
    ASSERT_EQ(v->size(), 3);
    EXPECT_EQ((*v)[0], "b");
    EXPECT_EQ((*v)[1], "c");
    EXPECT_EQ((*v)[2], "d");
}

TEST_F(RedisxTest, Linsert) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:list:linsert", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p1, p2;
    redis().rpush("test:list:linsert", "a", [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();
    redis().rpush("test:list:linsert", "c", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    p2.get_future().get();

    // Insert "b" BEFORE "c"
    std::promise<std::shared_ptr<AsyncResult>> pi;
    redis().linsert("test:list:linsert", "BEFORE", "c", "b", [&](std::shared_ptr<AsyncResult> ar) { pi.set_value(std::move(ar)); });
    EXPECT_TRUE(pi.get_future().get()->try_get<int64_t>() == 3);

    std::promise<std::shared_ptr<AsyncResult>> pr;
    redis().lrange("test:list:linsert", 0, -1, [&](std::shared_ptr<AsyncResult> ar) { pr.set_value(std::move(ar)); });
    auto v = pr.get_future().get()->try_get<std::vector<std::string>>();
    ASSERT_TRUE(v);
    ASSERT_EQ(v->size(), 3);
    EXPECT_EQ((*v)[0], "a");
    EXPECT_EQ((*v)[1], "b");
    EXPECT_EQ((*v)[2], "c");
}

// ============================================================
// 22b. Stream: XREAD (3-level nested response)
// ============================================================

TEST_F(RedisxTest, XreadMultiStream) {
    // Clean up
    std::promise<std::shared_ptr<AsyncResult>> pd1, pd2;
    redis().del("test:stream:xread_a", [&](std::shared_ptr<AsyncResult> ar) { pd1.set_value(std::move(ar)); });
    redis().del("test:stream:xread_b", [&](std::shared_ptr<AsyncResult> ar) { pd2.set_value(std::move(ar)); });
    pd1.get_future().get();
    pd2.get_future().get();

    // Add entries to two streams (sequential to guarantee order)
    std::promise<std::shared_ptr<AsyncResult>> pa1;
    redis().xadd("test:stream:xread_a", "*", {"name", "alice", "age", "30"},
        [&](std::shared_ptr<AsyncResult> ar) { pa1.set_value(std::move(ar)); });
    pa1.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> pa2;
    redis().xadd("test:stream:xread_a", "*", {"name", "bob", "age", "25"},
        [&](std::shared_ptr<AsyncResult> ar) { pa2.set_value(std::move(ar)); });
    pa2.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> pa3;
    redis().xadd("test:stream:xread_b", "*", {"city", "tokyo", "country", "jp"},
        [&](std::shared_ptr<AsyncResult> ar) { pa3.set_value(std::move(ar)); });
    pa3.get_future().get();

    // XREAD from both streams from the beginning
    std::promise<std::shared_ptr<AsyncResult>> pr;
    redis().xread({"test:stream:xread_a", "test:stream:xread_b"},
                  {"0-0", "0-0"}, 10, 0,
        [&](std::shared_ptr<AsyncResult> ar) { pr.set_value(std::move(ar)); });
    auto ar = pr.get_future().get();
    ASSERT_TRUE(ar->ok());

    auto result = ar->try_get<XReadResult>();
    ASSERT_TRUE(result);
    ASSERT_EQ(result->size(), 2);

    // Stream A: 2 entries with 2 field-value pairs each
    EXPECT_EQ((*result)[0].name, "test:stream:xread_a");
    ASSERT_EQ((*result)[0].entries.size(), 2);
    EXPECT_FALSE((*result)[0].entries[0].id.empty());
    ASSERT_EQ((*result)[0].entries[0].fields.size(), 2);
    EXPECT_EQ((*result)[0].entries[0].fields[0].first, "name");
    EXPECT_EQ((*result)[0].entries[0].fields[0].second, "alice");
    EXPECT_EQ((*result)[0].entries[0].fields[1].first, "age");
    EXPECT_EQ((*result)[0].entries[0].fields[1].second, "30");
    EXPECT_EQ((*result)[0].entries[1].fields[0].second, "bob");

    // Stream B: 1 entry
    EXPECT_EQ((*result)[1].name, "test:stream:xread_b");
    ASSERT_EQ((*result)[1].entries.size(), 1);
    ASSERT_EQ((*result)[1].entries[0].fields.size(), 2);
    EXPECT_EQ((*result)[1].entries[0].fields[0].first, "city");
    EXPECT_EQ((*result)[1].entries[0].fields[0].second, "tokyo");

    // Cleanup
    std::promise<std::shared_ptr<AsyncResult>> pc1, pc2;
    redis().del("test:stream:xread_a", [&](std::shared_ptr<AsyncResult> ar) { pc1.set_value(std::move(ar)); });
    redis().del("test:stream:xread_b", [&](std::shared_ptr<AsyncResult> ar) { pc2.set_value(std::move(ar)); });
    pc1.get_future().get();
    pc2.get_future().get();
}

// ============================================================
// 23. Stream 扩展: XGROUP / XREADGROUP / XACK
// ============================================================

TEST_F(RedisxTest, XgroupAndXreadgroup) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:stream:grp", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    // Create stream with entries
    std::promise<std::shared_ptr<AsyncResult>> p1, p2;
    redis().xadd("test:stream:grp", "*", {"k", "v1"}, [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();
    redis().xadd("test:stream:grp", "*", {"k", "v2"}, [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    p2.get_future().get();

    // Create consumer group from beginning
    std::promise<std::shared_ptr<AsyncResult>> pg;
    redis().xgroup_create("test:stream:grp", "mygroup", "0", false, [&](std::shared_ptr<AsyncResult> ar) { pg.set_value(std::move(ar)); });
    auto gr = pg.get_future().get();
    EXPECT_TRUE(gr->try_get<std::string_view>() == "OK");

    // Read pending messages for consumer "worker1"
    std::promise<std::shared_ptr<AsyncResult>> pr;
    redis().xreadgroup("mygroup", "worker1", {"test:stream:grp"}, {">"}, 10, 0, false,
        [&](std::shared_ptr<AsyncResult> ar) { pr.set_value(std::move(ar)); });
    auto read_ar = pr.get_future().get();
    auto xread = read_ar->try_get<XReadResult>();
    ASSERT_TRUE(xread);
    ASSERT_EQ(xread->size(), 1);
    EXPECT_EQ((*xread)[0].name, "test:stream:grp");
    EXPECT_EQ((*xread)[0].entries.size(), 2);

    // ACK the messages
    std::vector<std::string> ids;
    for (auto& entry : (*xread)[0].entries) ids.push_back(entry.id);

    std::promise<std::shared_ptr<AsyncResult>> pa;
    redis().xack("test:stream:grp", "mygroup", ids, [&](std::shared_ptr<AsyncResult> ar) { pa.set_value(std::move(ar)); });
    EXPECT_TRUE(pa.get_future().get()->try_get<int64_t>() == 2);
}

TEST_F(RedisxTest, XgroupCreateMkstream) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:stream:mkstream", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    // Create group with MKSTREAM on non-existing stream
    std::promise<std::shared_ptr<AsyncResult>> pg;
    redis().xgroup_create("test:stream:mkstream", "grp", "$", true, [&](std::shared_ptr<AsyncResult> ar) { pg.set_value(std::move(ar)); });
    EXPECT_TRUE(pg.get_future().get()->try_get<std::string>() == "OK");

    // Stream should now exist
    std::promise<std::shared_ptr<AsyncResult>> pt;
    redis().type("test:stream:mkstream", [&](std::shared_ptr<AsyncResult> ar) { pt.set_value(std::move(ar)); });
    EXPECT_TRUE(pt.get_future().get()->try_get<std::string>() == "stream");
}

// ============================================================
// 24. RENAME / UNLINK / SETNX / GETDEL
// ============================================================

TEST_F(RedisxTest, Rename) {
    std::promise<std::shared_ptr<AsyncResult>> ps;
    redis().set("test:key:rename_src", "value", [&](std::shared_ptr<AsyncResult> ar) { ps.set_value(std::move(ar)); });
    ps.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> pr;
    redis().rename("test:key:rename_src", "test:key:rename_dst", [&](std::shared_ptr<AsyncResult> ar) { pr.set_value(std::move(ar)); });
    EXPECT_TRUE(pr.get_future().get()->try_get<std::string>() == "OK");

    std::promise<std::shared_ptr<AsyncResult>> pg;
    redis().get("test:key:rename_dst", [&](std::shared_ptr<AsyncResult> ar) { pg.set_value(std::move(ar)); });
    EXPECT_TRUE(pg.get_future().get()->try_get<std::string>() == "value");

    // Old key should not exist
    std::promise<std::shared_ptr<AsyncResult>> pe;
    redis().exists("test:key:rename_src", [&](std::shared_ptr<AsyncResult> ar) { pe.set_value(std::move(ar)); });
    EXPECT_TRUE(pe.get_future().get()->try_get<int64_t>() == 0);
}

TEST_F(RedisxTest, Unlink) {
    std::promise<std::shared_ptr<AsyncResult>> ps;
    redis().set("test:key:unlink", "val", [&](std::shared_ptr<AsyncResult> ar) { ps.set_value(std::move(ar)); });
    ps.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> pu;
    redis().unlink("test:key:unlink", [&](std::shared_ptr<AsyncResult> ar) { pu.set_value(std::move(ar)); });
    EXPECT_TRUE(pu.get_future().get()->try_get<int64_t>() == 1);

    std::promise<std::shared_ptr<AsyncResult>> pe;
    redis().exists("test:key:unlink", [&](std::shared_ptr<AsyncResult> ar) { pe.set_value(std::move(ar)); });
    EXPECT_TRUE(pe.get_future().get()->try_get<int64_t>() == 0);
}

TEST_F(RedisxTest, Setnx) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:str:setnx", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    // First SETNX succeeds
    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().setnx("test:str:setnx", "first", [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    EXPECT_TRUE(p1.get_future().get()->try_get<int64_t>() == 1);

    // Second SETNX fails
    std::promise<std::shared_ptr<AsyncResult>> p2;
    redis().setnx("test:str:setnx", "second", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    EXPECT_TRUE(p2.get_future().get()->try_get<int64_t>() == 0);

    // Verify value
    std::promise<std::shared_ptr<AsyncResult>> pg;
    redis().get("test:str:setnx", [&](std::shared_ptr<AsyncResult> ar) { pg.set_value(std::move(ar)); });
    EXPECT_TRUE(pg.get_future().get()->try_get<std::string>() == "first");
}

TEST_F(RedisxTest, Getdel) {
    std::promise<std::shared_ptr<AsyncResult>> ps;
    redis().set("test:str:getdel", "gone", [&](std::shared_ptr<AsyncResult> ar) { ps.set_value(std::move(ar)); });
    ps.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> pg;
    redis().getdel("test:str:getdel", [&](std::shared_ptr<AsyncResult> ar) { pg.set_value(std::move(ar)); });
    EXPECT_TRUE(pg.get_future().get()->try_get<std::string>() == "gone");

    // Key should be deleted
    std::promise<std::shared_ptr<AsyncResult>> pe;
    redis().exists("test:str:getdel", [&](std::shared_ptr<AsyncResult> ar) { pe.set_value(std::move(ar)); });
    EXPECT_TRUE(pe.get_future().get()->try_get<int64_t>() == 0);
}

// ============================================================
// 25. ZPOPMIN / ZPOPMAX / ZCOUNT / ZREMRANGEBYSCORE
// ============================================================

TEST_F(RedisxTest, ZpopmaxZpopmin) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:zset:pop", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().zadd("test:zset:pop", {{1.0, "low"}, {5.0, "mid"}, {10.0, "high"}},
        [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();

    // ZPOPMIN returns lowest score member
    std::promise<std::shared_ptr<AsyncResult>> pmin;
    redis().zpopmin("test:zset:pop", 1, [&](std::shared_ptr<AsyncResult> ar) { pmin.set_value(std::move(ar)); });
    auto vmin = pmin.get_future().get()->try_get<std::vector<ScoredMember>>();
    ASSERT_TRUE(vmin);
    ASSERT_EQ(vmin->size(), 1);
    EXPECT_EQ((*vmin)[0].member, "low");
    EXPECT_NEAR((*vmin)[0].score, 1.0, 0.001);

    // ZPOPMAX returns highest score member
    std::promise<std::shared_ptr<AsyncResult>> pmax;
    redis().zpopmax("test:zset:pop", 1, [&](std::shared_ptr<AsyncResult> ar) { pmax.set_value(std::move(ar)); });
    auto vmax = pmax.get_future().get()->try_get<std::vector<ScoredMember>>();
    ASSERT_TRUE(vmax);
    ASSERT_EQ(vmax->size(), 1);
    EXPECT_EQ((*vmax)[0].member, "high");
    EXPECT_NEAR((*vmax)[0].score, 10.0, 0.001);

    // Only "mid" should remain
    std::promise<std::shared_ptr<AsyncResult>> pc;
    redis().zcard("test:zset:pop", [&](std::shared_ptr<AsyncResult> ar) { pc.set_value(std::move(ar)); });
    EXPECT_TRUE(pc.get_future().get()->try_get<int64_t>() == 1);
}

TEST_F(RedisxTest, Zcount) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:zset:count", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().zadd("test:zset:count", {{1.0, "a"}, {2.0, "b"}, {3.0, "c"}, {4.0, "d"}, {5.0, "e"}},
        [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p2;
    redis().zcount("test:zset:count", "2", "4", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    EXPECT_TRUE(p2.get_future().get()->try_get<int64_t>() == 3); // b, c, d

    // With -inf / +inf
    std::promise<std::shared_ptr<AsyncResult>> p3;
    redis().zcount("test:zset:count", "-inf", "+inf", [&](std::shared_ptr<AsyncResult> ar) { p3.set_value(std::move(ar)); });
    EXPECT_TRUE(p3.get_future().get()->try_get<int64_t>() == 5);
}

TEST_F(RedisxTest, Zremrangebyscore) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:zset:remrange", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().zadd("test:zset:remrange", {{1.0, "a"}, {2.0, "b"}, {3.0, "c"}, {4.0, "d"}},
        [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();

    // Remove members with score 2..3
    std::promise<std::shared_ptr<AsyncResult>> pr;
    redis().zremrangebyscore("test:zset:remrange", "2", "3", [&](std::shared_ptr<AsyncResult> ar) { pr.set_value(std::move(ar)); });
    EXPECT_TRUE(pr.get_future().get()->try_get<int64_t>() == 2);

    std::promise<std::shared_ptr<AsyncResult>> pc;
    redis().zcard("test:zset:remrange", [&](std::shared_ptr<AsyncResult> ar) { pc.set_value(std::move(ar)); });
    EXPECT_TRUE(pc.get_future().get()->try_get<int64_t>() == 2); // a, d remain
}

// ============================================================
// 26. HSCAN / SSCAN / ZSCAN
// ============================================================

TEST_F(RedisxTest, Hscan) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:hash:hscan", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    for (int i = 0; i < 10; ++i) {
        std::promise<std::shared_ptr<AsyncResult>> p;
        redis().hset("test:hash:hscan", fmt::format("field{}", i), fmt::format("val{}", i),
            [&](std::shared_ptr<AsyncResult> ar) { p.set_value(std::move(ar)); });
        p.get_future().get();
    }

    std::promise<std::shared_ptr<AsyncResult>> ps;
    redis().hscan("test:hash:hscan", 0, "*", 100, [&](std::shared_ptr<AsyncResult> ar) { ps.set_value(std::move(ar)); });
    auto v = ps.get_future().get()->try_get<HScanResult>();
    ASSERT_TRUE(v);
    EXPECT_EQ(v->entries.size(), 10);
}

TEST_F(RedisxTest, Sscan) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:set:sscan", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    for (int i = 0; i < 10; ++i) {
        std::promise<std::shared_ptr<AsyncResult>> p;
        redis().sadd("test:set:sscan", fmt::format("m{}", i),
            [&](std::shared_ptr<AsyncResult> ar) { p.set_value(std::move(ar)); });
        p.get_future().get();
    }

    std::promise<std::shared_ptr<AsyncResult>> ps;
    redis().sscan("test:set:sscan", 0, "*", 100, [&](std::shared_ptr<AsyncResult> ar) { ps.set_value(std::move(ar)); });
    auto v = ps.get_future().get()->try_get<ScanResult>();
    ASSERT_TRUE(v);
    EXPECT_EQ(v->keys.size(), 10);
}

TEST_F(RedisxTest, Zscan) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:zset:zscan", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    for (int i = 0; i < 10; ++i) {
        std::promise<std::shared_ptr<AsyncResult>> p;
        redis().zadd("test:zset:zscan", static_cast<double>(i), fmt::format("m{}", i),
            [&](std::shared_ptr<AsyncResult> ar) { p.set_value(std::move(ar)); });
        p.get_future().get();
    }

    std::promise<std::shared_ptr<AsyncResult>> ps;
    redis().zscan("test:zset:zscan", 0, "*", 100, [&](std::shared_ptr<AsyncResult> ar) { ps.set_value(std::move(ar)); });
    auto v = ps.get_future().get()->try_get<ZScanResult>();
    ASSERT_TRUE(v);
    EXPECT_EQ(v->entries.size(), 10);
}

// ============================================================
// 27. DEL multiple keys / EXISTS multiple keys
// ============================================================

TEST_F(RedisxTest, DelMultiple) {
    std::promise<std::shared_ptr<AsyncResult>> p1, p2, p3;
    redis().set("test:multi:del1", "v", [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();
    redis().set("test:multi:del2", "v", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    p2.get_future().get();
    redis().set("test:multi:del3", "v", [&](std::shared_ptr<AsyncResult> ar) { p3.set_value(std::move(ar)); });
    p3.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del({"test:multi:del1", "test:multi:del2", "test:multi:del3"},
        [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    EXPECT_TRUE(pd.get_future().get()->try_get<int64_t>() == 3);
}

TEST_F(RedisxTest, ExistsMultiple) {
    std::promise<std::shared_ptr<AsyncResult>> p1, p2;
    redis().set("test:multi:ex1", "v", [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    p1.get_future().get();
    redis().set("test:multi:ex2", "v", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    p2.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> pe;
    redis().exists({"test:multi:ex1", "test:multi:ex2", "test:multi:ex_none"},
        [&](std::shared_ptr<AsyncResult> ar) { pe.set_value(std::move(ar)); });
    EXPECT_TRUE(pe.get_future().get()->try_get<int64_t>() == 2);
}

// ============================================================
// 28. PSETEX / GETSET
// ============================================================

TEST_F(RedisxTest, Psetex) {
    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().psetex("test:str:psetex", 60000, "pval", [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    EXPECT_TRUE(p1.get_future().get()->try_get<std::string>() == "OK");

    std::promise<std::shared_ptr<AsyncResult>> p2;
    redis().pttl("test:str:psetex", [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    auto ttl = p2.get_future().get()->try_get<int64_t>();
    ASSERT_TRUE(ttl);
    EXPECT_GT(*ttl, 0);
    EXPECT_LE(*ttl, 60000);
}

TEST_F(RedisxTest, Getset) {
    std::promise<std::shared_ptr<AsyncResult>> ps;
    redis().set("test:str:getset", "old", [&](std::shared_ptr<AsyncResult> ar) { ps.set_value(std::move(ar)); });
    ps.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> pg;
    redis().getset("test:str:getset", "new", [&](std::shared_ptr<AsyncResult> ar) { pg.set_value(std::move(ar)); });
    EXPECT_TRUE(pg.get_future().get()->try_get<std::string>() == "old");

    // Verify new value
    std::promise<std::shared_ptr<AsyncResult>> pv;
    redis().get("test:str:getset", [&](std::shared_ptr<AsyncResult> ar) { pv.set_value(std::move(ar)); });
    EXPECT_TRUE(pv.get_future().get()->try_get<std::string>() == "new");
}

// ============================================================
// 29. LPUSH / RPUSH multiple values
// ============================================================

TEST_F(RedisxTest, LpushMultiple) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:list:lpmulti", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().lpush("test:list:lpmulti", {"a", "b", "c"}, [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    EXPECT_TRUE(p1.get_future().get()->try_get<int64_t>() == 3);

    // LPUSH pushes in reverse order: list is [c, b, a]
    std::promise<std::shared_ptr<AsyncResult>> pr;
    redis().lrange("test:list:lpmulti", 0, -1, [&](std::shared_ptr<AsyncResult> ar) { pr.set_value(std::move(ar)); });
    auto v = pr.get_future().get()->try_get<std::vector<std::string>>();
    ASSERT_TRUE(v);
    ASSERT_EQ(v->size(), 3);
    EXPECT_EQ((*v)[0], "c");
    EXPECT_EQ((*v)[1], "b");
    EXPECT_EQ((*v)[2], "a");
}

TEST_F(RedisxTest, RpushMultiple) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:list:rpmulti", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().rpush("test:list:rpmulti", {"a", "b", "c"}, [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    EXPECT_TRUE(p1.get_future().get()->try_get<int64_t>() == 3);

    std::promise<std::shared_ptr<AsyncResult>> pr;
    redis().lrange("test:list:rpmulti", 0, -1, [&](std::shared_ptr<AsyncResult> ar) { pr.set_value(std::move(ar)); });
    auto v = pr.get_future().get()->try_get<std::vector<std::string>>();
    ASSERT_TRUE(v);
    ASSERT_EQ(v->size(), 3);
    EXPECT_EQ((*v)[0], "a");
    EXPECT_EQ((*v)[1], "b");
    EXPECT_EQ((*v)[2], "c");
}

// ============================================================
// 30. SADD multiple / SREM multiple
// ============================================================

TEST_F(RedisxTest, SaddMultiple) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:set:multi_add", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().sadd("test:set:multi_add", std::vector<std::string>{"x", "y", "z"}, [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    EXPECT_TRUE(p1.get_future().get()->try_get<int64_t>() == 3);

    // Adding duplicates returns 0
    std::promise<std::shared_ptr<AsyncResult>> p2;
    redis().sadd("test:set:multi_add", std::vector<std::string>{"x", "y"}, [&](std::shared_ptr<AsyncResult> ar) { p2.set_value(std::move(ar)); });
    EXPECT_TRUE(p2.get_future().get()->try_get<int64_t>() == 0);
}

TEST_F(RedisxTest, SremMultiple) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:set:multi_rem", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> pa;
    redis().sadd("test:set:multi_rem", std::vector<std::string>{"a", "b", "c", "d"}, [&](std::shared_ptr<AsyncResult> ar) { pa.set_value(std::move(ar)); });
    pa.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> pr;
    redis().srem("test:set:multi_rem", {"b", "d", "nonexist"}, [&](std::shared_ptr<AsyncResult> ar) { pr.set_value(std::move(ar)); });
    EXPECT_TRUE(pr.get_future().get()->try_get<int64_t>() == 2);

    std::promise<std::shared_ptr<AsyncResult>> pc;
    redis().scard("test:set:multi_rem", [&](std::shared_ptr<AsyncResult> ar) { pc.set_value(std::move(ar)); });
    EXPECT_TRUE(pc.get_future().get()->try_get<int64_t>() == 2); // a, c
}

// ============================================================
// 31. HSET multiple fields / HDEL multiple fields
// ============================================================

TEST_F(RedisxTest, HsetMultipleFields) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:hash:multi", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> p1;
    redis().hset("test:hash:multi", {{"f1", "v1"}, {"f2", "v2"}, {"f3", "v3"}},
        [&](std::shared_ptr<AsyncResult> ar) { p1.set_value(std::move(ar)); });
    EXPECT_TRUE(p1.get_future().get()->try_get<int64_t>() == 3);

    std::promise<std::shared_ptr<AsyncResult>> pg;
    redis().hgetall("test:hash:multi", [&](std::shared_ptr<AsyncResult> ar) { pg.set_value(std::move(ar)); });
    auto v = pg.get_future().get()->try_get<std::vector<std::pair<std::string, std::string>>>();
    ASSERT_TRUE(v);
    EXPECT_EQ(v->size(), 3);
}

TEST_F(RedisxTest, HdelMultipleFields) {
    std::promise<std::shared_ptr<AsyncResult>> pd;
    redis().del("test:hash:mdel", [&](std::shared_ptr<AsyncResult> ar) { pd.set_value(std::move(ar)); });
    pd.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> ps;
    redis().hset("test:hash:mdel", {{"a", "1"}, {"b", "2"}, {"c", "3"}},
        [&](std::shared_ptr<AsyncResult> ar) { ps.set_value(std::move(ar)); });
    ps.get_future().get();

    std::promise<std::shared_ptr<AsyncResult>> ph;
    redis().hdel("test:hash:mdel", {"a", "c", "nonexist"},
        [&](std::shared_ptr<AsyncResult> ar) { ph.set_value(std::move(ar)); });
    EXPECT_TRUE(ph.get_future().get()->try_get<int64_t>() == 2);

    std::promise<std::shared_ptr<AsyncResult>> pl;
    redis().hlen("test:hash:mdel", [&](std::shared_ptr<AsyncResult> ar) { pl.set_value(std::move(ar)); });
    EXPECT_TRUE(pl.get_future().get()->try_get<int64_t>() == 1);
}

// ============================================================
// 32. PING
// ============================================================

TEST_F(RedisxTest, Ping) {
    std::promise<std::shared_ptr<AsyncResult>> p;
    redis().ping([&](std::shared_ptr<AsyncResult> ar) { p.set_value(std::move(ar)); });
    EXPECT_TRUE(p.get_future().get()->try_get<std::string>() == "PONG");
}

// ============================================================
// 33. Generic command() interface
// ============================================================

TEST_F(RedisxTest, GenericCommand) {
    std::promise<std::shared_ptr<AsyncResult>> ps;
    redis().command("SET", {"test:generic:k", "gv"}, [&](std::shared_ptr<AsyncResult> ar) { ps.set_value(std::move(ar)); });
    EXPECT_TRUE(ps.get_future().get()->try_get<std::string>() == "OK");

    std::promise<std::shared_ptr<AsyncResult>> pg;
    redis().command("GET", {"test:generic:k"}, [&](std::shared_ptr<AsyncResult> ar) { pg.set_value(std::move(ar)); });
    EXPECT_TRUE(pg.get_future().get()->try_get<std::string>() == "gv");
}

TEST_F(RedisxTest, GenericCommandWithTimeout) {
    std::promise<std::shared_ptr<AsyncResult>> p;
    redis().command("PING", {}, [&](std::shared_ptr<AsyncResult> ar) { p.set_value(std::move(ar)); }, 5000);
    EXPECT_TRUE(p.get_future().get()->try_get<std::string>() == "PONG");
}

// ============================================================
// 34. Error handling: client error path
// ============================================================

TEST_F(RedisxTest, AsyncResultErrorPath) {
    // Execute a command that produces a server error
    std::promise<std::shared_ptr<AsyncResult>> ps;
    redis().set("test:err:str", "not_a_list", [&](std::shared_ptr<AsyncResult> ar) { ps.set_value(std::move(ar)); });
    ps.get_future().get();

    // LPUSH on a string key => WRONGTYPE error
    std::promise<std::shared_ptr<AsyncResult>> p;
    redis().lpush("test:err:str", "oops", [&](std::shared_ptr<AsyncResult> ar) { p.set_value(std::move(ar)); });
    auto ar = p.get_future().get();
    EXPECT_TRUE(ar->is_server_error());
    EXPECT_FALSE(ar->ok());
    EXPECT_FALSE(ar->has_error()); // not a client error
    auto msg = ar->error_message();
    EXPECT_FALSE(msg.empty());
}

// ============================================================
// 35. Concurrent Pipeline execution
// ============================================================

TEST_F(RedisxTest, ConcurrentPipelines) {
    const int N = 10;
    std::atomic<int> completed{0};
    std::promise<void> all_done;
    auto all_future = all_done.get_future();

    for (int i = 0; i < N; ++i) {
        auto pipe = std::make_unique<Redis::Pipeline>();
        pipe->set(fmt::format("test:conc_pipe:k{}", i), fmt::format("v{}", i));
        pipe->get(fmt::format("test:conc_pipe:k{}", i));

        redis().pipeline(std::move(pipe),
            [i, &completed, &all_done, N](std::shared_ptr<Redis::PipelineResult> r) {
                EXPECT_TRUE(r->ok());
                EXPECT_EQ(r->size(), 2);
                EXPECT_TRUE((*r)[0] == "OK");
                EXPECT_TRUE((*r)[1] == fmt::format("v{}", i));
                if (completed.fetch_add(1) == N - 1) {
                    all_done.set_value();
                }
            });
    }
    all_future.wait();
    EXPECT_EQ(completed.load(), N);
}
