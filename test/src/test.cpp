#include <chrono>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <string_view>
#include <thread>

#include "redisx.hpp"

int main() {
    redisx::RedisConfig cfg;
    cfg.url = "redis://127.0.0.1:7000";
    cfg.pool_size = 1;
    cfg.mode = REDIS_MODE_CLUSTER;
    cfg.max_retries = 0;
    cfg.max_retry_wait_ms = 10;
    auto redis = std::make_unique<redisx::Redis>(cfg);

    std::system("iptables -A OUTPUT -p tcp -m multiport --dports 7000,7001,7002 -j REJECT");
    redis->set("a23", "hello", [](std::shared_ptr<redisx::AsyncResult> ar) {
        std::cout << "1:" << ar->error_message() << std::endl;
    });
    std::this_thread::sleep_for(std::chrono::seconds(4));
    std::system("iptables -D OUTPUT -p tcp -m multiport --dports 7000,7001,7002 -j REJECT");
    redis->set("a23", "hello", [](std::shared_ptr<redisx::AsyncResult> ar) {
        auto x = ar->try_get<std::string_view>();
        std::cout << "2:" << *x << std::endl;
    });
    std::this_thread::sleep_for(std::chrono::seconds(2));
}
