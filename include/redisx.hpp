#ifndef REDISX_HPP
#define REDISX_HPP

#include <array>
#include <charconv>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <variant>
#include <vector>

#include "redisx.h"

namespace redisx {

// ============================================================
// RedisValue: variant-based, type-safe Redis response (borrowed)
// ============================================================
// RedisValue borrows string data from the underlying RedisxResult.
// It is valid only within the callback scope where AsyncResult is alive.
// If you need to persist data beyond the callback, copy via std::string(sv).

/// Strong types for variant disambiguation.
struct Nil {};
struct Error { std::string_view msg; };

/// Recursive array type.
struct RedisValue;
using RedisArray = std::vector<RedisValue>;

struct RedisValue {
    using Variant = std::variant<
        Nil,                // index 0
        std::string_view,   // index 1 — bulk string / status (borrowed)
        int64_t,            // index 2
        double,             // index 3
        bool,               // index 4
        RedisArray,         // index 5
        Error               // index 6
    >;

    Variant v;

    // --- Implicit constructors from each type ---
    RedisValue() : v(Nil{}) {}
    RedisValue(Nil) : v(Nil{}) {}
    RedisValue(std::string_view s) : v(s) {}
    RedisValue(int64_t i) : v(i) {}
    RedisValue(double d) : v(d) {}
    RedisValue(bool b) : v(b) {}
    RedisValue(RedisArray a) : v(std::move(a)) {}
    RedisValue(Error e) : v(e) {}

    // --- Type predicates ---
    bool is_nil()    const { return std::holds_alternative<Nil>(v); }
    bool is_string() const { return std::holds_alternative<std::string_view>(v); }
    bool is_int()    const { return std::holds_alternative<int64_t>(v); }
    bool is_double() const { return std::holds_alternative<double>(v); }
    bool is_bool()   const { return std::holds_alternative<bool>(v); }
    bool is_array()  const { return std::holds_alternative<RedisArray>(v); }
    bool is_error()  const { return std::holds_alternative<Error>(v); }

    // --- Safe accessors (return pointer, nullptr if wrong type) ---
    const std::string_view* string_ptr() const { return std::get_if<std::string_view>(&v); }
    const int64_t*          int_ptr()    const { return std::get_if<int64_t>(&v); }
    const double*           double_ptr() const { return std::get_if<double>(&v); }
    const bool*             bool_ptr()   const { return std::get_if<bool>(&v); }
    const RedisArray*       array_ptr()  const { return std::get_if<RedisArray>(&v); }
    const Error*            error_ptr()  const { return std::get_if<Error>(&v); }

    // --- Throwing accessors ---
    std::string_view   as_string_view() const { return std::get<std::string_view>(v); }
    int64_t            as_int()    const { return std::get<int64_t>(v); }
    double             as_double() const { return std::get<double>(v); }
    bool               as_bool()   const { return std::get<bool>(v); }
    const RedisArray&  as_array()  const { return std::get<RedisArray>(v); }
    Error              as_error()  const { return std::get<Error>(v); }

    // --- Move accessor for array (only arrays are owned) ---
    RedisArray take_array() && { return std::get<RedisArray>(std::move(v)); }

    // --- Visitor dispatch ---
    template <typename Visitor>
    decltype(auto) visit(Visitor&& vis) const {
        return std::visit(std::forward<Visitor>(vis), v);
    }

    /// Human-readable string representation for logging/debugging.
    std::string to_string() const {
        return visit([](auto&& arg) -> std::string {
            using T = std::decay_t<decltype(arg)>;
            if constexpr (std::is_same_v<T, Nil>)
                return "(nil)";
            else if constexpr (std::is_same_v<T, std::string_view>)
                return std::string(arg);
            else if constexpr (std::is_same_v<T, int64_t>)
                return std::to_string(arg);
            else if constexpr (std::is_same_v<T, double>)
                return std::to_string(arg);
            else if constexpr (std::is_same_v<T, bool>)
                return arg ? "true" : "false";
            else if constexpr (std::is_same_v<T, RedisArray>)
                return "(array:" + std::to_string(arg.size()) + ")";
            else if constexpr (std::is_same_v<T, Error>)
                return "ERR: " + std::string(arg.msg);
            else
                return "(unknown)";
        });
    }

    // --- Equality ---
    bool operator==(const char* s) const { return is_string() && as_string_view() == s; }
    bool operator==(std::string_view s) const { return is_string() && as_string_view() == s; }
    bool operator==(int64_t i) const { return is_int() && as_int() == i; }
    bool operator==(double d) const { return is_double() && as_double() == d; }
    bool operator==(bool b) const { return is_bool() && as_bool() == b; }
};

// ============================================================
// Expected<T>: result-or-error for typed extraction
// ============================================================

/// Why a typed extraction failed.
enum class ExtractError {
    ClientError,   ///< Network/submit failure (has_error())
    ServerError,   ///< Redis server error (WRONGTYPE, ERR, etc.)
    Nil,           ///< Key not found / no result
    ParseError,    ///< Type mismatch or conversion failure
};

/// A value-or-error type returned by try_get<T>().
/// Tells you *why* extraction failed — not just "empty optional".
///
/// Usage:
///   auto r = ar.try_get<std::string>();
///   if (r) {
///       use(*r);
///   } else switch (r.error()) {
///       case ExtractError::Nil:         /* key not found */        break;
///       case ExtractError::ServerError: /* e.g. WRONGTYPE */       break;
///       case ExtractError::ClientError: /* network failure */      break;
///       case ExtractError::ParseError:  /* type mismatch */        break;
///   }
///
///   // Or just get the message:
///   if (!r) log("failed: {}", r.message());
template <typename T>
class Expected {
public:
    /// Construct success.
    Expected(T value) : value_(std::move(value)), error_(ExtractError::Nil), ok_(true) {}

    /// Construct failure.
    static Expected fail(ExtractError err, std::string msg = {}) {
        Expected e;
        e.ok_ = false;
        e.error_ = err;
        e.message_ = std::move(msg);
        return e;
    }

    /// True if value was extracted successfully.
    explicit operator bool() const { return ok_; }

    /// Access value. UB if !ok — check first.
    const T& operator*() const { return value_; }
    T& operator*() { return value_; }
    const T* operator->() const { return &value_; }
    T* operator->() { return &value_; }

    /// Why extraction failed (only meaningful when !ok).
    ExtractError error() const { return error_; }

    /// Human-readable failure reason.
    const std::string& message() const { return message_; }

    /// Value equality: true iff extraction succeeded AND value equals rhs.
    bool operator==(const T& rhs) const { return ok_ && value_ == rhs; }
    bool operator!=(const T& rhs) const { return !(*this == rhs); }

private:
    Expected() = default;
    T value_{};
    ExtractError error_{};
    std::string message_;
    bool ok_ = false;
};

// ============================================================
// Type-safe parsing: parse<T>(RedisValue) template system
// ============================================================
// Converts RedisValue into native C++ types. Takes RedisValue by rvalue —
// moves strings/arrays out for zero-copy. After parse, the source value
// is in a moved-from state.
//
// Supported types:
//   parse<std::string>(v)                          — bulk string (moved out)
//   parse<int64_t>(v)                              — integer
//   parse<double>(v)                               — double
//   parse<bool>(v)                                 — boolean
//   parse<std::optional<std::string>>(v)           — string or nil
//   parse<std::optional<int64_t>>(v)               — int or nil
//   parse<std::vector<std::string>>(v)             — array of strings (all moved)
//   parse<std::vector<int64_t>>(v)                 — array of integers
//   parse<std::vector<RedisValue>>(v)              — raw array (moved)
//   parse<std::vector<std::optional<std::string>>>(v) — array with possible nils (MGET)
//   parse<std::unordered_map<std::string, std::string>>(v) — flat k/v array (HGETALL)
//   parse<std::vector<std::pair<std::string, std::string>>>(v) — ordered k/v pairs
//   parse<std::vector<std::pair<std::string, double>>>(v) — scored members (ZRANGE WITHSCORES)

namespace parse_detail {

template <typename T> struct ParseTag {};

// ============================================================
// Helper: fast string-to-double/uint64 without locale overhead
// ============================================================
inline double fast_stod(std::string_view s) {
    double result = 0.0;
    auto [ptr, ec] = std::from_chars(s.data(), s.data() + s.size(), result);
    if (ec != std::errc{}) return std::stod(std::string(s)); // fallback for edge cases
    return result;
}

inline uint64_t fast_stoull(std::string_view s) {
    uint64_t result = 0;
    auto [ptr, ec] = std::from_chars(s.data(), s.data() + s.size(), result);
    if (ec != std::errc{}) return std::stoull(std::string(s));
    return result;
}

// Format a double to its shortest round-trip representation (locale-independent).
// Unlike std::to_string (which is fixed "%f" with 6 decimals and loses precision),
// std::to_chars produces the exact shortest string that parses back to the same value.
inline std::string fmt_double(double d) {
    char buf[32];
    auto [ptr, ec] = std::to_chars(buf, buf + sizeof(buf), d);
    return std::string(buf, ptr);
}

// ============================================================
// Helper: get string_view from a String variant
// ============================================================

/// Safe extraction: returns string_view from String, or empty for Nil/other.
inline std::string_view as_string_lossy(const RedisValue& v) {
    if (v.is_string()) return v.as_string_view();
    return {};
}

// ============================================================
// Scalars
// ============================================================

inline std::string_view parse(ParseTag<std::string_view>, const RedisValue& v) {
    return as_string_lossy(v);
}

inline std::string parse(ParseTag<std::string>, const RedisValue& v) {
    auto sv = as_string_lossy(v);
    return std::string(sv);
}

// RESP2 compatibility: Redis often returns integers and doubles as bulk strings.
// These fallbacks parse the string representation before falling back to as_xx().

inline int64_t parse(ParseTag<int64_t>, const RedisValue& v) {
    if (v.is_string()) {
        int64_t result = 0;
        auto s = v.as_string_view();
        auto [ptr, ec] = std::from_chars(s.data(), s.data() + s.size(), result);
        if (ec == std::errc{}) return result;
    }
    return v.as_int();
}

inline double parse(ParseTag<double>, const RedisValue& v) {
    if (v.is_string()) return fast_stod(v.as_string_view());
    return v.as_double();
}

inline bool parse(ParseTag<bool>, const RedisValue& v) {
    if (v.is_int()) return v.as_int() != 0;
    return v.as_bool();
}

// ============================================================
// Optionals
// ============================================================

template <typename T>
std::optional<T> parse(ParseTag<std::optional<T>>, const RedisValue& v) {
    if (v.is_nil()) return std::nullopt;
    return parse(ParseTag<T>{}, v);
}

// ============================================================
// Vectors
// ============================================================

template <typename T>
inline std::vector<T> parse(ParseTag<std::vector<T>>, const RedisValue& v) {
    auto& arr = v.as_array();
    std::vector<T> result;
    result.reserve(arr.size());
    for (auto& elem : arr) {
        result.push_back(parse(ParseTag<T>{}, elem));
    }
    return result;
}

// ============================================================
// Flat key-value pair parsing (shared by map and pair-vector)
// ============================================================

namespace flat_kv_detail {
    template <typename Container, typename Inserter>
    inline Container parse_flat_kv(const RedisValue& v, Inserter insert) {
        auto& arr = v.as_array();
        Container result;
        result.reserve(arr.size() / 2);
        for (size_t i = 0; i + 1 < arr.size(); i += 2) {
            std::string key(as_string_lossy(arr[i]));
            std::string val = arr[i + 1].is_nil() ? "" : std::string(as_string_lossy(arr[i + 1]));
            insert(result, std::move(key), std::move(val));
        }
        return result;
    }
} // namespace flat_kv_detail

inline std::unordered_map<std::string, std::string> parse(
    ParseTag<std::unordered_map<std::string, std::string>>, const RedisValue& v) {
    return flat_kv_detail::parse_flat_kv<std::unordered_map<std::string, std::string>>(
        v, [](auto& c, std::string k, std::string val) { c.emplace(std::move(k), std::move(val)); });
}

inline std::vector<std::pair<std::string, std::string>> parse(
    ParseTag<std::vector<std::pair<std::string, std::string>>>, const RedisValue& v) {
    return flat_kv_detail::parse_flat_kv<std::vector<std::pair<std::string, std::string>>>(
        v, [](auto& c, std::string k, std::string val) { c.emplace_back(std::move(k), std::move(val)); });
}

inline std::vector<std::pair<std::string, double>> parse(
    ParseTag<std::vector<std::pair<std::string, double>>>, const RedisValue& v) {
    auto& arr = v.as_array();
    std::vector<std::pair<std::string, double>> result;
    result.reserve(arr.size() / 2);
    for (size_t i = 0; i + 1 < arr.size(); i += 2) {
        double score = arr[i + 1].is_string() ? fast_stod(arr[i + 1].as_string_view()) : arr[i + 1].as_double();
        result.emplace_back(std::string(as_string_lossy(arr[i])), score);
    }
    return result;
}

} // namespace parse_detail

// ============================================================
// High-level result types for complex Redis responses
// ============================================================

/// A single stream entry (returned by XRANGE, XREVRANGE, XREAD, XREADGROUP).
struct StreamEntry {
    std::string id;
    std::vector<std::pair<std::string, std::string>> fields;
};

/// Result of SCAN/HSCAN/SSCAN/ZSCAN commands.
struct ScanResult {
    uint64_t cursor;
    std::vector<std::string> keys;
};

/// Result of HSCAN (preserves field→value pairs).
struct HScanResult {
    uint64_t cursor;
    std::vector<std::pair<std::string, std::string>> entries;
};

/// Result of ZSCAN (member + score pairs).
struct ZScanResult {
    uint64_t cursor;
    std::vector<std::pair<std::string, double>> entries;
};

/// A scored member (returned by ZRANGE WITHSCORES, ZPOPMIN, ZPOPMAX, etc.).
struct ScoredMember {
    std::string member;
    double score = 0.0;
};

/// Result of XREAD / XREADGROUP: one stream with its entries.
struct XReadStream {
    std::string name;
    std::vector<StreamEntry> entries;
};

/// Full XREAD / XREADGROUP result: multiple streams.
using XReadResult = std::vector<XReadStream>;

// ============================================================
// parse<T> specializations for high-level types
// ============================================================

namespace parse_detail {

// --- StreamEntry ---

inline std::vector<StreamEntry> parse(ParseTag<std::vector<StreamEntry>>, const RedisValue& v) {
    auto& arr = v.as_array();
    std::vector<StreamEntry> result;
    result.reserve(arr.size());
    for (auto& entry_val : arr) {
        if (!entry_val.is_array()) continue;
        auto& entry_arr = entry_val.as_array();
        if (entry_arr.size() < 2) continue;

        StreamEntry entry;
        entry.id = std::string(as_string_lossy(entry_arr[0]));

        if (entry_arr[1].is_array()) {
            auto& fields_arr = entry_arr[1].as_array();
            entry.fields.reserve(fields_arr.size() / 2);
            for (size_t i = 0; i + 1 < fields_arr.size(); i += 2) {
                std::string k(as_string_lossy(fields_arr[i]));
                std::string fv(as_string_lossy(fields_arr[i + 1]));
                entry.fields.emplace_back(std::move(k), std::move(fv));
            }
        }
        result.push_back(std::move(entry));
    }
    return result;
}

// --- ScanResult ---

inline ScanResult parse(ParseTag<ScanResult>, const RedisValue& v) {
    auto& arr = v.as_array();
    ScanResult result{};
    if (arr.size() >= 2) {
        if (arr[0].is_string()) result.cursor = fast_stoull(arr[0].as_string_view());
        if (arr[1].is_array()) {
            auto& keys_arr = arr[1].as_array();
            result.keys.reserve(keys_arr.size());
            for (auto& k : keys_arr) {
                result.keys.emplace_back(as_string_lossy(k));
            }
        }
    }
    return result;
}

// --- HScanResult ---

inline HScanResult parse(ParseTag<HScanResult>, const RedisValue& v) {
    auto& arr = v.as_array();
    HScanResult result{};
    if (arr.size() >= 2) {
        if (arr[0].is_string()) result.cursor = fast_stoull(arr[0].as_string_view());
        if (arr[1].is_array()) {
            auto& data = arr[1].as_array();
            result.entries.reserve(data.size() / 2);
            for (size_t i = 0; i + 1 < data.size(); i += 2) {
                std::string field(as_string_lossy(data[i]));
                std::string val(as_string_lossy(data[i + 1]));
                result.entries.emplace_back(std::move(field), std::move(val));
            }
        }
    }
    return result;
}

// --- ZScanResult ---

inline ZScanResult parse(ParseTag<ZScanResult>, const RedisValue& v) {
    auto& arr = v.as_array();
    ZScanResult result{};
    if (arr.size() >= 2) {
        if (arr[0].is_string()) result.cursor = fast_stoull(arr[0].as_string_view());
        if (arr[1].is_array()) {
            auto& data = arr[1].as_array();
            result.entries.reserve(data.size() / 2);
            for (size_t i = 0; i + 1 < data.size(); i += 2) {
                std::string member(as_string_lossy(data[i]));
                double score = data[i + 1].is_string() ? fast_stod(data[i + 1].as_string_view()) : 0.0;
                result.entries.emplace_back(std::move(member), score);
            }
        }
    }
    return result;
}

// --- ScoredMember vector (ZRANGE WITHSCORES, ZPOPMIN, ZPOPMAX) ---

inline std::vector<ScoredMember> parse(ParseTag<std::vector<ScoredMember>>, const RedisValue& v) {
    auto& arr = v.as_array();
    std::vector<ScoredMember> result;
    result.reserve(arr.size() / 2);
    for (size_t i = 0; i + 1 < arr.size(); i += 2) {
        ScoredMember sm;
        sm.member = std::string(as_string_lossy(arr[i]));
        sm.score = arr[i + 1].is_string() ? fast_stod(arr[i + 1].as_string_view()) : 0.0;
        result.push_back(std::move(sm));
    }
    return result;
}

// --- XReadResult (XREAD / XREADGROUP) ---

inline XReadResult parse(ParseTag<XReadResult>, const RedisValue& v) {
    auto& arr = v.as_array();
    XReadResult result;
    result.reserve(arr.size());
    for (auto& stream_val : arr) {
        if (!stream_val.is_array()) continue;
        auto& stream_arr = stream_val.as_array();
        if (stream_arr.size() < 2) continue;

        XReadStream stream;
        stream.name = std::string(as_string_lossy(stream_arr[0]));
        if (stream_arr[1].is_array()) {
            stream.entries = parse(ParseTag<std::vector<StreamEntry>>{}, stream_arr[1]);
        }
        result.push_back(std::move(stream));
    }
    return result;
}

} // namespace parse_detail

/// Parse a RedisValue into a native C++ type.
/// RedisValue contains string_view references — valid within callback scope.
/// parse<std::string> copies out; parse<std::string_view> is zero-copy.
template <typename T>
inline auto parse(const RedisValue& v) {
    return parse_detail::parse(parse_detail::ParseTag<T>{}, v);
}

// ============================================================
// AsyncResult: outcome of an async Redis operation
// ============================================================

/// Result of an async Redis command. Check status first, then extract value.
///
/// ## Quick Start Guide
///
/// 1. Always check status before accessing the value:
///    - `ok()`           → command succeeded with a non-nil result
///    - `is_nil()`       → key not found / no result (e.g. GET nonexistent key)
///    - `has_error()`    → client-side error (network, submit failure)
///    - `is_server_error()` → Redis server error (wrong type, syntax, etc.)
///
/// 2. Access the value based on what the command returns:
///
///    ┌────────────────────────────────────────────────────────────────┐
///    │ Return type    │ Accessor       │ Commands                     │
///    ├────────────────┼────────────────┼──────────────────────────────┤
///    │ String (OK)    │ as_string_view()    │ SET, SETEX, RENAME, TYPE,    │
///    │                │                │ INFO, FLUSHDB                │
///    ├────────────────┼────────────────┼──────────────────────────────┤
///    │ String (value) │ as_string_view()    │ GET, HGET, LPOP, RPOP,      │
///    │                │                │ ZSCORE, ZINCRBY, XADD,      │
///    │                │                │ INCRBYFLOAT, DUMP            │
///    ├────────────────┼────────────────┼──────────────────────────────┤
///    │ Integer        │ as_int()       │ DEL, EXISTS, EXPIRE, TTL,   │
///    │                │                │ INCR, DECR, INCRBY, DECRBY, │
///    │                │                │ HSET, HDEL, HEXISTS, HLEN,  │
///    │                │                │ LPUSH, RPUSH, LLEN, LREM,   │
///    │                │                │ SADD, SREM, SCARD,          │
///    │                │                │ SISMEMBER, ZADD, ZCARD,     │
///    │                │                │ ZRANK, ZREVRANK, ZCOUNT,    │
///    │                │                │ ZREM, XLEN, XDEL, XACK,    │
///    │                │                │ XTRIM, APPEND, STRLEN,      │
///    │                │                │ DBSIZE, PERSIST, UNLINK,    │
///    │                │                │ RENAMENX                     │
///    ├────────────────┼────────────────┼──────────────────────────────┤
///    │ Array          │ as_array()     │ MGET, KEYS, SMEMBERS,       │
///    │                │                │ LRANGE, ZRANGE, ZREVRANGE,  │
///    │                │                │ ZRANGEBYSCORE, HGETALL,     │
///    │                │                │ HKEYS, HVALS, SCAN, ZSCAN,  │
///    │                │                │ XRANGE, XREVRANGE, XREAD,   │
///    │                │                │ XREADGROUP, ZPOPMIN,        │
///    │                │                │ ZPOPMAX, SDIFF, SINTER,     │
///    │                │                │ SUNION                       │
///    ├────────────────┼────────────────┼──────────────────────────────┤
///    │ Nil            │ is_nil()       │ GET (key missing),           │
///    │                │                │ HGET (field missing),        │
///    │                │                │ LPOP/RPOP (empty list),      │
///    │                │                │ ZSCORE (member missing),     │
///    │                │                │ XREAD (no new data)          │
///    └────────────────────────────────────────────────────────────────┘
///
/// ## Common Patterns
///
/// ```cpp
/// // Pattern 1: GET (returns string or nil)
/// redis.get("mykey", [](AsyncResult ar) {
///     if (ar.is_nil()) { /* key not found */ return; }
///     if (ar.has_error()) { /* network/client error */ return; }
///     std::string val = ar.as_string_view();
/// });
///
/// // Pattern 2: SET (returns "OK" string)
/// redis.set("mykey", "val", [](AsyncResult ar) {
///     if (ar.ok() && ar.as_string_view() == "OK") { /* success */ }
/// });
///
/// // Pattern 3: INCR / DEL / EXISTS (returns integer)
/// redis.incr("counter", [](AsyncResult ar) {
///     if (ar.ok()) { int64_t new_val = ar.as_int(); }
/// });
///
/// // Pattern 4: MGET / LRANGE (returns array)
/// redis.mget({"k1", "k2"}, [](AsyncResult ar) {
///     if (ar.ok()) {
///         for (auto& elem : ar.as_array()) {
///             if (elem.is_nil()) { /* this key missing */ }
///             else { std::string v = elem.as_string_view(); }
///         }
///     }
/// });
///
/// // Pattern 5: Check for server error (e.g. INCR on non-integer)
/// redis.incr("string_key", [](AsyncResult ar) {
///     if (ar.is_server_error()) {
///         std::string err_msg = ar.value.as_error().msg;
///     }
/// });
/// ```

namespace detail {

/// Trait: true if T is or transitively contains std::string_view.
/// Used by AsyncResult::try_get to block borrowing types on rvalue calls.
template <typename T> struct contains_string_view : std::false_type {};
template <> struct contains_string_view<std::string_view> : std::true_type {};
template <typename T> struct contains_string_view<std::optional<T>> : contains_string_view<T> {};
template <typename T> struct contains_string_view<std::vector<T>> : contains_string_view<T> {};
template <typename A, typename B> struct contains_string_view<std::pair<A, B>>
    : std::bool_constant<contains_string_view<A>::value || contains_string_view<B>::value> {};

} // namespace detail

struct AsyncResult {
    std::string error;
    RedisValue value;
    std::shared_ptr<void> storage_;

    bool ok() const { return error.empty() && !value.is_nil() && !value.is_error(); }
    bool has_error() const { return !error.empty(); }
    bool is_server_error() const { return error.empty() && value.is_error(); }
    bool is_nil() const { return error.empty() && value.is_nil(); }

    bool is_string() const { return !has_error() && value.is_string(); }
    bool is_int()    const { return !has_error() && value.is_int(); }
    bool is_double() const { return !has_error() && value.is_double(); }
    bool is_bool()   const { return !has_error() && value.is_bool(); }
    bool is_array()  const { return !has_error() && value.is_array(); }

    const char* type_name() const {
        if (has_error()) return "client_error";
        if (value.is_nil()) return "nil";
        if (value.is_string()) return "string";
        if (value.is_int()) return "int";
        if (value.is_double()) return "double";
        if (value.is_bool()) return "bool";
        if (value.is_array()) return "array";
        if (value.is_error()) return "error";
        return "unknown";
    }

    std::string_view   as_string_view() const { return value.as_string_view(); }
    int64_t            as_int()    const { return value.as_int(); }
    double             as_double() const { return value.as_double(); }
    bool               as_bool()   const { return value.as_bool(); }
    const RedisArray&  as_array()  const { return value.as_array(); }

    std::string_view error_message() const {
        if (value.is_error()) return value.as_error().msg;
        return error;
    }

    std::string to_string() const {
        if (has_error()) return "CLIENT_ERR: " + error;
        return value.to_string();
    }

    // ---- Compile-time guard: detect borrowing types in try_get on rvalues ----
public:
    /// Type-safe extraction: returns Expected<T> with error context.
    /// For borrowed types (anything containing string_view), the AsyncResult
    /// must outlive the returned Expected.
    template <typename T>
    Expected<T> try_get() const & noexcept {
        try {
            if (has_error()) return Expected<T>::fail(ExtractError::ClientError, error);
            if (is_server_error()) return Expected<T>::fail(ExtractError::ServerError, std::string(value.as_error().msg));
            if (is_nil()) return Expected<T>::fail(ExtractError::Nil);
            return Expected<T>(parse<T>(value));
        } catch (const std::exception& e) {
            return Expected<T>::fail(ExtractError::ParseError, e.what());
        } catch (...) {
            return Expected<T>::fail(ExtractError::ParseError, "unknown parse error");
        }
    }

    /// Rvalue overload for owning types — safe on temporaries.
    template <typename T, std::enable_if_t<!detail::contains_string_view<T>::value, int> = 0>
    Expected<T> try_get() && noexcept {
        return static_cast<const AsyncResult&>(*this).try_get<T>();
    }

    /// Rvalue overload for any type containing string_view — compile error.
    template <typename T, std::enable_if_t<detail::contains_string_view<T>::value, int> = 0>
    Expected<T> try_get() && noexcept {
        static_assert(!detail::contains_string_view<T>::value,
            "try_get<T>() where T contains std::string_view cannot be called on a temporary "
            "AsyncResult — the returned string_view would dangle immediately. "
            "Fix: store the AsyncResult in a named variable first, e.g.:\n"
            "  auto ar = p.get_future().get();\n"
            "  auto v = ar.try_get<std::string_view>();\n"
            "Or use an owning type: try_get<std::string>().");
        return Expected<T>::fail(ExtractError::ParseError, "unreachable");
    }
};

using AsyncCb = std::function<void(std::shared_ptr<AsyncResult>)>;

// ============================================================
// RedisxResultWrapper: RAII wrapper for C FFI RedisxResult*
// ============================================================

class RedisxResultWrapper {
public:
    explicit RedisxResultWrapper(RedisxResult* r) : result_(r) {}
    ~RedisxResultWrapper() { if (result_) redisx_result_free(result_); }

    RedisxResultWrapper(RedisxResultWrapper&& o) noexcept : result_(o.result_) { o.result_ = nullptr; }
    RedisxResultWrapper& operator=(RedisxResultWrapper&& o) noexcept {
        if (this != &o) { if (result_) redisx_result_free(result_); result_ = o.result_; o.result_ = nullptr; }
        return *this;
    }
    RedisxResultWrapper(const RedisxResultWrapper&) = delete;
    RedisxResultWrapper& operator=(const RedisxResultWrapper&) = delete;

    size_t size() const { return redisx_result_len(result_); }
    int32_t type(size_t i) const { return redisx_result_type(result_, i); }

    std::optional<std::string_view> borrow_string(size_t i) const {
        const uint8_t* data = nullptr; size_t len = 0;
        if (redisx_result_borrow(result_, i, &data, &len) != 1) return std::nullopt;
        return std::string_view(reinterpret_cast<const char*>(data), len);
    }

    bool get_int(size_t i, int64_t* out) const { return redisx_result_get_int(result_, i, out) == 1; }

    bool get_double(size_t i, double* out) const { return redisx_result_get_double(result_, i, out) == 1; }
    bool get_bool(size_t i, int32_t* out) const { return redisx_result_get_bool(result_, i, out) == 1; }

    [[nodiscard]] size_t array_len(size_t i) const { return redisx_result_array_len(result_, i); }

    [[nodiscard]] RedisxResult* get_subarray(size_t i, size_t j) const { return redisx_result_get_subarray(result_, i, j); }

    /// Batch-fill descriptors for all elements of array at index `i`.
    /// `out` must have room for at least `array_len(i)` entries.
    /// Returns number of descriptors written.
    size_t array_describe(size_t i, RedisxElementDesc* out) const {
        return redisx_result_array_describe(result_, i, out);
    }

private:
    RedisxResult* result_ = nullptr;
};

// ============================================================
// Internal: FFI result → RedisValue conversion + callback glue
// ============================================================

namespace detail {

/// Holds all FFI result handles (main + subarrays) to keep borrowed memory alive.
struct ResultStorage {
    std::vector<std::unique_ptr<RedisxResultWrapper>> handles;
};

// Forward declaration for recursion into nested arrays via desc_to_value.
inline RedisValue extract_value(const RedisxResultWrapper& br, size_t idx, ResultStorage& storage);

/// Convert a single RedisxElementDesc into a RedisValue.
/// For nested arrays, falls back to the per-element path via get_subarray.
inline RedisValue desc_to_value(const RedisxElementDesc& d, const RedisxResultWrapper& br, size_t parent_idx, size_t arr_idx, ResultStorage& storage) {
    switch (d.element_type) {
        case REDIS_RESULT_NIL: return Nil{};
        case REDIS_RESULT_STRING: {
            if (!d.data && d.data_len == 0) return RedisValue(std::string_view{});
            return RedisValue(std::string_view(reinterpret_cast<const char*>(d.data), d.data_len));
        }
        case REDIS_RESULT_ERROR: {
            std::string_view msg = d.data
                ? std::string_view(reinterpret_cast<const char*>(d.data), d.data_len)
                : "server error";
            return Error{msg};
        }
        case REDIS_RESULT_INT: return RedisValue(d.int_val);
        case REDIS_RESULT_DOUBLE: return RedisValue(d.double_val);
        case REDIS_RESULT_BOOL: return RedisValue(d.int_val != 0);
        case REDIS_RESULT_ARRAY: {
            // Nested arrays still need the subarray handle for lifetime tracking.
            RedisxResult* sub = br.get_subarray(parent_idx, arr_idx);
            if (!sub) return RedisValue(RedisArray{});
            storage.handles.push_back(std::make_unique<RedisxResultWrapper>(sub));
            auto& sub_br = *storage.handles.back();
            RedisArray items;
            size_t len = sub_br.size();
            items.reserve(len);
            for (size_t k = 0; k < len; ++k)
                items.push_back(extract_value(sub_br, k, storage));
            return RedisValue(std::move(items));
        }
        default: return Nil{};
    }
}

inline RedisValue extract_value(const RedisxResultWrapper& br, size_t idx, ResultStorage& storage) {
    int32_t t = br.type(idx);
    switch (t) {
        case REDIS_RESULT_NIL: return Nil{};
        case REDIS_RESULT_STRING: {
            auto sv = br.borrow_string(idx);
            return sv ? RedisValue(*sv) : RedisValue(Nil{});
        }
        case REDIS_RESULT_ERROR: {
            auto sv = br.borrow_string(idx);
            return Error{sv ? *sv : "server error"};
        }
        case REDIS_RESULT_INT: {
            int64_t v = 0;
            return br.get_int(idx, &v) ? RedisValue(v) : RedisValue(Nil{});
        }
        case REDIS_RESULT_DOUBLE: {
            double v = 0.0;
            return br.get_double(idx, &v) ? RedisValue(v) : RedisValue(Nil{});
        }
        case REDIS_RESULT_BOOL: {
            int32_t v = 0;
            return br.get_bool(idx, &v) ? RedisValue(v != 0) : RedisValue(Nil{});
        }
        case REDIS_RESULT_ARRAY: {
            // === BATCH PATH: one FFI call fills all element descriptors ===
            size_t len = br.array_len(idx);
            if (len == 0) return RedisValue(RedisArray{});

            // Small arrays (the common case) describe into a stack buffer to
            // avoid a heap allocation; larger arrays fall back to the heap.
            constexpr size_t kStackLimit = 32;
            RedisArray items;
            items.reserve(len);
            if (len <= kStackLimit) {
                std::array<RedisxElementDesc, kStackLimit> descs;
                size_t filled = br.array_describe(idx, descs.data());
                for (size_t i = 0; i < filled; ++i)
                    items.push_back(desc_to_value(descs[i], br, idx, i, storage));
            } else {
                std::vector<RedisxElementDesc> descs(len);
                size_t filled = br.array_describe(idx, descs.data());
                for (size_t i = 0; i < filled; ++i)
                    items.push_back(desc_to_value(descs[i], br, idx, i, storage));
            }
            return RedisValue(std::move(items));
        }
        default: return Nil{};
    }
}

struct AsyncCtx { AsyncCb cb; };

// Pipeline context — stores a type-erased callback that receives raw FFI results.
// Used by Redis::pipeline() to avoid defining a nested struct per call.
struct PipelineCtx {
    std::function<void(RedisxResult*, uint8_t*, size_t)> cb;
};

inline void pipeline_trampoline(void* user_ctx, RedisxResult* result,
                                uint8_t* error, size_t error_len) {
    std::unique_ptr<PipelineCtx> ctx(static_cast<PipelineCtx*>(user_ctx));
    ctx->cb(result, error, error_len);
    return;
}

inline void async_trampoline(void* user_ctx, RedisxResult* result,
                             uint8_t* error, size_t error_len) {
    std::unique_ptr<AsyncCtx> ctx(static_cast<AsyncCtx*>(user_ctx));
    auto ar = std::make_shared<AsyncResult>();

    if (!result) {
        ar->error = (error && error_len > 0)
            ? std::string(reinterpret_cast<const char*>(error), error_len)
            : "unknown error";
        if (error && error_len > 0) redisx_free(error, error_len);
        ctx->cb(std::move(ar));
        return;
    }

    // Storage holds all FFI handles (main + subarrays) keeping borrowed memory alive.
    auto storage = std::make_shared<ResultStorage>();
    storage->handles.push_back(std::make_unique<RedisxResultWrapper>(result));
    auto& br = *storage->handles[0];
    if (br.size() > 0)
        ar->value = extract_value(br, 0, *storage);
    ar->storage_ = storage;

    ctx->cb(std::move(ar));
    return;
}

inline void* make_ctx(AsyncCb cb) {
    return static_cast<void*>(new AsyncCtx{std::move(cb)});
}

} // namespace detail

// ============================================================
// RedisConfig
// ============================================================

struct RedisConfig {
    std::string url;
    int32_t mode = REDIS_MODE_STANDALONE;
    size_t pool_size = 4;
    size_t worker_threads = 0;
    uint64_t connection_timeout_ms = 3000;
    uint64_t response_timeout_ms = 2000;
    uint32_t max_retries = 0;
    uint64_t max_retry_wait_ms = 0;

    /// Parse a URL with optional query parameters into a RedisConfig.
    ///
    /// URL format:
    ///   redis://host:port[?param=value&param=value...]
    ///   redis://host1:port1,host2:port2[?mode=cluster&...]
    ///
    /// Supported query parameters:
    ///   mode                 - "standalone" or "cluster" (default: standalone;
    ///                          auto-detected as cluster if multiple hosts)
    ///   pool_size            - connection pool size (default: 4)
    ///   worker_threads       - tokio worker threads, 0 = CPU cores (default: 0)
    ///   connection_timeout_ms - TCP connection timeout in ms (default: 3000)
    ///   response_timeout_ms  - command response timeout in ms (default: 2000)
    ///   max_retries          - reconnect retry attempts (default: 0)
    ///   max_retry_wait_ms    - max backoff between retries in ms (default: 0)
    ///
    /// Examples:
    ///   "redis://127.0.0.1:6379"
    ///   "redis://127.0.0.1:6379?pool_size=8&response_timeout_ms=5000"
    ///   "redis://n1:6379,redis://n2:6379?mode=cluster&pool_size=16"
    static RedisConfig from_url(std::string_view url_str) {
        RedisConfig cfg;

        // Split URL into base and query string
        auto qpos = url_str.find('?');
        if (qpos == std::string_view::npos) {
            cfg.url = std::string(url_str);
        } else {
            cfg.url = std::string(url_str.substr(0, qpos));
            auto query = url_str.substr(qpos + 1);

            // Parse query parameters
            while (!query.empty()) {
                auto amp = query.find('&');
                auto param = (amp == std::string_view::npos) ? query : query.substr(0, amp);
                query = (amp == std::string_view::npos) ? std::string_view{} : query.substr(amp + 1);

                auto eq = param.find('=');
                if (eq == std::string_view::npos) continue;
                auto key = param.substr(0, eq);
                auto val = param.substr(eq + 1);

                if (key == "mode") {
                    if (val == "cluster") cfg.mode = REDIS_MODE_CLUSTER;
                    else cfg.mode = REDIS_MODE_STANDALONE;
                } else if (key == "pool_size") {
                    size_t v = 0;
                    std::from_chars(val.data(), val.data() + val.size(), v);
                    if (v > 0) cfg.pool_size = v;
                } else if (key == "worker_threads") {
                    size_t v = 0;
                    std::from_chars(val.data(), val.data() + val.size(), v);
                    cfg.worker_threads = v;
                } else if (key == "connection_timeout_ms") {
                    uint64_t v = 0;
                    std::from_chars(val.data(), val.data() + val.size(), v);
                    if (v > 0) cfg.connection_timeout_ms = v;
                } else if (key == "response_timeout_ms") {
                    uint64_t v = 0;
                    std::from_chars(val.data(), val.data() + val.size(), v);
                    if (v > 0) cfg.response_timeout_ms = v;
                } else if (key == "max_retries") {
                    uint32_t v = 0;
                    std::from_chars(val.data(), val.data() + val.size(), v);
                    cfg.max_retries = v;
                } else if (key == "max_retry_wait_ms") {
                    uint64_t v = 0;
                    std::from_chars(val.data(), val.data() + val.size(), v);
                    cfg.max_retry_wait_ms = v;
                }
            }
        }

        // Auto-detect cluster mode if multiple hosts (contains comma)
        if (cfg.url.find(',') != std::string::npos && cfg.mode == REDIS_MODE_STANDALONE) {
            cfg.mode = REDIS_MODE_CLUSTER;
        }

        return cfg;
    }
};

// ============================================================
// Redis: main client class (async-only interface)
// ============================================================

class TimedRedis;  // forward declaration

class Redis {
public:
    /// Construct from a URL string with optional query parameters.
    /// See RedisConfig::from_url() for URL format documentation.
    ///
    /// Examples:
    ///   Redis redis("redis://127.0.0.1:6379");
    ///   Redis redis("redis://127.0.0.1:6379?pool_size=8&response_timeout_ms=5000");
    ///   Redis redis("redis://n1:6379,redis://n2:6379?mode=cluster");
    explicit Redis(std::string_view url) : Redis(RedisConfig::from_url(url)) {}

    /// Construct from an explicit RedisConfig.
    explicit Redis(const RedisConfig& cfg) {
        RedisxConfig c{};
        c.url = cfg.url.c_str();
        c.mode = cfg.mode;
        c.pool_size = cfg.pool_size;
        c.worker_threads = cfg.worker_threads;
        c.connection_timeout_ms = cfg.connection_timeout_ms;
        c.response_timeout_ms = cfg.response_timeout_ms;
        c.max_retries = cfg.max_retries;
        c.max_retry_wait_ms = cfg.max_retry_wait_ms;
        handle_ = redisx_connect(&c);
        if (!handle_) throw std::runtime_error("Failed to connect to Redis");
    }

    virtual ~Redis() { if (handle_) redisx_disconnect(handle_); }
    Redis(const Redis&) = delete;
    Redis& operator=(const Redis&) = delete;
    Redis(Redis&& o) noexcept : handle_(o.handle_), timeout_ms_(o.timeout_ms_) { o.handle_ = nullptr; }
    Redis& operator=(Redis&& o) noexcept {
        if (this != &o) { if (handle_) redisx_disconnect(handle_); handle_ = o.handle_; timeout_ms_ = o.timeout_ms_; o.handle_ = nullptr; }
        return *this;
    }

    /// Returns a lightweight proxy that applies per-command timeout to all operations.
    /// The proxy borrows this Redis instance and must not outlive it.
    /// Example: redis.timed(5000).get("key", cb);
    inline TimedRedis timed(uint64_t timeout_ms);

    /// Async PING: callback receives "PONG" string on success.
    void ping(AsyncCb cb) {
        command("PING", {}, std::move(cb));
    }
    Redisx* handle() const { return handle_; }

    // ---- String commands ----

    void get(std::string_view key, AsyncCb cb) {
        command("GET", {key}, std::move(cb));
    }

    void set(std::string_view key, std::string_view value, AsyncCb cb) {
        command("SET", {key, value}, std::move(cb));
    }

    /// SET with options: EX seconds | PX milliseconds | NX | XX | KEEPTTL | GET
    /// Example: set("key", "val", SetOptions{}.ex(60).nx(), cb)
    struct SetOptions {
        std::optional<uint64_t> ex_seconds_;
        std::optional<uint64_t> px_milliseconds_;
        bool nx_ = false;
        bool xx_ = false;
        bool keepttl_ = false;
        bool get_ = false;

        SetOptions& ex(uint64_t seconds) { ex_seconds_ = seconds; px_milliseconds_.reset(); return *this; }
        SetOptions& px(uint64_t milliseconds) { px_milliseconds_ = milliseconds; ex_seconds_.reset(); return *this; }
        SetOptions& nx() { nx_ = true; xx_ = false; return *this; }
        SetOptions& xx() { xx_ = true; nx_ = false; return *this; }
        SetOptions& keepttl() { keepttl_ = true; return *this; }
        SetOptions& get() { get_ = true; return *this; }
    };

    void set(std::string_view key, std::string_view value, const SetOptions& opts, AsyncCb cb) {
        std::string ex_s, px_s;
        std::vector<std::string_view> args;
        args.reserve(8);
        args.emplace_back(key);
        args.emplace_back(value);
        if (opts.ex_seconds_) { ex_s = std::to_string(*opts.ex_seconds_); args.emplace_back("EX"); args.emplace_back(ex_s); }
        if (opts.px_milliseconds_) { px_s = std::to_string(*opts.px_milliseconds_); args.emplace_back("PX"); args.emplace_back(px_s); }
        if (opts.nx_) args.emplace_back("NX");
        if (opts.xx_) args.emplace_back("XX");
        if (opts.keepttl_) args.emplace_back("KEEPTTL");
        if (opts.get_) args.emplace_back("GET");
        command("SET", args, std::move(cb));
    }

    void setex(std::string_view key, uint64_t seconds, std::string_view value, AsyncCb cb) {
        auto secs = std::to_string(seconds);
        command("SETEX", {key, secs, value}, std::move(cb));
    }

    /// PSETEX: set value with TTL in milliseconds.
    void psetex(std::string_view key, uint64_t milliseconds, std::string_view value, AsyncCb cb) {
        auto ms = std::to_string(milliseconds);
        command("PSETEX", {key, ms, value}, std::move(cb));
    }

    /// SETNX: set if not exists. Returns 1 if set, 0 if already exists.
    void setnx(std::string_view key, std::string_view value, AsyncCb cb) {
        command("SETNX", {key, value}, std::move(cb));
    }

    /// GETSET: atomically set value and return old value (deprecated in Redis 6.2+, use SET GET).
    void getset(std::string_view key, std::string_view value, AsyncCb cb) {
        command("GETSET", {key, value}, std::move(cb));
    }

    /// GETDEL: get and delete key (Redis 6.2+).
    void getdel(std::string_view key, AsyncCb cb) {
        command("GETDEL", {key}, std::move(cb));
    }

    /// GETEX: get value and optionally set/clear expiration (Redis 6.2+).
    struct GetExOptions {
        std::optional<uint64_t> ex_seconds_;
        std::optional<uint64_t> px_milliseconds_;
        std::optional<uint64_t> exat_timestamp_;
        std::optional<uint64_t> pxat_timestamp_;
        bool persist_ = false;

        GetExOptions& ex(uint64_t seconds) { ex_seconds_ = seconds; return *this; }
        GetExOptions& px(uint64_t ms) { px_milliseconds_ = ms; return *this; }
        GetExOptions& exat(uint64_t ts) { exat_timestamp_ = ts; return *this; }
        GetExOptions& pxat(uint64_t ts) { pxat_timestamp_ = ts; return *this; }
        GetExOptions& persist() { persist_ = true; return *this; }
    };

    void getex(std::string_view key, const GetExOptions& opts, AsyncCb cb) {
        std::string val_s;
        std::vector<std::string_view> args;
        args.reserve(3);
        args.emplace_back(key);
        if (opts.ex_seconds_) { val_s = std::to_string(*opts.ex_seconds_); args.emplace_back("EX"); args.emplace_back(val_s); }
        else if (opts.px_milliseconds_) { val_s = std::to_string(*opts.px_milliseconds_); args.emplace_back("PX"); args.emplace_back(val_s); }
        else if (opts.exat_timestamp_) { val_s = std::to_string(*opts.exat_timestamp_); args.emplace_back("EXAT"); args.emplace_back(val_s); }
        else if (opts.pxat_timestamp_) { val_s = std::to_string(*opts.pxat_timestamp_); args.emplace_back("PXAT"); args.emplace_back(val_s); }
        else if (opts.persist_) { args.emplace_back("PERSIST"); }
        command("GETEX", args, std::move(cb));
    }

    void del(std::string_view key, AsyncCb cb) {
        command("DEL", {key}, std::move(cb));
    }

    /// DEL multiple keys. Returns number of keys deleted.
    void del(const std::vector<std::string>& keys, AsyncCb cb) {
        std::vector<std::string_view> args;
        args.reserve(keys.size());
        for (auto& k : keys) args.emplace_back(k);
        command("DEL", args, std::move(cb));
    }

    void exists(std::string_view key, AsyncCb cb) {
        command("EXISTS", {key}, std::move(cb));
    }

    /// EXISTS multiple keys. Returns count of keys that exist.
    void exists(const std::vector<std::string>& keys, AsyncCb cb) {
        std::vector<std::string_view> args;
        args.reserve(keys.size());
        for (auto& k : keys) args.emplace_back(k);
        command("EXISTS", args, std::move(cb));
    }

    void expire(std::string_view key, uint64_t seconds, AsyncCb cb) {
        auto secs = std::to_string(seconds);
        command("EXPIRE", {key, secs}, std::move(cb));
    }

    /// EXPIRE with subcommand options (Redis 7.0+): NX, XX, GT, LT.
    void expire(std::string_view key, uint64_t seconds, std::string_view option, AsyncCb cb) {
        auto secs = std::to_string(seconds);
        command("EXPIRE", {key, secs, option}, std::move(cb));
    }

    /// EXPIREAT: set expiry to absolute Unix timestamp (seconds).
    void expireat(std::string_view key, uint64_t unix_timestamp, AsyncCb cb) {
        auto ts = std::to_string(unix_timestamp);
        command("EXPIREAT", {key, ts}, std::move(cb));
    }

    /// PEXPIREAT: set expiry to absolute Unix timestamp (milliseconds).
    void pexpireat(std::string_view key, uint64_t unix_timestamp_ms, AsyncCb cb) {
        auto ts = std::to_string(unix_timestamp_ms);
        command("PEXPIREAT", {key, ts}, std::move(cb));
    }

    /// EXPIRETIME: get absolute Unix timestamp when key will expire (Redis 7.0+).
    void expiretime(std::string_view key, AsyncCb cb) {
        command("EXPIRETIME", {key}, std::move(cb));
    }

    /// PEXPIRETIME: get absolute Unix timestamp (ms) when key will expire (Redis 7.0+).
    void pexpiretime(std::string_view key, AsyncCb cb) {
        command("PEXPIRETIME", {key}, std::move(cb));
    }

    void ttl(std::string_view key, AsyncCb cb) {
        command("TTL", {key}, std::move(cb));
    }

    void incr(std::string_view key, AsyncCb cb) {
        command("INCR", {key}, std::move(cb));
    }

    /// INCRBY: increment by a specific integer amount.
    void incrby(std::string_view key, int64_t increment, AsyncCb cb) {
        auto inc = std::to_string(increment);
        command("INCRBY", {key, inc}, std::move(cb));
    }

    /// INCRBYFLOAT: increment by a float amount.
    void incrbyfloat(std::string_view key, double increment, AsyncCb cb) {
        auto inc = parse_detail::fmt_double(increment);
        command("INCRBYFLOAT", {key, inc}, std::move(cb));
    }

    void decr(std::string_view key, AsyncCb cb) {
        command("DECR", {key}, std::move(cb));
    }

    /// DECRBY: decrement by a specific integer amount.
    void decrby(std::string_view key, int64_t decrement, AsyncCb cb) {
        auto dec = std::to_string(decrement);
        command("DECRBY", {key, dec}, std::move(cb));
    }

    /// APPEND: append value to key. Returns length after append.
    void append(std::string_view key, std::string_view value, AsyncCb cb) {
        command("APPEND", {key, value}, std::move(cb));
    }

    /// STRLEN: get length of string value at key.
    void strlen(std::string_view key, AsyncCb cb) {
        command("STRLEN", {key}, std::move(cb));
    }

    void mget(const std::vector<std::string>& keys, AsyncCb cb) {
        std::vector<std::string_view> args;
        args.reserve(keys.size());
        for (auto& k : keys) args.emplace_back(k);
        command("MGET", args, std::move(cb));
    }

    void mset(const std::vector<std::string>& kvs, AsyncCb cb) {
        std::vector<std::string_view> args;
        args.reserve(kvs.size());
        for (auto& kv : kvs) args.emplace_back(kv);
        command("MSET", args, std::move(cb));
    }

    // ---- Hash commands ----

    void hget(std::string_view key, std::string_view field, AsyncCb cb) {
        command("HGET", {key, field}, std::move(cb));
    }

    void hset(std::string_view key, std::string_view field, std::string_view value, AsyncCb cb) {
        command("HSET", {key, field, value}, std::move(cb));
    }

    /// HSET multiple field-value pairs.
    void hset(std::string_view key, const std::vector<std::pair<std::string, std::string>>& fields, AsyncCb cb) {
        std::vector<std::string_view> args;
        args.reserve(1 + fields.size() * 2);
        args.emplace_back(key);
        for (auto& [f, v] : fields) {
            args.emplace_back(f);
            args.emplace_back(v);
        }
        command("HSET", args, std::move(cb));
    }

    void hdel(std::string_view key, std::string_view field, AsyncCb cb) {
        command("HDEL", {key, field}, std::move(cb));
    }

    /// HDEL multiple fields.
    void hdel(std::string_view key, const std::vector<std::string>& fields, AsyncCb cb) {
        std::vector<std::string_view> args;
        args.reserve(1 + fields.size());
        args.emplace_back(key);
        for (auto& f : fields) args.emplace_back(f);
        command("HDEL", args, std::move(cb));
    }

    /// HMGET: get values for multiple fields.
    void hmget(std::string_view key, const std::vector<std::string>& fields, AsyncCb cb) {
        std::vector<std::string_view> args;
        args.reserve(1 + fields.size());
        args.emplace_back(key);
        for (auto& f : fields) args.emplace_back(f);
        command("HMGET", args, std::move(cb));
    }

    /// HINCRBY: increment hash field by integer.
    void hincrby(std::string_view key, std::string_view field, int64_t increment, AsyncCb cb) {
        auto inc = std::to_string(increment);
        command("HINCRBY", {key, field, inc}, std::move(cb));
    }

    /// HINCRBYFLOAT: increment hash field by float.
    void hincrbyfloat(std::string_view key, std::string_view field, double increment, AsyncCb cb) {
        auto inc = parse_detail::fmt_double(increment);
        command("HINCRBYFLOAT", {key, field, inc}, std::move(cb));
    }

    /// HLEN: get number of fields in hash.
    void hlen(std::string_view key, AsyncCb cb) {
        command("HLEN", {key}, std::move(cb));
    }

    /// HKEYS: get all field names in hash.
    void hkeys(std::string_view key, AsyncCb cb) {
        command("HKEYS", {key}, std::move(cb));
    }

    /// HVALS: get all values in hash.
    void hvals(std::string_view key, AsyncCb cb) {
        command("HVALS", {key}, std::move(cb));
    }

    /// HSETNX: set field only if it does not exist. Returns 1 if set, 0 if already exists.
    void hsetnx(std::string_view key, std::string_view field, std::string_view value, AsyncCb cb) {
        command("HSETNX", {key, field, value}, std::move(cb));
    }

    /// HSCAN: incrementally iterate hash fields.
    void hscan(std::string_view key, uint64_t cursor, std::string_view pattern, size_t count, AsyncCb cb) {
        auto cur_s = std::to_string(cursor);
        auto cnt_s = std::to_string(count);
        std::vector<std::string_view> args = {key, cur_s};
        if (!pattern.empty()) { args.emplace_back("MATCH"); args.emplace_back(pattern); }
        if (count > 0) { args.emplace_back("COUNT"); args.emplace_back(cnt_s); }
        command("HSCAN", args, std::move(cb));
    }

    void hgetall(std::string_view key, AsyncCb cb) {
        command("HGETALL", {key}, std::move(cb));
    }

    void hexists(std::string_view key, std::string_view field, AsyncCb cb) {
        command("HEXISTS", {key, field}, std::move(cb));
    }

    // ---- List commands ----

    void lpush(std::string_view key, std::string_view value, AsyncCb cb) {
        command("LPUSH", {key, value}, std::move(cb));
    }

    /// LPUSH multiple values.
    void lpush(std::string_view key, const std::vector<std::string>& values, AsyncCb cb) {
        std::vector<std::string_view> args;
        args.reserve(1 + values.size());
        args.emplace_back(key);
        for (auto& v : values) args.emplace_back(v);
        command("LPUSH", args, std::move(cb));
    }

    void rpush(std::string_view key, std::string_view value, AsyncCb cb) {
        command("RPUSH", {key, value}, std::move(cb));
    }

    /// RPUSH multiple values.
    void rpush(std::string_view key, const std::vector<std::string>& values, AsyncCb cb) {
        std::vector<std::string_view> args;
        args.reserve(1 + values.size());
        args.emplace_back(key);
        for (auto& v : values) args.emplace_back(v);
        command("RPUSH", args, std::move(cb));
    }

    void lpop(std::string_view key, AsyncCb cb) {
        command("LPOP", {key}, std::move(cb));
    }

    /// LPOP with count (Redis 6.2+). Returns array of elements.
    void lpop(std::string_view key, size_t count, AsyncCb cb) {
        auto cnt = std::to_string(count);
        command("LPOP", {key, cnt}, std::move(cb));
    }

    void rpop(std::string_view key, AsyncCb cb) {
        command("RPOP", {key}, std::move(cb));
    }

    /// RPOP with count (Redis 6.2+). Returns array of elements.
    void rpop(std::string_view key, size_t count, AsyncCb cb) {
        auto cnt = std::to_string(count);
        command("RPOP", {key, cnt}, std::move(cb));
    }

    /// LINDEX: get element at index.
    void lindex(std::string_view key, int64_t index, AsyncCb cb) {
        auto idx = std::to_string(index);
        command("LINDEX", {key, idx}, std::move(cb));
    }

    /// LSET: set element at index.
    void lset(std::string_view key, int64_t index, std::string_view value, AsyncCb cb) {
        auto idx = std::to_string(index);
        command("LSET", {key, idx, value}, std::move(cb));
    }

    /// LINSERT: insert before or after pivot.
    void linsert(std::string_view key, std::string_view before_after,
                 std::string_view pivot, std::string_view value, AsyncCb cb) {
        command("LINSERT", {key, before_after, pivot, value}, std::move(cb));
    }

    /// LREM: remove count occurrences of value.
    void lrem(std::string_view key, int64_t count, std::string_view value, AsyncCb cb) {
        auto cnt = std::to_string(count);
        command("LREM", {key, cnt, value}, std::move(cb));
    }

    /// LTRIM: trim list to [start, stop].
    void ltrim(std::string_view key, int64_t start, int64_t stop, AsyncCb cb) {
        auto s = std::to_string(start), e = std::to_string(stop);
        command("LTRIM", {key, s, e}, std::move(cb));
    }

    void lrange(std::string_view key, int64_t start, int64_t stop, AsyncCb cb) {
        auto s = std::to_string(start), e = std::to_string(stop);
        command("LRANGE", {key, s, e}, std::move(cb));
    }

    void llen(std::string_view key, AsyncCb cb) {
        command("LLEN", {key}, std::move(cb));
    }

    // ---- Set commands ----

    void sadd(std::string_view key, std::string_view member, AsyncCb cb) {
        command("SADD", {key, member}, std::move(cb));
    }

    /// SADD multiple members.
    void sadd(std::string_view key, const std::vector<std::string>& members, AsyncCb cb) {
        std::vector<std::string_view> args;
        args.reserve(1 + members.size());
        args.emplace_back(key);
        for (auto& m : members) args.emplace_back(m);
        command("SADD", args, std::move(cb));
    }

    void srem(std::string_view key, std::string_view member, AsyncCb cb) {
        command("SREM", {key, member}, std::move(cb));
    }

    /// SREM multiple members.
    void srem(std::string_view key, const std::vector<std::string>& members, AsyncCb cb) {
        std::vector<std::string_view> args;
        args.reserve(1 + members.size());
        args.emplace_back(key);
        for (auto& m : members) args.emplace_back(m);
        command("SREM", args, std::move(cb));
    }

    void smembers(std::string_view key, AsyncCb cb) {
        command("SMEMBERS", {key}, std::move(cb));
    }

    void sismember(std::string_view key, std::string_view member, AsyncCb cb) {
        command("SISMEMBER", {key, member}, std::move(cb));
    }

    /// SCARD: get number of members in set.
    void scard(std::string_view key, AsyncCb cb) {
        command("SCARD", {key}, std::move(cb));
    }

    /// SPOP: remove and return random member(s).
    void spop(std::string_view key, AsyncCb cb) {
        command("SPOP", {key}, std::move(cb));
    }

    /// SPOP with count.
    void spop(std::string_view key, size_t count, AsyncCb cb) {
        auto cnt = std::to_string(count);
        command("SPOP", {key, cnt}, std::move(cb));
    }

    /// SRANDMEMBER: get random member(s) without removing.
    void srandmember(std::string_view key, AsyncCb cb) {
        command("SRANDMEMBER", {key}, std::move(cb));
    }

    /// SRANDMEMBER with count. Negative count allows duplicates.
    void srandmember(std::string_view key, int64_t count, AsyncCb cb) {
        auto cnt = std::to_string(count);
        command("SRANDMEMBER", {key, cnt}, std::move(cb));
    }

    /// SMISMEMBER: check multiple members at once (Redis 6.2+). Returns array of 0/1.
    void smismember(std::string_view key, const std::vector<std::string>& members, AsyncCb cb) {
        std::vector<std::string_view> args;
        args.reserve(1 + members.size());
        args.emplace_back(key);
        for (auto& m : members) args.emplace_back(m);
        command("SMISMEMBER", args, std::move(cb));
    }

    /// SDIFF: return members in first set not in other sets.
    void sdiff(const std::vector<std::string>& keys, AsyncCb cb) {
        std::vector<std::string_view> args;
        args.reserve(keys.size());
        for (auto& k : keys) args.emplace_back(k);
        command("SDIFF", args, std::move(cb));
    }

    /// SINTER: return intersection of all given sets.
    void sinter(const std::vector<std::string>& keys, AsyncCb cb) {
        std::vector<std::string_view> args;
        args.reserve(keys.size());
        for (auto& k : keys) args.emplace_back(k);
        command("SINTER", args, std::move(cb));
    }

    /// SUNION: return union of all given sets.
    void sunion(const std::vector<std::string>& keys, AsyncCb cb) {
        std::vector<std::string_view> args;
        args.reserve(keys.size());
        for (auto& k : keys) args.emplace_back(k);
        command("SUNION", args, std::move(cb));
    }

    /// SDIFFSTORE: store result of SDIFF into destination.
    void sdiffstore(std::string_view destination, const std::vector<std::string>& keys, AsyncCb cb) {
        std::vector<std::string_view> args;
        args.reserve(1 + keys.size());
        args.emplace_back(destination);
        for (auto& k : keys) args.emplace_back(k);
        command("SDIFFSTORE", args, std::move(cb));
    }

    /// SINTERSTORE: store result of SINTER into destination.
    void sinterstore(std::string_view destination, const std::vector<std::string>& keys, AsyncCb cb) {
        std::vector<std::string_view> args;
        args.reserve(1 + keys.size());
        args.emplace_back(destination);
        for (auto& k : keys) args.emplace_back(k);
        command("SINTERSTORE", args, std::move(cb));
    }

    /// SUNIONSTORE: store result of SUNION into destination.
    void sunionstore(std::string_view destination, const std::vector<std::string>& keys, AsyncCb cb) {
        std::vector<std::string_view> args;
        args.reserve(1 + keys.size());
        args.emplace_back(destination);
        for (auto& k : keys) args.emplace_back(k);
        command("SUNIONSTORE", args, std::move(cb));
    }

    /// SSCAN: incrementally iterate set members.
    void sscan(std::string_view key, uint64_t cursor, std::string_view pattern, size_t count, AsyncCb cb) {
        auto cur_s = std::to_string(cursor);
        auto cnt_s = std::to_string(count);
        std::vector<std::string_view> args = {key, cur_s};
        if (!pattern.empty()) { args.emplace_back("MATCH"); args.emplace_back(pattern); }
        if (count > 0) { args.emplace_back("COUNT"); args.emplace_back(cnt_s); }
        command("SSCAN", args, std::move(cb));
    }

    // ---- Key commands ----

    /// KEYS pattern: returns all keys matching the glob pattern.
    /// WARNING: O(N) — use only for debugging / small datasets.
    void keys(std::string_view pattern, AsyncCb cb) {
        command("KEYS", {pattern}, std::move(cb));
    }

    /// SCAN: incrementally iterate keys. Returns [cursor, [key, key, ...]].
    void scan(uint64_t cursor, std::string_view pattern, size_t count, AsyncCb cb) {
        auto cur_s = std::to_string(cursor);
        auto cnt_s = std::to_string(count);
        std::vector<std::string_view> args = {cur_s};
        if (!pattern.empty()) { args.emplace_back("MATCH"); args.emplace_back(pattern); }
        if (count > 0) { args.emplace_back("COUNT"); args.emplace_back(cnt_s); }
        command("SCAN", args, std::move(cb));
    }

    /// RANDOMKEY: return a random key from the database.
    void randomkey(AsyncCb cb) {
        command("RANDOMKEY", {}, std::move(cb));
    }

    /// RENAME key to newkey.
    void rename(std::string_view key, std::string_view newkey, AsyncCb cb) {
        command("RENAME", {key, newkey}, std::move(cb));
    }

    /// RENAMENX: rename only if newkey does not exist. Returns 1 on success, 0 if newkey exists.
    void renamenx(std::string_view key, std::string_view newkey, AsyncCb cb) {
        command("RENAMENX", {key, newkey}, std::move(cb));
    }

    /// TYPE: returns the type of the value at key as a string.
    void type(std::string_view key, AsyncCb cb) {
        command("TYPE", {key}, std::move(cb));
    }

    /// PERSIST: remove TTL from a key. Returns 1 if TTL was removed.
    void persist(std::string_view key, AsyncCb cb) {
        command("PERSIST", {key}, std::move(cb));
    }

    /// PEXPIRE: set TTL in milliseconds.
    void pexpire(std::string_view key, uint64_t milliseconds, AsyncCb cb) {
        auto ms = std::to_string(milliseconds);
        command("PEXPIRE", {key, ms}, std::move(cb));
    }

    /// PTTL: get remaining TTL in milliseconds.
    void pttl(std::string_view key, AsyncCb cb) {
        command("PTTL", {key}, std::move(cb));
    }

    /// UNLINK: async version of DEL (non-blocking in Redis).
    void unlink(std::string_view key, AsyncCb cb) {
        command("UNLINK", {key}, std::move(cb));
    }

    /// UNLINK multiple keys.
    void unlink(const std::vector<std::string>& keys, AsyncCb cb) {
        std::vector<std::string_view> args;
        args.reserve(keys.size());
        for (auto& k : keys) args.emplace_back(k);
        command("UNLINK", args, std::move(cb));
    }

    /// DUMP: serialize the value at key.
    void dump(std::string_view key, AsyncCb cb) {
        command("DUMP", {key}, std::move(cb));
    }

    // ---- Server / Database commands ----

    /// FLUSHDB: remove all keys from the current database.
    void flushdb(AsyncCb cb) {
        command("FLUSHDB", {}, std::move(cb));
    }

    /// FLUSHDB ASYNC: non-blocking flush.
    void flushdb_async(AsyncCb cb) {
        command("FLUSHDB", {"ASYNC"}, std::move(cb));
    }

    /// FLUSHALL: remove all keys from all databases.
    void flushall(AsyncCb cb) {
        command("FLUSHALL", {}, std::move(cb));
    }

    /// FLUSHALL ASYNC: non-blocking flush all.
    void flushall_async(AsyncCb cb) {
        command("FLUSHALL", {"ASYNC"}, std::move(cb));
    }

    /// DBSIZE: return the number of keys in the current database.
    void dbsize(AsyncCb cb) {
        command("DBSIZE", {}, std::move(cb));
    }

    /// INFO: return server info. section="" returns all.
    void info(std::string_view section, AsyncCb cb) {
        if (section.empty())
            command("INFO", {}, std::move(cb));
        else
            command("INFO", {section}, std::move(cb));
    }

    // ---- Sorted Set (ZSet) commands ----

    /// ZADD: add member with score. Returns number of new elements added.
    void zadd(std::string_view key, double score, std::string_view member, AsyncCb cb) {
        auto sc = parse_detail::fmt_double(score);
        command("ZADD", {key, sc, member}, std::move(cb));
    }

    /// ZADD multiple members: scores_and_members = {score1, member1, score2, member2, ...}
    void zadd(std::string_view key, const std::vector<std::pair<double, std::string>>& members, AsyncCb cb) {
        std::vector<std::string> score_strs;
        score_strs.reserve(members.size());
        for (auto& [score, member] : members)
            score_strs.push_back(parse_detail::fmt_double(score));

        std::vector<std::string_view> args;
        args.reserve(1 + members.size() * 2);
        args.emplace_back(key);
        for (size_t i = 0; i < members.size(); ++i) {
            args.emplace_back(score_strs[i]);
            args.emplace_back(members[i].second);
        }
        command("ZADD", args, std::move(cb));
    }

    /// ZADD with options (NX/XX/GT/LT/CH).
    void zadd(std::string_view key, std::string_view options,
              const std::vector<std::pair<double, std::string>>& members, AsyncCb cb) {
        std::vector<std::string> score_strs;
        score_strs.reserve(members.size());
        for (auto& [score, member] : members)
            score_strs.push_back(parse_detail::fmt_double(score));

        std::vector<std::string_view> args;
        args.reserve(2 + members.size() * 2);
        args.emplace_back(key);
        args.emplace_back(options);
        for (size_t i = 0; i < members.size(); ++i) {
            args.emplace_back(score_strs[i]);
            args.emplace_back(members[i].second);
        }
        command("ZADD", args, std::move(cb));
    }

    /// ZSCORE: get score of member.
    void zscore(std::string_view key, std::string_view member, AsyncCb cb) {
        command("ZSCORE", {key, member}, std::move(cb));
    }

    /// ZRANK: get rank (0-based) of member in ascending order.
    void zrank(std::string_view key, std::string_view member, AsyncCb cb) {
        command("ZRANK", {key, member}, std::move(cb));
    }

    /// ZREVRANK: get rank (0-based) of member in descending order.
    void zrevrank(std::string_view key, std::string_view member, AsyncCb cb) {
        command("ZREVRANK", {key, member}, std::move(cb));
    }

    /// ZCARD: get the number of members in a sorted set.
    void zcard(std::string_view key, AsyncCb cb) {
        command("ZCARD", {key}, std::move(cb));
    }

    /// ZCOUNT: count members with scores in [min, max].
    void zcount(std::string_view key, std::string_view min, std::string_view max, AsyncCb cb) {
        command("ZCOUNT", {key, min, max}, std::move(cb));
    }

    /// ZINCRBY: increment score of member by increment. Returns new score as string.
    void zincrby(std::string_view key, double increment, std::string_view member, AsyncCb cb) {
        auto inc = parse_detail::fmt_double(increment);
        command("ZINCRBY", {key, inc, member}, std::move(cb));
    }

    /// ZREM: remove one or more members. Returns number removed.
    void zrem(std::string_view key, const std::vector<std::string>& members, AsyncCb cb) {
        std::vector<std::string_view> args;
        args.reserve(1 + members.size());
        args.emplace_back(key);
        for (auto& m : members) args.emplace_back(m);
        command("ZREM", args, std::move(cb));
    }

    /// ZREM single member.
    void zrem(std::string_view key, std::string_view member, AsyncCb cb) {
        command("ZREM", {key, member}, std::move(cb));
    }

    /// ZRANGE: get members by rank [start, stop]. Returns array of members.
    void zrange(std::string_view key, int64_t start, int64_t stop, AsyncCb cb) {
        auto s = std::to_string(start), e = std::to_string(stop);
        command("ZRANGE", {key, s, e}, std::move(cb));
    }

    /// ZRANGE WITHSCORES: returns [member, score, member, score, ...].
    void zrange_withscores(std::string_view key, int64_t start, int64_t stop, AsyncCb cb) {
        auto s = std::to_string(start), e = std::to_string(stop);
        command("ZRANGE", {key, s, e, "WITHSCORES"}, std::move(cb));
    }

    /// ZREVRANGE: get members by rank in descending order [start, stop].
    void zrevrange(std::string_view key, int64_t start, int64_t stop, AsyncCb cb) {
        auto s = std::to_string(start), e = std::to_string(stop);
        command("ZREVRANGE", {key, s, e}, std::move(cb));
    }

    /// ZREVRANGE WITHSCORES.
    void zrevrange_withscores(std::string_view key, int64_t start, int64_t stop, AsyncCb cb) {
        auto s = std::to_string(start), e = std::to_string(stop);
        command("ZREVRANGE", {key, s, e, "WITHSCORES"}, std::move(cb));
    }

    /// ZRANGEBYSCORE: get members with scores in [min, max].
    void zrangebyscore(std::string_view key, std::string_view min, std::string_view max, AsyncCb cb) {
        command("ZRANGEBYSCORE", {key, min, max}, std::move(cb));
    }

    /// ZRANGEBYSCORE with WITHSCORES.
    void zrangebyscore_withscores(std::string_view key, std::string_view min, std::string_view max, AsyncCb cb) {
        command("ZRANGEBYSCORE", {key, min, max, "WITHSCORES"}, std::move(cb));
    }

    /// ZRANGEBYSCORE with LIMIT.
    void zrangebyscore(std::string_view key, std::string_view min, std::string_view max,
                       int64_t offset, int64_t count, AsyncCb cb) {
        auto off_s = std::to_string(offset), cnt_s = std::to_string(count);
        command("ZRANGEBYSCORE", {key, min, max, "LIMIT", off_s, cnt_s}, std::move(cb));
    }

    /// ZRANGEBYSCORE with WITHSCORES and LIMIT.
    void zrangebyscore_withscores(std::string_view key, std::string_view min, std::string_view max,
                                  int64_t offset, int64_t count, AsyncCb cb) {
        auto off_s = std::to_string(offset), cnt_s = std::to_string(count);
        std::vector<std::string_view> args = {key, min, max, "WITHSCORES", "LIMIT", off_s, cnt_s};
        command("ZRANGEBYSCORE", args, std::move(cb));
    }

    /// ZREVRANGEBYSCORE: get members with scores in [max, min] (descending).
    void zrevrangebyscore(std::string_view key, std::string_view max, std::string_view min, AsyncCb cb) {
        command("ZREVRANGEBYSCORE", {key, max, min}, std::move(cb));
    }

    /// ZREVRANGEBYSCORE with WITHSCORES.
    void zrevrangebyscore_withscores(std::string_view key, std::string_view max, std::string_view min, AsyncCb cb) {
        command("ZREVRANGEBYSCORE", {key, max, min, "WITHSCORES"}, std::move(cb));
    }

    /// ZREVRANGEBYSCORE with LIMIT.
    void zrevrangebyscore(std::string_view key, std::string_view max, std::string_view min,
                          int64_t offset, int64_t count, AsyncCb cb) {
        auto off_s = std::to_string(offset), cnt_s = std::to_string(count);
        command("ZREVRANGEBYSCORE", {key, max, min, "LIMIT", off_s, cnt_s}, std::move(cb));
    }

    /// ZREVRANGEBYSCORE with WITHSCORES and LIMIT.
    void zrevrangebyscore_withscores(std::string_view key, std::string_view max, std::string_view min,
                                     int64_t offset, int64_t count, AsyncCb cb) {
        auto off_s = std::to_string(offset), cnt_s = std::to_string(count);
        std::vector<std::string_view> args = {key, max, min, "WITHSCORES", "LIMIT", off_s, cnt_s};
        command("ZREVRANGEBYSCORE", args, std::move(cb));
    }

    /// ZRANGEBYLEX: get members by lexicographic range.
    void zrangebylex(std::string_view key, std::string_view min, std::string_view max, AsyncCb cb) {
        command("ZRANGEBYLEX", {key, min, max}, std::move(cb));
    }

    /// ZRANGEBYLEX with LIMIT.
    void zrangebylex(std::string_view key, std::string_view min, std::string_view max,
                     int64_t offset, int64_t count, AsyncCb cb) {
        auto off_s = std::to_string(offset), cnt_s = std::to_string(count);
        command("ZRANGEBYLEX", {key, min, max, "LIMIT", off_s, cnt_s}, std::move(cb));
    }

    /// ZREVRANGEBYLEX: get members by lex range in reverse order.
    void zrevrangebylex(std::string_view key, std::string_view max, std::string_view min, AsyncCb cb) {
        command("ZREVRANGEBYLEX", {key, max, min}, std::move(cb));
    }

    /// ZREVRANGEBYLEX with LIMIT.
    void zrevrangebylex(std::string_view key, std::string_view max, std::string_view min,
                        int64_t offset, int64_t count, AsyncCb cb) {
        auto off_s = std::to_string(offset), cnt_s = std::to_string(count);
        command("ZREVRANGEBYLEX", {key, max, min, "LIMIT", off_s, cnt_s}, std::move(cb));
    }

    /// ZLEXCOUNT: count members in lexicographic range.
    void zlexcount(std::string_view key, std::string_view min, std::string_view max, AsyncCb cb) {
        command("ZLEXCOUNT", {key, min, max}, std::move(cb));
    }

    /// ZREMRANGEBYRANK: remove members by rank [start, stop].
    void zremrangebyrank(std::string_view key, int64_t start, int64_t stop, AsyncCb cb) {
        auto s = std::to_string(start), e = std::to_string(stop);
        command("ZREMRANGEBYRANK", {key, s, e}, std::move(cb));
    }

    /// ZREMRANGEBYSCORE: remove members by score [min, max].
    void zremrangebyscore(std::string_view key, std::string_view min, std::string_view max, AsyncCb cb) {
        command("ZREMRANGEBYSCORE", {key, min, max}, std::move(cb));
    }

    /// ZREMRANGEBYLEX: remove members by lex range.
    void zremrangebylex(std::string_view key, std::string_view min, std::string_view max, AsyncCb cb) {
        command("ZREMRANGEBYLEX", {key, min, max}, std::move(cb));
    }

    /// ZPOPMIN: remove and return the member with the lowest score.
    void zpopmin(std::string_view key, size_t count, AsyncCb cb) {
        if (count <= 1)
            command("ZPOPMIN", {key}, std::move(cb));
        else {
            auto cnt = std::to_string(count);
            command("ZPOPMIN", {key, cnt}, std::move(cb));
        }
    }

    /// ZPOPMAX: remove and return the member with the highest score.
    void zpopmax(std::string_view key, size_t count, AsyncCb cb) {
        if (count <= 1)
            command("ZPOPMAX", {key}, std::move(cb));
        else {
            auto cnt = std::to_string(count);
            command("ZPOPMAX", {key, cnt}, std::move(cb));
        }
    }

    /// ZUNIONSTORE: store union of sorted sets into destination.
    void zunionstore(std::string_view destination, const std::vector<std::string>& keys, AsyncCb cb) {
        auto numkeys = std::to_string(keys.size());
        std::vector<std::string_view> args;
        args.reserve(2 + keys.size());
        args.emplace_back(destination);
        args.emplace_back(numkeys);
        for (auto& k : keys) args.emplace_back(k);
        command("ZUNIONSTORE", args, std::move(cb));
    }

    /// ZUNIONSTORE with WEIGHTS and/or AGGREGATE options.
    void zunionstore(std::string_view destination, const std::vector<std::string>& keys,
                     const std::vector<double>& weights, std::string_view aggregate, AsyncCb cb) {
        auto numkeys = std::to_string(keys.size());
        std::vector<std::string> weight_strs;
        std::vector<std::string_view> args;
        args.reserve(4 + keys.size() + weights.size());
        args.emplace_back(destination);
        args.emplace_back(numkeys);
        for (auto& k : keys) args.emplace_back(k);
        if (!weights.empty()) {
            weight_strs.reserve(weights.size());
            for (auto w : weights) weight_strs.push_back(parse_detail::fmt_double(w));
            args.emplace_back("WEIGHTS");
            for (auto& ws : weight_strs) args.emplace_back(ws);
        }
        if (!aggregate.empty()) { args.emplace_back("AGGREGATE"); args.emplace_back(aggregate); }
        command("ZUNIONSTORE", args, std::move(cb));
    }

    /// ZINTERSTORE: store intersection of sorted sets into destination.
    void zinterstore(std::string_view destination, const std::vector<std::string>& keys, AsyncCb cb) {
        auto numkeys = std::to_string(keys.size());
        std::vector<std::string_view> args;
        args.reserve(2 + keys.size());
        args.emplace_back(destination);
        args.emplace_back(numkeys);
        for (auto& k : keys) args.emplace_back(k);
        command("ZINTERSTORE", args, std::move(cb));
    }

    /// ZINTERSTORE with WEIGHTS and/or AGGREGATE options.
    void zinterstore(std::string_view destination, const std::vector<std::string>& keys,
                     const std::vector<double>& weights, std::string_view aggregate, AsyncCb cb) {
        auto numkeys = std::to_string(keys.size());
        std::vector<std::string> weight_strs;
        std::vector<std::string_view> args;
        args.reserve(4 + keys.size() + weights.size());
        args.emplace_back(destination);
        args.emplace_back(numkeys);
        for (auto& k : keys) args.emplace_back(k);
        if (!weights.empty()) {
            weight_strs.reserve(weights.size());
            for (auto w : weights) weight_strs.push_back(parse_detail::fmt_double(w));
            args.emplace_back("WEIGHTS");
            for (auto& ws : weight_strs) args.emplace_back(ws);
        }
        if (!aggregate.empty()) { args.emplace_back("AGGREGATE"); args.emplace_back(aggregate); }
        command("ZINTERSTORE", args, std::move(cb));
    }

    /// ZSCAN: incrementally iterate sorted set. Returns [cursor, [member, score, ...]].
    void zscan(std::string_view key, uint64_t cursor, std::string_view pattern, size_t count, AsyncCb cb) {
        auto cur_s = std::to_string(cursor);
        auto cnt_s = std::to_string(count);
        std::vector<std::string_view> args = {key, cur_s};
        if (!pattern.empty()) { args.emplace_back("MATCH"); args.emplace_back(pattern); }
        if (count > 0) { args.emplace_back("COUNT"); args.emplace_back(cnt_s); }
        command("ZSCAN", args, std::move(cb));
    }

    // ---- Lua scripting ----

    /// EVAL: execute a Lua script server-side.
    /// keys: Redis keys accessed by the script (KEYS[1], KEYS[2], ...).
    /// argv: additional arguments (ARGV[1], ARGV[2], ...).
    void eval(std::string_view script, const std::vector<std::string>& keys,
              const std::vector<std::string>& argv, AsyncCb cb) {
        auto numkeys = std::to_string(keys.size());
        std::vector<std::string_view> args;
        args.reserve(2 + keys.size() + argv.size());
        args.emplace_back(script);
        args.emplace_back(numkeys);
        for (auto& k : keys) args.emplace_back(k);
        for (auto& a : argv) args.emplace_back(a);
        command("EVAL", args, std::move(cb));
    }

    /// EVALSHA: execute a cached Lua script by SHA1 hash.
    void evalsha(std::string_view sha1, const std::vector<std::string>& keys,
                 const std::vector<std::string>& argv, AsyncCb cb) {
        auto numkeys = std::to_string(keys.size());
        std::vector<std::string_view> args;
        args.reserve(2 + keys.size() + argv.size());
        args.emplace_back(sha1);
        args.emplace_back(numkeys);
        for (auto& k : keys) args.emplace_back(k);
        for (auto& a : argv) args.emplace_back(a);
        command("EVALSHA", args, std::move(cb));
    }

    /// SCRIPT LOAD: load a script into the script cache. Returns the SHA1 hash.
    void script_load(std::string_view script, AsyncCb cb) {
        command("SCRIPT", {"LOAD", script}, std::move(cb));
    }

    /// SCRIPT EXISTS: check if scripts exist in cache. Returns array of 0/1.
    void script_exists(const std::vector<std::string>& sha1s, AsyncCb cb) {
        std::vector<std::string_view> args;
        args.reserve(1 + sha1s.size());
        args.emplace_back("EXISTS");
        for (auto& s : sha1s) args.emplace_back(s);
        command("SCRIPT", args, std::move(cb));
    }

    /// SCRIPT FLUSH: remove all scripts from cache.
    void script_flush(AsyncCb cb) {
        command("SCRIPT", {"FLUSH"}, std::move(cb));
    }

    // ---- Pub/Sub (publish only) ----

    /// PUBLISH: publish a message to a channel. Returns number of subscribers that received it.
    void publish(std::string_view channel, std::string_view message, AsyncCb cb) {
        command("PUBLISH", {channel, message}, std::move(cb));
    }

    // ---- Generic command ----

    /// Zero-copy fast path: accepts string_view arguments directly.
    /// Avoids std::string construction and vector heap allocation for small arg counts.
    /// timeout_ms: per-command timeout in milliseconds (0 = no timeout).
    void command(std::string_view cmd, std::initializer_list<std::string_view> args,
                 AsyncCb cb, uint64_t timeout_ms) {
        // Stack-based arrays for typical Redis commands (≤8 args covers >95% of calls)
        constexpr size_t kStackLimit = 8;
        const size_t n = args.size();

        if (n <= kStackLimit) {
            std::array<const uint8_t*, kStackLimit> ptrs_buf;
            std::array<size_t, kStackLimit> lens_buf;
            size_t i = 0;
            for (auto sv : args) {
                ptrs_buf[i] = reinterpret_cast<const uint8_t*>(sv.data());
                lens_buf[i] = sv.size();
                ++i;
            }
            auto* ctx = detail::make_ctx(std::move(cb));
            if (!redisx_command_async(handle_,
                    reinterpret_cast<const uint8_t*>(cmd.data()), cmd.size(),
                    ptrs_buf.data(), lens_buf.data(), n, timeout_ms,
                    detail::async_trampoline, ctx)) {
                static_cast<detail::AsyncCtx*>(ctx)->cb(std::make_shared<AsyncResult>(AsyncResult{"submit failed", {}}));
                delete static_cast<detail::AsyncCtx*>(ctx);
            }
        } else {
            // Fallback for large arg lists — single allocation for both arrays
            std::vector<const uint8_t*> ptrs(n);
            std::vector<size_t> lens(n);
            size_t i = 0;
            for (auto sv : args) {
                ptrs[i] = reinterpret_cast<const uint8_t*>(sv.data());
                lens[i] = sv.size();
                ++i;
            }
            auto* ctx = detail::make_ctx(std::move(cb));
            if (!redisx_command_async(handle_,
                    reinterpret_cast<const uint8_t*>(cmd.data()), cmd.size(),
                    ptrs.data(), lens.data(), n, timeout_ms,
                    detail::async_trampoline, ctx)) {
                static_cast<detail::AsyncCtx*>(ctx)->cb(std::make_shared<AsyncResult>(AsyncResult{"submit failed", {}}));
                delete static_cast<detail::AsyncCtx*>(ctx);
            }
        }
    }

    /// Overload without explicit timeout (uses instance default timeout_ms_).
    void command(std::string_view cmd, std::initializer_list<std::string_view> args, AsyncCb cb) {
        command(cmd, args, std::move(cb), timeout_ms_);
    }

    /// Overload for pre-built vector of string_view (dynamic arg lists).
    /// timeout_ms: per-command timeout in milliseconds (0 = no timeout).
    void command(std::string_view cmd, const std::vector<std::string_view>& args,
                 AsyncCb cb, uint64_t timeout_ms) {
        const size_t n = args.size();
        std::vector<const uint8_t*> ptrs(n);
        std::vector<size_t> lens(n);
        for (size_t i = 0; i < n; ++i) {
            ptrs[i] = reinterpret_cast<const uint8_t*>(args[i].data());
            lens[i] = args[i].size();
        }
        auto* ctx = detail::make_ctx(std::move(cb));
        if (!redisx_command_async(handle_,
                reinterpret_cast<const uint8_t*>(cmd.data()), cmd.size(),
                ptrs.data(), lens.data(), n, timeout_ms,
                detail::async_trampoline, ctx)) {
            static_cast<detail::AsyncCtx*>(ctx)->cb(std::make_shared<AsyncResult>(AsyncResult{"submit failed", {}}));
            delete static_cast<detail::AsyncCtx*>(ctx);
        }
    }

    /// Overload without explicit timeout (uses instance default timeout_ms_).
    void command(std::string_view cmd, const std::vector<std::string_view>& args, AsyncCb cb) {
        command(cmd, args, std::move(cb), timeout_ms_);
    }


    // ---- Stream commands ----

    void xadd(std::string_view key, std::string_view id,
              const std::vector<std::string>& fields, AsyncCb cb) {
        std::vector<std::string_view> args;
        args.reserve(2 + fields.size());
        args.emplace_back(key);
        args.emplace_back(id);
        for (auto& f : fields) args.emplace_back(f);
        command("XADD", args, std::move(cb));
    }

    /// XADD with trimming options.
    struct XAddOptions {
        bool nomkstream_ = false;
        std::string trim_strategy_;  // "MAXLEN" or "MINID"
        std::string trim_threshold_;
        bool approx_ = false;

        XAddOptions& maxlen(size_t len, bool approx = false) {
            trim_strategy_ = "MAXLEN"; trim_threshold_ = std::to_string(len); approx_ = approx; return *this;
        }
        XAddOptions& minid(std::string_view id, bool approx = false) {
            trim_strategy_ = "MINID"; trim_threshold_ = std::string(id); approx_ = approx; return *this;
        }
        XAddOptions& no_mkstream() { nomkstream_ = true; return *this; }
    };

    void xadd(std::string_view key, std::string_view id,
              const std::vector<std::string>& fields, const XAddOptions& opts, AsyncCb cb) {
        std::vector<std::string_view> args;
        args.reserve(6 + fields.size());
        args.emplace_back(key);
        if (opts.nomkstream_) args.emplace_back("NOMKSTREAM");
        if (!opts.trim_strategy_.empty()) {
            args.emplace_back(opts.trim_strategy_);
            if (opts.approx_) args.emplace_back("~");
            args.emplace_back(opts.trim_threshold_);
        }
        args.emplace_back(id);
        for (auto& f : fields) args.emplace_back(f);
        command("XADD", args, std::move(cb));
    }

    void xlen(std::string_view key, AsyncCb cb) {
        command("XLEN", {key}, std::move(cb));
    }

    void xrange(std::string_view key, std::string_view start,
                std::string_view end, size_t count, AsyncCb cb) {
        if (count > 0) {
            auto cnt = std::to_string(count);
            std::vector<std::string_view> args = {key, start, end, "COUNT", cnt};
            command("XRANGE", args, std::move(cb));
        } else {
            command("XRANGE", {key, start, end}, std::move(cb));
        }
    }

    void xrevrange(std::string_view key, std::string_view end,
                   std::string_view start, size_t count, AsyncCb cb) {
        if (count > 0) {
            auto cnt = std::to_string(count);
            std::vector<std::string_view> args = {key, end, start, "COUNT", cnt};
            command("XREVRANGE", args, std::move(cb));
        } else {
            command("XREVRANGE", {key, end, start}, std::move(cb));
        }
    }

    void xread(const std::vector<std::string>& keys,
               const std::vector<std::string>& ids, size_t count, uint64_t block_ms, AsyncCb cb) {
        std::string cnt_s, blk_s;
        std::vector<std::string_view> args;
        args.reserve(5 + keys.size() + ids.size());
        if (count > 0) { cnt_s = std::to_string(count); args.emplace_back("COUNT"); args.emplace_back(cnt_s); }
        if (block_ms > 0) { blk_s = std::to_string(block_ms); args.emplace_back("BLOCK"); args.emplace_back(blk_s); }
        args.emplace_back("STREAMS");
        for (auto& k : keys) args.emplace_back(k);
        for (auto& i : ids) args.emplace_back(i);
        command("XREAD", args, std::move(cb));
    }

    void xgroup_create(std::string_view key, std::string_view group,
                       std::string_view id, bool mkstream, AsyncCb cb) {
        if (mkstream) {
            std::vector<std::string_view> args = {"CREATE", key, group, id, "MKSTREAM"};
            command("XGROUP", args, std::move(cb));
        } else {
            command("XGROUP", {"CREATE", key, group, id}, std::move(cb));
        }
    }

    void xreadgroup(std::string_view group, std::string_view consumer,
                    const std::vector<std::string>& keys, const std::vector<std::string>& ids,
                    size_t count, uint64_t block_ms, bool noack, AsyncCb cb) {
        std::string cnt_s, blk_s;
        std::vector<std::string_view> args;
        args.reserve(7 + keys.size() + ids.size());
        args.emplace_back("GROUP");
        args.emplace_back(group);
        args.emplace_back(consumer);
        if (count > 0) { cnt_s = std::to_string(count); args.emplace_back("COUNT"); args.emplace_back(cnt_s); }
        if (block_ms > 0) { blk_s = std::to_string(block_ms); args.emplace_back("BLOCK"); args.emplace_back(blk_s); }
        if (noack) args.emplace_back("NOACK");
        args.emplace_back("STREAMS");
        for (auto& k : keys) args.emplace_back(k);
        for (auto& i : ids) args.emplace_back(i);
        command("XREADGROUP", args, std::move(cb));
    }

    void xack(std::string_view key, std::string_view group,
              const std::vector<std::string>& ids, AsyncCb cb) {
        std::vector<std::string_view> args;
        args.reserve(2 + ids.size());
        args.emplace_back(key);
        args.emplace_back(group);
        for (auto& i : ids) args.emplace_back(i);
        command("XACK", args, std::move(cb));
    }

    void xdel(std::string_view key, const std::vector<std::string>& ids, AsyncCb cb) {
        std::vector<std::string_view> args;
        args.reserve(1 + ids.size());
        args.emplace_back(key);
        for (auto& i : ids) args.emplace_back(i);
        command("XDEL", args, std::move(cb));
    }

    void xtrim(std::string_view key, std::string_view strategy,
               std::string_view threshold, bool approx, AsyncCb cb) {
        if (approx) {
            std::vector<std::string_view> args = {key, strategy, "~", threshold};
            command("XTRIM", args, std::move(cb));
        } else {
            command("XTRIM", {key, strategy, threshold}, std::move(cb));
        }
    }

    // ---- Pipeline ----

    class Pipeline {
    public:
        Pipeline() : pipe_(redisx_pipeline_new()) {}
        ~Pipeline() { if (pipe_) redisx_pipeline_free(pipe_); }
        Pipeline(Pipeline&& o) noexcept : pipe_(o.pipe_) { o.pipe_ = nullptr; }
        Pipeline& operator=(Pipeline&& o) noexcept {
            if (this != &o) { if (pipe_) redisx_pipeline_free(pipe_); pipe_ = o.pipe_; o.pipe_ = nullptr; }
            return *this;
        }
        Pipeline(const Pipeline&) = delete;
        Pipeline& operator=(const Pipeline&) = delete;

        Pipeline& get(std::string_view key) {
            cmd("GET", {key});
            return *this;
        }

        Pipeline& set(std::string_view key, std::string_view value) {
            cmd("SET", {key, value});
            return *this;
        }

        Pipeline& cmd(std::string_view command, std::initializer_list<std::string_view> args) {
            std::vector<const uint8_t*> ptrs;
            std::vector<size_t> lens;
            ptrs.reserve(args.size());
            lens.reserve(args.size());
            for (const auto& a : args) {
                ptrs.push_back(reinterpret_cast<const uint8_t*>(a.data()));
                lens.push_back(a.size());
            }
            redisx_pipeline_cmd(pipe_,
                reinterpret_cast<const uint8_t*>(command.data()), command.size(),
                ptrs.data(), lens.data(), ptrs.size());
            return *this;
        }

        RedisPipeline* release() { auto* p = pipe_; pipe_ = nullptr; return p; }

    private:
        RedisPipeline* pipe_;
    };

    struct PipelineResult {
        std::string error;
        std::vector<RedisValue> values;
        std::shared_ptr<void> storage_;

        bool ok() const { return error.empty(); }
        bool has_error() const { return !error.empty(); }
        size_t size() const { return values.size(); }
        const RedisValue& operator[](size_t i) const { return values[i]; }

        /// Extract the i-th pipeline response into a C++ type.
        /// String views in values are valid for the lifetime of this PipelineResult.
        template <typename T>
        Expected<T> try_get(size_t i) const & noexcept {
            try {
                if (has_error()) return Expected<T>::fail(ExtractError::ClientError, error);
                if (i >= values.size()) return Expected<T>::fail(ExtractError::Nil, "index out of range");
                auto& v = values[i];
                if (v.is_nil()) return Expected<T>::fail(ExtractError::Nil);
                if (v.is_error()) return Expected<T>::fail(ExtractError::ServerError, std::string(v.as_error().msg));
                return Expected<T>(parse<T>(v));
            } catch (const std::exception& e) {
                return Expected<T>::fail(ExtractError::ParseError, e.what());
            } catch (...) {
                return Expected<T>::fail(ExtractError::ParseError, "unknown parse error");
            }
        }

        template <typename T, std::enable_if_t<!detail::contains_string_view<T>::value, int> = 0>
        Expected<T> try_get(size_t i) && noexcept {
            return static_cast<const PipelineResult&>(*this).try_get<T>(i);
        }

        template <typename T, std::enable_if_t<detail::contains_string_view<T>::value, int> = 0>
        Expected<T> try_get(size_t i) && noexcept {
            static_assert(!detail::contains_string_view<T>::value,
                "try_get<T>() where T contains std::string_view cannot be called on a temporary "
                "PipelineResult — the string_view would dangle. "
                "Store the PipelineResult in a named variable first.");
            return Expected<T>::fail(ExtractError::ParseError, "unreachable");
        }

        /// Throwing version: extract i-th response or throw.
        template <typename T>
        T get(size_t i) const {
            if (has_error()) throw std::runtime_error("PipelineResult client error: " + error);
            if (i >= values.size()) throw std::runtime_error("PipelineResult index out of range");
            auto& v = values[i];
            if (v.is_nil()) throw std::runtime_error("PipelineResult[" + std::to_string(i) + "] is nil");
            if (v.is_error()) throw std::runtime_error("Redis server error: " + std::string(v.as_error().msg));
            return parse<T>(v);
        }
    };

    using PipelineResultCb = std::function<void(std::shared_ptr<PipelineResult>)>;

    /// Execute pipeline asynchronously.
    /// timeout_ms: per-pipeline timeout in milliseconds (0 = no timeout).
    void pipeline(std::unique_ptr<Pipeline> pipe, PipelineResultCb cb, uint64_t timeout_ms) {
        auto* ctx = new detail::PipelineCtx{
            [shared_cb = std::move(cb)](RedisxResult* result, uint8_t* error, size_t error_len) {
                if (!result) {
                    std::string msg = (error && error_len > 0)
                        ? std::string(reinterpret_cast<const char*>(error), error_len)
                        : "unknown error";
                    if (error && error_len > 0) redisx_free(error, error_len);
                    shared_cb(std::make_shared<PipelineResult>(PipelineResult{std::move(msg), {}}));
                    return;
                }
                // Storage holds all FFI handles keeping borrowed memory alive
                auto storage = std::make_shared<detail::ResultStorage>();
                storage->handles.push_back(std::make_unique<RedisxResultWrapper>(result));
                auto& br = *storage->handles[0];
                std::vector<RedisValue> values;
                values.reserve(br.size());
                for (size_t i = 0; i < br.size(); ++i)
                    values.push_back(detail::extract_value(br, i, *storage));
                shared_cb(std::make_shared<PipelineResult>(PipelineResult{{}, std::move(values), storage}));
            }
        };

        int32_t ok = redisx_pipeline_execute_async(
            handle_, pipe->release(), timeout_ms,
            detail::pipeline_trampoline, static_cast<void*>(ctx));

        if (!ok) {
            ctx->cb(nullptr, nullptr, 0);
            delete ctx;
        }
    }

    /// Overload without explicit timeout (uses instance default timeout_ms_).
    void pipeline(std::unique_ptr<Pipeline> pipe, PipelineResultCb cb) {
        pipeline(std::move(pipe), std::move(cb), timeout_ms_);
    }

    // ---- Transaction (MULTI/EXEC) ----

    /// Transaction wraps commands in MULTI/EXEC for atomic execution.
    /// Commands are queued and executed atomically on the server.
    ///
    /// Usage:
    ///   auto txn = std::make_unique<Redis::Transaction>();
    ///   txn->set("key1", "val1")
    ///      .set("key2", "val2")
    ///      .incr("counter");
    ///   redis.transaction(std::move(txn), [](TransactionResult tr) {
    ///       if (tr.ok()) {
    ///           // tr[0] = "OK", tr[1] = "OK", tr[2] = new counter value
    ///       }
    ///   });
    class Transaction {
    public:
        Transaction() = default;
        ~Transaction() = default;
        Transaction(Transaction&&) = default;
        Transaction& operator=(Transaction&&) = default;
        Transaction(const Transaction&) = delete;
        Transaction& operator=(const Transaction&) = delete;

        Transaction& get(std::string_view key) { return cmd("GET", {key}); }
        Transaction& set(std::string_view key, std::string_view value) { return cmd("SET", {key, value}); }
        Transaction& del(std::string_view key) { return cmd("DEL", {key}); }
        Transaction& incr(std::string_view key) { return cmd("INCR", {key}); }
        Transaction& decr(std::string_view key) { return cmd("DECR", {key}); }
        Transaction& hset(std::string_view key, std::string_view field, std::string_view value) { return cmd("HSET", {key, field, value}); }
        Transaction& hget(std::string_view key, std::string_view field) { return cmd("HGET", {key, field}); }
        Transaction& lpush(std::string_view key, std::string_view value) { return cmd("LPUSH", {key, value}); }
        Transaction& rpush(std::string_view key, std::string_view value) { return cmd("RPUSH", {key, value}); }
        Transaction& sadd(std::string_view key, std::string_view member) { return cmd("SADD", {key, member}); }
        Transaction& expire(std::string_view key, std::string_view seconds) { return cmd("EXPIRE", {key, seconds}); }

        /// Generic command builder for any Redis command.
        Transaction& cmd(std::string_view command, std::initializer_list<std::string_view> args) {
            commands_.emplace_back(std::string(command), std::vector<std::string>(args.begin(), args.end()));
            return *this;
        }

        size_t size() const { return commands_.size(); }

        /// Set WATCH keys. Used internally by watch_transaction.
        void prepend_watch(const std::vector<std::string>& keys) { watch_keys_ = keys; }

        /// Build and release the pipeline: [WATCH?] MULTI cmd1 cmd2... EXEC
        RedisPipeline* release() {
            auto* pipe = redisx_pipeline_new();

            // WATCH (optional, for watch_transaction)
            if (!watch_keys_.empty()) {
                std::vector<const uint8_t*> ptrs;
                std::vector<size_t> lens;
                ptrs.reserve(watch_keys_.size());
                lens.reserve(watch_keys_.size());
                for (auto& k : watch_keys_) {
                    ptrs.push_back(reinterpret_cast<const uint8_t*>(k.data()));
                    lens.push_back(k.size());
                }
                redisx_pipeline_cmd(pipe,
                    reinterpret_cast<const uint8_t*>("WATCH"), 5,
                    ptrs.data(), lens.data(), ptrs.size());
            }

            // MULTI
            redisx_pipeline_cmd(pipe,
                reinterpret_cast<const uint8_t*>("MULTI"), 5,
                nullptr, nullptr, 0);

            // User commands
            for (auto& [cmd_name, args] : commands_) {
                std::vector<const uint8_t*> ptrs;
                std::vector<size_t> lens;
                ptrs.reserve(args.size());
                lens.reserve(args.size());
                for (auto& a : args) {
                    ptrs.push_back(reinterpret_cast<const uint8_t*>(a.data()));
                    lens.push_back(a.size());
                }
                redisx_pipeline_cmd(pipe,
                    reinterpret_cast<const uint8_t*>(cmd_name.data()), cmd_name.size(),
                    ptrs.data(), lens.data(), ptrs.size());
            }

            // EXEC
            redisx_pipeline_cmd(pipe,
                reinterpret_cast<const uint8_t*>("EXEC"), 4,
                nullptr, nullptr, 0);

            return pipe;
        }

    private:
        std::vector<std::pair<std::string, std::vector<std::string>>> commands_;
        std::vector<std::string> watch_keys_;
    };

    /// Result of a transaction (MULTI/EXEC).
    /// Contains only the values returned inside EXEC (not MULTI/QUEUED responses).
    struct TransactionResult {
        std::string error;
        std::vector<RedisValue> values;   ///< Results from EXEC array
        std::shared_ptr<void> storage_;

        bool ok() const { return error.empty() && !values.empty(); }
        bool has_error() const { return !error.empty(); }
        /// True if EXEC returned nil (transaction was aborted, e.g. WATCH conflict).
        bool aborted() const { return error.empty() && values.empty(); }
        size_t size() const { return values.size(); }
        const RedisValue& operator[](size_t i) const { return values[i]; }

        template <typename T>
        Expected<T> try_get(size_t i) const & noexcept {
            try {
                if (has_error()) return Expected<T>::fail(ExtractError::ClientError, error);
                if (aborted()) return Expected<T>::fail(ExtractError::Nil, "transaction aborted");
                if (i >= values.size()) return Expected<T>::fail(ExtractError::Nil, "index out of range");
                auto& v = values[i];
                if (v.is_nil()) return Expected<T>::fail(ExtractError::Nil);
                if (v.is_error()) return Expected<T>::fail(ExtractError::ServerError, std::string(v.as_error().msg));
                return Expected<T>(parse<T>(v));
            } catch (const std::exception& e) {
                return Expected<T>::fail(ExtractError::ParseError, e.what());
            } catch (...) {
                return Expected<T>::fail(ExtractError::ParseError, "unknown parse error");
            }
        }

        template <typename T, std::enable_if_t<!detail::contains_string_view<T>::value, int> = 0>
        Expected<T> try_get(size_t i) && noexcept {
            return static_cast<const TransactionResult&>(*this).try_get<T>(i);
        }

        template <typename T, std::enable_if_t<detail::contains_string_view<T>::value, int> = 0>
        Expected<T> try_get(size_t i) && noexcept {
            static_assert(!detail::contains_string_view<T>::value,
                "try_get<T>() where T contains std::string_view cannot be called on a temporary "
                "TransactionResult — the string_view would dangle. "
                "Store the TransactionResult in a named variable first.");
            return Expected<T>::fail(ExtractError::ParseError, "unreachable");
        }

        template <typename T>
        T get(size_t i) const {
            if (has_error()) throw std::runtime_error("TransactionResult client error: " + error);
            if (aborted()) throw std::runtime_error("Transaction was aborted");
            if (i >= values.size()) throw std::runtime_error("TransactionResult index out of range");
            auto& v = values[i];
            if (v.is_nil()) throw std::runtime_error("TransactionResult[" + std::to_string(i) + "] is nil");
            if (v.is_error()) throw std::runtime_error("Redis server error: " + std::string(v.as_error().msg));
            return parse<T>(v);
        }
    };

    using TransactionResultCb = std::function<void(std::shared_ptr<TransactionResult>)>;

    /// Execute a transaction (MULTI/EXEC) asynchronously.
    /// The pipeline sends: MULTI, cmd1, cmd2, ..., EXEC
    /// The callback receives only the EXEC result array.
    void transaction(std::unique_ptr<Transaction> txn, TransactionResultCb cb, uint64_t timeout_ms) {
        auto* ctx = new detail::PipelineCtx{
            [shared_cb = std::move(cb)](RedisxResult* result, uint8_t* error, size_t error_len) {
                if (!result) {
                    std::string msg = (error && error_len > 0)
                        ? std::string(reinterpret_cast<const char*>(error), error_len)
                        : "unknown error";
                    if (error && error_len > 0) redisx_free(error, error_len);
                    shared_cb(std::make_shared<TransactionResult>(TransactionResult{std::move(msg), {}}));
                    return;
                }
                auto storage = std::make_shared<detail::ResultStorage>();
                storage->handles.push_back(std::make_unique<RedisxResultWrapper>(result));
                auto& br = *storage->handles[0];

                // Pipeline results: [MULTI_OK, QUEUED1, QUEUED2, ..., EXEC_RESULT]
                // EXEC result is the last element and should be an array.
                size_t total = br.size();
                if (total == 0) {
                    shared_cb(std::make_shared<TransactionResult>(TransactionResult{"empty transaction response", {}}));
                    return;
                }

                // Last element is the EXEC response
                size_t exec_idx = total - 1;
                RedisValue exec_val = detail::extract_value(br, exec_idx, *storage);

                if (exec_val.is_nil()) {
                    // EXEC returns nil when WATCH detects a conflict (transaction aborted)
                    shared_cb(std::make_shared<TransactionResult>(TransactionResult{{}, {}, storage}));
                    return;
                }

                if (exec_val.is_error()) {
                    shared_cb(std::make_shared<TransactionResult>(TransactionResult{std::string(exec_val.as_error().msg), {}, storage}));
                    return;
                }

                if (exec_val.is_array()) {
                    shared_cb(std::make_shared<TransactionResult>(TransactionResult{{}, std::move(exec_val).take_array(), storage}));
                } else {
                    // Unexpected: EXEC didn't return an array
                    shared_cb(std::make_shared<TransactionResult>(TransactionResult{"unexpected EXEC response type", {}}));
                }
            }
        };

        int32_t ok = redisx_pipeline_execute_async(
            handle_, txn->release(), timeout_ms,
            detail::pipeline_trampoline, static_cast<void*>(ctx));

        if (!ok) {
            ctx->cb(nullptr, nullptr, 0);
            delete ctx;
        }
    }

    /// Overload without explicit timeout (uses instance default timeout_ms_).
    void transaction(std::unique_ptr<Transaction> txn, TransactionResultCb cb) {
        transaction(std::move(txn), std::move(cb), timeout_ms_);
    }

    /// Execute a transaction with WATCH keys for optimistic locking.
    /// WATCH + MULTI + commands + EXEC are sent as a single pipeline to guarantee
    /// they execute on the same connection (required for WATCH correctness).
    ///
    /// If any watched key is modified by another client before EXEC, the
    /// transaction is aborted and TransactionResult::aborted() returns true.
    ///
    /// Usage:
    ///   auto txn = std::make_unique<Redis::Transaction>();
    ///   txn->set("key1", "val1").incr("counter");
    ///   redis.watch_transaction({"key1", "counter"}, std::move(txn), [](TransactionResult tr) {
    ///       if (tr.aborted()) { /* WATCH conflict, retry */ }
    ///       else if (tr.ok()) { /* success */ }
    ///   });
    void watch_transaction(const std::vector<std::string>& watch_keys,
                           std::unique_ptr<Transaction> txn,
                           TransactionResultCb cb, uint64_t timeout_ms) {
        // Inject WATCH before MULTI in the transaction's internal pipeline.
        // Transaction holds: [MULTI, cmd1, cmd2, ...]
        // We need:           [WATCH k1 k2..., MULTI, cmd1, cmd2, ..., EXEC]
        // Since we can't prepend to an existing pipeline, we build a new one
        // and replay the transaction's commands. However, Transaction doesn't
        // expose iteration. The pragmatic solution: build a fresh pipeline.
        //
        // NOTE: This is correct because the entire pipeline is sent atomically
        // on a single connection from the pool.
        txn->prepend_watch(watch_keys);

        auto* ctx = new detail::PipelineCtx{
            [shared_cb = std::move(cb)](RedisxResult* result, uint8_t* error, size_t error_len) {
                if (!result) {
                    std::string msg = (error && error_len > 0)
                        ? std::string(reinterpret_cast<const char*>(error), error_len)
                        : "unknown error";
                    if (error && error_len > 0) redisx_free(error, error_len);
                    shared_cb(std::make_shared<TransactionResult>(TransactionResult{std::move(msg), {}}));
                    return;
                }
                auto storage = std::make_shared<detail::ResultStorage>();
                storage->handles.push_back(std::make_unique<RedisxResultWrapper>(result));
                auto& br = *storage->handles[0];

                // Pipeline results: [WATCH_OK, MULTI_OK, QUEUED1, ..., EXEC_RESULT]
                size_t total = br.size();
                if (total == 0) {
                    shared_cb(std::make_shared<TransactionResult>(TransactionResult{"empty transaction response", {}}));
                    return;
                }

                size_t exec_idx = total - 1;
                RedisValue exec_val = detail::extract_value(br, exec_idx, *storage);

                if (exec_val.is_nil()) {
                    shared_cb(std::make_shared<TransactionResult>(TransactionResult{{}, {}, storage}));
                    return;
                }
                if (exec_val.is_error()) {
                    shared_cb(std::make_shared<TransactionResult>(TransactionResult{std::string(exec_val.as_error().msg), {}, storage}));
                    return;
                }
                if (exec_val.is_array()) {
                    shared_cb(std::make_shared<TransactionResult>(TransactionResult{{}, std::move(exec_val).take_array(), storage}));
                } else {
                    shared_cb(std::make_shared<TransactionResult>(TransactionResult{"unexpected EXEC response type", {}}));
                }
            }
        };

        int32_t ok = redisx_pipeline_execute_async(
            handle_, txn->release(), timeout_ms,
            detail::pipeline_trampoline, static_cast<void*>(ctx));

        if (!ok) {
            ctx->cb(nullptr, nullptr, 0);
            delete ctx;
        }
    }

    /// Overload without explicit timeout.
    void watch_transaction(const std::vector<std::string>& watch_keys,
                           std::unique_ptr<Transaction> txn,
                           TransactionResultCb cb) {
        watch_transaction(watch_keys, std::move(txn), std::move(cb), timeout_ms_);
    }

protected:
    Redisx* handle_ = nullptr;
    uint64_t timeout_ms_ = 0;

    /// Tag type for constructing non-owning instances (used by TimedRedis).
    struct NullTag {};
    explicit Redis(NullTag) {}
};

// ============================================================
// TimedRedis: lightweight non-owning proxy with per-command timeout
// ============================================================

/// A non-owning proxy that inherits all Redis command methods but applies
/// a per-command timeout. Created via Redis::timed(ms).
///
/// Example:
///   redis.timed(5000).get("key", cb);       // GET with 5s timeout
///   redis.timed(30000).command("BLPOP", {"list", "0"}, cb);  // BLPOP with 30s timeout
///
/// The proxy borrows the parent Redis instance — do NOT store it beyond the
/// current expression or scope.
class TimedRedis : public Redis {
public:
    TimedRedis(Redis& parent, uint64_t timeout_ms) : Redis(NullTag{}) {
        handle_ = parent.handle();
        timeout_ms_ = timeout_ms;
    }

    // Non-owning: destructor must NOT disconnect.
    ~TimedRedis() override { handle_ = nullptr; }

    TimedRedis(const TimedRedis&) = delete;
    TimedRedis& operator=(const TimedRedis&) = delete;
    TimedRedis(TimedRedis&& o) noexcept : Redis(NullTag{}) {
        handle_ = o.handle_;
        timeout_ms_ = o.timeout_ms_;
        o.handle_ = nullptr;
    }
    TimedRedis& operator=(TimedRedis&&) = delete;
};

inline TimedRedis Redis::timed(uint64_t timeout_ms) {
    return TimedRedis(*this, timeout_ms);
}

// ============================================================
// Subscription: Pub/Sub message receiver
// ============================================================

/// Callback type for received pub/sub messages.
/// channel and payload are valid only for the duration of the callback.
using SubMsgCb = std::function<void(std::string_view channel, std::string_view payload)>;

/// Callback type for subscription disconnect/error notification.
/// error_msg describes why the subscription ended.
/// After this callback fires, the subscription is dead — create a new one to re-subscribe.
using SubErrorCb = std::function<void(std::string_view error_msg)>;

/// RAII handle for an active Redis subscription.
/// Messages are delivered via the callback on an internal thread.
/// Destroying this object stops the subscription.
///
/// Example:
///   auto sub = Subscription::create(redis, {"notifications", "events"},
///       [](std::string_view ch, std::string_view msg) {
///           std::cout << ch << ": " << msg << "\n";
///       },
///       [](std::string_view err) {
///           std::cerr << "subscription lost: " << err << "\n";
///           // re-subscribe here if desired
///       });
///   // ... later, sub goes out of scope or reset → unsubscribes
class Subscription {
public:
    /// Create a subscription to the given channels.
    /// on_error is called once if the subscription disconnects or fails.
    static std::unique_ptr<Subscription> create(
        Redis& redis, const std::vector<std::string>& channels,
        SubMsgCb cb, SubErrorCb on_error = nullptr) {
        auto sub = std::unique_ptr<Subscription>(new Subscription(std::move(cb), std::move(on_error)));
        std::vector<const char*> c_channels;
        c_channels.reserve(channels.size());
        for (auto& ch : channels) c_channels.push_back(ch.c_str());
        sub->handle_ = redisx_subscribe(
            redis.handle(), c_channels.data(), c_channels.size(),
            trampoline, static_cast<void*>(sub.get()));
        if (!sub->handle_) return nullptr;
        return sub;
    }

    ~Subscription() {
        if (handle_) redisx_subscription_free(handle_);
    }

    // Non-movable: the Rust side holds `this` as its callback context, so the
    // object must stay at a fixed address. Always handle it via the
    // unique_ptr returned by create().
    Subscription(const Subscription&) = delete;
    Subscription& operator=(const Subscription&) = delete;
    Subscription(Subscription&&) = delete;
    Subscription& operator=(Subscription&&) = delete;

private:
    explicit Subscription(SubMsgCb cb, SubErrorCb err_cb)
        : cb_(std::move(cb)), error_cb_(std::move(err_cb)) {}

    static void trampoline(void* ctx, int32_t status,
                           const uint8_t* channel, size_t channel_len,
                           const uint8_t* payload, size_t payload_len) {
        auto* self = static_cast<Subscription*>(ctx);
        if (status == 0) {
            std::string_view ch(reinterpret_cast<const char*>(channel), channel_len);
            std::string_view msg(reinterpret_cast<const char*>(payload), payload_len);
            self->cb_(ch, msg);
        } else {
            if (self->error_cb_) {
                std::string_view err(reinterpret_cast<const char*>(payload), payload_len);
                self->error_cb_(err);
            }
        }
    }

    SubMsgCb cb_;
    SubErrorCb error_cb_;
    RedisxSubscription* handle_ = nullptr;
};

/// RAII handle for a pattern-based subscription (PSUBSCRIBE).
/// Same usage as Subscription but matches channels via glob patterns.
///
/// Example:
///   auto psub = PSubscription::create(redis, {"events:*", "notifications:*"},
///       [](std::string_view ch, std::string_view msg) {
///           // ch is the actual channel that matched the pattern
///       },
///       [](std::string_view err) {
///           // handle disconnect
///       });
class PSubscription {
public:
    static std::unique_ptr<PSubscription> create(
        Redis& redis, const std::vector<std::string>& patterns,
        SubMsgCb cb, SubErrorCb on_error = nullptr) {
        auto sub = std::unique_ptr<PSubscription>(new PSubscription(std::move(cb), std::move(on_error)));
        std::vector<const char*> c_patterns;
        c_patterns.reserve(patterns.size());
        for (auto& p : patterns) c_patterns.push_back(p.c_str());
        sub->handle_ = redisx_psubscribe(
            redis.handle(), c_patterns.data(), c_patterns.size(),
            trampoline, static_cast<void*>(sub.get()));
        if (!sub->handle_) return nullptr;
        return sub;
    }

    ~PSubscription() {
        if (handle_) redisx_subscription_free(handle_);
    }

    // Non-movable for the same reason as Subscription: Rust holds `this`.
    PSubscription(const PSubscription&) = delete;
    PSubscription& operator=(const PSubscription&) = delete;
    PSubscription(PSubscription&&) = delete;
    PSubscription& operator=(PSubscription&&) = delete;

private:
    explicit PSubscription(SubMsgCb cb, SubErrorCb err_cb)
        : cb_(std::move(cb)), error_cb_(std::move(err_cb)) {}

    static void trampoline(void* ctx, int32_t status,
                           const uint8_t* channel, size_t channel_len,
                           const uint8_t* payload, size_t payload_len) {
        auto* self = static_cast<PSubscription*>(ctx);
        if (status == 0) {
            std::string_view ch(reinterpret_cast<const char*>(channel), channel_len);
            std::string_view msg(reinterpret_cast<const char*>(payload), payload_len);
            self->cb_(ch, msg);
        } else {
            if (self->error_cb_) {
                std::string_view err(reinterpret_cast<const char*>(payload), payload_len);
                self->error_cb_(err);
            }
        }
    }

    SubMsgCb cb_;
    SubErrorCb error_cb_;
    RedisxSubscription* handle_ = nullptr;
};

} // namespace redisx

#endif // REDISX_HPP
