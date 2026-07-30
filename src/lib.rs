// Allow FFI functions to dereference raw pointers without `unsafe` marker.
// These are extern "C" functions intended to be called from C/C++ — safety
// is the caller's responsibility per the documented contract.
#![allow(clippy::not_unsafe_ptr_arg_deref)]

use redis::aio::ConnectionManager;
use redis::cluster::ClusterClient;
use redis::cluster_async::ClusterConnection;
use redis::{Client, Pipeline};
use std::ffi::CStr;
use std::os::raw::c_char;
use std::ptr;
use std::sync::atomic::{AtomicUsize, AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::runtime::Runtime;
use tokio::time::timeout;

// ============================================================
// Safe helpers
// ============================================================

fn cstr_to_str<'a>(p: *const c_char) -> Option<&'a str> {
    if p.is_null() {
        return None;
    }
    unsafe { CStr::from_ptr(p) }.to_str().ok()
}

fn as_bridge<'a>(handle: *const Redisx) -> Option<&'a Redisx> {
    if handle.is_null() {
        None
    } else {
        Some(unsafe { &*handle })
    }
}

fn as_pipeline<'a>(pipeline: *mut RedisPipeline) -> Option<&'a mut RedisPipeline> {
    if pipeline.is_null() {
        None
    } else {
        Some(unsafe { &mut *pipeline })
    }
}

fn take_box<T>(ptr: *mut T) -> Option<Box<T>> {
    if ptr.is_null() {
        None
    } else {
        Some(unsafe { Box::from_raw(ptr) })
    }
}

/// Build a `redis::Cmd` from the FFI argument arrays.
///
/// Returns `None` if any argument pointer is null. Skipping a null argument
/// would silently send a different command (e.g. `SET key <null>` becoming
/// `SET key`), so the whole command is rejected instead.
fn build_cmd(
    cmd_str: &str,
    args: *const *const u8,
    arg_lens: *const usize,
    args_count: usize,
) -> Option<redis::Cmd> {
    let mut redis_cmd = redis::cmd(cmd_str);
    if args_count == 0 {
        return Some(redis_cmd);
    }
    if args.is_null() || arg_lens.is_null() {
        return None;
    }

    let arg_ptrs = unsafe { std::slice::from_raw_parts(args, args_count) };
    let lens = unsafe { std::slice::from_raw_parts(arg_lens, args_count) };
    for i in 0..args_count {
        if arg_ptrs[i].is_null() {
            return None;
        }
        // A zero length is legitimate (empty value), but `from_raw_parts`
        // requires a non-dangling pointer, so handle it explicitly.
        let data: &[u8] = if lens[i] == 0 {
            &[]
        } else {
            unsafe { std::slice::from_raw_parts(arg_ptrs[i], lens[i]) }
        };
        redis_cmd.arg(data);
    }
    Some(redis_cmd)
}

// ============================================================
// Connection pool abstraction
// ============================================================

struct StandalonePool {
    managers: Vec<ConnectionManager>,
    counter: AtomicUsize,
}

impl StandalonePool {
    fn get(&self) -> ConnectionManager {
        let idx = self.counter.fetch_add(1, Ordering::Relaxed) % self.managers.len();
        self.managers[idx].clone()
    }
}

struct ClusterPool {
    connections: Vec<ClusterConnection>,
    counter: AtomicUsize,
}

impl ClusterPool {
    fn get(&self) -> ClusterConnection {
        let idx = self.counter.fetch_add(1, Ordering::Relaxed) % self.connections.len();
        self.connections[idx].clone()
    }
}

enum ConnectionPool {
    Standalone(StandalonePool),
    Cluster(ClusterPool),
}

impl ConnectionPool {
    fn get_conn(&self) -> Connection {
        match self {
            ConnectionPool::Standalone(pool) => Connection::Standalone(pool.get()),
            ConnectionPool::Cluster(pool) => Connection::Cluster(Box::new(pool.get())),
        }
    }
}

#[derive(Clone)]
enum Connection {
    Standalone(ConnectionManager),
    Cluster(Box<ClusterConnection>),
}

impl Connection {
    async fn query_pipeline(&mut self, pipe: &Pipeline) -> redis::RedisResult<Vec<redis::Value>> {
        match self {
            Connection::Standalone(conn) => pipe.query_async(conn).await,
            Connection::Cluster(conn) => pipe.query_async(conn.as_mut()).await,
        }
    }

    async fn execute_cmd(&mut self, cmd: &mut redis::Cmd) -> redis::RedisResult<redis::Value> {
        match self {
            Connection::Standalone(conn) => cmd.query_async(conn).await,
            Connection::Cluster(conn) => cmd.query_async(conn.as_mut()).await,
        }
    }
}

/// Thread-safe Redis handle with connection pooling.
pub struct Redisx {
    runtime: Arc<Runtime>,
    pool: ConnectionPool,
    url: String,
}

impl Redisx {
    fn conn(&self) -> Connection {
        self.pool.get_conn()
    }

    fn runtime(&self) -> &Runtime {
        &self.runtime
    }
}

impl Drop for Redisx {
    fn drop(&mut self) {
        // `Runtime::drop` blocks waiting for tasks to wind down, which panics if
        // it happens on a runtime worker thread. Destroying the handle from
        // inside a completion callback is a natural usage pattern, so shut down
        // in the background instead of blocking.
        //
        // NOTE: tasks still in flight are dropped without running, so their
        // callbacks never fire. Callers must not have outstanding commands when
        // disconnecting.
        //
        // We clone the Arc and spawn a thread that holds it. When all other
        // references are gone, the thread's clone becomes the last owner and
        // calls shutdown_background on it.
        let rt = self.runtime.clone();
        std::thread::spawn(move || {
            // Wait for all other Arc holders (in-flight tasks) to finish.
            // try_unwrap succeeds only when this is the sole owner.
            if let Ok(rt) = Arc::try_unwrap(rt) {
                rt.shutdown_background();
            }
            // If try_unwrap fails, other clones still exist (e.g. Subscription).
            // The runtime will shut down when the last Arc is dropped normally.
        });
    }
}

// ============================================================
// Configuration constants
// ============================================================

pub const REDIS_MODE_STANDALONE: i32 = 0;
pub const REDIS_MODE_CLUSTER: i32 = 1;

// ============================================================
// Connection configuration
// ============================================================

/// Connection configuration passed to `redisx_connect`.
/// All fields have sensible defaults when zero-initialized.
#[repr(C)]
pub struct RedisxConfig {
    /// Redis address(es).
    /// - Standalone: single URL, e.g. "redis://127.0.0.1:6379"
    /// - Cluster: comma-separated node URLs, e.g. "redis://n1:6379,redis://n2:6379"
    pub url: *const c_char,

    /// REDIS_MODE_STANDALONE (0) or REDIS_MODE_CLUSTER (1).
    pub mode: i32,

    /// Number of underlying connections in the pool (minimum 1, default 4).
    pub pool_size: usize,

    /// Number of tokio runtime worker threads (0 = number of CPU cores).
    pub worker_threads: usize,

    /// TCP connection timeout in milliseconds (0 = default 3000ms).
    pub connection_timeout_ms: u64,

    /// Command response timeout in milliseconds (0 = default 2000ms).
    pub response_timeout_ms: u64,

    /// Maximum number of reconnect/retry attempts (0 = disabled, no retry).
    /// Applies to ConnectionManager reconnection and cluster slot refresh retries.
    pub max_retries: u32,

    /// Maximum wait time between retries in milliseconds (0 = disabled).
    /// Actual delay uses exponential backoff up to this cap.
    pub max_retry_wait_ms: u64,
}

// ============================================================
// Connection management
// ============================================================

/// Connect to Redis using a configuration struct.
///
/// Returns a handle on success, NULL on failure.
#[no_mangle]
pub extern "C" fn redisx_connect(config: *const RedisxConfig) -> *mut Redisx {
    if config.is_null() {
        return ptr::null_mut();
    }
    let cfg = unsafe { &*config };

    let pool_size = cfg.pool_size.max(1);
    let conn_timeout = if cfg.connection_timeout_ms == 0 {
        Duration::from_millis(3000)
    } else {
        Duration::from_millis(cfg.connection_timeout_ms)
    };
    let resp_timeout = if cfg.response_timeout_ms == 0 {
        Duration::from_millis(2000)
    } else {
        Duration::from_millis(cfg.response_timeout_ms)
    };
    let max_retries = cfg.max_retries;
    let max_retry_wait = cfg.max_retry_wait_ms;

    let runtime = if cfg.worker_threads == 0 {
        tokio::runtime::Runtime::new()
    } else {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(cfg.worker_threads)
            .enable_all()
            .build()
    };

    let runtime = match runtime {
        Ok(rt) => Arc::new(rt),
        Err(_) => return ptr::null_mut(),
    };

    let mode = cfg.mode;
    let url = cfg.url;
    let url_owned = cstr_to_str(url).unwrap_or("").to_string();

    let init_result = runtime.block_on(async {
        timeout(conn_timeout, async {
            let url_str = url_owned.as_str();
            if url_str.is_empty() { return None; }

            match mode {
                REDIS_MODE_STANDALONE => {
                    let client = Client::open(url_str).ok()?;

                    let mut mgr_config = redis::aio::ConnectionManagerConfig::new()
                        .set_connection_timeout(Some(conn_timeout))
                        .set_response_timeout(Some(resp_timeout));

                    mgr_config = mgr_config.set_number_of_retries(max_retries as usize);
                    if max_retry_wait > 0 {
                        mgr_config = mgr_config.set_max_delay(Duration::from_millis(max_retry_wait));
                    }

                    // Establish all pool connections concurrently.
                    let futs: Vec<_> = (0..pool_size)
                        .map(|_| {
                            ConnectionManager::new_with_config(
                                client.clone(),
                                mgr_config.clone(),
                            )
                        })
                        .collect();
                    let managers = futures::future::try_join_all(futs).await.ok()?;

                    Some(ConnectionPool::Standalone(StandalonePool {
                        managers,
                        counter: AtomicUsize::new(0),
                    }))
                }
                REDIS_MODE_CLUSTER => {
                    let node_list: Vec<&str> = url_str
                        .split(',')
                        .map(|s| s.trim())
                        .filter(|s| !s.is_empty())
                        .collect();

                    if node_list.is_empty() {
                        return None;
                    }

                    let mut builder = ClusterClient::builder(node_list)
                        .connection_timeout(conn_timeout)
                        .response_timeout(resp_timeout);

                    builder = builder.retries(max_retries);
                    builder = builder.max_retry_wait(max_retry_wait);

                    let client = builder.build().ok()?;

                    // Establish all pool connections concurrently.
                    let futs: Vec<_> = (0..pool_size)
                        .map(|_| client.get_async_connection())
                        .collect();
                    let connections = futures::future::try_join_all(futs).await.ok()?;

                    Some(ConnectionPool::Cluster(ClusterPool {
                        connections,
                        counter: AtomicUsize::new(0),
                    }))
                }
                _ => None,
            }
        })
        .await
        .ok()?
    });

    match init_result {
        Some(pool) => Box::into_raw(Box::new(Redisx {
            runtime,
            pool,
            url: url_owned,
        })),
        None => ptr::null_mut(),
    }
}

#[no_mangle]
pub extern "C" fn redisx_disconnect(handle: *mut Redisx) {
    drop(take_box(handle));
}

// ============================================================
// Memory management
// ============================================================

/// Free binary data returned by async callbacks or pipeline result accessors.
#[no_mangle]
pub extern "C" fn redisx_free(data: *mut u8, len: usize) {
    if !data.is_null() && len > 0 {
        unsafe {
            let slice_ptr = ptr::slice_from_raw_parts_mut(data, len);
            drop(Box::from_raw(slice_ptr));
        }
    }
}

// ============================================================
// Callback type for all async operations
// ============================================================

/// Generic async callback type.
/// - `ctx`: user context pointer passed through.
/// - `result`: pointer to RedisxResult on success, NULL on error.
/// - `error`: error message bytes on failure, NULL on success.
/// - `error_len`: length of error message.
pub type AsyncCallback = Option<
    extern "C" fn(
        ctx: *mut std::ffi::c_void,
        result: *mut RedisxResult,
        error: *mut u8,
        error_len: usize,
    ),
>;

// ============================================================
// Result types — preserving native Redis types across FFI
// ============================================================

/// Represents a single Redis value with full type fidelity.
/// Designed for zero-loss FFI: C++ side can retrieve native int64/double/bool
/// without string parsing.
enum ResultValue {
    Nil,
    /// String payload, stored as raw bytes (SimpleString, BulkString, Okay,
    /// VerbatimString, BigNumber).
    ///
    /// Deliberately NOT UTF-8 validated: validation is an O(n) scan over every
    /// reply, and the C++ side only ever exposes this as `std::string_view`,
    /// which is byte-based. Binary-safe as a result.
    Str(Vec<u8>),
    /// Integer (from Redis Int response)
    Int(i64),
    /// Floating point (from Redis Double response, RESP3)
    Double(f64),
    /// Boolean (from Redis Boolean response, RESP3)
    Boolean(bool),
    /// Recursive array (from Array, Set, Map-flattened, Push)
    Array(Vec<ResultValue>),
    /// Server-side error
    Error(String),
}

pub struct RedisxResult {
    data: ResultData,
}

/// Internal storage: either owned values or a borrowed slice from a parent result.
enum ResultData {
    Owned(Vec<ResultValue>),
    /// Raw pointer + length into a parent's Vec<ResultValue>.
    /// SAFETY: The parent RedisxResult must outlive this reference.
    /// C++ side guarantees this via ResultStorage (parent at handles[0],
    /// sub-refs at handles[1..N], all freed together).
    Borrowed(*const ResultValue, usize),
}

impl RedisxResult {
    fn values(&self) -> &[ResultValue] {
        match &self.data {
            ResultData::Owned(v) => v.as_slice(),
            ResultData::Borrowed(ptr, len) => unsafe { std::slice::from_raw_parts(*ptr, *len) },
        }
    }
}

pub const REDIS_RESULT_NIL: i32 = 0;
pub const REDIS_RESULT_STRING: i32 = 1;
pub const REDIS_RESULT_ARRAY: i32 = 2;
pub const REDIS_RESULT_ERROR: i32 = 4;
pub const REDIS_RESULT_INT: i32 = 5;
pub const REDIS_RESULT_DOUBLE: i32 = 6;
pub const REDIS_RESULT_BOOL: i32 = 7;

// ============================================================
// Result accessors
// ============================================================

#[no_mangle]
pub extern "C" fn redisx_result_len(result: *const RedisxResult) -> usize {
    if result.is_null() {
        return 0;
    }
    unsafe { &*result }.values().len()
}

#[no_mangle]
pub extern "C" fn redisx_result_type(
    result: *const RedisxResult,
    index: usize,
) -> i32 {
    if result.is_null() {
        return -1;
    }
    let r = unsafe { &*result };
    result_value_type(r.values().get(index))
}

fn result_value_type(v: Option<&ResultValue>) -> i32 {
    match v {
        Some(ResultValue::Nil) => REDIS_RESULT_NIL,
        Some(ResultValue::Str(_)) => REDIS_RESULT_STRING,
        Some(ResultValue::Int(_)) => REDIS_RESULT_INT,
        Some(ResultValue::Double(_)) => REDIS_RESULT_DOUBLE,
        Some(ResultValue::Boolean(_)) => REDIS_RESULT_BOOL,
        Some(ResultValue::Array(_)) => REDIS_RESULT_ARRAY,
        Some(ResultValue::Error(_)) => REDIS_RESULT_ERROR,
        None => -1,
    }
}

/// Get integer value at `index`.
/// Returns 1 on success, 0 if not an Int type.
#[no_mangle]
pub extern "C" fn redisx_result_get_int(
    result: *const RedisxResult,
    index: usize,
    out: *mut i64,
) -> i32 {
    if result.is_null() || out.is_null() {
        return 0;
    }
    let r = unsafe { &*result };
    match r.values().get(index) {
        Some(ResultValue::Int(i)) => {
            unsafe { *out = *i };
            1
        }
        _ => 0,
    }
}

/// Get double value at `index`.
/// Returns 1 on success, 0 if not a Double type.
#[no_mangle]
pub extern "C" fn redisx_result_get_double(
    result: *const RedisxResult,
    index: usize,
    out: *mut f64,
) -> i32 {
    if result.is_null() || out.is_null() {
        return 0;
    }
    let r = unsafe { &*result };
    match r.values().get(index) {
        Some(ResultValue::Double(d)) => {
            unsafe { *out = *d };
            1
        }
        _ => 0,
    }
}

/// Get boolean value at `index`.
/// Returns 1 on success (writes 1 or 0 to out), 0 if not a Boolean type.
#[no_mangle]
pub extern "C" fn redisx_result_get_bool(
    result: *const RedisxResult,
    index: usize,
    out: *mut i32,
) -> i32 {
    if result.is_null() || out.is_null() {
        return 0;
    }
    let r = unsafe { &*result };
    match r.values().get(index) {
        Some(ResultValue::Boolean(b)) => {
            unsafe { *out = if *b { 1 } else { 0 } };
            1
        }
        _ => 0,
    }
}

/// Get number of elements in an Array at `index`.
#[no_mangle]
pub extern "C" fn redisx_result_array_len(
    result: *const RedisxResult,
    index: usize,
) -> usize {
    if result.is_null() {
        return 0;
    }
    let r = unsafe { &*result };
    match r.values().get(index) {
        Some(ResultValue::Array(arr)) => arr.len(),
        _ => 0,
    }
}

/// Extract a nested array as a new standalone RedisxResult.
/// This allows C++ to recursively use extract_value on sub-arrays of any depth.
/// The caller MUST free the returned result with `redisx_result_free`.
/// Returns NULL if the element at [index][array_index] is not an array.
#[no_mangle]
pub extern "C" fn redisx_result_get_subarray(
    result: *const RedisxResult,
    index: usize,
    array_index: usize,
) -> *mut RedisxResult {
    if result.is_null() {
        return ptr::null_mut();
    }
    let r = unsafe { &*result };
    match r.values().get(index) {
        Some(ResultValue::Array(arr)) => match arr.get(array_index) {
            Some(ResultValue::Array(nested)) => {
                // Zero-copy: borrow the parent's nested array slice.
                // SAFETY: C++ keeps the parent alive in ResultStorage alongside this ref.
                let sub = RedisxResult {
                    data: ResultData::Borrowed(nested.as_ptr(), nested.len()),
                };
                Box::into_raw(Box::new(sub))
            }
            _ => ptr::null_mut(),
        },
        _ => ptr::null_mut(),
    }
}

#[no_mangle]
pub extern "C" fn redisx_result_free(result: *mut RedisxResult) {
    drop(take_box(result));
}

// ============================================================
// Batch descriptor API: extract all array elements in one FFI call
// ============================================================

/// Descriptor for a single element within an array. Filled by
/// `redisx_result_array_describe`. All pointers are borrowed from the parent
/// RedisxResult and valid until `redisx_result_free` is called.
///
/// For STRING/ERROR: `data` points to the byte buffer, `data_len` is its length.
/// For INT: `int_val` holds the value.
/// For DOUBLE: `double_val` holds the value.
/// For BOOL: `int_val` holds 1 or 0.
/// For ARRAY: `data_len` holds the nested array length (element count).
/// For NIL: all fields are zero.
#[repr(C)]
pub struct RedisxElementDesc {
    pub element_type: i32,
    pub data: *const u8,
    pub data_len: usize,
    pub int_val: i64,
    pub double_val: f64,
}

/// Fill `out` with descriptors for all elements of the array at `index`.
/// `out` must point to at least `redisx_result_array_len(result, index)` entries.
///
/// Returns the number of descriptors written (== array length), or 0 on error.
///
/// This replaces per-element `array_type` + `array_borrow` calls with a single
/// FFI call, eliminating thousands of cross-language round-trips for large arrays.
#[no_mangle]
pub extern "C" fn redisx_result_array_describe(
    result: *const RedisxResult,
    index: usize,
    out: *mut RedisxElementDesc,
) -> usize {
    if result.is_null() || out.is_null() {
        return 0;
    }
    let r = unsafe { &*result };
    let arr = match r.values().get(index) {
        Some(ResultValue::Array(a)) => a,
        _ => return 0,
    };

    let descs = unsafe { std::slice::from_raw_parts_mut(out, arr.len()) };
    for (i, val) in arr.iter().enumerate() {
        descs[i] = match val {
            ResultValue::Nil => RedisxElementDesc {
                element_type: REDIS_RESULT_NIL,
                data: ptr::null(),
                data_len: 0,
                int_val: 0,
                double_val: 0.0,
            },
            ResultValue::Str(s) => RedisxElementDesc {
                element_type: REDIS_RESULT_STRING,
                data: s.as_ptr(),
                data_len: s.len(),
                int_val: 0,
                double_val: 0.0,
            },
            ResultValue::Int(v) => RedisxElementDesc {
                element_type: REDIS_RESULT_INT,
                data: ptr::null(),
                data_len: 0,
                int_val: *v,
                double_val: 0.0,
            },
            ResultValue::Double(v) => RedisxElementDesc {
                element_type: REDIS_RESULT_DOUBLE,
                data: ptr::null(),
                data_len: 0,
                int_val: 0,
                double_val: *v,
            },
            ResultValue::Boolean(b) => RedisxElementDesc {
                element_type: REDIS_RESULT_BOOL,
                data: ptr::null(),
                data_len: 0,
                int_val: if *b { 1 } else { 0 },
                double_val: 0.0,
            },
            ResultValue::Array(nested) => RedisxElementDesc {
                element_type: REDIS_RESULT_ARRAY,
                data: ptr::null(),
                data_len: nested.len(),
                int_val: 0,
                double_val: 0.0,
            },
            ResultValue::Error(e) => RedisxElementDesc {
                element_type: REDIS_RESULT_ERROR,
                data: e.as_ptr(),
                data_len: e.len(),
                int_val: 0,
                double_val: 0.0,
            },
        };
    }
    arr.len()
}

// ============================================================
// Zero-copy borrow API: returns pointer into RedisxResult-owned memory.
// The returned pointer is valid as long as the RedisxResult is alive.
// Caller must NOT free the returned pointer.
// ============================================================

/// Borrow string/binary/error data at `index` without copying.
/// Returns 1 on success, 0 otherwise.
/// The returned pointer is valid until `redisx_result_free` is called.
#[no_mangle]
pub extern "C" fn redisx_result_borrow(
    result: *const RedisxResult,
    index: usize,
    out_data: *mut *const u8,
    out_len: *mut usize,
) -> i32 {
    if result.is_null() || out_data.is_null() || out_len.is_null() {
        return 0;
    }
    let r = unsafe { &*result };
    let bytes: &[u8] = match r.values().get(index) {
        Some(ResultValue::Str(s)) => s.as_slice(),
        Some(ResultValue::Error(e)) => e.as_bytes(),
        _ => {
            unsafe {
                *out_data = ptr::null();
                *out_len = 0;
            }
            return 0;
        }
    };
    unsafe {
        *out_data = bytes.as_ptr();
        *out_len = bytes.len();
    }
    1
}

// ============================================================
// Async helper: spawn command and invoke callback
// ============================================================

fn spawn_async_cmd(
    bridge: &Redisx,
    mut cmd: redis::Cmd,
    timeout_ms: u64,
    callback: AsyncCallback,
    ctx: *mut std::ffi::c_void,
) -> i32 {
    let cb = match callback {
        Some(f) => f,
        None => return 0,
    };
    let ctx_send = SendPtr(ctx);
    let cb_send = SendFn(cb);
    let mut conn = bridge.conn();

    if timeout_ms == 0 {
        bridge.runtime().spawn(async move {
            // Guard ensures that if this task is cancelled (dropped), the C++
            // callback is invoked with an error so it can clean up. Without this,
            // the AsyncCtx leaks and C++ never gets notified.
            let guard = CallbackGuard { cb: cb_send, ctx: ctx_send, fired: false };
            let result = conn.execute_cmd(&mut cmd).await;
            guard.invoke(result);
        });
    } else {
        let dur = Duration::from_millis(timeout_ms);
        bridge.runtime().spawn(async move {
            let guard = CallbackGuard { cb: cb_send, ctx: ctx_send, fired: false };
            match timeout(dur, conn.execute_cmd(&mut cmd)).await {
                Ok(result) => guard.invoke(result),
                Err(_) => guard.invoke_error(b"command timed out"),
            }
        });
    }

    1
}

/// Guard that ensures the C++ callback is always invoked exactly once.
/// If the task is cancelled (dropped by runtime shutdown), Drop fires
/// an error callback so C++ can clean up its context.
struct CallbackGuard {
    cb: SendFn,
    ctx: SendPtr,
    fired: bool,
}

impl CallbackGuard {
    fn invoke(mut self, result: redis::RedisResult<redis::Value>) {
        self.fired = true;
        invoke_callback(self.cb, self.ctx, result);
    }

    fn invoke_error(mut self, msg: &[u8]) {
        self.fired = true;
        let boxed = msg.to_vec().into_boxed_slice();
        let len = boxed.len();
        let ptr = Box::into_raw(boxed) as *mut u8;
        (self.cb.0)(self.ctx.as_ptr(), ptr::null_mut(), ptr, len);
    }
}

impl Drop for CallbackGuard {
    fn drop(&mut self) {
        if !self.fired {
            // Task was cancelled without invoking the callback.
            // Notify C++ with an error so it can free its context.
            let msg = b"operation cancelled (runtime shutting down)";
            let boxed = msg.to_vec().into_boxed_slice();
            let len = boxed.len();
            let ptr = Box::into_raw(boxed) as *mut u8;
            (self.cb.0)(self.ctx.as_ptr(), ptr::null_mut(), ptr, len);
        }
    }
}

fn invoke_callback(cb: SendFn, ctx: SendPtr, result: redis::RedisResult<redis::Value>) {
    match result {
        Ok(val) => {
            let values = vec![convert_value(val)];
            let res = Box::into_raw(Box::new(RedisxResult { data: ResultData::Owned(values) }));
            (cb.0)(ctx.as_ptr(), res, ptr::null_mut(), 0);
        }
        Err(e) => {
            // Check if this is a server-side error (ERR, WRONGTYPE, BUSYGROUP, etc.)
            // vs a true client/network error. Server errors should be returned as
            // ResultValue::Error so C++ can distinguish them via is_server_error().
            if e.is_connection_dropped()
                || e.is_io_error()
                || e.is_cluster_error()
                || e.is_connection_refusal()
            {
                // True client/network error — use error callback path
                let msg = e.to_string();
                let boxed = msg.into_bytes().into_boxed_slice();
                let len = boxed.len();
                let ptr = Box::into_raw(boxed) as *mut u8;
                (cb.0)(ctx.as_ptr(), ptr::null_mut(), ptr, len);
            } else {
                // Server-side error (WRONGTYPE, ERR, NOSCRIPT, BUSYGROUP, etc.)
                // Return as a successful result containing an Error value.
                let msg = e.to_string();
                let values = vec![ResultValue::Error(msg)];

                let res = Box::into_raw(Box::new(RedisxResult { data: ResultData::Owned(values) }));
                (cb.0)(ctx.as_ptr(), res, ptr::null_mut(), 0);
            }
        }
    }
}

// ============================================================
// Generic async command interface
// ============================================================

/// Execute an arbitrary Redis command asynchronously.
///
/// `cmd`: the Redis command name (NOT required to be null-terminated, length given by `cmd_len`).
/// `cmd_len`: byte length of `cmd`.
/// `args`: array of pointers to argument data (binary-safe, may contain NUL bytes).
/// `arg_lens`: array of argument lengths (one per arg).
/// `args_count`: number of arguments.
/// `timeout_ms`: per-command timeout in milliseconds (0 = use default from config).
/// `callback`: function called on completion.
/// `ctx`: user context pointer passed to callback.
///
/// Returns 1 if the command was successfully submitted, 0 on error.
#[no_mangle]
pub extern "C" fn redisx_command_async(
    handle: *mut Redisx,
    cmd: *const u8,
    cmd_len: usize,
    args: *const *const u8,
    arg_lens: *const usize,
    args_count: usize,
    timeout_ms: u64,
    callback: AsyncCallback,
    ctx: *mut std::ffi::c_void,
) -> i32 {
    let bridge = match as_bridge(handle) {
        Some(b) => b,
        None => return 0,
    };
    if cmd.is_null() || cmd_len == 0 {
        return 0;
    }
    let cmd_str = match std::str::from_utf8(unsafe { std::slice::from_raw_parts(cmd, cmd_len) }) {
        Ok(s) => s,
        Err(_) => return 0,
    };

    let redis_cmd = match build_cmd(cmd_str, args, arg_lens, args_count) {
        Some(c) => c,
        None => return 0,
    };

    spawn_async_cmd(bridge, redis_cmd, timeout_ms, callback, ctx)
}




// ============================================================
// Pipeline batch operations (async only)
// ============================================================

// ============================================================

pub struct RedisPipeline {
    pipe: Pipeline,
}

#[no_mangle]
pub extern "C" fn redisx_pipeline_new() -> *mut RedisPipeline {
    Box::into_raw(Box::new(RedisPipeline {
        pipe: redis::pipe(),
    }))
}

#[no_mangle]
pub extern "C" fn redisx_pipeline_cmd(
    pipeline: *mut RedisPipeline,
    cmd: *const u8,
    cmd_len: usize,
    args: *const *const u8,
    arg_lens: *const usize,
    args_count: usize,
) {
    let rp = match as_pipeline(pipeline) {
        Some(p) => p,
        None => return,
    };
    if cmd.is_null() || cmd_len == 0 {
        return;
    }
    let cmd_str = match std::str::from_utf8(unsafe { std::slice::from_raw_parts(cmd, cmd_len) }) {
        Ok(s) => s,
        Err(_) => return,
    };

    if let Some(redis_cmd) = build_cmd(cmd_str, args, arg_lens, args_count) {
        rp.pipe.add_command(redis_cmd);
    }
}

#[no_mangle]
pub extern "C" fn redisx_pipeline_free(pipeline: *mut RedisPipeline) {
    drop(take_box(pipeline));
}

// ============================================================
// Pipeline execution - async only
// ============================================================

/// Callback type for pipeline execution.
pub type PipelineCallback = Option<
    extern "C" fn(
        ctx: *mut std::ffi::c_void,
        result: *mut RedisxResult,
        error: *mut u8,
        error_len: usize,
    ),
>;

/// Execute pipeline asynchronously.
/// Takes ownership of pipeline (caller must NOT use or free it after this call).
/// `timeout_ms`: per-pipeline timeout in milliseconds (0 = use default from config).
/// Returns 1 if submitted, 0 on parameter error.
#[no_mangle]
pub extern "C" fn redisx_pipeline_execute_async(
    handle: *mut Redisx,
    pipeline: *mut RedisPipeline,
    timeout_ms: u64,
    callback: PipelineCallback,
    ctx: *mut std::ffi::c_void,
) -> i32 {
    // Reclaim the pipeline first: the caller has already given up ownership, so
    // any early return past this point must not leak it.
    let rp = match take_box(pipeline) {
        Some(p) => p,
        None => return 0,
    };
    let bridge = match as_bridge(handle) {
        Some(b) => b,
        None => return 0,
    };
    let cb = match callback {
        Some(f) => f,
        None => return 0,
    };

    let ctx_send = SendPtr(ctx);
    let cb_send = SendFn(cb);
    let mut conn = bridge.conn();
    let pipe = rp.pipe;

    let dur = if timeout_ms > 0 {
        Some(Duration::from_millis(timeout_ms))
    } else {
        None
    };

    bridge.runtime().spawn(async move {
        match dur {
            None => {
                // No timeout — call directly
                match conn.query_pipeline(&pipe).await {
                    Ok(vals) => {
                        let res = Box::into_raw(Box::new(RedisxResult {
                            data: ResultData::Owned(convert_values(vals)),
                        }));
                        (cb_send.0)(ctx_send.as_ptr(), res, ptr::null_mut(), 0);
                    }
                    Err(e) => {
                        let msg = e.to_string();
                        let boxed = msg.into_bytes().into_boxed_slice();
                        let len = boxed.len();
                        let ptr = Box::into_raw(boxed) as *mut u8;
                        (cb_send.0)(ctx_send.as_ptr(), ptr::null_mut(), ptr, len);
                    }
                }
            }
            Some(d) => {
                match timeout(d, conn.query_pipeline(&pipe)).await {
                    Ok(Ok(vals)) => {
                        let res = Box::into_raw(Box::new(RedisxResult {
                            data: ResultData::Owned(convert_values(vals)),
                        }));
                        (cb_send.0)(ctx_send.as_ptr(), res, ptr::null_mut(), 0);
                    }
                    Ok(Err(e)) => {
                        let msg = e.to_string();
                        let boxed = msg.into_bytes().into_boxed_slice();
                        let len = boxed.len();
                        let ptr = Box::into_raw(boxed) as *mut u8;
                        (cb_send.0)(ctx_send.as_ptr(), ptr::null_mut(), ptr, len);
                    }
                    Err(_) => {
                        let msg = b"pipeline timed out";
                        let boxed = msg.to_vec().into_boxed_slice();
                        let len = boxed.len();
                        let ptr = Box::into_raw(boxed) as *mut u8;
                        (cb_send.0)(ctx_send.as_ptr(), ptr::null_mut(), ptr, len);
                    }
                }
            }
        }
    });

    1
}

// ============================================================
// Internal helpers
// ============================================================

fn convert_value(v: redis::Value) -> ResultValue {
    match v {
        redis::Value::Nil => ResultValue::Nil,
        redis::Value::Int(i) => ResultValue::Int(i),
        redis::Value::Double(f) => ResultValue::Double(f),
        redis::Value::Boolean(b) => ResultValue::Boolean(b),
        // Moves the buffer through with no validation and no copy.
        redis::Value::BulkString(bytes) => ResultValue::Str(bytes),
        redis::Value::SimpleString(s) => ResultValue::Str(s.into_bytes()),
        redis::Value::Okay => ResultValue::Str(b"OK".to_vec()),
        redis::Value::VerbatimString { text, .. } => ResultValue::Str(text.into_bytes()),
        redis::Value::BigNumber(n) => ResultValue::Str(n.to_string().into_bytes()),
        redis::Value::ServerError(e) => {
            let msg = match e.details() {
                Some(d) => format!("{} {}", e.code(), d),
                None => e.code().to_string(),
            };
            ResultValue::Error(msg)
        }
        redis::Value::Array(arr) => ResultValue::Array(arr.into_iter().map(convert_value).collect()),
        redis::Value::Set(arr) => ResultValue::Array(arr.into_iter().map(convert_value).collect()),
        redis::Value::Push { data, .. } => {
            ResultValue::Array(data.into_iter().map(convert_value).collect())
        }
        redis::Value::Map(pairs) => {
            let mut flat = Vec::with_capacity(pairs.len() * 2);
            for (k, v) in pairs {
                flat.push(convert_value(k));
                flat.push(convert_value(v));
            }
            ResultValue::Array(flat)
        }
        redis::Value::Attribute { data, .. } => convert_value(*data),
        _ => ResultValue::Nil,
    }
}

fn convert_values(vals: Vec<redis::Value>) -> Vec<ResultValue> {
    vals.into_iter().map(convert_value).collect()
}

// ============================================================
// Send wrappers
// ============================================================

#[repr(transparent)]
#[derive(Clone, Copy)]
struct SendPtr(*mut std::ffi::c_void);
unsafe impl Send for SendPtr {}
unsafe impl Sync for SendPtr {}

impl SendPtr {
    fn as_ptr(&self) -> *mut std::ffi::c_void {
        self.0
    }
}

#[repr(transparent)]
#[derive(Clone, Copy)]
struct SendFn(
    extern "C" fn(*mut std::ffi::c_void, *mut RedisxResult, *mut u8, usize),
);
unsafe impl Send for SendFn {}
unsafe impl Sync for SendFn {}

// ============================================================
// Pub/Sub subscription support
// ============================================================

/// Callback invoked for each received message or on subscription error/disconnect.
/// - `ctx`: user context pointer.
/// - `status`: 0 = normal message, 1 = subscription disconnected/error (terminal).
///   When status != 0, `payload`/`payload_len` contain the error description,
///   and `channel`/`channel_len` are empty. The subscription is dead after this call.
/// - `channel`: channel name bytes (empty when status != 0).
/// - `channel_len`: length of channel name.
/// - `payload`: message payload bytes, or error message when status != 0.
/// - `payload_len`: length of payload / error message.
pub type PubSubMsgCallback = Option<
    extern "C" fn(
        ctx: *mut std::ffi::c_void,
        status: i32,
        channel: *const u8,
        channel_len: usize,
        payload: *const u8,
        payload_len: usize,
    ),
>;

/// Shared state between the subscription handle and its background task.
///
/// The handle's `stopped` flag plus the `finished` channel make teardown
/// synchronous: once `redisx_subscription_free` returns, the message callback is
/// guaranteed never to run again, so the C++ side can safely destroy the context
/// it passed in.
struct SubscriptionState {
    stop: AtomicBool,
    notify: tokio::sync::Notify,
}

/// Opaque handle for an active subscription.
pub struct RedisxSubscription {
    state: Arc<SubscriptionState>,
    /// Resolves once the background task has returned and will make no further
    /// callbacks. Consumed by `redisx_subscription_free`.
    finished: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    runtime: Arc<Runtime>,
}

#[repr(transparent)]
struct SendMsgCb(extern "C" fn(*mut std::ffi::c_void, i32, *const u8, usize, *const u8, usize));
unsafe impl Send for SendMsgCb {}
unsafe impl Sync for SendMsgCb {}

/// Signals task completion on drop, covering every exit path including panics.
struct FinishGuard(Option<tokio::sync::oneshot::Sender<()>>);

impl Drop for FinishGuard {
    fn drop(&mut self) {
        if let Some(tx) = self.0.take() {
            let _ = tx.send(());
        }
    }
}

/// Read a NUL-terminated string array from the FFI boundary.
fn collect_c_strings(items: *const *const c_char, count: usize) -> Option<Vec<String>> {
    if items.is_null() || count == 0 {
        return None;
    }
    let ptrs = unsafe { std::slice::from_raw_parts(items, count) };
    let mut out = Vec::with_capacity(count);
    for &p in ptrs {
        out.push(cstr_to_str(p)?.to_string());
    }
    Some(out)
}

/// Shared implementation for SUBSCRIBE and PSUBSCRIBE.
fn start_subscription(
    handle: *mut Redisx,
    names: *const *const c_char,
    name_count: usize,
    msg_cb: PubSubMsgCallback,
    ctx: *mut std::ffi::c_void,
    pattern_mode: bool,
) -> *mut RedisxSubscription {
    let bridge = match as_bridge(handle) {
        Some(b) => b,
        None => return ptr::null_mut(),
    };
    let cb = match msg_cb {
        Some(f) => f,
        None => return ptr::null_mut(),
    };
    let names = match collect_c_strings(names, name_count) {
        Some(v) => v,
        None => return ptr::null_mut(),
    };

    // Pub/Sub needs a dedicated (non-pooled) connection. In cluster mode the URL
    // is a comma-separated node list, which `Client::open` cannot parse, so take
    // the first node.
    let url = bridge
        .url
        .split(',')
        .map(|s| s.trim())
        .find(|s| !s.is_empty())
        .unwrap_or("")
        .to_string();

    let state = Arc::new(SubscriptionState {
        stop: AtomicBool::new(false),
        notify: tokio::sync::Notify::new(),
    });
    let task_state = state.clone();
    let (finish_tx, finish_rx) = tokio::sync::oneshot::channel();
    let ctx_send = SendPtr(ctx);
    let cb_send = SendMsgCb(cb);
    let runtime = bridge.runtime.clone();

    runtime.spawn(async move {
        use futures_lite::StreamExt;
        let _finish = FinishGuard(Some(finish_tx));

        // Report a terminal failure, but stay silent if a stop was already
        // requested — the C++ context may be gone by then.
        let fail = |msg: String| {
            if !task_state.stop.load(Ordering::Acquire) {
                (cb_send.0)(ctx_send.as_ptr(), 1, ptr::null(), 0, msg.as_ptr(), msg.len());
            }
        };

        let client = match Client::open(url.as_str()) {
            Ok(c) => c,
            Err(e) => return fail(format!("failed to open client: {}", e)),
        };
        let mut pubsub = match client.get_async_pubsub().await {
            Ok(ps) => ps,
            Err(e) => return fail(format!("failed to get pubsub connection: {}", e)),
        };

        for name in &names {
            let res = if pattern_mode {
                pubsub.psubscribe(name.as_str()).await
            } else {
                pubsub.subscribe(name.as_str()).await
            };
            if let Err(e) = res {
                let verb = if pattern_mode { "psubscribe" } else { "subscribe" };
                return fail(format!("{} failed: {}", verb, e));
            }
        }

        let mut stream = pubsub.on_message();
        loop {
            // Wait on the message stream and the stop signal together: no polling
            // wakeups, and teardown is observed immediately.
            let msg = tokio::select! {
                biased;
                _ = task_state.notify.notified() => return,
                msg = stream.next() => msg,
            };

            match msg {
                Some(msg) => {
                    if task_state.stop.load(Ordering::Acquire) {
                        return;
                    }
                    // Both borrow from `msg` and stay valid for the callback's
                    // duration, so no copy is needed.
                    let channel = msg.get_channel_name().as_bytes();
                    let payload = msg.get_payload_bytes();
                    (cb_send.0)(
                        ctx_send.as_ptr(),
                        0,
                        channel.as_ptr(),
                        channel.len(),
                        payload.as_ptr(),
                        payload.len(),
                    );
                }
                None => {
                    return fail("subscription stream ended (connection lost)".to_string());
                }
            }
        }
    });

    Box::into_raw(Box::new(RedisxSubscription {
        state,
        finished: Mutex::new(Some(finish_rx)),
        runtime,
    }))
}

/// Subscribe to one or more channels. Returns a subscription handle.
/// Messages are delivered via `msg_cb` on an internal runtime thread.
/// The subscription runs until `redisx_subscription_free` is called.
///
/// Returns a handle on success, NULL on failure.
#[no_mangle]
pub extern "C" fn redisx_subscribe(
    handle: *mut Redisx,
    channels: *const *const c_char,
    channel_count: usize,
    msg_cb: PubSubMsgCallback,
    ctx: *mut std::ffi::c_void,
) -> *mut RedisxSubscription {
    start_subscription(handle, channels, channel_count, msg_cb, ctx, false)
}

/// Pattern-subscribe (PSUBSCRIBE) to one or more glob patterns.
/// Same semantics as `redisx_subscribe` but uses pattern matching.
///
/// Returns a handle on success, NULL on failure.
#[no_mangle]
pub extern "C" fn redisx_psubscribe(
    handle: *mut Redisx,
    patterns: *const *const c_char,
    pattern_count: usize,
    msg_cb: PubSubMsgCallback,
    ctx: *mut std::ffi::c_void,
) -> *mut RedisxSubscription {
    start_subscription(handle, patterns, pattern_count, msg_cb, ctx, true)
}

/// Stop a subscription and free its handle.
///
/// Blocks until the background task has confirmed it will make no further
/// callbacks. Once this returns, the caller may safely destroy the `ctx` it
/// passed to `redisx_subscribe`.
///
/// Must not be called from inside the message callback — that would deadlock.
#[no_mangle]
pub extern "C" fn redisx_subscription_free(sub: *mut RedisxSubscription) {
    let Some(s) = take_box(sub) else { return };

    s.state.stop.store(true, Ordering::Release);
    // `notify_one` (not `notify_waiters`) so the signal is stored as a permit if
    // the task is not currently awaiting — otherwise a stop raised while the task
    // is inside the callback would be lost and the wait below would hang.
    s.state.notify.notify_one();

    let rx = s.finished.lock().ok().and_then(|mut g| g.take());
    if let Some(rx) = rx {
        // The task may already have exited (dropping the sender), which resolves
        // the receiver with an error — either outcome means it is done.
        if tokio::runtime::Handle::try_current().is_ok() {
            // Already on a runtime thread: blocking here would stall a worker, so
            // the wait is skipped. The stop flag still suppresses further
            // callbacks, but full synchronization is not guaranteed.
            drop(rx);
        } else {
            let _ = s.runtime.block_on(rx);
        }
    }
}
