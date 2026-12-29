use crate::error::ProtocolError;
use crate::protocol::lua::script::script_sha1;
use crate::protocol::raft_command::RaftCommandFactory;
use crate::raft::types::core::mocha::core::{MyCache, Update};
use crate::raft::types::core::mocha::request_handler::do_request;
use crate::raft::types::core::response_value::Value;
use crate::raft::types::entry::{
    base_operation::BaseOperation, read_operation::ReadOperation, request::Operation,
};
use bytes::Bytes;
use lru::LruCache;
use mlua::prelude::LuaError;
use mlua::{HookTriggers, Lua, Value as LuaValue, Variadic, VmState};
use parking_lot::Mutex;
use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

/// LRU cache capacity
const SCRIPT_CACHE_CAPACITY: usize = 500;

const MAX_MEM: usize = 10 * 1024 * 1024;
#[derive(Debug)]
pub struct LuaEnv {
    lua: Lua,
    raft_command: RaftCommandFactory,
    // Script content → Cache of compiled functions
    script_cache: Mutex<LruCache<Bytes, mlua::Function>>,
    pub script_map: Mutex<HashMap<String, Bytes>>,
    // Set to false at runtime, set to true at end
    interrupt_flag: Arc<AtomicBool>,
}

fn set_reply_protocol(operation: &mut Operation, proto: u8) {
    match operation {
        Operation::Base(BaseOperation::JsonNumIncrBy(req)) => req.resp3 = proto == 3,
        Operation::Read(ReadOperation::JsonGet(params)) => params.resp3 = proto == 3,
        Operation::Read(ReadOperation::JsonType(params)) => params.resp3 = proto == 3,
        _ => {}
    }
}

// Redis checks command arity before dispatch. Variadic commands can still
// reject incomplete pairs or excess options in their own handlers.
#[cold]
fn script_argument_error(error: ProtocolError, argc: usize) -> Value {
    let ProtocolError::WrongArgCount(name) = error else {
        return error.into();
    };
    match (name, argc) {
        ("ping", _)
        | ("lpop" | "rpop", 2..)
        | ("mset" | "zrank" | "zrevrank", 3..)
        | ("hset" | "hmset", 4..)
        | ("xadd" | "xgroup|create", 5..) => error.into(),
        ("spop", 4..) | ("bitpos", 7..) | ("flushdb" | "flushall", _) => {
            ProtocolError::SyntaxError.into()
        }
        // Module commands validate arguments inside the module.
        _ if name.contains('.') => error.into(),
        _ => Value::error("ERR Wrong number of args calling Redis command from script"),
    }
}

#[derive(Debug, thiserror::Error)]
#[error("{message}")]
struct CallError {
    message: String,
    line: usize,
}

impl CallError {
    fn from_callback(error: &LuaError) -> Option<&Self> {
        let LuaError::CallbackError { cause, .. } = error else {
            return None;
        };
        cause.downcast_ref()
    }
}

#[cold]
fn script_error(error: LuaError, script: &[u8]) -> ProtocolError {
    if let Some(call) = CallError::from_callback(&error) {
        return ProtocolError::response(format!(
            "{} script: {}, on @user_script:{}.",
            call.message,
            script_sha1(script),
            call.line
        ));
    }
    error.into()
}

// mlua raises callback errors as userdata. Redis 7 exposes an error table to
// xpcall and just its message to pcall. Keep native tracebacks out of script data.
fn install_protected_calls(lua: &Lua) -> mlua::Result<()> {
    let as_error = lua.create_function(|lua, value: LuaValue| {
        if let LuaValue::Error(error) = &value
            && let Some(call) = CallError::from_callback(error)
        {
            let table = lua.create_table()?;
            table.set("err", call.message.as_str())?;
            return Ok(LuaValue::Table(table));
        }
        Ok(value)
    })?;
    lua.load(
        r#"
        local native, native_x, kind, as_error = pcall, xpcall, type, ...
        local function finish(ok, ...)
            if ok then return true, ... end
            local e = as_error(...)
            if kind(e) == 'table' and kind(e.err) == 'string' then e = e.err end
            return false, e
        end
        function pcall(...) return finish(native(...)) end
        function xpcall(f, handler)
            return native_x(f, function(e) return handler(as_error(e)) end)
        end
    "#,
    )
    .call(as_error)
}

impl LuaEnv {
    // Return whether the current execution is in progress
    pub fn interrupt(&self) -> bool {
        self.interrupt_flag
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
    }
    pub fn new() -> Result<LuaEnv, ProtocolError> {
        let lua = Lua::new();
        lua.set_memory_limit(MAX_MEM)?;
        // Sandbox setup (as above)
        let globals = lua.globals();
        globals.set("os", LuaValue::Nil)?;
        globals.set("io", LuaValue::Nil)?;
        globals.set("package", LuaValue::Nil)?;
        globals.set("require", LuaValue::Nil)?;
        globals.set("dofile", LuaValue::Nil)?;
        globals.set("loadfile", LuaValue::Nil)?;
        globals.set("debug", LuaValue::Nil)?;
        globals.set("coroutine", LuaValue::Nil)?;
        globals.set("load", LuaValue::Nil)?;
        install_protected_calls(&lua)?;

        // Initialize LRU cache with a capacity of 500
        let cache =
            LruCache::new(NonZeroUsize::new(SCRIPT_CACHE_CAPACITY).expect("capacity must be > 0"));

        Ok(LuaEnv {
            lua,
            raft_command: RaftCommandFactory::init_lua(),
            script_cache: Mutex::new(cache),
            script_map: Mutex::new(HashMap::new()),
            interrupt_flag: Arc::new(AtomicBool::new(false)),
        })
    }

    /// Execute Lua script, similar to Redis EVAL
    ///
    /// * `cache`   - Current Mocha cache reference
    /// * `script`  - Lua script content
    /// * `keys`    - KEYS table passed to script (subscripts starting from 1)
    /// * `args`    - ARGV table passed to script (subscript starting from 1)
    /// * `update`  - Update object used to record modifications
    pub fn exec_lua(
        &self,
        cache: &MyCache,
        script: &[u8],
        keys: &[Bytes],
        args: &[Bytes],
        update: &mut Update,
    ) -> Result<Value, ProtocolError> {
        self.interrupt_flag.store(false, Ordering::SeqCst);

        // Each invocation starts in RESP2. The scoped callbacks run serially
        // and share the same mode with conversion of the final Lua result.
        let script_resp = Cell::new(2);

        // 2. Set hooks
        // HookTriggers::default().every_count(1000) Triggered every 1000 instructions executed
        let flag = self.interrupt_flag.clone();
        // Note: According to the function signature you provided,
        // the callback function accepts two parameters (lua, debug)
        self.lua.set_hook(
            HookTriggers::default().every_nth_instruction(1000),
            move |_lua, _debug| {
                if flag.load(Ordering::Relaxed) {
                    return Err(LuaError::external("script interrupted by host"));
                }
                Ok(VmState::Continue)
            },
        )?;

        let func = self.get_or_compile_script(script)?;
        let update = RefCell::new(update);
        // Both callbacks execute the same command. Only redis.call raises errors.
        let invoke = |args: Variadic<mlua::String>| {
            if args.is_empty() {
                return Value::error(
                    "ERR Please specify at least one argument for this redis lib call",
                );
            }
            let items: Vec<_> = args
                .into_iter()
                .map(|arg| Value::BulkString(Some(Bytes::copy_from_slice(&arg.as_bytes()))))
                .collect();
            let mut operation = match self.raft_command.parse_request(&items) {
                Ok(op) => op,
                Err(error) => return script_argument_error(error, items.len()),
            };
            set_reply_protocol(&mut operation, script_resp.get());
            do_request(cache, operation, &mut update.borrow_mut(), false)
        };
        let res = self.lua.scope(|scope| -> mlua::Result<LuaValue> {
            let script_resp = &script_resp;
            let redis_call = scope.create_function(move |lua, args| {
                let value = invoke(args);
                if let Value::Error(message) = value {
                    let line = lua
                        .inspect_stack(1, |frame| frame.current_line())
                        .flatten()
                        .unwrap_or(1);
                    return Err(LuaError::external(CallError { message, line }));
                }
                value.into_lua_value(lua, script_resp.get())
            })?;
            let redis_pcall = scope.create_function(move |lua, args| {
                invoke(args).into_lua_value(lua, script_resp.get())
            })?;

            // ---- redis.setresp ----
            let redis_setresp = scope.create_function(move |_lua_ctx, ver: i64| {
                if ver != 2 && ver != 3 {
                    return Err(LuaError::external("RESP version must be 2 or 3"));
                }
                script_resp.set(ver as u8);
                Ok(())
            })?;

            // ---- redis.error_reply / redis.status_reply ----
            let redis_error_reply = scope.create_function(|lua_ctx, msg: mlua::String| {
                let table = lua_ctx.create_table()?;
                // Match Redis luaRedisErrorReplyCommand / luaPushErrorBuff:
                // use a C string, remove one leading '-', and take any bytes
                // before the first ASCII space as the error code.
                let bytes = msg.as_bytes();
                let bytes = bytes.split(|&byte| byte == 0).next().unwrap_or_default();
                let bytes = bytes.strip_prefix(b"-").unwrap_or(bytes);
                let (code, message) = match bytes.iter().position(|&byte| byte == b' ') {
                    Some(space) => (&bytes[..space], &bytes[space + 1..]),
                    None => (b"ERR".as_slice(), bytes),
                };
                // The helper trims only CR/LF at the message edges. Interior
                // newlines stay visible to Lua and are sanitized on the wire.
                let start = message
                    .iter()
                    .position(|byte| !matches!(byte, b'\r' | b'\n'))
                    .unwrap_or(message.len());
                let message = &message[start..];
                let end = message
                    .iter()
                    .rposition(|byte| !matches!(byte, b'\r' | b'\n'))
                    .map_or(0, |index| index + 1);
                let mut reply = Vec::with_capacity(code.len() + 1 + end);
                reply.extend_from_slice(code);
                reply.push(b' ');
                reply.extend_from_slice(&message[..end]);
                table.set("err", lua_ctx.create_string(&reply)?)?;
                Ok(table)
            })?;

            let redis_status_reply = scope.create_function(|lua_ctx, msg: String| {
                let table = lua_ctx.create_table()?;
                table.set("ok", msg)?;
                Ok(table)
            })?;

            // ---- Inject global Redis table ----
            let redis_table = self.lua.create_table()?;
            redis_table.set("call", redis_call)?;
            redis_table.set("pcall", redis_pcall)?;
            redis_table.set("setresp", redis_setresp)?;
            redis_table.set("error_reply", redis_error_reply)?;
            redis_table.set("status_reply", redis_status_reply)?;
            self.lua.globals().set("redis", redis_table)?;

            // ---- KEYS ----
            let keys_table = self.lua.create_table()?;
            for (i, key) in keys.iter().enumerate() {
                let lua_key = self.lua.create_string(key.as_ref())?;
                keys_table.set(i + 1, lua_key)?;
            }
            self.lua.globals().set("KEYS", keys_table)?;

            // ---- ARGV ----
            let argv_table = self.lua.create_table()?;
            for (i, arg) in args.iter().enumerate() {
                let lua_arg = self.lua.create_string(arg.as_ref())?;
                argv_table.set(i + 1, lua_arg)?;
            }
            self.lua.globals().set("ARGV", argv_table)?;

            // Execute pre compiled scripts
            func.call::<LuaValue>(())
        });
        self.interrupt_flag.store(true, Ordering::SeqCst);

        // The connection codec applies the client's wire protocol later.
        Value::from_lua(
            res.map_err(|error| script_error(error, script))?,
            script_resp.get(),
        )
    }

    /// Retrieve compiled functions from cache,
    /// if not available, compile and store them in cache (LRU elimination)
    fn get_or_compile_script(&self, script: &[u8]) -> Result<mlua::Function, ProtocolError> {
        if let Some(func) = self.script_cache.lock().get(script) {
            return Ok(func.clone());
        }

        let func = self
            .lua
            .load(script)
            .set_mode(mlua::ChunkMode::Text)
            .into_function()
            .map_err(|e| ProtocolError::ScriptCompileError(e.to_string()))?;

        self.script_cache
            .lock()
            .put(Bytes::copy_from_slice(script), func.clone());

        Ok(func)
    }
}
