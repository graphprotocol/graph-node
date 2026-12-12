#[macro_export]
macro_rules! impl_slog_value {
    ($T:ty) => {
        impl_slog_value!($T, "{}");
    };
    ($T:ty, $fmt:expr) => {
        impl $crate::slog::Value for $T {
            fn serialize(
                &self,
                record: &$crate::slog::Record,
                key: $crate::slog::Key,
                serializer: &mut dyn $crate::slog::Serializer,
            ) -> $crate::slog::Result {
                format!($fmt, self).serialize(record, key, serializer)
            }
        }
    };
}

use slog::*;
use slog_async;
use slog_envlogger;
use slog_term::*;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::{
    fmt,
    io::{self, IsTerminal},
    result,
};

use crate::prelude::ENV_VARS;

pub mod codes;
pub mod common;
pub mod elastic;
pub mod factory;
pub mod file;
pub mod loki;
pub mod split;

pub fn logger(show_debug: bool) -> Logger {
    logger_with_levels(show_debug, ENV_VARS.log_levels.as_deref())
}

/// How many records the asynchronous drain of the split logger buffers;
/// when the buffer is full, records are dropped and the number dropped is
/// reported
pub(crate) const LOG_CHANNEL_SIZE: usize = 20_000;

pub fn logger_with_levels(show_debug: bool, levels: Option<&str>) -> Logger {
    let drain = FilteredAsync::new(
        terminal_drain(),
        show_debug,
        levels,
        ENV_VARS.log_channel_size,
    )
    .fuse();
    Logger::root(drain, o!())
}

/// Like `logger`, but the returned guard writes out buffered log records
/// when it is dropped; records logged after that are discarded
pub fn logger_with_guard(show_debug: bool) -> (Logger, LogGuard) {
    let (drain, guard) = FilteredAsync::with_guard(
        terminal_drain(),
        show_debug,
        ENV_VARS.log_levels.as_deref(),
        ENV_VARS.log_channel_size,
    );
    (Logger::root(drain.ignore_res(), o!()), guard)
}

fn terminal_drain() -> impl Drain<Ok = (), Err = Never> + Send + 'static {
    let use_color = io::stdout().is_terminal();
    let decorator = slog_term::TermDecorator::new().build();
    CustomFormat::new(decorator, use_color).fuse()
}

/// Filters records by level, then sends the ones that pass through a
/// bounded channel to a worker thread that writes them to the wrapped
/// drain.
///
/// The filter (`GRAPH_LOG`, on top of a default of `info`, or `debug` with
/// `show_debug`) runs in the thread that logs, before the channel. The
/// channel and its worker thread therefore only handle records that will be
/// written. Each `FilteredAsync` has its own channel and worker thread.
///
/// When the channel is full, records are dropped and counted, and the count
/// is reported with the same error record `slog_async::Async` uses. The
/// report is sent from the next call to `log`, whether or not that call's
/// record passes the filter, so filtered-out records don't hold it back.
/// The report itself is not filtered, and its count covers only records
/// that passed the filter.
struct FilteredAsync {
    filter: slog_envlogger::EnvLogger<Arc<DropReportingChannel>>,
    channel: Arc<DropReportingChannel>,
}

impl FilteredAsync {
    fn new<D>(drain: D, show_debug: bool, levels: Option<&str>, chan_size: NonZeroUsize) -> Self
    where
        D: Drain<Ok = (), Err = Never> + Send + 'static,
    {
        let core = slog_async::AsyncCore::custom(drain)
            .chan_size(chan_size.get())
            .build();
        Self::with_core(core, show_debug, levels)
    }

    /// Like `new`, but the worker thread is stopped by the returned guard
    /// instead of when the `FilteredAsync` is dropped. Once the guard is
    /// dropped, `log` returns an error for every record.
    fn with_guard<D>(
        drain: D,
        show_debug: bool,
        levels: Option<&str>,
        chan_size: NonZeroUsize,
    ) -> (Self, LogGuard)
    where
        D: Drain<Ok = (), Err = Never> + Send + 'static,
    {
        let (core, guard) = slog_async::AsyncCore::custom(drain)
            .chan_size(chan_size.get())
            .build_with_guard();
        let drain = Self::with_core(core, show_debug, levels);
        let guard = LogGuard {
            channel: drain.channel.clone(),
            _guard: guard,
        };
        (drain, guard)
    }

    fn with_core(core: slog_async::AsyncCore, show_debug: bool, levels: Option<&str>) -> Self {
        let channel = Arc::new(DropReportingChannel {
            core,
            dropped: AtomicUsize::new(0),
        });
        let filter = slog_envlogger::LogBuilder::new(channel.clone())
            .filter(
                None,
                if show_debug {
                    FilterLevel::Debug
                } else {
                    FilterLevel::Info
                },
            )
            .parse(levels.unwrap_or(""))
            .build();
        FilteredAsync { filter, channel }
    }
}

impl Drain for FilteredAsync {
    type Ok = ();
    type Err = slog_async::AsyncError;

    fn log(&self, record: &Record, values: &OwnedKVList) -> result::Result<(), Self::Err> {
        self.channel.report_dropped(values)?;
        self.filter.log(record, values)
    }
}

/// Returned by `logger_with_guard`. When dropped, it reports the records
/// dropped because the channel was full, then writes out the records in the
/// channel and stops the worker thread.
pub struct LogGuard {
    channel: Arc<DropReportingChannel>,
    // Dropped after `drop` has sent the report
    _guard: slog_async::AsyncGuard,
}

impl Drop for LogGuard {
    fn drop(&mut self) {
        let _ = self.channel.report_dropped(&o!().into());
    }
}

/// The channel of `FilteredAsync`, with the drop-and-report overflow
/// handling of `slog_async::Async`.
struct DropReportingChannel {
    core: slog_async::AsyncCore,
    /// Records dropped because the channel was full, not reported yet.
    dropped: AtomicUsize,
}

impl DropReportingChannel {
    /// Sends a report of the records dropped since the last report, if
    /// any. If the channel is still full, the count is kept for the next
    /// attempt.
    fn report_dropped(&self, values: &OwnedKVList) -> result::Result<(), slog_async::AsyncError> {
        // Checking first leaves the shared counter untouched in the common
        // case where nothing was dropped.
        if self.dropped.load(Ordering::Relaxed) == 0 {
            return Ok(());
        }
        let dropped = self.dropped.swap(0, Ordering::Relaxed);
        if dropped == 0 {
            return Ok(());
        }
        match self.core.log(
            &record!(
                Level::Error,
                "slog-async",
                &format_args!("slog-async: logger dropped messages due to channel overflow"),
                b!("count" => dropped)
            ),
            values,
        ) {
            Ok(()) => Ok(()),
            Err(slog_async::AsyncError::Full) => {
                self.dropped.fetch_add(dropped, Ordering::Relaxed);
                Ok(())
            }
            Err(e) => Err(e),
        }
    }
}

impl Drain for DropReportingChannel {
    type Ok = ();
    type Err = slog_async::AsyncError;

    fn log(&self, record: &Record, values: &OwnedKVList) -> result::Result<(), Self::Err> {
        match self.core.log(record, values) {
            Ok(()) => Ok(()),
            Err(slog_async::AsyncError::Full) => {
                self.dropped.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
            Err(e) => Err(e),
        }
    }
}

impl Drop for DropReportingChannel {
    fn drop(&mut self) {
        // Report what is left before `core` waits for the worker thread to
        // write out the channel.
        let _ = self.report_dropped(&o!().into());
    }
}

pub fn discard() -> Logger {
    Logger::root(slog::Discard, o!())
}

pub struct CustomFormat<D>
where
    D: Decorator,
{
    decorator: D,
    use_color: bool,
}

impl<D> Drain for CustomFormat<D>
where
    D: Decorator,
{
    type Ok = ();
    type Err = io::Error;

    fn log(&self, record: &Record, values: &OwnedKVList) -> result::Result<Self::Ok, Self::Err> {
        self.format_custom(record, values)
    }
}

impl<D> CustomFormat<D>
where
    D: Decorator,
{
    pub fn new(decorator: D, use_color: bool) -> Self {
        CustomFormat {
            decorator,
            use_color,
        }
    }

    fn format_custom(&self, record: &Record, values: &OwnedKVList) -> io::Result<()> {
        self.decorator.with_record(record, values, |mut decorator| {
            #[cfg(debug_assertions)]
            write!(decorator, "[DEBUG-BUILD] ")?;

            decorator.start_timestamp()?;
            formatted_timestamp_local(&mut decorator)?;
            decorator.start_whitespace()?;
            write!(decorator, " ")?;

            decorator.start_level()?;
            write!(decorator, "{}", record.level())?;

            decorator.start_whitespace()?;
            write!(decorator, " ")?;

            decorator.start_msg()?;
            // Escape control characters in the message, including newlines.
            let msg = escape_control_chars(record.msg().to_string());
            write!(decorator, "{}", msg)?;

            // Collect key values from the record
            let mut serializer = KeyValueSerializer::new();
            record.kv().serialize(record, &mut serializer)?;
            let body_kvs = serializer.finish();

            // Collect subgraph ID, components and extra key values from the record
            let mut serializer = HeaderSerializer::new();
            values.serialize(record, &mut serializer)?;
            let (subgraph_id, components, header_kvs) = serializer.finish();

            // Regular key values first
            for (k, v) in body_kvs.iter().chain(header_kvs.iter()) {
                decorator.start_comma()?;
                write!(decorator, ", ")?;

                decorator.start_key()?;
                write!(decorator, "{}", k)?;

                decorator.start_separator()?;
                write!(decorator, ": ")?;

                decorator.start_value()?;
                write!(decorator, "{}", v)?;
            }

            // Then log the subgraph ID (if present)
            if let Some(subgraph_id) = subgraph_id.as_ref() {
                decorator.start_comma()?;
                write!(decorator, ", ")?;
                decorator.start_key()?;
                write!(decorator, "subgraph_id")?;
                decorator.start_separator()?;
                write!(decorator, ": ")?;
                decorator.start_value()?;
                if self.use_color {
                    write!(decorator, "\u{001b}[35m{}\u{001b}[0m", subgraph_id)?;
                } else {
                    write!(decorator, "{}", subgraph_id)?;
                }
            }

            // Then log the component hierarchy
            if !components.is_empty() {
                decorator.start_comma()?;
                write!(decorator, ", ")?;
                decorator.start_key()?;
                write!(decorator, "component")?;
                decorator.start_separator()?;
                write!(decorator, ": ")?;
                decorator.start_value()?;
                if self.use_color {
                    write!(
                        decorator,
                        "\u{001b}[36m{}\u{001b}[0m",
                        components.join(" > ")
                    )?;
                } else {
                    write!(decorator, "{}", components.join(" > "))?;
                }
            }

            writeln!(decorator)?;
            decorator.flush()?;

            Ok(())
        })
    }
}

struct HeaderSerializer {
    subgraph_id: Option<String>,
    components: Vec<String>,
    kvs: Vec<(String, String)>,
}

impl HeaderSerializer {
    pub fn new() -> Self {
        Self {
            subgraph_id: None,
            components: vec![],
            kvs: vec![],
        }
    }

    pub fn finish(mut self) -> (Option<String>, Vec<String>, Vec<(String, String)>) {
        // Reverse components so the parent components come first
        self.components.reverse();

        (self.subgraph_id, self.components, self.kvs)
    }
}

macro_rules! s(
    ($s:expr, $k:expr, $v:expr) => {
        Ok(match $k {
            "component" => $s.components.push(format!("{}", $v)),
            "subgraph_id" => $s.subgraph_id = Some(format!("{}", $v)),
            _ => $s.kvs.push(($k.into(), format!("{}", $v))),
        })
    };
);

impl ser::Serializer for HeaderSerializer {
    fn emit_none(&mut self, key: Key) -> slog::Result {
        s!(self, key, "None")
    }

    fn emit_unit(&mut self, key: Key) -> slog::Result {
        s!(self, key, "()")
    }

    fn emit_bool(&mut self, key: Key, val: bool) -> slog::Result {
        s!(self, key, val)
    }

    fn emit_char(&mut self, key: Key, val: char) -> slog::Result {
        s!(self, key, val)
    }

    fn emit_usize(&mut self, key: Key, val: usize) -> slog::Result {
        s!(self, key, val)
    }

    fn emit_isize(&mut self, key: Key, val: isize) -> slog::Result {
        s!(self, key, val)
    }

    fn emit_u8(&mut self, key: Key, val: u8) -> slog::Result {
        s!(self, key, val)
    }

    fn emit_i8(&mut self, key: Key, val: i8) -> slog::Result {
        s!(self, key, val)
    }

    fn emit_u16(&mut self, key: Key, val: u16) -> slog::Result {
        s!(self, key, val)
    }

    fn emit_i16(&mut self, key: Key, val: i16) -> slog::Result {
        s!(self, key, val)
    }

    fn emit_u32(&mut self, key: Key, val: u32) -> slog::Result {
        s!(self, key, val)
    }

    fn emit_i32(&mut self, key: Key, val: i32) -> slog::Result {
        s!(self, key, val)
    }

    fn emit_f32(&mut self, key: Key, val: f32) -> slog::Result {
        s!(self, key, val)
    }

    fn emit_u64(&mut self, key: Key, val: u64) -> slog::Result {
        s!(self, key, val)
    }

    fn emit_i64(&mut self, key: Key, val: i64) -> slog::Result {
        s!(self, key, val)
    }

    fn emit_f64(&mut self, key: Key, val: f64) -> slog::Result {
        s!(self, key, val)
    }

    fn emit_str(&mut self, key: Key, val: &str) -> slog::Result {
        s!(self, key, val)
    }

    fn emit_arguments(&mut self, key: Key, val: &fmt::Arguments) -> slog::Result {
        s!(self, key, val)
    }
}

struct KeyValueSerializer {
    kvs: Vec<(String, String)>,
}

impl KeyValueSerializer {
    pub fn new() -> Self {
        Self { kvs: vec![] }
    }

    pub fn finish(self) -> Vec<(String, String)> {
        self.kvs
    }
}

macro_rules! s(
    ($s:expr, $k:expr, $v:expr) => {
        Ok($s.kvs.push(($k.into(), format!("{}", $v))))
    };
);

impl ser::Serializer for KeyValueSerializer {
    fn emit_none(&mut self, key: Key) -> slog::Result {
        s!(self, key, "None")
    }

    fn emit_unit(&mut self, key: Key) -> slog::Result {
        s!(self, key, "()")
    }

    fn emit_bool(&mut self, key: Key, val: bool) -> slog::Result {
        s!(self, key, val)
    }

    fn emit_char(&mut self, key: Key, val: char) -> slog::Result {
        s!(self, key, val)
    }

    fn emit_usize(&mut self, key: Key, val: usize) -> slog::Result {
        s!(self, key, val)
    }

    fn emit_isize(&mut self, key: Key, val: isize) -> slog::Result {
        s!(self, key, val)
    }

    fn emit_u8(&mut self, key: Key, val: u8) -> slog::Result {
        s!(self, key, val)
    }

    fn emit_i8(&mut self, key: Key, val: i8) -> slog::Result {
        s!(self, key, val)
    }

    fn emit_u16(&mut self, key: Key, val: u16) -> slog::Result {
        s!(self, key, val)
    }

    fn emit_i16(&mut self, key: Key, val: i16) -> slog::Result {
        s!(self, key, val)
    }

    fn emit_u32(&mut self, key: Key, val: u32) -> slog::Result {
        s!(self, key, val)
    }

    fn emit_i32(&mut self, key: Key, val: i32) -> slog::Result {
        s!(self, key, val)
    }

    fn emit_f32(&mut self, key: Key, val: f32) -> slog::Result {
        s!(self, key, val)
    }

    fn emit_u64(&mut self, key: Key, val: u64) -> slog::Result {
        s!(self, key, val)
    }

    fn emit_i64(&mut self, key: Key, val: i64) -> slog::Result {
        s!(self, key, val)
    }

    fn emit_f64(&mut self, key: Key, val: f64) -> slog::Result {
        s!(self, key, val)
    }

    fn emit_str(&mut self, key: Key, val: &str) -> slog::Result {
        s!(self, key, val)
    }

    fn emit_arguments(&mut self, key: Key, val: &fmt::Arguments) -> slog::Result {
        s!(self, key, val)
    }
}

fn formatted_timestamp_local(io: &mut impl io::Write) -> io::Result<()> {
    write!(
        io,
        "{}",
        chrono::Local::now().format(ENV_VARS.log_time_format.as_str())
    )
}

pub fn escape_control_chars(input: String) -> String {
    let should_escape = |c: char| c.is_control() && c != '\t';

    if !input.chars().any(should_escape) {
        return input;
    }

    let mut escaped = String::new();
    for c in input.chars() {
        match c {
            '\n' => escaped.push_str("\\n"),
            c if should_escape(c) => {
                let code = c as u32;
                escaped.push_str(&format!("\\u{{{:04x}}}", code));
            }
            _ => escaped.push(c),
        }
    }
    escaped
}

#[test]
fn test_escape_control_chars() {
    let test_cases = vec![
        (
            "This is a test\nwith some\tcontrol characters\x1B[1;32m and others.",
            "This is a test\\nwith some\tcontrol characters\\u{001b}[1;32m and others.",
        ),
        (
            "This string has no control characters.",
            "This string has no control characters.",
        ),
        (
            "This string has a tab\tbut no other control characters.",
            "This string has a tab\tbut no other control characters.",
        ),
    ];

    for (input, expected) in test_cases {
        let escaped = escape_control_chars(input.to_string());
        assert_eq!(escaped, expected);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Condvar, Mutex};
    use std::time::Duration;

    use super::*;

    /// A drain that records each record as `LEVEL message key=value...`.
    /// Until `open` is called, it holds the first record it gets, so the
    /// channel in front of it fills up.
    #[derive(Clone)]
    struct GatedDrain {
        state: Arc<(Mutex<GateState>, Condvar)>,
    }

    struct GateState {
        open: bool,
        /// Records passed to `log`, including one held at the gate
        received: usize,
        /// Records let through the gate
        records: Vec<String>,
    }

    impl GatedDrain {
        fn new(open: bool) -> Self {
            let state = GateState {
                open,
                received: 0,
                records: Vec::new(),
            };
            GatedDrain {
                state: Arc::new((Mutex::new(state), Condvar::new())),
            }
        }

        fn open(&self) {
            let (lock, cvar) = &*self.state;
            lock.lock().unwrap().open = true;
            cvar.notify_all();
        }

        /// Waits until `cond` holds. The timeout only turns a broken
        /// implementation into a failure instead of a hang.
        fn wait_until(&self, what: &str, cond: impl Fn(&GateState) -> bool) {
            let (lock, cvar) = &*self.state;
            let (_state, timeout) = cvar
                .wait_timeout_while(lock.lock().unwrap(), Duration::from_secs(60), |state| {
                    !cond(state)
                })
                .unwrap();
            assert!(!timeout.timed_out(), "timed out waiting for {what}");
        }

        fn records(&self) -> Vec<String> {
            self.state.0.lock().unwrap().records.clone()
        }
    }

    struct KvLine(String);

    impl ser::Serializer for KvLine {
        fn emit_arguments(&mut self, key: Key, val: &fmt::Arguments) -> slog::Result {
            self.0.push_str(&format!(" {}={}", key, val));
            Ok(())
        }
    }

    impl Drain for GatedDrain {
        type Ok = ();
        type Err = Never;

        fn log(&self, record: &Record, _: &OwnedKVList) -> result::Result<(), Never> {
            let mut line = KvLine(format!(
                "{} {}",
                record.level().as_short_str(),
                record.msg()
            ));
            record.kv().serialize(record, &mut line).unwrap();

            let (lock, cvar) = &*self.state;
            let mut state = lock.lock().unwrap();
            state.received += 1;
            cvar.notify_all();
            let mut state = cvar.wait_while(state, |state| !state.open).unwrap();
            state.records.push(line.0);
            cvar.notify_all();
            Ok(())
        }
    }

    fn filtered(
        drain: GatedDrain,
        show_debug: bool,
        levels: Option<&str>,
        chan_size: usize,
    ) -> Logger {
        let chan_size = NonZeroUsize::new(chan_size).unwrap();
        Logger::root(
            FilteredAsync::new(drain, show_debug, levels, chan_size).fuse(),
            o!(),
        )
    }

    /// The composition before `FilteredAsync`: the level filter on the
    /// worker thread, behind the channel.
    fn unfiltered(
        drain: GatedDrain,
        show_debug: bool,
        levels: Option<&str>,
        chan_size: usize,
    ) -> Logger {
        let drain = slog_envlogger::LogBuilder::new(drain)
            .filter(
                None,
                if show_debug {
                    FilterLevel::Debug
                } else {
                    FilterLevel::Info
                },
            )
            .parse(levels.unwrap_or(""))
            .build();
        let drain = slog_async::Async::new(drain)
            .chan_size(chan_size)
            .build()
            .fuse();
        Logger::root(drain, o!())
    }

    /// Logs `msg` at `level` as if from `module`.
    fn log_from(logger: &Logger, module: &'static str, level: Level, msg: &str) {
        let location = RecordLocation {
            file: file!(),
            line: line!(),
            column: column!(),
            function: "",
            module,
        };
        let rs = RecordStatic {
            location: &location,
            level,
            tag: "",
        };
        logger.log(&Record::new(&rs, &format_args!("{}", msg), BorrowedKV(&())));
    }

    /// Big enough that the equivalence tests never fill the channel.
    const ROOMY_CHAN_SIZE: usize = 1024;

    /// Logs `records` through a logger built by `build`, with a drain that
    /// never blocks, and returns what was written.
    fn written(
        build: fn(GatedDrain, bool, Option<&str>, usize) -> Logger,
        show_debug: bool,
        levels: Option<&str>,
        records: &[(&'static str, Level, &str)],
    ) -> Vec<String> {
        assert!(records.len() < ROOMY_CHAN_SIZE);
        let gated = GatedDrain::new(true);
        let logger = build(gated.clone(), show_debug, levels, ROOMY_CHAN_SIZE);
        for (module, level, msg) in records {
            log_from(&logger, module, *level, msg);
        }
        // Dropping the logger waits for the worker to drain the channel
        drop(logger);
        gated.records()
    }

    #[test]
    fn directives_select_the_same_records() {
        use Level::*;

        let cases: &[(&str, &[(&str, Level, &str)], &[&str])] = &[
            (
                "info/keep",
                &[
                    ("graph", Info, "keep this"),
                    ("graph", Info, "drop this"),
                    ("graph", Debug, "keep this too"),
                    ("graph", Error, "keep that"),
                ],
                &["INFO keep this", "ERRO keep that"],
            ),
            (
                "info,graph_chain_ethereum=trace",
                &[
                    ("graph_core", Trace, "core trace"),
                    ("graph_core", Info, "core info"),
                    ("graph_chain_ethereum", Trace, "ethereum trace"),
                    ("graph::log::tests", Trace, "tests trace"),
                ],
                &["INFO core info", "TRCE ethereum trace"],
            ),
            (
                "warn,graph_core=trace,graph_core::subgraph=error",
                &[
                    ("graph_core::runner", Trace, "runner trace"),
                    ("graph_core::subgraph", Warning, "subgraph warn"),
                    ("graph_core::subgraph::runner", Warning, "nested warn"),
                    ("graph_core::subgraph::runner", Error, "nested error"),
                    ("graph", Info, "graph info"),
                    ("graph", Warning, "graph warn"),
                ],
                &["TRCE runner trace", "ERRO nested error", "WARN graph warn"],
            ),
            (
                "off",
                &[
                    ("graph", Critical, "crit"),
                    ("graph", Error, "error"),
                    ("graph", Info, "info"),
                    ("graph", Trace, "trace"),
                ],
                &[],
            ),
        ];

        for (levels, records, expected) in cases {
            for show_debug in [false, true] {
                assert_eq!(
                    written(filtered, show_debug, Some(levels), records),
                    *expected,
                    "GRAPH_LOG={levels} show_debug={show_debug}"
                );
                assert_eq!(
                    written(unfiltered, show_debug, Some(levels), records),
                    *expected,
                    "GRAPH_LOG={levels} show_debug={show_debug}, filtering behind the channel"
                );
            }
        }
    }

    #[test]
    fn same_records_written_as_when_filtering_behind_the_channel() {
        const MODULES: &[&str] = &[
            "graph",
            "graph::log",
            "graph_core",
            "graph_core::subgraph",
            "graph_core::subgraph::runner",
            "graph_chain_ethereum",
        ];
        const LEVELS: &[Level] = &[
            Level::Critical,
            Level::Error,
            Level::Warning,
            Level::Info,
            Level::Debug,
            Level::Trace,
        ];
        const MESSAGES: &[&str] = &[
            "keep this",
            "drop this",
            "Start processing block",
            "other: keep",
        ];
        const SPECS: &[Option<&str>] = &[
            None,
            Some(""),
            Some("trace"),
            Some("debug"),
            Some("info"),
            Some("warn"),
            Some("error"),
            Some("crit"),
            Some("off"),
            Some("graph_core=debug"),
            Some("info,graph_chain_ethereum=trace"),
            Some("warn,graph_core=trace,graph_core::subgraph=error"),
            Some("trace,graph_core::subgraph=off"),
            Some("info/keep"),
            Some("trace/^Start"),
            Some("debug,graph_core=trace/keep$"),
            Some("info/[invalid"),
            Some("a/b/c"),
            Some("slog_async=off"),
        ];

        let mut records = Vec::new();
        for module in MODULES {
            for level in LEVELS {
                for msg in MESSAGES {
                    records.push((*module, *level, *msg));
                }
            }
        }

        for levels in SPECS {
            for show_debug in [false, true] {
                assert_eq!(
                    written(filtered, show_debug, *levels, &records),
                    written(unfiltered, show_debug, *levels, &records),
                    "GRAPH_LOG={levels:?} show_debug={show_debug}"
                );
            }
        }
    }

    #[test]
    fn records_filtered_out_do_not_use_channel_capacity() {
        const CHAN_SIZE: usize = 4;

        let burst_below_level = |logger: &Logger| {
            for i in 0..10 * CHAN_SIZE {
                trace!(logger, "trace {}", i);
                debug!(logger, "debug {}", i);
            }
        };
        let burst_not_matching = |logger: &Logger| {
            for i in 0..10 * CHAN_SIZE {
                info!(logger, "unmatched {}", i);
            }
        };
        let cases: [(Option<&str>, &dyn Fn(&Logger)); 2] = [
            (None, &burst_below_level),
            (Some("info/^(first|second|third)$"), &burst_not_matching),
        ];

        for (levels, burst) in cases {
            let gated = GatedDrain::new(false);
            let logger = filtered(gated.clone(), false, levels, CHAN_SIZE);

            // The worker thread blocks on the first record; the rest wait
            // in the channel. A burst of filtered-out records far larger
            // than the channel must not displace the records that pass.
            info!(logger, "first");
            burst(&logger);
            info!(logger, "second");
            info!(logger, "third");

            gated.open();
            drop(logger);

            assert_eq!(
                gated.records(),
                vec!["INFO first", "INFO second", "INFO third"],
                "GRAPH_LOG={levels:?}"
            );
        }
    }

    #[test]
    fn drop_report_is_sent_from_any_record() {
        const CHAN_SIZE: usize = 4;
        const REPORT: &str =
            "ERRO slog-async: logger dropped messages due to channel overflow count=2";

        // With the regex, the report does not match the filter but is
        // still written.
        for levels in [None, Some("info/^(held|queued|lost)")] {
            let gated = GatedDrain::new(false);
            let logger = filtered(gated.clone(), false, levels, CHAN_SIZE);

            // The worker thread takes the first record and blocks on it.
            info!(logger, "held");
            gated.wait_until("the worker to take the first record", |state| {
                state.received == 1
            });

            // Fill the channel, then overflow it with two records that
            // pass the filter. Filtered-out records are not counted.
            for i in 0..CHAN_SIZE {
                info!(logger, "queued {}", i);
            }
            info!(logger, "lost 0");
            trace!(logger, "filtered");
            info!(logger, "lost 1");
            debug!(logger, "filtered");

            gated.open();
            gated.wait_until("the channel to be written out", |state| {
                state.records.len() == 1 + CHAN_SIZE
            });

            // A record below the level sends the pending report.
            trace!(logger, "filtered");
            gated.wait_until("the drop report", |state| {
                state.records.len() == 2 + CHAN_SIZE
            });
            drop(logger);

            let mut expected = vec!["INFO held".to_string()];
            expected.extend((0..CHAN_SIZE).map(|i| format!("INFO queued {i}")));
            expected.push(REPORT.to_string());
            assert_eq!(gated.records(), expected, "GRAPH_LOG={levels:?}");
        }
    }

    #[test]
    fn guard_reports_drops_and_writes_out_the_channel() {
        const CHAN_SIZE: usize = 4;
        const REPORT: &str =
            "ERRO slog-async: logger dropped messages due to channel overflow count=1";

        let gated = GatedDrain::new(false);
        let chan_size = NonZeroUsize::new(CHAN_SIZE).unwrap();
        let (drain, guard) = FilteredAsync::with_guard(gated.clone(), false, None, chan_size);
        let logger = Logger::root(drain.ignore_res(), o!());

        // The worker thread takes the first record and blocks on it.
        info!(logger, "held");
        gated.wait_until("the worker to take the first record", |state| {
            state.received == 1
        });
        for i in 0..CHAN_SIZE {
            info!(logger, "queued {}", i);
        }
        info!(logger, "lost");
        gated.open();
        gated.wait_until("the channel to be written out", |state| {
            state.records.len() == 1 + CHAN_SIZE
        });

        // Dropping the guard sends the pending report and waits for it to
        // be written, while the logger is still in use.
        drop(guard);
        let mut expected = vec!["INFO held".to_string()];
        expected.extend((0..CHAN_SIZE).map(|i| format!("INFO queued {i}")));
        expected.push(REPORT.to_string());
        assert_eq!(gated.records(), expected);

        // Records logged after that are discarded.
        info!(logger, "after the guard");
        drop(logger);
        assert_eq!(gated.records(), expected);
    }
}
