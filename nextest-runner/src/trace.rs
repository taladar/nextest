// Copyright (c) The nextest Contributors
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Shows a test run and its tests in the trace they are part of (fork-only).
//!
//! **Only within a trace.** If whoever started nextest is traced, which a
//! recorded `TRACEPARENT` says, the run becomes a span, with one below it for
//! every test. A test that had to wait for rationd (see [`crate::ration`])
//! has a span for the wait, which links to the traces of what was in the way.
//! The test itself gets its span as `TRACEPARENT`. Otherwise nothing here does
//! anything.
//!
//! Nextest doesn't send the spans itself: it writes them to `salt-otel-span
//! send`, which has the endpoint and the token. Without that program there
//! are no spans. Nothing that goes wrong here affects a test, and nextest
//! doesn't wait for the spans to arrive.

use rand::RngExt;
use serde_json::{Value, json};
use std::{
    fmt,
    io::Write,
    process::Stdio,
    sync::{
        Mutex, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    time::SystemTime,
};
use tracing::debug;

/// The environment variable with the context of the caller's span.
pub(crate) const TRACEPARENT_ENV: &str = "TRACEPARENT";

/// The program that sends the spans.
const SENDER: &str = "salt-otel-span";

/// The context of a span in a recorded trace.
#[derive(Clone, Debug, Eq, PartialEq)]
struct Context {
    /// 32 lowercase hex digits.
    trace_id: String,
    /// 16 lowercase hex digits.
    span_id: String,
}

impl Context {
    /// Reads a `traceparent` of version 00; `None` if it isn't valid or the
    /// trace isn't recorded.
    fn parse(text: &str) -> Option<Self> {
        let is_id = |id: &str, length: usize| {
            id.len() == length
                && id
                    .bytes()
                    .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
                && id.bytes().any(|byte| byte != b'0')
        };
        let mut parts = text.split('-');
        let (version, trace_id, span_id, flags) =
            (parts.next()?, parts.next()?, parts.next()?, parts.next()?);
        let recorded = flags.len() == 2 && u8::from_str_radix(flags, 16).ok()? & 1 == 1;
        (parts.next().is_none()
            && version == "00"
            && is_id(trace_id, 32)
            && is_id(span_id, 16)
            && recorded)
            .then(|| Self {
                trace_id: trace_id.to_owned(),
                span_id: span_id.to_owned(),
            })
    }

    /// A new span in the same trace.
    fn child(&self) -> Self {
        // 0 is not a valid ID.
        let id: u64 = rand::rng().random_range(1..=u64::MAX);
        Self {
            trace_id: self.trace_id.clone(),
            span_id: format!("{id:016x}"),
        }
    }

    /// The `traceparent` for it.
    fn traceparent(&self) -> String {
        format!("00-{}-{}-01", self.trace_id, self.span_id)
    }
}

/// A resource that kept a test waiting.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Blocker {
    /// Its name.
    pub(crate) resource: String,
    /// The `traceparent` of whoever held it, if that is traced.
    pub(crate) trace: Option<String>,
}

/// How long a test waited for rationd, and what for.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct Wait {
    /// When it asked and when it was admitted; `None` if it was admitted at
    /// once.
    pub(crate) period: Option<(SystemTime, SystemTime)>,
    /// Whether it waited for the machine's CPU, memory, GPU, or I/O.
    pub(crate) budget: bool,
    /// The resources it waited for.
    pub(crate) blockers: Vec<Blocker>,
}

/// A span that hasn't ended yet.
#[derive(Debug)]
struct Open {
    context: Context,
    name: String,
    start: SystemTime,
}

/// An attribute in OTLP JSON.
fn attribute(key: &str, value: &str) -> Value {
    json!({ "key": key, "value": { "stringValue": value } })
}

/// A time in OTLP JSON, where 64-bit integers are strings.
fn unix_nanos(time: SystemTime) -> String {
    time.duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .to_string()
}

/// A finished span below `parent` in OTLP JSON.
fn finished(
    span: &Open,
    parent: &Context,
    end: SystemTime,
    attributes: &[Value],
    links: &[Context],
    failed: bool,
) -> Value {
    let links: Vec<_> = links
        .iter()
        .map(|link| json!({ "traceId": link.trace_id, "spanId": link.span_id }))
        .collect();
    json!({
        "traceId": span.context.trace_id,
        "spanId": span.context.span_id,
        "parentSpanId": parent.span_id,
        "name": span.name,
        // INTERNAL
        "kind": 1,
        "startTimeUnixNano": unix_nanos(span.start),
        "endTimeUnixNano": unix_nanos(end.max(span.start)),
        "attributes": attributes,
        "links": links,
        // 2 is ERROR, 0 is unset.
        "status": { "code": if failed { 2 } else { 0 } },
    })
}

/// The span of a test, from the moment it may start or asks rationd whether
/// it may.
#[derive(Debug)]
pub(crate) struct TestSpan(Open);

impl TestSpan {
    /// The `traceparent` of the span.
    pub(crate) fn traceparent(&self) -> String {
        self.0.context.traceparent()
    }
}

/// The spans of a test run. Dropping it ends the run.
pub(crate) struct Trace {
    /// Where the spans go; `None` once that failed.
    output: Mutex<Option<Box<dyn Write + Send>>>,
    /// The caller's span.
    caller: Context,
    /// The span of the run.
    run: Open,
    /// Whether a test failed.
    failed: AtomicBool,
}

impl fmt::Debug for Trace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Trace")
            .field("caller", &self.caller)
            .field("run", &self.run)
            .finish_non_exhaustive()
    }
}

impl Trace {
    /// Begins the span of the run if the caller is traced and there is a
    /// program to send spans with.
    pub(crate) fn begin() -> Option<Self> {
        let caller = Context::parse(&std::env::var(TRACEPARENT_ENV).ok()?)?;
        // It ends by itself after the last span, so nobody waits for it: a
        // test run shouldn't take longer because of its trace.
        let sender = std::process::Command::new(SENDER)
            .args(["send", "--service", "nextest"])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .spawn();
        match sender {
            Ok(mut sender) => Some(Self::new(caller, Box::new(sender.stdin.take()?))),
            Err(error) => {
                debug!("this run is not traced, {SENDER} can't be run: {error}");
                None
            }
        }
    }

    /// A run below `caller` that writes its spans to `output`.
    fn new(caller: Context, output: Box<dyn Write + Send>) -> Self {
        let run = Open {
            context: caller.child(),
            name: "nextest run".to_owned(),
            start: SystemTime::now(),
        };
        Self {
            output: Mutex::new(Some(output)),
            caller,
            run,
            failed: AtomicBool::new(false),
        }
    }

    /// Writes finished spans. The sender reads them at once, whatever the
    /// network does, so this doesn't block for long.
    fn write(&self, spans: &[Value]) {
        let lines: String = spans.iter().map(|span| format!("{span}\n")).collect();
        let mut output = self.output.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(writer) = output.as_mut()
            && let Err(error) = writer
                .write_all(lines.as_bytes())
                .and_then(|()| writer.flush())
        {
            // It said why on stderr.
            debug!("the rest of this run is not traced: {error}");
            *output = None;
        }
    }

    /// A test starts, or asks rationd whether it may.
    pub(crate) fn test_starts(&self, test_name: &str) -> TestSpan {
        TestSpan(Open {
            context: self.run.context.child(),
            name: test_name.to_owned(),
            start: SystemTime::now(),
        })
    }

    /// A test has ended after its last attempt.
    pub(crate) fn test_ends(
        &self,
        TestSpan(span): &TestSpan,
        binary_id: &str,
        attempts: u32,
        result: &str,
        wait: Option<&Wait>,
        succeeded: bool,
    ) {
        if !succeeded {
            self.failed.store(true, Ordering::Relaxed);
        }
        let mut spans = Vec::new();
        if let Some(wait) = wait
            && let Some((start, end)) = wait.period
        {
            let waiting = Open {
                context: span.context.child(),
                name: "wait for rationd".to_owned(),
                start,
            };
            let mut attributes = vec![attribute(
                "ration.wait.budget",
                if wait.budget { "true" } else { "false" },
            )];
            if !wait.blockers.is_empty() {
                let resources: Vec<_> = wait
                    .blockers
                    .iter()
                    .map(|blocker| blocker.resource.as_str())
                    .collect();
                attributes.push(attribute("ration.resources", &resources.join(" ")));
            }
            let links: Vec<_> = wait
                .blockers
                .iter()
                .filter_map(|blocker| Context::parse(blocker.trace.as_deref()?))
                .collect();
            spans.push(finished(
                &waiting,
                &span.context,
                end,
                &attributes,
                &links,
                false,
            ));
        }
        spans.push(finished(
            span,
            &self.run.context,
            SystemTime::now(),
            &[
                attribute("nextest.binary_id", binary_id),
                attribute("nextest.attempts", &attempts.to_string()),
                attribute("nextest.result", result),
            ],
            &[],
            !succeeded,
        ));
        self.write(&spans);
    }
}

impl Drop for Trace {
    fn drop(&mut self) {
        let run = finished(
            &self.run,
            &self.caller,
            SystemTime::now(),
            &[],
            &[],
            self.failed.load(Ordering::Relaxed),
        );
        self.write(&[run]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    /// The caller's context.
    const CALLER: &str = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";

    /// The context of other work that is traced.
    const OTHER: &str = "00-1af7651916cd43dd8448eb211c80319c-c7ad6b7169203331-01";

    /// Collects what is written.
    #[derive(Clone, Default)]
    struct Written(Arc<Mutex<Vec<u8>>>);

    impl Write for Written {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().write(buf)
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn a_test_and_its_wait_are_below_the_run() {
        let written = Written::default();
        let caller = Context::parse(CALLER).expect("a context");
        let trace = Trace::new(caller.clone(), Box::new(written.clone()));
        let test = trace.test_starts("module::works");
        let traceparent = test.traceparent();
        let now = SystemTime::now();
        let wait = Wait {
            period: Some((now, now)),
            budget: true,
            blockers: vec![
                Blocker {
                    resource: "account:x".to_owned(),
                    trace: Some(OTHER.to_owned()),
                },
                Blocker {
                    resource: "account:y".to_owned(),
                    trace: None,
                },
            ],
        };
        trace.test_ends(&test, "my-crate::tests", 2, "fail", Some(&wait), false);
        let other = trace.test_starts("module::also_works");
        trace.test_ends(&other, "my-crate::tests", 1, "pass", None, true);
        drop(trace);

        let data = written.0.lock().unwrap().clone();
        let spans: Vec<Value> = String::from_utf8(data)
            .expect("UTF-8")
            .lines()
            .map(|line| serde_json::from_str(line).expect("JSON"))
            .collect();
        let [wait, test, other, run] = spans.as_slice() else {
            panic!("four spans: {spans:?}");
        };
        assert_eq!(wait["name"], "wait for rationd");
        assert_eq!(wait["parentSpanId"], test["spanId"]);
        assert_eq!(
            wait["links"],
            json!([{
                "traceId": "1af7651916cd43dd8448eb211c80319c",
                "spanId": "c7ad6b7169203331",
            }]),
            "only traced ones are linked"
        );
        assert_eq!(
            wait["attributes"][1]["value"]["stringValue"],
            "account:x account:y"
        );
        assert_eq!(test["name"], "module::works");
        assert_eq!(test["parentSpanId"], run["spanId"]);
        assert_eq!(test["status"]["code"], 2);
        assert_eq!(
            traceparent,
            format!(
                "00-{}-{}-01",
                caller.trace_id,
                test["spanId"].as_str().expect("an ID")
            ),
            "what the test gets"
        );
        assert_eq!(other["status"]["code"], 0);
        assert_eq!(run["name"], "nextest run");
        assert_eq!(run["parentSpanId"], caller.span_id);
        assert_eq!(run["status"]["code"], 2);
    }

    #[test]
    fn only_recorded_traces_are_continued() {
        assert_eq!(
            Context::parse(CALLER).map(|context| context.traceparent()),
            Some(CALLER.to_owned())
        );
        for text in [
            "",
            "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-00",
            "01-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
            "00-00000000000000000000000000000000-b7ad6b7169203331-01",
            "00-0AF7651916CD43DD8448EB211C80319C-b7ad6b7169203331-01",
            "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01-x",
        ] {
            assert_eq!(Context::parse(text), None, "{text:?}");
        }
    }
}
