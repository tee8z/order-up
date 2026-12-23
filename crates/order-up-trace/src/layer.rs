//! `tracing-subscriber` layer that writes folded span trees as JSON lines.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::fs::OpenOptions;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context as _, Result};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Level, Metadata, Subscriber};
use tracing_subscriber::layer::{Context, Layer};
use tracing_subscriber::registry::LookupSpan;

use crate::fold::{FoldPolicy, NodeBuilder};
use crate::model::{Mark, MarkLevel, SpanNode, TraceRecord};

/// Environment variable naming the JSONL file to append traces to.
pub const ENV_FILE: &str = "ORDER_UP_TRACE_FILE";
/// Environment variable for the slow-span threshold in milliseconds.
pub const ENV_SLOW_MS: &str = "ORDER_UP_TRACE_SLOW_MS";
/// Environment variable listing comma-separated fields recorded in plain text.
pub const ENV_PLAIN_FIELDS: &str = "ORDER_UP_TRACE_PLAIN_FIELDS";

/// Field name that, when allowlisted, keeps `ERROR`/`WARN` event messages.
pub const MESSAGE_FIELD: &str = "message";

/// Layer settings.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TraceConfig {
    pub fold: FoldPolicy,
    /// Field names whose values are recorded in plain text. Every other value
    /// is reduced to its shape. Add `message` to keep event messages.
    pub plain_fields: BTreeSet<String>,
}

impl TraceConfig {
    /// Build settings from an environment lookup. Returns the target file, if
    /// tracing is enabled, together with the settings.
    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<Option<(PathBuf, Self)>> {
        let Some(path) = lookup(ENV_FILE).filter(|value| !value.trim().is_empty()) else {
            return Ok(None);
        };
        let mut config = Self::default();
        if let Some(raw) = lookup(ENV_SLOW_MS) {
            let millis: u64 = raw
                .trim()
                .parse()
                .with_context(|| format!("{ENV_SLOW_MS} must be whole milliseconds"))?;
            config.fold.slow = Duration::from_millis(millis);
        }
        if let Some(raw) = lookup(ENV_PLAIN_FIELDS) {
            config.plain_fields = raw
                .split(',')
                .map(str::trim)
                .filter(|name| !name.is_empty())
                .map(str::to_owned)
                .collect();
        }
        Ok(Some((PathBuf::from(path), config)))
    }

    fn is_plain(&self, field: &str) -> bool {
        self.plain_fields.contains(field)
    }
}

type Sink = Arc<Mutex<Box<dyn Write + Send>>>;

/// Writes one [`TraceRecord`] line per closed root span.
pub struct CompactTreeLayer {
    sink: Sink,
    config: TraceConfig,
}

impl CompactTreeLayer {
    pub fn new(writer: impl Write + Send + 'static, config: TraceConfig) -> Self {
        Self {
            sink: Arc::new(Mutex::new(Box::new(writer))),
            config,
        }
    }

    /// Append to `path`, creating it owner-only (`0600` on Unix) if needed.
    pub fn append_to(path: &Path, config: TraceConfig) -> io::Result<Self> {
        let mut options = OpenOptions::new();
        options.create(true).append(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        let file = options.open(path)?;
        Ok(Self::new(file, config))
    }

    fn emit(&self, root: SpanNode) {
        let Ok(mut line) = serde_json::to_vec(&TraceRecord::new(root)) else {
            return;
        };
        line.push(b'\n');
        let mut sink = self
            .sink
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        // A tracing layer must never panic or block the app on trace I/O.
        let _ = sink.write_all(&line).and_then(|()| sink.flush());
    }
}

/// Install a registry with [`CompactTreeLayer`] when `ORDER_UP_TRACE_FILE` is
/// set. Returns `Ok(false)` when tracing is not enabled.
pub fn try_init_from_env() -> Result<bool> {
    use tracing_subscriber::layer::SubscriberExt as _;
    use tracing_subscriber::util::SubscriberInitExt as _;

    let Some((path, config)) = TraceConfig::from_lookup(|key| std::env::var(key).ok())? else {
        return Ok(false);
    };
    let layer = CompactTreeLayer::append_to(&path, config)
        .with_context(|| format!("open {ENV_FILE}={}", path.display()))?;
    tracing_subscriber::registry()
        .with(layer)
        .try_init()
        .context("install trace subscriber")?;
    Ok(true)
}

struct OpenSpan {
    started: Instant,
    node: NodeBuilder,
}

impl<S> Layer<S> for CompactTreeLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        let Some(span) = ctx.span(id) else { return };
        let mut node = NodeBuilder::default();
        attrs.record(&mut FieldRecorder {
            config: &self.config,
            out: &mut node.fields,
        });
        span.extensions_mut().insert(OpenSpan {
            started: Instant::now(),
            node,
        });
    }

    fn on_record(&self, id: &Id, values: &Record<'_>, ctx: Context<'_, S>) {
        let Some(span) = ctx.span(id) else { return };
        let mut extensions = span.extensions_mut();
        if let Some(open) = extensions.get_mut::<OpenSpan>() {
            values.record(&mut FieldRecorder {
                config: &self.config,
                out: &mut open.node.fields,
            });
        }
    }

    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        let metadata = event.metadata();
        let level = match *metadata.level() {
            Level::ERROR => MarkLevel::Error,
            Level::WARN => MarkLevel::Warn,
            _ => return,
        };
        let Some(span) = ctx.event_span(event) else {
            return;
        };
        let message = self.config.is_plain(MESSAGE_FIELD).then(|| {
            let mut capture = MessageCapture::default();
            event.record(&mut capture);
            capture.0.unwrap_or_default()
        });
        let mark = Mark {
            level,
            at: callsite(metadata).unwrap_or_else(|| metadata.name().to_owned()),
            target: metadata.target().to_owned(),
            message,
        };
        let mut extensions = span.extensions_mut();
        if let Some(open) = extensions.get_mut::<OpenSpan>() {
            open.node.marks.push(mark);
        }
    }

    fn on_close(&self, id: Id, ctx: Context<'_, S>) {
        let Some(span) = ctx.span(&id) else { return };
        let Some(open) = span.extensions_mut().remove::<OpenSpan>() else {
            return;
        };
        let metadata = span.metadata();
        let node = open.node.finish(
            metadata.name().to_owned(),
            metadata.target().to_owned(),
            callsite(metadata),
            open.started.elapsed(),
        );
        // The registry keeps a parent open until all its children close, so
        // the parent's builder is still present here.
        if let Some(parent) = span.parent() {
            let mut extensions = parent.extensions_mut();
            if let Some(parent_open) = extensions.get_mut::<OpenSpan>() {
                parent_open.node.absorb(node, &self.config.fold);
                return;
            }
        }
        self.emit(node);
    }
}

fn callsite(metadata: &Metadata<'_>) -> Option<String> {
    Some(format!("{}:{}", metadata.file()?, metadata.line()?))
}

struct FieldRecorder<'a> {
    config: &'a TraceConfig,
    out: &'a mut BTreeMap<String, String>,
}

impl FieldRecorder<'_> {
    fn put(
        &mut self,
        field: &Field,
        plain: impl FnOnce() -> String,
        shape: impl FnOnce() -> String,
    ) {
        let value = if self.config.is_plain(field.name()) {
            plain()
        } else {
            shape()
        };
        self.out.insert(field.name().to_owned(), value);
    }
}

impl Visit for FieldRecorder<'_> {
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        self.put(field, || format!("{value:?}"), || "dbg".to_owned());
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.put(
            field,
            || value.to_owned(),
            || format!("str({})", value.chars().count()),
        );
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.put(field, || value.to_string(), || "i64".to_owned());
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.put(field, || value.to_string(), || "u64".to_owned());
    }

    fn record_f64(&mut self, field: &Field, value: f64) {
        self.put(field, || value.to_string(), || "f64".to_owned());
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.put(field, || value.to_string(), || "bool".to_owned());
    }

    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        self.put(field, || value.to_string(), || "error".to_owned());
    }
}

#[derive(Default)]
struct MessageCapture(Option<String>);

impl Visit for MessageCapture {
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        if field.name() == MESSAGE_FIELD {
            self.0 = Some(format!("{value:?}"));
        }
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == MESSAGE_FIELD {
            self.0 = Some(value.to_owned());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{parse_traces, Child};
    use tracing_subscriber::layer::SubscriberExt as _;

    #[derive(Clone, Default)]
    struct SharedBuf(Arc<Mutex<Vec<u8>>>);

    impl Write for SharedBuf {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn capture(config: TraceConfig, body: impl FnOnce()) -> Vec<TraceRecord> {
        let buf = SharedBuf::default();
        let subscriber =
            tracing_subscriber::registry().with(CompactTreeLayer::new(buf.clone(), config));
        tracing::subscriber::with_default(subscriber, body);
        let bytes = buf.0.lock().unwrap().clone();
        parse_traces(bytes.as_slice()).unwrap()
    }

    fn never_slow() -> TraceConfig {
        TraceConfig {
            fold: FoldPolicy {
                slow: Duration::from_secs(3600),
                max_kept_children: 32,
            },
            plain_fields: BTreeSet::new(),
        }
    }

    #[test]
    fn writes_one_folded_tree_per_root_and_keeps_error_paths() {
        let records = capture(never_slow(), || {
            let root = tracing::info_span!("handle", token = "s3cret", attempt = 3_u64);
            let _root = root.enter();
            for _ in 0..3 {
                let _q = tracing::debug_span!("db_query").entered();
            }
            {
                let _render = tracing::info_span!("render").entered();
                tracing::error!(secret = "hunter2", "render failed for hunter2");
            }
            tracing::info!("ignored info event");
        });

        assert_eq!(records.len(), 1);
        let root = &records[0].root;
        assert_eq!(root.name, "handle");
        assert_eq!(root.fields["token"], "str(6)");
        assert_eq!(root.fields["attempt"], "u64");
        assert!(root
            .at
            .as_deref()
            .is_some_and(|at| at.contains("layer.rs:")));
        assert!(root.marks.is_empty());
        assert_eq!(root.children.len(), 2);
        assert_eq!(root.children[0].name(), "db_query");
        assert_eq!(root.children[0].calls(), 3);
        let Child::Span(render) = &root.children[1] else {
            panic!("render must stay in full: {:?}", root.children[1]);
        };
        assert_eq!(render.marks.len(), 1);
        assert_eq!(render.marks[0].level, MarkLevel::Error);
        assert_eq!(render.marks[0].message, None);
        let line = serde_json::to_string(&records[0]).unwrap();
        assert!(
            !line.contains("hunter2") && !line.contains("s3cret"),
            "{line}"
        );
    }

    #[test]
    fn allowlisted_fields_and_messages_are_plain() {
        let mut config = never_slow();
        config.plain_fields = ["attempt", "message"].map(str::to_owned).into();
        let records = capture(config, || {
            let span = tracing::info_span!("job", attempt = 2_u64, branch = tracing::field::Empty);
            let _guard = span.enter();
            span.record("branch", "main");
            tracing::warn!("retrying");
        });
        let root = &records[0].root;
        assert_eq!(root.fields["attempt"], "2");
        assert_eq!(root.fields["branch"], "str(4)");
        assert_eq!(root.marks[0].level, MarkLevel::Warn);
        assert_eq!(root.marks[0].message.as_deref(), Some("retrying"));
    }

    #[test]
    fn events_outside_spans_and_sibling_roots_are_handled() {
        let records = capture(never_slow(), || {
            tracing::error!("no span");
            tracing::info_span!("first").in_scope(|| {});
            tracing::info_span!("second").in_scope(|| {});
        });
        let names: Vec<_> = records.iter().map(|r| r.root.name.as_str()).collect();
        assert_eq!(names, ["first", "second"]);
    }

    #[test]
    fn config_from_lookup_parses_env_and_defaults_off() {
        assert_eq!(TraceConfig::from_lookup(|_| None).unwrap(), None);
        assert_eq!(
            TraceConfig::from_lookup(|key| (key == ENV_FILE).then(|| "  ".into())).unwrap(),
            None
        );
        let (path, config) = TraceConfig::from_lookup(|key| match key {
            ENV_FILE => Some("/tmp/t.jsonl".into()),
            ENV_SLOW_MS => Some("12".into()),
            ENV_PLAIN_FIELDS => Some("a, b,,".into()),
            _ => None,
        })
        .unwrap()
        .unwrap();
        assert_eq!(path, PathBuf::from("/tmp/t.jsonl"));
        assert_eq!(config.fold.slow, Duration::from_millis(12));
        assert_eq!(config.plain_fields, ["a", "b"].map(str::to_owned).into());

        let error = TraceConfig::from_lookup(|key| match key {
            ENV_FILE => Some("x".into()),
            ENV_SLOW_MS => Some("fast".into()),
            _ => None,
        })
        .unwrap_err();
        assert!(error.to_string().contains(ENV_SLOW_MS));
    }

    #[test]
    fn append_to_creates_and_appends() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("trace.jsonl");
        for _ in 0..2 {
            let layer = CompactTreeLayer::append_to(&path, never_slow()).unwrap();
            let subscriber = tracing_subscriber::registry().with(layer);
            tracing::subscriber::with_default(subscriber, || {
                tracing::info_span!("run").in_scope(|| {});
            });
        }
        assert_eq!(crate::model::read_traces(&path).unwrap().len(), 2);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
    }
}
