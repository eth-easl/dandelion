#[cfg(feature = "trace-data")]
mod data;
mod timestamp;

#[cfg(any(feature = "trace-data", feature = "trace-timestamps"))]
use std::{
    cell::{OnceCell, UnsafeCell},
    sync::Arc,
};
use std::{fmt, time::Instant};

use crate::FunctionId;
#[cfg(feature = "trace-data")]
use data::DataCollection;
// make timestamp public enum
pub use timestamp::Timestamp;
#[cfg(feature = "trace-timestamps")]
use timestamp::TimestampCollection;

#[cfg(any(feature = "trace-data", feature = "trace-timestamps"))]
struct Inner {
    /// The function id for which this recorder was run. TODO: what is it for compositions?
    function_id: FunctionId,
    /// The id of the node that executed the function.
    /// Defaults to 0 for local execution regardless of the actual node id.
    node_id: UnsafeCell<u64>,
    /// The timestamps of all functions if this recorder records a composition execution.
    /// The outer vector indexes the function, the inner vector indexes the invocation of that function.
    children: OnceCell<Vec<Option<Vec<Recorder>>>>,

    /// The peak observed memory in bytes a function used during it's execution.
    peak_memory: UnsafeCell<u64>,

    /// The source (composition DSL) of the composition this recorder records, if it was not
    /// registered beforehand: the plan a metafunction's planner returned.
    plan: OnceCell<String>,

    /// The timestamp traces (only collected with `trace-timestamps` feature).
    #[cfg(feature = "trace-timestamps")]
    timestamps: TimestampCollection,

    /// The data traces (only collected with `trace-data` feature).
    #[cfg(feature = "trace-data")]
    data: DataCollection,
}

#[cfg(any(feature = "trace-data", feature = "trace-timestamps"))]
unsafe impl Send for Inner {}
#[cfg(any(feature = "trace-data", feature = "trace-timestamps"))]
unsafe impl Sync for Inner {}

#[derive(Clone)]
pub struct Recorder {
    #[cfg(any(feature = "trace-data", feature = "trace-timestamps"))]
    inner: std::sync::Arc<Inner>,
}

unsafe impl Send for Recorder {}
unsafe impl Sync for Recorder {}

impl Recorder {
    /// `_num_sets` is the number of data sets whose size is traced (with `trace-data`).
    pub fn new(_function_id: FunctionId, _num_sets: usize, _start: Instant) -> Self {
        Self {
            #[cfg(any(feature = "trace-data", feature = "trace-timestamps"))]
            inner: Arc::new(Inner {
                function_id: _function_id,
                node_id: UnsafeCell::new(0),
                children: OnceCell::new(),
                peak_memory: UnsafeCell::new(0),
                plan: OnceCell::new(),
                #[cfg(feature = "trace-timestamps")]
                timestamps: TimestampCollection::new(_start),
                #[cfg(feature = "trace-data")]
                data: DataCollection::new(_num_sets),
            }),
        }
    }

    pub fn new_from_parent(_function_id: FunctionId, _num_sets: usize, _parent: &Self) -> Self {
        Self {
            #[cfg(any(feature = "trace-data", feature = "trace-timestamps"))]
            inner: std::sync::Arc::new(Inner {
                function_id: _function_id,
                node_id: UnsafeCell::new(0),
                children: core::cell::OnceCell::new(),
                peak_memory: UnsafeCell::new(0),
                plan: core::cell::OnceCell::new(),
                #[cfg(feature = "trace-timestamps")]
                timestamps: TimestampCollection::new(_parent.inner.timestamps.start),
                #[cfg(feature = "trace-data")]
                data: DataCollection::new(_num_sets),
            }),
        }
    }

    pub fn add_children(&mut self, _children: Vec<Option<Vec<Recorder>>>) {
        #[cfg(any(feature = "trace-data", feature = "trace-timestamps"))]
        let _ = self.inner.children.set(_children);
    }

    /// Records the source (composition DSL) of the composition this recorder records, e.g. the
    /// plan returned by a metafunction's planner. Only the first call has an effect.
    pub fn set_plan(&self, _plan: &str) {
        #[cfg(any(feature = "trace-data", feature = "trace-timestamps"))]
        let _ = self.inner.plan.set(_plan.to_string());
    }

    /// Assuming this is only set once for a node.
    pub fn set_node_id(&mut self, _node_id: u64) {
        #[cfg(any(feature = "trace-data", feature = "trace-timestamps"))]
        unsafe {
            *UnsafeCell::raw_get(&self.inner.node_id) = _node_id;
        }
    }

    pub fn set_peak_memory(&mut self, _peak_memory: u64) {
        #[cfg(any(feature = "trace-data", feature = "trace-timestamps"))]
        unsafe {
            *UnsafeCell::raw_get(&self.inner.peak_memory) = _peak_memory;
        }
    }

    /// Assuming a timestamp is set only once.
    pub fn set_timestamp_now(&self, _ts: Timestamp) {
        #[cfg(feature = "trace-timestamps")]
        self.inner.timestamps.set_now(_ts);
    }

    /// Assuming a timestamp is set only once.
    pub fn set_timestamp(&self, _ts: Timestamp, _time: Instant) {
        #[cfg(feature = "trace-timestamps")]
        self.inner.timestamps.set(_ts, _time);
    }

    /// Assuming a timestamp is set only once.
    pub fn set_timestamp_micros(&self, _ts: Timestamp, _micros: u64) {
        #[cfg(feature = "trace-timestamps")]
        self.inner.timestamps.set_micros(_ts, _micros);
    }

    /// Get the offset of a timestamp to the start of the request.
    #[cfg(feature = "trace-timestamps")]
    pub fn get_timestamp(&self, ts: Timestamp) -> std::time::Duration {
        self.inner.timestamps.get(ts)
    }

    /// Assuming the data of a set is recorded only once.
    pub fn set_data(&self, _set_index: usize, _items: u64, _size: u64) {
        #[cfg(feature = "trace-data")]
        self.inner.data.set(_set_index, _items, _size);
    }

    /// Get `(items, size)` of the set at `set_index`, or `None` if the recorder has no such set.
    #[cfg(feature = "trace-data")]
    pub fn get_data(&self, set_index: usize) -> Option<(u64, u64)> {
        self.inner.data.get(set_index)
    }

    /// Number of sets this recorder traces the data of.
    #[cfg(feature = "trace-data")]
    pub fn num_sets(&self) -> usize {
        self.inner.data.len()
    }
}

impl fmt::Debug for Recorder {
    fn fmt(&self, _f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        #[cfg(any(feature = "trace-data", feature = "trace-timestamps"))]
        {
            use std::sync::Arc;
            if Arc::strong_count(&self.inner) + Arc::weak_count(&self.inner) > 1 {
                writeln!(_f, "Formatting Recorder with more than 1 references:")?;
            };
            let mut dbg_struct = _f.debug_struct("Recorder");
            dbg_struct
                .field("function_id", &self.inner.function_id)
                .field("node_id", &self.inner.node_id)
                .field("children", &self.inner.children)
                .field("peak_memory", &self.inner.peak_memory)
                .field("plan", &self.inner.plan);

            #[cfg(feature = "trace-timestamps")]
            dbg_struct.field("timestamps", &self.inner.timestamps);
            #[cfg(feature = "trace-data")]
            dbg_struct.field("data", &self.inner.data);

            dbg_struct.finish()
        }
        #[cfg(all(not(feature = "trace-data"), not(feature = "trace-timestamps")))]
        Ok(())
    }
}

impl fmt::Display for Recorder {
    fn fmt(&self, _f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Formats as a JSON struct.
        #[cfg(any(feature = "trace-data", feature = "trace-timestamps"))]
        {
            let node_id = unsafe { *self.inner.node_id.get() };
            let peak_mem = unsafe { *self.inner.peak_memory.get() };
            write!(
                _f,
                "{{\"id\": \"{}\", \"nodeId\": {}, \"peakMem\": {}",
                self.inner.function_id, node_id, peak_mem
            )?;

            #[cfg(feature = "trace-timestamps")]
            write!(_f, ", \"ts\": {}", self.inner.timestamps)?;

            #[cfg(feature = "trace-data")]
            write!(_f, ", \"data\": {}", self.inner.data)?;

            if let Some(plan) = self.inner.plan.get() {
                write!(_f, ", \"plan\": ")?;
                write_json_string(_f, plan)?;
            }

            write!(_f, ", \"children\": [")?;
            let mut need_comma = false;
            if let Some(children) = self.inner.children.get() {
                // A statement without invocations (None) is written as an empty group, so the
                // index of a group stays the index of its statement
                for child_recorders in children.iter() {
                    if need_comma {
                        write!(_f, ",")?;
                    }
                    write!(_f, "[")?;
                    let mut has_prev = false;
                    for r in child_recorders.iter().flatten() {
                        if has_prev {
                            write!(_f, ",")?;
                        }
                        write!(_f, "{}", r)?;
                        has_prev = true;
                    }
                    write!(_f, "]")?;
                    need_comma = true;
                }
            }
            write!(_f, "]}}")
        }
        #[cfg(all(not(feature = "trace-data"), not(feature = "trace-timestamps")))]
        Ok(())
    }
}

/// Writes `s` as a JSON string literal (quoted and escaped).
#[cfg_attr(not(any(feature = "trace-data", feature = "trace-timestamps")), allow(dead_code))]
fn write_json_string(f: &mut impl fmt::Write, s: &str) -> fmt::Result {
    f.write_char('"')?;
    for c in s.chars() {
        match c {
            '"' => f.write_str("\\\"")?,
            '\\' => f.write_str("\\\\")?,
            '\n' => f.write_str("\\n")?,
            '\r' => f.write_str("\\r")?,
            '\t' => f.write_str("\\t")?,
            c if (c as u32) < 0x20 => write!(f, "\\u{:04x}", c as u32)?,
            c => f.write_char(c)?,
        }
    }
    f.write_char('"')
}

#[cfg(test)]
mod tests {
    use super::write_json_string;

    #[test]
    fn json_string_is_escaped() {
        let mut out = String::new();
        write_json_string(&mut out, "composition q(a) => (b) {\n\tf(x = \"a\\b\");\u{1}}").unwrap();
        assert_eq!(out, r#""composition q(a) => (b) {\n\tf(x = \"a\\b\");\u0001}""#);
    }

    #[cfg(any(feature = "trace-data", feature = "trace-timestamps"))]
    #[test]
    fn groups_keep_their_statement_index_and_plan_is_written() {
        use super::Recorder;
        use std::{sync::Arc, time::Instant};
        let mut root = Recorder::new(Arc::new("q".to_string()), 0, Instant::now());
        let child = Recorder::new_from_parent(Arc::new("f".to_string()), 0, &root);
        child.set_plan("composition f () => () {}");
        root.add_children(vec![None, Some(vec![child])]);
        let json = root.to_string();
        assert!(json.contains(r#""children": [[],[{"id": "f""#), "{}", json);
        assert!(json.contains(r#""plan": "composition f () => () {}""#), "{}", json);
    }
}
