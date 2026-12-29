//! Host-side value model for the probe (the subset of JS values the demo
//! scripts and tests produce/consume).

#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Undefined,
    Hole,
    Null,
    Bool(bool),
    Int(i32),
    Float(f64),
    BigInt(String),
    Str(String),
    Bytes(Vec<u8>),
    Array(Vec<Value>),
    /// (key, value) in property order; numeric element keys of plain objects
    /// are stringified, as a JS object would present them.
    Object(Vec<(String, Value)>),
    Date(f64),
    Map(Vec<(Value, Value)>),
    Set(Vec<Value>),
    Error {
        name: String,
        message: String,
        stack: Option<String>,
        props: Vec<(String, Value)>,
    },
    Opaque {
        type_name: String,
        reference: u32,
        class: Option<String>,
        description: Option<String>,
    },
}

impl Value {
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Value::Str(s) => Some(s),
            _ => None,
        }
    }
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Value::Int(i) => Some(*i as i64),
            Value::Float(f)
                if f.fract() == 0.0 && *f >= i64::MIN as f64 && *f <= i64::MAX as f64 =>
            {
                Some(*f as i64)
            }
            _ => None,
        }
    }
    pub fn type_name(&self) -> &'static str {
        match self {
            Value::Undefined | Value::Hole => "undefined",
            Value::Null => "null",
            Value::Bool(_) => "boolean",
            Value::Int(_) | Value::Float(_) => "number",
            Value::BigInt(_) => "bigint",
            Value::Str(_) => "string",
            Value::Bytes(_)
            | Value::Array(_)
            | Value::Object(_)
            | Value::Map(_)
            | Value::Set(_) => "object",
            Value::Date(_) => "object",
            Value::Error { .. } => "object",
            Value::Opaque { .. } => "opaque",
        }
    }
}

impl From<&str> for Value {
    fn from(s: &str) -> Self {
        Value::Str(s.to_string())
    }
}
impl From<String> for Value {
    fn from(s: String) -> Self {
        Value::Str(s)
    }
}
impl From<i32> for Value {
    fn from(v: i32) -> Self {
        Value::Int(v)
    }
}
impl From<i64> for Value {
    fn from(v: i64) -> Self {
        if v >= i32::MIN as i64 && v <= i32::MAX as i64 {
            Value::Int(v as i32)
        } else {
            Value::Float(v as f64)
        }
    }
}
impl From<bool> for Value {
    fn from(v: bool) -> Self {
        Value::Bool(v)
    }
}
impl From<f64> for Value {
    fn from(v: f64) -> Self {
        Value::Float(v)
    }
}
/// Convenience constructor for param lists: `obj(&[("e", v)])`.
pub fn params(pairs: Vec<(&str, Value)>) -> Vec<(String, Value)> {
    pairs.into_iter().map(|(k, v)| (k.to_string(), v)).collect()
}
pub fn obj(pairs: Vec<(&str, Value)>) -> Value {
    Value::Object(pairs.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
}
