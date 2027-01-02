//! Outbound direct heap reader: decodes VM values straight out of the guest
//! arena, transcribed from the shipped `dist/reader.js` + `layout.generated.js`
//! (layout hash 0x388cce1b). Subset notes: typed arrays other than Uint8 and
//! Error `cause` handling are represented lossily (see REPORT.md); cyclic
//! values are rejected.

const TAG_PREFIX: u32 = 65528;
const T_UNDEFINED: u32 = 1;
const T_NULL: u32 = 2;
const T_BOOL: u32 = 3;
const T_INT: u32 = 4;
const T_HOLE: u32 = 5;
const T_STRING: u32 = 8;
const T_OBJECT: u32 = 9;
const T_SYMBOL: u32 = 10;
const T_BIGINT: u32 = 11;
const FIRST_REF: u32 = 8;
const HI_HOLE: u32 = (TAG_PREFIX << 16) | T_HOLE;
const HI_INT: u32 = (TAG_PREFIX << 16) | T_INT;

const HDR_FLAGS: usize = 2;
const HDR_SIZE: usize = 4;
const ROOTS_MAGIC: usize = 8;
const ROOTS_VERSION: usize = 12;
const ROOTS_ATOMS: usize = 16;
const ROOTS_MIN: usize = 96;
const MAGIC: u32 = 5458500;
const LAYOUT_HASH: u32 = 948751899;

const K_STR8: u8 = 2;
const K_STR16: u8 = 3;
const K_ROPE: u8 = 4;
const K_SLICE: u8 = 22;
const STR_LEN: usize = 8;
const STR_DATA: usize = 16;
const ROPE_LEFT: usize = 16;
const ROPE_RIGHT: usize = 20;
const SLICE_PARENT: usize = 16;
const SLICE_OFF: usize = 20;
const OBJ_CLASS: usize = 8;
const OBJ_PROTO: usize = 12;
const OBJ_PROPS: usize = 16;
const OBJ_ELEMENTS: usize = 20;
const OBJ_SLOTS: usize = 24;
const VA_LEN: usize = 8;
const VA_VALUES: usize = 16;
const TAB_COUNT: usize = 8;
const TAB_ENTRIES: usize = 24;
const PV_SHAPE: usize = 8;
const PV_LEN: usize = 12;
const PV_VALUES: usize = 16;
const SHAPE_DESCS: usize = 12;
const U32_DATA: usize = 12;
const ATOMS_ENTRIES: usize = 12;
const ATOMS_BASE_ENTRIES: usize = 20;
const ATOMS_BASE_COUNT: usize = 24;
const BYTES_LEN: usize = 8;
const BYTES_DATA: usize = 12;
const BIG_LEN: usize = 8;
const BIG_LIMBS: usize = 12;

const ROPE_FLATTENED: u16 = 2;
const ROPE_APPEND: u16 = 4;
const OBJ_INDEXED_PROPS: u16 = 2;
const OBJ_DICTIONARY: u16 = 128;
const BIGINT_NEG: u16 = 1;
const P_ENUMERABLE: u32 = 2;
const P_ACCESSOR: u32 = 8;
const A_INT: u32 = 2147483648;
const A_SYMBOL: u32 = 1073741824;
const A_INDEX: u32 = 1073741823;

const C_ORDINARY: u32 = 0;
const C_ARRAY: u32 = 1;
const C_ERROR: u32 = 4;
const C_MAP: u32 = 12;
const C_SET: u32 = 13;
const C_RECORD: u32 = 19;
const C_DATE: u32 = 20;
const C_ARRAY_BUFFER: u32 = 22;
const C_TYPED_ARRAY: u32 = 23;

fn class_name(cls: u32) -> Option<&'static str> {
    Some(match cls {
        0 => "Ordinary",
        1 => "Array",
        2 => "Function",
        3 => "HostFunction",
        4 => "Error",
        5 => "Arguments",
        6 => "ArrayIterator",
        7 => "BoundFunction",
        8 => "Boolean",
        9 => "Number",
        10 => "String",
        11 => "Symbol",
        12 => "Map",
        13 => "Set",
        14 => "WeakMap",
        15 => "WeakSet",
        16 => "CollectionIterator",
        17 => "Promise",
        18 => "BuiltinClosure",
        19 => "Record",
        20 => "Date",
        21 => "Generator",
        22 => "ArrayBuffer",
        23 => "TypedArray",
        24 => "DataView",
        25 => "RegExp",
        26 => "RegExpStringIterator",
        27 => "Proxy",
        28 => "IteratorHelper",
        29 => "RawJSON",
        30 => "BigInt",
        31 => "WeakRef",
        32 => "FinalizationRegistry",
        33 => "DisposableStack",
        34 => "CallSite",
        35 => "TextCodec",
        _ => return None,
    })
}

use super::value::Value;

fn u32_at(mem: &[u8], off: usize) -> Result<u32, String> {
    let b = mem
        .get(off..off + 4)
        .ok_or("djs heap read: u32 past arena")?;
    Ok(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
}
fn u16_at(mem: &[u8], off: usize) -> Result<u16, String> {
    let b = mem
        .get(off..off + 2)
        .ok_or("djs heap read: u16 past arena")?;
    Ok(u16::from_le_bytes([b[0], b[1]]))
}
fn f64_at(mem: &[u8], off: usize) -> Result<f64, String> {
    let b = mem
        .get(off..off + 8)
        .ok_or("djs heap read: f64 past arena")?;
    Ok(f64::from_le_bytes([
        b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
    ]))
}

const WIN1252_C1: [u32; 32] = [
    0x20AC, 0x0081, 0x201A, 0x0192, 0x201E, 0x2026, 0x2020, 0x2021, 0x02C6, 0x2030, 0x0160, 0x2039,
    0x0152, 0x008D, 0x017D, 0x008F, 0x0090, 0x2018, 0x2019, 0x201C, 0x201D, 0x2022, 0x2013, 0x2014,
    0x02DC, 0x2122, 0x0161, 0x203A, 0x0153, 0x009D, 0x017E, 0x0178,
];

fn latin1_string(mem: &[u8], at: usize, n: usize) -> Result<String, String> {
    let bytes = mem
        .get(at..at.checked_add(n).ok_or("overflow")?)
        .ok_or("djs heap read: string data past arena")?;
    let mut s = String::with_capacity(n);
    for &b in bytes {
        let cp = if (0x80..0xa0).contains(&b) {
            WIN1252_C1[(b - 0x80) as usize]
        } else {
            b as u32
        };
        s.push(char::from_u32(cp).unwrap_or('\u{fffd}'));
    }
    Ok(s)
}

fn utf16_string(mem: &[u8], at: usize, n: usize) -> Result<String, String> {
    let end = at
        .checked_add(n.checked_mul(2).ok_or("overflow")?)
        .ok_or("overflow")?;
    let bytes = mem
        .get(at..end)
        .ok_or("djs heap read: string data past arena")?;
    let units: Vec<u16> = bytes
        .as_chunks::<2>()
        .0
        .iter()
        .map(|c| u16::from_le_bytes([c[0], c[1]]))
        .collect();
    Ok(String::from_utf16_lossy(&units))
}

struct Rd<'a> {
    mem: &'a [u8],
    atoms: &'a mut Vec<Option<String>>,
    budget: i64,
    stack: Vec<u32>,
    atom_entries: u32,
    atom_base_entries: u32,
    atom_base_count: u32,
}

impl<'a> Rd<'a> {
    fn spend(&mut self, n: usize) -> Result<(), String> {
        self.budget -= n as i64;
        if self.budget < 0 {
            return Err("djs heap read: value too large (maxValues)".into());
        }
        Ok(())
    }
    fn slot(&mut self, off: usize, depth: usize) -> Result<Value, String> {
        let lo = u32_at(self.mem, off)?;
        let hi = u32_at(self.mem, off + 4)?;
        if hi >> 16 != TAG_PREFIX {
            return Ok(Value::Float(f64_at(self.mem, off)?));
        }
        self.tagged(hi & 0xffff, lo, depth)
    }
    fn slot_ref(&self, off: usize) -> Result<Option<u32>, String> {
        let hi = u32_at(self.mem, off + 4)?;
        if hi == ((TAG_PREFIX << 16) | T_OBJECT) {
            Ok(Some(u32_at(self.mem, off)?))
        } else {
            Ok(None)
        }
    }
    fn tagged(&mut self, tag: u32, payload: u32, depth: usize) -> Result<Value, String> {
        if depth > 48 {
            return Err("djs heap read: value nested too deep".into());
        }
        Ok(match tag {
            T_UNDEFINED | T_HOLE => Value::Undefined,
            T_NULL => Value::Null,
            T_BOOL => Value::Bool(payload != 0),
            T_INT => Value::Int(payload as i32),
            T_STRING => Value::Str(self.string(payload as usize, depth)?),
            T_OBJECT => return self.object(payload, depth),
            T_BIGINT => Value::BigInt(self.bigint(payload as usize)?),
            T_SYMBOL => {
                let desc = self.slot_if_string(payload as usize + 16, depth);
                Value::Opaque {
                    type_name: "symbol".into(),
                    reference: payload,
                    class: None,
                    description: desc,
                }
            }
            _ => {
                let name = match tag {
                    12 => "host_ref",
                    13 => "internal",
                    7 => "uninitialized",
                    _ => return Err(format!("djs heap: unexpected value tag {tag}")),
                };
                if tag < FIRST_REF {
                    return Err(format!("djs heap: unexpected value tag {tag}"));
                }
                Value::Opaque {
                    type_name: name.into(),
                    reference: payload,
                    class: None,
                    description: None,
                }
            }
        })
    }
    fn slot_if_string(&mut self, off: usize, depth: usize) -> Option<String> {
        let hi = u32_at(self.mem, off + 4).ok()?;
        if hi != ((TAG_PREFIX << 16) | T_STRING) {
            return None;
        }
        let lo = u32_at(self.mem, off).ok()?;
        self.string(lo as usize, depth).ok()
    }
    fn bigint(&mut self, off: usize) -> Result<String, String> {
        let len = u32_at(self.mem, off + BIG_LEN)? as usize;
        if len > 8192 {
            return Err("djs heap read: bigint too large".into());
        }
        // Charge the conversion up front (limbs are re-read and re-converted
        // per occurrence; the budget is what bounds total host work).
        self.spend(len.saturating_mul(8))?;
        let mut limbs: Vec<u32> = Vec::with_capacity(len);
        for i in 0..len {
            limbs.push(u32_at(self.mem, off + BIG_LIMBS + 4 * i)?);
        }
        // decimal conversion by repeated division by 1e9
        let mut chunks: Vec<u32> = Vec::new();
        let mut cur = limbs.clone();
        loop {
            let mut rem: u64 = 0;
            let mut next = vec![0u32; cur.len()];
            let mut any = false;
            for i in (0..cur.len()).rev() {
                let v = (rem << 32) | cur[i] as u64;
                next[i] = (v / 1_000_000_000) as u32;
                if next[i] != 0 {
                    any = true;
                }
                rem = v % 1_000_000_000;
            }
            chunks.push(rem as u32);
            cur = next;
            while cur.len() > 1 && *cur.last().unwrap() == 0 {
                cur.pop();
            }
            if !any {
                break;
            }
            if chunks.len() > 20000 {
                return Err("djs heap read: bigint too large".into());
            }
        }
        let mut s = String::new();
        if u16_at(self.mem, off + HDR_FLAGS)? & BIGINT_NEG != 0 {
            s.push('-');
        }
        for (i, c) in chunks.iter().rev().enumerate() {
            if i == 0 {
                s.push_str(&c.to_string());
            } else {
                s.push_str(&format!("{c:09}"));
            }
        }
        if s == "-0" {
            s = "0".into();
        }
        Ok(s)
    }
    fn string(&mut self, off: usize, depth: usize) -> Result<String, String> {
        if depth > 48 {
            return Err("djs heap read: string rope too deep".into());
        }
        let kind = *self
            .mem
            .get(off)
            .ok_or("djs heap read: string past arena")?;
        match kind {
            K_STR8 => {
                let n = u32_at(self.mem, off + STR_LEN)? as usize;
                self.spend(n)?;
                latin1_string(self.mem, off + STR_DATA, n)
            }
            K_STR16 => {
                let n = u32_at(self.mem, off + STR_LEN)? as usize;
                self.spend(n)?;
                utf16_string(self.mem, off + STR_DATA, n)
            }
            K_ROPE => {
                let flags = u16_at(self.mem, off + HDR_FLAGS)?;
                if flags & ROPE_APPEND != 0 {
                    return self.append_rope(off);
                }
                if flags & ROPE_FLATTENED != 0 {
                    let left = u32_at(self.mem, off + ROPE_LEFT)? as usize;
                    return self.string(left, depth + 1);
                }
                let left = u32_at(self.mem, off + ROPE_LEFT)? as usize;
                let right = u32_at(self.mem, off + ROPE_RIGHT)? as usize;
                let a = self.string(left, depth + 1)?;
                let b = self.string(right, depth + 1)?;
                Ok(a + &b)
            }
            K_SLICE => {
                let parent = u32_at(self.mem, off + SLICE_PARENT)? as usize;
                let soff = u32_at(self.mem, off + SLICE_OFF)? as usize;
                let n = u32_at(self.mem, off + STR_LEN)? as usize;
                self.spend(n)?;
                latin1_string(self.mem, parent + STR_DATA + soff, n)
            }
            _ => Err(format!("djs heap: cell {off} is not a string")),
        }
    }
    fn append_rope(&mut self, off: usize) -> Result<String, String> {
        let buf = u32_at(self.mem, off + ROPE_LEFT)? as usize;
        let n = u32_at(self.mem, off + STR_LEN)? as usize;
        self.spend(n)?;
        let kind = *self
            .mem
            .get(buf)
            .ok_or("djs heap read: append buffer past arena")?;
        if kind == K_STR8 {
            latin1_string(self.mem, buf + STR_DATA, n)
        } else {
            utf16_string(self.mem, buf + STR_DATA, n)
        }
    }
    fn key_str(&mut self, atom: u32, depth: usize) -> Result<Option<String>, String> {
        if atom & A_INT != 0 {
            return Ok(Some((atom & !A_INT).to_string()));
        }
        if atom & A_SYMBOL != 0 {
            return Ok(None);
        }
        let index = (atom & A_INDEX) as usize;
        // The atom index must land inside the two arena atom tables;
        // anything else is a corrupt/hostile handle. A hard ceiling also
        // bounds the cache Vec independently of table sizes.
        let n = self.atom_base_count as usize;
        let valid = index < n || index - n < self.atom_entries as usize;
        if !valid || index >= 1_000_000 {
            return Err("djs heap read: atom index out of range".into());
        }
        if index >= self.atoms.len() {
            self.atoms.resize(index + 1, None);
        }
        if let Some(Some(s)) = self.atoms.get(index) {
            return Ok(Some(s.clone()));
        }
        let n = self.atom_base_count as usize;
        let slot = if index < n {
            self.atom_base_entries as usize + VA_VALUES + 8 * index
        } else {
            self.atom_entries as usize + VA_VALUES + 8 * (index - n)
        };
        let lo = u32_at(self.mem, slot)?;
        let s = self.string(lo as usize, depth)?;
        if index < self.atoms.len() {
            self.atoms[index] = Some(s.clone());
        }
        Ok(Some(s))
    }
    fn slot_count(&self, off: usize) -> Result<usize, String> {
        let size = u32_at(self.mem, off + HDR_SIZE)? as usize;
        Ok(size.saturating_sub(OBJ_SLOTS) >> 3)
    }
    fn buffer_bytes(&self, buffer: usize) -> Result<Option<(usize, usize)>, String> {
        let slot = buffer + OBJ_SLOTS;
        let hi = u32_at(self.mem, slot + 4)?;
        if hi == ((TAG_PREFIX << 16) | T_UNDEFINED) {
            return Ok(None);
        }
        let cell = u32_at(self.mem, slot)? as usize;
        let len = u32_at(self.mem, cell + BYTES_LEN)? as usize;
        Ok(Some((cell + BYTES_DATA, len)))
    }
    fn object(&mut self, off: u32, depth: usize) -> Result<Value, String> {
        let offu = off as usize;
        let cls = u32_at(self.mem, offu + OBJ_CLASS)?;
        if cls == C_TYPED_ARRAY {
            // Only Uint8 is materialised (as Bytes); other kinds stay opaque.
            let slots = offu + OBJ_SLOTS;
            self.spend(1)?;
            let kind = self.slot(slots + 8, depth + 1)?;
            let kind_n = match kind {
                Value::Int(i) => i,
                Value::Float(f) => f as i32,
                _ => 1,
            };
            let byte_off_v = self.slot(slots + 16, depth + 1)?;
            let len_v = self.slot(slots + 24, depth + 1)?;
            let to_usize = |v: Value| -> usize {
                match v {
                    Value::Int(i) => i.max(0) as usize,
                    Value::Float(f) if f > 0.0 => f as usize,
                    _ => 0,
                }
            };
            let buf_ref = self.slot_ref(slots)?;
            if kind_n == 1 {
                if let Some(bref) = buf_ref
                    && let Some((at, blen)) = self.buffer_bytes(bref as usize)?
                {
                    let bo = to_usize(byte_off_v);
                    let ln = to_usize(len_v);
                    let n = if bo <= blen { ln.min(blen - bo) } else { 0 };
                    self.spend(n)?;
                    let bytes = self
                        .mem
                        .get(at + bo..at + bo + n)
                        .ok_or("typed array past arena")?
                        .to_vec();
                    return Ok(Value::Bytes(bytes));
                }
                return Ok(Value::Bytes(Vec::new()));
            }
            return Ok(Value::Opaque {
                type_name: "object".into(),
                reference: off,
                class: Some("TypedArray".into()),
                description: None,
            });
        }
        if cls == C_ARRAY_BUFFER {
            self.spend(1)?;
            return Ok(match self.buffer_bytes(offu)? {
                None => Value::Bytes(Vec::new()),
                Some((at, n)) => {
                    self.spend(n)?;
                    Value::Bytes(
                        self.mem
                            .get(at..at + n)
                            .ok_or("arraybuffer past arena")?
                            .to_vec(),
                    )
                }
            });
        }
        if cls == C_DATE {
            self.spend(1)?;
            let v = self.slot(offu + OBJ_SLOTS, depth + 1)?;
            let ms = match v {
                Value::Int(i) => i as f64,
                Value::Float(f) => f,
                _ => f64::NAN,
            };
            return Ok(Value::Date(ms));
        }
        if ![C_ARRAY, C_ORDINARY, C_ERROR, C_MAP, C_SET].contains(&cls) {
            return Ok(Value::Opaque {
                type_name: "object".into(),
                reference: off,
                class: Some(class_name(cls).unwrap_or("unknown").to_string()),
                description: None,
            });
        }
        if self.stack.contains(&off) {
            return Err("cyclic value".into());
        }
        self.stack.push(off);
        let r = match cls {
            C_ARRAY => self.array(offu, depth + 1),
            C_ORDINARY => self.plain(offu, depth + 1),
            C_ERROR => self.error(offu, depth + 1),
            C_MAP => self.collection(offu, true, depth + 1),
            _ => self.collection(offu, false, depth + 1),
        };
        self.stack.pop();
        r
    }
    fn set_prop(pairs: &mut Vec<(String, Value)>, key: String, val: Value) {
        if let Some(e) = pairs.iter_mut().find(|(k, _)| *k == key) {
            e.1 = val;
        } else {
            pairs.push((key, val));
        }
    }
    // One property-table/shape entry: (atom, flags, slot_offset)
    fn prop_entries(&mut self, off: usize) -> Result<Vec<(u32, u32, usize)>, String> {
        let t = u32_at(self.mem, off + OBJ_PROPS)? as usize;
        if t == 0 {
            return Ok(Vec::new());
        }
        let dict = u16_at(self.mem, off + HDR_FLAGS)? & OBJ_DICTIONARY != 0;
        let count = u32_at(self.mem, t + if dict { TAB_COUNT } else { PV_LEN })? as usize;
        if count > self.mem.len() / 8 + 1 {
            return Err("djs heap read: property count past arena".into());
        }
        self.spend(count + 1)?;
        let descs = if dict {
            0
        } else {
            let shape = u32_at(self.mem, t + PV_SHAPE)? as usize;
            u32_at(self.mem, shape + SHAPE_DESCS)? as usize + U32_DATA + 4
        };
        let mut out = Vec::with_capacity(count.min(1 << 20));
        for i in 0..count {
            let e = if dict {
                t + TAB_ENTRIES + 16 * i
            } else {
                descs + 8 * i
            };
            let atom = u32_at(self.mem, e)?;
            let flags = u32_at(self.mem, e + 4)?;
            let slot = if dict { e + 8 } else { t + PV_VALUES + 8 * i };
            out.push((atom, flags, slot));
        }
        Ok(out)
    }
    fn plain(&mut self, off: usize, depth: usize) -> Result<Value, String> {
        let mut pairs: Vec<(String, Value)> = Vec::new();
        let el = u32_at(self.mem, off + OBJ_ELEMENTS)? as usize;
        if el != 0 {
            let n = u32_at(self.mem, el + VA_LEN)? as usize;
            if n > self.mem.len() / 8 + 1 {
                return Err("djs heap read: elements past arena".into());
            }
            self.spend(n)?;
            for i in 0..n {
                let at = el + VA_VALUES + 8 * i;
                if u32_at(self.mem, at + 4)? != HI_HOLE {
                    let v = self.slot(at, depth + 1)?;
                    Self::set_prop(&mut pairs, i.to_string(), v);
                }
            }
        }
        for (atom, flags, slot) in self.prop_entries(off)? {
            if atom == 0 || flags & P_ACCESSOR != 0 || flags & P_ENUMERABLE == 0 {
                continue;
            }
            let Some(key) = self.key_str(atom, depth + 1)? else {
                continue;
            };
            let v = self.slot(slot, depth + 1)?;
            Self::set_prop(&mut pairs, key, v);
        }
        Ok(Value::Object(pairs))
    }
    fn lookup(
        &mut self,
        mut off: usize,
        name: &str,
        own: bool,
        depth: usize,
    ) -> Result<Option<usize>, String> {
        for _ in 0..64 {
            if off == 0 {
                break;
            }
            for (atom, flags, slot) in self.prop_entries(off)? {
                if atom == 0 {
                    continue;
                }
                if self.key_str(atom, depth + 1)?.as_deref() != Some(name) {
                    continue;
                }
                if flags & P_ACCESSOR != 0 {
                    return Ok(None);
                }
                return Ok(Some(slot));
            }
            if own {
                return Ok(None);
            }
            off = u32_at(self.mem, off + OBJ_PROTO)? as usize;
        }
        Ok(None)
    }
    fn text_property(
        &mut self,
        off: usize,
        name: &str,
        depth: usize,
    ) -> Result<Option<String>, String> {
        let Some(at) = self.lookup(off, name, false, depth)? else {
            return Ok(None);
        };
        let hi = u32_at(self.mem, at + 4)?;
        if hi >> 16 == TAG_PREFIX {
            let tag = hi & 0xffff;
            if ![T_STRING, T_INT, T_BOOL, T_NULL, T_BIGINT].contains(&tag) {
                return Ok(None);
            }
        }
        let v = self.slot(at, depth + 1)?;
        Ok(Some(match v {
            Value::Str(s) => s,
            Value::Int(i) => i.to_string(),
            Value::Float(f) => {
                if f.fract() == 0.0 && f.abs() < 1e21 {
                    format!("{}", f as i64)
                } else {
                    format!("{f}")
                }
            }
            Value::Bool(b) => b.to_string(),
            Value::Null => "null".into(),
            Value::BigInt(s) => s,
            Value::Undefined => "undefined".into(),
            _ => return Ok(None),
        }))
    }
    fn error(&mut self, off: usize, depth: usize) -> Result<Value, String> {
        let dom = self.slot_count(off)? >= 3;
        let name = if dom {
            self.slot_if_string(off + OBJ_SLOTS + 8, depth + 1)
        } else {
            self.text_property(off, "name", depth + 1)?
        }
        .unwrap_or_else(|| "Error".into());
        let message = if dom {
            self.slot_if_string(off + OBJ_SLOTS + 16, depth + 1)
        } else {
            self.text_property(off, "message", depth + 1)?
        }
        .unwrap_or_default();
        let mut stack = match self.lookup(off, "stack", true, depth + 1)? {
            Some(at) => self.slot_if_string(at, depth + 1),
            None => None,
        };
        if stack.is_none() && self.slot_count(off)? > 0 {
            let at = off + OBJ_SLOTS;
            stack = self.slot_if_string(at, depth + 1);
            if stack.is_none()
                && let Some(r) = self.slot_ref(at)?
            {
                let ru = r as usize;
                let cls = u32_at(self.mem, ru + OBJ_CLASS)?;
                let kind = (u16_at(self.mem, ru + HDR_FLAGS)? & 64512) >> 10;
                if cls == C_RECORD && kind == 9 {
                    stack = self.slot_if_string(ru + OBJ_SLOTS + 8, depth + 1);
                }
            }
        }
        let plain = self.plain(off, depth + 1)?;
        let props = match plain {
            Value::Object(p) => p
                .into_iter()
                .filter(|(k, _)| k != "name" && k != "message" && k != "stack")
                .collect(),
            _ => Vec::new(),
        };
        Ok(Value::Error {
            name,
            message,
            stack,
            props,
        })
    }
    fn collection(&mut self, off: usize, is_map: bool, depth: usize) -> Result<Value, String> {
        let el = u32_at(self.mem, off + OBJ_SLOTS)? as usize;
        let n = u32_at(self.mem, el + VA_LEN)? as usize;
        if n > self.mem.len() / 8 + 1 {
            return Err("djs heap read: collection past arena".into());
        }
        self.spend(n)?;
        let mut pairs: Vec<(Value, Value)> = Vec::new();
        let mut items: Vec<Value> = Vec::new();
        let mut i = 2usize;
        while i + 1 < n {
            let at = el + VA_VALUES + 8 * i;
            if u32_at(self.mem, at + 4)? != HI_HOLE {
                let k = self.slot(at, depth + 1)?;
                if is_map {
                    let v = self.slot(at + 8, depth + 1)?;
                    pairs.push((k, v));
                } else {
                    items.push(k);
                }
            }
            i += 2;
        }
        Ok(if is_map {
            Value::Map(pairs)
        } else {
            Value::Set(items)
        })
    }
    fn array(&mut self, off: usize, depth: usize) -> Result<Value, String> {
        let length_v = self.slot(off + OBJ_SLOTS, depth + 1)?;
        let length = match length_v {
            Value::Int(i) => i.max(0) as usize,
            Value::Float(f) if f > 0.0 => f as usize,
            _ => 0,
        };
        if length > 4096 {
            return Err("djs heap read: array length too large".into());
        }
        self.spend(length)?;
        let mut a: Vec<Value> = Vec::new();
        let el = u32_at(self.mem, off + OBJ_ELEMENTS)? as usize;
        if el != 0 {
            let n = u32_at(self.mem, el + VA_LEN)? as usize;
            if n > self.mem.len() / 8 + 1 {
                return Err("djs heap read: elements past arena".into());
            }
            self.spend(n + 1)?;
            for i in 0..n {
                let at = el + VA_VALUES + 8 * i;
                let hi = u32_at(self.mem, at + 4)?;
                if hi == HI_HOLE {
                    if a.len() <= i {
                        a.resize(i + 1, Value::Hole);
                    }
                    continue;
                }
                let v = if hi == HI_INT {
                    Value::Int(u32_at(self.mem, at)? as i32)
                } else {
                    self.slot(at, depth + 1)?
                };
                if a.len() == i {
                    a.push(v);
                } else if a.len() > i {
                    a[i] = v;
                } else {
                    a.resize(i, Value::Hole);
                    a.push(v);
                }
            }
        }
        let hf = u16_at(self.mem, off + HDR_FLAGS)?;
        if hf & OBJ_INDEXED_PROPS != 0 && hf & OBJ_DICTIONARY != 0 {
            for (atom, flags, slot) in self.prop_entries(off)? {
                if atom == 0 || flags & P_ACCESSOR != 0 || flags & P_ENUMERABLE == 0 {
                    continue;
                }
                let Some(key) = self.key_str(atom, depth + 1)? else {
                    continue;
                };
                if let Ok(idx) = key.parse::<usize>()
                    && key == idx.to_string()
                    && idx < 4096
                {
                    self.spend(1)?;
                    let v = self.slot(slot, depth + 1)?;
                    if a.len() <= idx {
                        a.resize(idx + 1, Value::Hole);
                    }
                    a[idx] = v;
                }
            }
        }
        if a.len() < length {
            a.resize(length, Value::Hole);
        }
        Ok(Value::Array(a))
    }
}

pub fn check_heap(mem: &[u8]) -> Result<(), String> {
    if mem.len() < ROOTS_MIN {
        return Err("not a djs heap: too small".into());
    }
    if u32_at(mem, ROOTS_MAGIC)? != MAGIC {
        return Err("not a djs heap: bad magic".into());
    }
    let v = u32_at(mem, ROOTS_VERSION)?;
    if v != LAYOUT_HASH {
        return Err(format!(
            "djs heap layout {v:x} does not match the reader's {LAYOUT_HASH:x}"
        ));
    }
    Ok(())
}

pub fn read_value(
    mem: &[u8],
    lo: u32,
    hi: u32,
    atom_cache: &mut Vec<Option<String>>,
) -> Result<Value, String> {
    check_heap(mem)?;
    let mut budget = 65536;
    let table = u32_at(mem, ROOTS_ATOMS)? as usize;
    let (atom_entries, atom_base_entries, atom_base_count) = if table == 0 {
        (0, 0, 0)
    } else {
        (
            u32_at(mem, table + ATOMS_ENTRIES)?,
            u32_at(mem, table + ATOMS_BASE_ENTRIES)?,
            u32_at(mem, table + ATOMS_BASE_COUNT)?,
        )
    };
    let mut rd = Rd {
        mem,
        atoms: atom_cache,
        budget: std::mem::take(&mut budget),
        stack: Vec::new(),
        atom_entries,
        atom_base_entries,
        atom_base_count,
    };
    if hi >> 16 != TAG_PREFIX {
        let bytes = [lo.to_le_bytes(), hi.to_le_bytes()].concat();
        return Ok(Value::Float(f64::from_le_bytes(bytes.try_into().unwrap())));
    }
    rd.tagged(hi & 0xffff, lo, 0)
}
