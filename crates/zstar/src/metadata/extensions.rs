use std::sync::Arc;

use minicbor::{
    Encoder,
    encode::{Error, Write},
};

use crate::cbor::Value;

/// Extras retained when copying a member from a manifest page.
#[derive(Default)]
pub(crate) struct CopyExtensions {
    pub(crate) page: Option<Arc<PageExtensions>>,
    pub(crate) directory: ExtensionFields,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct PageExtensions {
    pub(crate) fields: ExtensionFields,
    pub(crate) attributes: ExtensionFields,
}

impl PageExtensions {
    pub(crate) fn memory(&self) -> u64 {
        64 + self.fields.memory() + self.attributes.memory()
    }
}

/// Optional manifest fields carried through a copy as CBOR values.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ExtensionFields(Option<Arc<Fields>>);

#[derive(Debug)]
struct Fields {
    values: Vec<(String, Value)>,
    memory: u64,
}

impl PartialEq for Fields {
    fn eq(&self, other: &Self) -> bool {
        self.values == other.values
    }
}

impl Eq for Fields {}

impl ExtensionFields {
    /// Build optional fields from typed CBOR values. Nested maps can have
    /// arbitrary text keys. Map ordering is normalized for comparisons.
    ///
    /// # Errors
    /// Rejects duplicate keys, names without the `x-` prefix, invalid
    /// negative integers and nesting beyond the implementation limit.
    pub fn try_new(fields: impl IntoIterator<Item = (String, Value)>) -> crate::Result<Self> {
        let mut fields: Vec<_> = fields.into_iter().collect();
        for (key, value) in &mut fields {
            if !key.starts_with("x-") {
                return Err(crate::error::invalid("extension names must start with x-"));
            }
            value.normalize(0)?;
        }
        let fields = Self::new(fields);
        if fields
            .values()
            .windows(2)
            .any(|pair| pair[0].0 == pair[1].0)
        {
            return Err(crate::error::invalid("duplicate extension name"));
        }
        Ok(fields)
    }

    pub(crate) fn new(mut values: Vec<(String, Value)>) -> Self {
        if values.is_empty() {
            return Self::default();
        }
        values.sort_unstable_by(|(a, _), (b, _)| (a.len(), a).cmp(&(b.len(), b)));
        let memory = 64
            + (values.capacity() * size_of::<(String, Value)>()) as u64
            + values
                .iter()
                .map(|(key, value)| key.capacity() as u64 + value_memory(value))
                .sum::<u64>();
        Self(Some(Arc::new(Fields { values, memory })))
    }

    /// Whether there are any extension fields at this scope.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.0.is_none()
    }

    /// The key-value pairs in deterministic CBOR key order.
    #[must_use]
    pub fn values(&self) -> &[(String, Value)] {
        self.0
            .as_ref()
            .map_or(&[], |fields| fields.values.as_slice())
    }

    /// Return a typed value by its full `x-` name.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&Value> {
        let pairs = self.values();
        let index = pairs
            .binary_search_by(|(key, _)| (key.len(), key.as_str()).cmp(&(name.len(), name)))
            .ok()?;
        Some(&pairs[index].1)
    }

    pub(crate) fn memory(&self) -> u64 {
        self.0.as_ref().map_or(0, |fields| fields.memory)
    }

    pub(crate) fn encode_fields<W: Write>(
        &self,
        encoder: &mut Encoder<W>,
    ) -> Result<(), Error<W::Error>> {
        for (key, value) in self.values() {
            encoder.str(key)?.encode(value)?;
        }
        Ok(())
    }
}

fn value_memory(value: &Value) -> u64 {
    match value {
        Value::Text(text) => text.capacity() as u64,
        Value::Bytes(bytes) => bytes.capacity() as u64,
        Value::Array(list) => {
            (list.capacity() * size_of::<Value>()) as u64
                + list.iter().map(value_memory).sum::<u64>()
        }
        Value::Map(map) => {
            (map.capacity() * size_of::<(String, Value)>()) as u64
                + map
                    .iter()
                    .map(|(key, value)| key.capacity() as u64 + value_memory(value))
                    .sum::<u64>()
        }
        _ => 0,
    }
}
