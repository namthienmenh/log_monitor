use std::collections::{BTreeMap, HashMap};
use std::fmt;

use serde::de::{DeserializeSeed, IgnoredAny, MapAccess, Visitor};
use serde::Deserializer;

/// Pre-compiled schema of JSON field paths needed by rules and templates.
/// Enables O(1) index-based lookups and selective parsing that skips unneeded JSON keys.
#[derive(Debug, Clone)]
pub struct FieldSchema {
    key_to_id: HashMap<String, usize>,
    root: SchemaNode,
    field_count: usize,
}

#[derive(Debug, Clone, Default)]
struct SchemaNode {
    field_id: Option<usize>,
    children: BTreeMap<String, SchemaNode>,
}

/// Extracted values indexed by `field_id` from `FieldSchema`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtractedFields {
    values: Vec<Option<String>>,
}

impl ExtractedFields {
    #[inline]
    pub fn get(&self, field_id: usize) -> Option<&str> {
        self.values.get(field_id).and_then(|v| v.as_deref())
    }
}

impl FieldSchema {
    pub fn build<'a>(paths: impl IntoIterator<Item = &'a str>) -> Self {
        let mut key_to_id = HashMap::new();
        let mut root = SchemaNode::default();

        for path in paths {
            let trimmed = path.trim();
            if trimmed.is_empty() || key_to_id.contains_key(trimmed) {
                continue;
            }
            let id = key_to_id.len();
            key_to_id.insert(trimmed.to_string(), id);

            let mut node = &mut root;
            for segment in trimmed.split('.') {
                node = node.children.entry(segment.to_string()).or_default();
            }
            node.field_id = Some(id);
        }

        let field_count = key_to_id.len();
        Self {
            key_to_id,
            root,
            field_count,
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.field_count == 0
    }

    #[inline]
    pub fn field_id(&self, path: &str) -> Option<usize> {
        self.key_to_id.get(path).copied()
    }

    /// Selectively parse a JSON object line, extracting only keys registered in this schema.
    /// Returns `None` immediately if the line does not look like a JSON object or fails to parse.
    pub fn extract(&self, line: &str) -> Option<ExtractedFields> {
        if self.field_count == 0 {
            return None;
        }
        let trimmed = line.trim_start();
        if !trimmed.starts_with('{') {
            return None;
        }

        let mut values = vec![None; self.field_count];
        let mut deserializer = serde_json::Deserializer::from_str(trimmed);
        let seed = ObjectSeed {
            node: &self.root,
            values: &mut values,
        };
        if seed.deserialize(&mut deserializer).is_ok() {
            Some(ExtractedFields { values })
        } else {
            None
        }
    }
}

struct ObjectSeed<'a> {
    node: &'a SchemaNode,
    values: &'a mut [Option<String>],
}

impl<'de, 'a> DeserializeSeed<'de> for ObjectSeed<'a> {
    type Value = ();

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_any(NodeVisitor {
            node: self.node,
            values: self.values,
        })
    }
}

struct NodeVisitor<'a> {
    node: &'a SchemaNode,
    values: &'a mut [Option<String>],
}

impl<'de, 'a> Visitor<'de> for NodeVisitor<'a> {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a JSON value")
    }

    fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        while let Some(key) = map.next_key::<&str>()? {
            if let Some(child) = self.node.children.get(key) {
                if child.children.is_empty() {
                    if let Some(field_id) = child.field_id {
                        let value = map.next_value_seed(ScalarSeed)?;
                        self.values[field_id] = value;
                    } else {
                        let _ = map.next_value::<IgnoredAny>()?;
                    }
                } else {
                    map.next_value_seed(ObjectSeed {
                        node: child,
                        values: self.values,
                    })?;
                }
            } else {
                let _ = map.next_value::<IgnoredAny>()?;
            }
        }
        Ok(())
    }

    fn visit_bool<E>(self, v: bool) -> Result<Self::Value, E> {
        if let Some(id) = self.node.field_id {
            self.values[id] = Some(v.to_string());
        }
        Ok(())
    }

    fn visit_i64<E>(self, v: i64) -> Result<Self::Value, E> {
        if let Some(id) = self.node.field_id {
            self.values[id] = Some(v.to_string());
        }
        Ok(())
    }

    fn visit_u64<E>(self, v: u64) -> Result<Self::Value, E> {
        if let Some(id) = self.node.field_id {
            self.values[id] = Some(v.to_string());
        }
        Ok(())
    }

    fn visit_f64<E>(self, v: f64) -> Result<Self::Value, E> {
        if let Some(id) = self.node.field_id {
            self.values[id] = Some(v.to_string());
        }
        Ok(())
    }

    fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> {
        if let Some(id) = self.node.field_id {
            self.values[id] = Some(v.to_string());
        }
        Ok(())
    }

    fn visit_string<E>(self, v: String) -> Result<Self::Value, E> {
        if let Some(id) = self.node.field_id {
            self.values[id] = Some(v);
        }
        Ok(())
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(())
    }

    fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
    where
        A: serde::de::SeqAccess<'de>,
    {
        while seq.next_element::<IgnoredAny>()?.is_some() {}
        Ok(())
    }
}

struct ScalarSeed;

impl<'de> DeserializeSeed<'de> for ScalarSeed {
    type Value = Option<String>;

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_any(ScalarVisitor)
    }
}

struct ScalarVisitor;

impl<'de> Visitor<'de> for ScalarVisitor {
    type Value = Option<String>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a JSON scalar or value")
    }

    fn visit_bool<E>(self, v: bool) -> Result<Self::Value, E> {
        Ok(Some(v.to_string()))
    }

    fn visit_i64<E>(self, v: i64) -> Result<Self::Value, E> {
        Ok(Some(v.to_string()))
    }

    fn visit_u64<E>(self, v: u64) -> Result<Self::Value, E> {
        Ok(Some(v.to_string()))
    }

    fn visit_f64<E>(self, v: f64) -> Result<Self::Value, E> {
        Ok(Some(v.to_string()))
    }

    fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> {
        Ok(Some(v.to_string()))
    }

    fn visit_string<E>(self, v: String) -> Result<Self::Value, E> {
        Ok(Some(v))
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
    where
        A: serde::de::SeqAccess<'de>,
    {
        while seq.next_element::<IgnoredAny>()?.is_some() {}
        Ok(None)
    }

    fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_top_level_and_nested_fields_while_skipping_others() {
        let schema = FieldSchema::build(["level", "component", "message", "error.code"]);
        let line = r#"{"level":"ERROR","component":"payment","big_blob":[1,2,{"nested":"ignored"}],"error":{"code":504,"detail":"gateway"},"message":"upstream timeout"}"#;
        let extracted = schema.extract(line).expect("valid json");

        assert_eq!(
            extracted.get(schema.field_id("level").unwrap()),
            Some("ERROR")
        );
        assert_eq!(
            extracted.get(schema.field_id("component").unwrap()),
            Some("payment")
        );
        assert_eq!(
            extracted.get(schema.field_id("message").unwrap()),
            Some("upstream timeout")
        );
        assert_eq!(
            extracted.get(schema.field_id("error.code").unwrap()),
            Some("504")
        );
    }

    #[test]
    fn returns_none_for_non_json_lines() {
        let schema = FieldSchema::build(["level"]);
        assert!(schema.extract("2026-01-01 INFO plain text").is_none());
        assert!(schema.extract("{broken json").is_none());
    }
}
