//! Typed parameters for a handler the caller already registered.
//!
//! `parse_params` and `document_params` stay in the method body and the
//! registration call. There is no `register_typed`.

use std::{borrow::Cow, ops::Deref};

use schemars::{JsonSchema, Schema, SchemaGenerator, json_schema};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as DeError};

use crate::{RegistrationError, RpcError, RpcServer};

/// Deserializes `params` into `P`.
///
/// Any failure is [`RpcError::invalid_params`]: code `-32602`, message
/// `Invalid params`. This function does not touch the server counters.
///
/// # Errors
///
/// [`RpcError::invalid_params`] when `params` does not match `P`.
pub fn parse_params<P: serde::de::DeserializeOwned>(
    params: serde_json::Value,
) -> Result<P, RpcError> {
    serde_json::from_value(params).map_err(|_| RpcError::invalid_params())
}

/// `deserialize_with` helper that keeps a present JSON `null`.
///
/// A missing field is left to serde. With `#[serde(default, deserialize_with = "keep_null")]`
/// on `Option<Value>`, absence stays `None` and a present `null` stays
/// `Some(Value::Null)`.
///
/// # Errors
///
/// Forwards the deserializer error when the input is not JSON.
pub fn keep_null<'de, D>(deserializer: D) -> Result<Option<serde_json::Value>, D::Error>
where
    D: Deserializer<'de>,
{
    let value = serde_json::Value::deserialize(deserializer)?;
    Ok(Some(value))
}

/// A string that still has a non-whitespace character after `trim`.
///
/// The stored text is the original text, including surrounding spaces.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NonBlank(String);

impl NonBlank {
    /// Borrows the stored text.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Returns the stored text.
    pub fn into_inner(self) -> String {
        self.0
    }
}

impl Deref for NonBlank {
    type Target = str;

    fn deref(&self) -> &str {
        &self.0
    }
}

impl From<NonBlank> for String {
    fn from(value: NonBlank) -> Self {
        value.0
    }
}

impl Serialize for NonBlank {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for NonBlank {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let text = String::deserialize(deserializer)?;
        if text.trim().is_empty() {
            return Err(DeError::custom("string must not be blank"));
        }
        Ok(Self(text))
    }
}

impl JsonSchema for NonBlank {
    fn schema_name() -> Cow<'static, str> {
        "NonBlank".into()
    }

    fn schema_id() -> Cow<'static, str> {
        concat!(module_path!(), "::NonBlank").into()
    }

    fn inline_schema() -> bool {
        true
    }

    fn json_schema(_generator: &mut SchemaGenerator) -> Schema {
        json_schema!({
            "type": "string",
            "pattern": "\\S"
        })
    }
}

/// Any JSON value except `null`.
#[derive(Clone, Debug, PartialEq)]
pub struct NonNull(serde_json::Value);

impl NonNull {
    /// Returns the stored value.
    pub fn into_inner(self) -> serde_json::Value {
        self.0
    }
}

impl Deref for NonNull {
    type Target = serde_json::Value;

    fn deref(&self) -> &serde_json::Value {
        &self.0
    }
}

impl From<NonNull> for serde_json::Value {
    fn from(value: NonNull) -> Self {
        value.0
    }
}

impl Serialize for NonNull {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        self.0.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for NonNull {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = serde_json::Value::deserialize(deserializer)?;
        if value.is_null() {
            return Err(DeError::custom("value must not be null"));
        }
        Ok(Self(value))
    }
}

impl JsonSchema for NonNull {
    fn schema_name() -> Cow<'static, str> {
        "NonNull".into()
    }

    fn schema_id() -> Cow<'static, str> {
        concat!(module_path!(), "::NonNull").into()
    }

    fn inline_schema() -> bool {
        true
    }

    fn json_schema(_generator: &mut SchemaGenerator) -> Schema {
        json_schema!({
            "not": { "type": "null" }
        })
    }
}

impl RpcServer {
    /// Builds the JSON Schema of `P` and stores it with [`Self::document_method`].
    ///
    /// The schema object is the one `schemars` produced, including an `examples`
    /// array when that array is present. The example passed to `document_method`
    /// is the first element of that array, or JSON `null` when the array is
    /// missing or empty.
    ///
    /// # Errors
    ///
    /// [`RegistrationError::UnknownMethod`] when `name` is not in
    /// [`Self::method_names`]. Nothing is stored in that case.
    pub fn document_params<P: JsonSchema>(&self, name: &str) -> Result<(), RegistrationError> {
        let schema = schemars::schema_for!(P).to_value();
        let example = first_example(&schema);
        self.document_method(name, schema, example)
    }
}

fn first_example(schema: &serde_json::Value) -> serde_json::Value {
    match schema.get("examples").and_then(serde_json::Value::as_array) {
        Some(items) => items.first().cloned().unwrap_or(serde_json::Value::Null),
        None => serde_json::Value::Null,
    }
}
