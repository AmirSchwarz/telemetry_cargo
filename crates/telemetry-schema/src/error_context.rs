use super::{validate_id, Properties, SchemaError};

/// Reads the optional context pair on a typed error. Context is always a pair
/// of semantic identifiers. Callers authorize exact pairs for their app.
pub fn error_context(properties: &Properties) -> Result<Option<(&str, &str)>, SchemaError> {
    match (
        properties.get("context_key"),
        properties.get("context_value"),
    ) {
        (None, None) => Ok(None),
        (Some(key), Some(value)) => {
            let invalid = SchemaError("invalid error context pair");
            let (Some(key), Some(value)) = (key.as_str(), value.as_str()) else {
                return Err(invalid);
            };
            if validate_id(key).is_err() || validate_id(value).is_err() {
                return Err(invalid);
            }
            Ok(Some((key, value)))
        }
        _ => Err(SchemaError(
            "error context key and value are required together",
        )),
    }
}
