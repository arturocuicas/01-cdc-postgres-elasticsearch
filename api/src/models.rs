use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// A row of the `products` table (source of truth).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, sqlx::FromRow)]
pub struct Product {
    pub id: i32,
    pub name: String,
    pub description: String,
    pub price: f64,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Body of POST / PUT.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ProductIn {
    pub name: String,
    #[serde(default)]
    pub description: String,
    pub price: f64,
}

/// Validation error for a field, in the FastAPI format (`loc`, `msg`, `type`): a widespread
/// convention that the front parses.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct FieldError {
    pub loc: Vec<String>,
    pub msg: String,
    #[serde(rename = "type")]
    pub kind: String,
}

impl FieldError {
    fn body(field: &str, kind: &str, msg: impl Into<String>) -> Self {
        Self { loc: vec!["body".into(), field.into()], msg: msg.into(), kind: kind.into() }
    }
}

/// `price` is NUMERIC(10,2) in Postgres: at most 8 integer digits.
pub const MAX_PRICE: f64 = 100_000_000.0;

/// Input validation. Returns every error, not just the first one.
pub trait Validate {
    fn validate(&self) -> Result<(), Vec<FieldError>>;
}

impl Validate for ProductIn {
    fn validate(&self) -> Result<(), Vec<FieldError>> {
        let mut errors = Vec::new();
        if self.name.trim().is_empty() {
            errors.push(FieldError::body("name", "string_too_short", "String should have at least 1 character"));
        }
        if self.price.is_nan() || self.price < 0.0 {
            errors.push(FieldError::body("price", "greater_than_equal", "Input should be greater than or equal to 0"));
        } else if self.price >= MAX_PRICE {
            errors.push(FieldError::body("price", "less_than", format!("Input should be less than {MAX_PRICE}")));
        }
        if errors.is_empty() { Ok(()) } else { Err(errors) }
    }
}

impl ProductIn {
    /// Normalizes the input before storing it (no surrounding whitespace).
    pub fn normalized(self) -> Self {
        Self { name: self.name.trim().to_string(), description: self.description.trim().to_string(), ..self }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn input(name: &str, price: f64) -> ProductIn {
        ProductIn { name: name.into(), description: String::new(), price }
    }

    #[test]
    fn valid_product() {
        assert_eq!(input("Keyboard", 0.0).validate(), Ok(()));
        assert_eq!(input("Keyboard", 99_999_999.99).validate(), Ok(()));
    }

    #[test]
    fn empty_or_blank_name() {
        for name in ["", "   "] {
            let errs = input(name, 1.0).validate().unwrap_err();
            assert_eq!(errs.len(), 1);
            assert_eq!(errs[0].loc, ["body", "name"]);
        }
    }

    #[test]
    fn negative_or_out_of_range_price() {
        let errs = input("x", -0.01).validate().unwrap_err();
        assert_eq!(errs[0].kind, "greater_than_equal");
        let errs = input("x", MAX_PRICE).validate().unwrap_err();
        assert_eq!(errs[0].kind, "less_than");
    }

    #[test]
    fn returns_every_error() {
        let errs = input("", -1.0).validate().unwrap_err();
        let fields: Vec<_> = errs.iter().map(|e| e.loc[1].as_str()).collect();
        assert_eq!(fields, ["name", "price"]);
    }

    #[test]
    fn normalized_trims_whitespace() {
        let p = ProductIn { name: "  Webcam ".into(), description: " 1080p ".into(), price: 1.0 }.normalized();
        assert_eq!((p.name.as_str(), p.description.as_str()), ("Webcam", "1080p"));
    }

    #[test]
    fn description_is_optional_in_json() {
        let p: ProductIn = serde_json::from_str(r#"{"name":"x","price":2}"#).unwrap();
        assert_eq!(p.description, "");
        assert_eq!(p.price, 2.0);
    }
}
