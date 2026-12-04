//! Value equality and total ordering, including NaN and signed zero.

use std::cmp::Ordering;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

use aggbalancer_plan::Value;

fn hash(value: &Value) -> u64 {
    let mut hasher = DefaultHasher::new();
    value.hash(&mut hasher);
    hasher.finish()
}

#[test]
fn nan_is_reflexive_and_greatest() {
    let nan = Value::Float(f64::NAN);
    assert_eq!(nan, Value::Float(f64::NAN));
    assert_eq!(nan.cmp(&nan), Ordering::Equal);
    assert_eq!(nan.cmp(&Value::Float(f64::INFINITY)), Ordering::Greater);
    assert_eq!(Value::Float(-1.0).cmp(&nan), Ordering::Less);
}

#[test]
fn signed_zero_is_equal_but_int_and_float_are_not() {
    assert_eq!(Value::Float(-0.0), Value::Float(0.0));
    assert_eq!(Value::Float(-0.0).cmp(&Value::Float(0.0)), Ordering::Equal);
    assert_eq!(hash(&Value::Float(-0.0)), hash(&Value::Float(0.0)));
    assert_ne!(Value::Int(1), Value::Float(1.0));
    assert_eq!(Value::Int(1).cmp(&Value::Float(1.0)), Ordering::Less);
}

#[test]
fn values_have_a_total_category_order() {
    let mut values = vec![
        Value::Str("z".into()),
        Value::Timestamp(1),
        Value::Float(-1000.0),
        Value::Bool(true),
        Value::Null,
        Value::Bool(false),
        Value::Int(-100),
    ];
    values.sort();
    assert_eq!(
        values,
        vec![
            Value::Null,
            Value::Bool(false),
            Value::Bool(true),
            Value::Float(-1000.0),
            Value::Int(-100),
            Value::Timestamp(1),
            Value::Str("z".into()),
        ]
    );
}

#[test]
fn equal_nans_hash_equally() {
    let first = Value::Float(f64::from_bits(0x7ff8_0000_0000_0001));
    let second = Value::Float(f64::from_bits(0x7ff8_0000_0000_0002));
    assert_eq!(first, second);
    assert_eq!(hash(&first), hash(&second));
}
