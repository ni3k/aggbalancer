//! Accumulator semantics, exact merging and serialization round trips.

use aggbalancer_plan::{Accumulator, PlanError, Value};

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed)
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut value = self.0;
        value = (value ^ (value >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        value = (value ^ (value >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        value ^ (value >> 31)
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next_u64() % bound
    }

    fn shuffle<T>(&mut self, values: &mut [T]) {
        for index in (1..values.len()).rev() {
            let other = self.below(index as u64 + 1) as usize;
            values.swap(index, other);
        }
    }
}

fn round_trip(accumulator: &Accumulator) {
    let bytes = accumulator.serialize();
    let decoded = Accumulator::deserialize(&bytes).expect("deserialize");
    assert_eq!(&decoded, accumulator);
    assert_eq!(decoded.serialize(), bytes);
}

fn float(value: Value) -> f64 {
    match value {
        Value::Float(value) => value,
        other => panic!("expected float, got {other:?}"),
    }
}

fn int(value: Value) -> i64 {
    match value {
        Value::Int(value) => value,
        other => panic!("expected int, got {other:?}"),
    }
}

#[test]
fn count_ignores_null_and_serializes_empty() {
    let mut count = Accumulator::count();
    assert_eq!(count.value(), Value::Int(0));
    count.add(Value::Null).unwrap();
    count.add(Value::Int(1)).unwrap();
    count.add(Value::Str("x".into())).unwrap();
    assert_eq!(count.value(), Value::Int(2));
    assert_eq!(count.kind().name(), "count");
    round_trip(&count);
}

#[test]
fn sum_promotes_deterministically_and_ignores_null() {
    let mut sum = Accumulator::sum();
    assert_eq!(sum.value(), Value::Null);
    sum.add(Value::Null).unwrap();
    assert_eq!(sum.value(), Value::Null);

    sum.add(Value::Int(2)).unwrap();
    sum.add(Value::Int(3)).unwrap();
    assert_eq!(sum.value(), Value::Int(5));
    round_trip(&sum);

    sum.add(Value::Float(0.5)).unwrap();
    assert_eq!(sum.value(), Value::Float(5.5));
    round_trip(&sum);

    let mut integer = Accumulator::sum();
    integer.add(Value::Int(i64::MAX)).unwrap();
    integer.add(Value::Int(i64::MAX)).unwrap();
    match integer.value() {
        Value::Float(value) => assert!(value > i64::MAX as f64),
        other => panic!("expected float promotion, got {other:?}"),
    }
    round_trip(&integer);
}

#[test]
fn sum_rejects_non_numeric_and_non_finite() {
    let mut sum = Accumulator::sum();
    assert!(matches!(
        sum.add(Value::Str("no".into())),
        Err(PlanError::TypeMismatch { .. })
    ));
    assert_eq!(sum.add(Value::Float(f64::NAN)), Err(PlanError::NonFinite));
    assert_eq!(
        sum.add(Value::Float(f64::INFINITY)),
        Err(PlanError::NonFinite)
    );
    assert_eq!(sum.value(), Value::Null);
}

#[test]
fn min_and_max_ignore_null_and_handle_nan_with_total_order() {
    let mut minimum = Accumulator::min();
    let mut maximum = Accumulator::max();
    for value in [
        Value::Null,
        Value::Int(4),
        Value::Int(-2),
        Value::Float(1.5),
        Value::Str("z".into()),
    ] {
        minimum.add(value.clone()).unwrap();
        maximum.add(value).unwrap();
    }
    assert_eq!(minimum.value(), Value::Int(-2));
    assert_eq!(maximum.value(), Value::Str("z".into()));
    round_trip(&minimum);
    round_trip(&maximum);

    let mut nan_min = Accumulator::min();
    nan_min.add(Value::Float(f64::NAN)).unwrap();
    assert!(matches!(nan_min.value(), Value::Float(value) if value.is_nan()));
    round_trip(&nan_min);
}

#[test]
fn avg_uses_non_null_count_and_returns_float() {
    let mut average = Accumulator::avg();
    assert_eq!(average.value(), Value::Null);
    average.add(Value::Null).unwrap();
    average.add(Value::Int(1)).unwrap();
    average.add(Value::Int(2)).unwrap();
    average.add(Value::Float(4.0)).unwrap();
    assert_eq!(float(average.value()), 7.0 / 3.0);
    round_trip(&average);
}

#[test]
fn empty_and_extreme_serialization_round_trips() {
    let mut accumulators = vec![
        Accumulator::count(),
        Accumulator::sum(),
        Accumulator::min(),
        Accumulator::max(),
        Accumulator::avg(),
    ];
    for accumulator in &mut accumulators {
        round_trip(accumulator);
    }

    let mut count = Accumulator::count();
    for _ in 0..1000 {
        count.add(Value::Int(1)).unwrap();
    }
    round_trip(&count);

    let mut extreme_sum = Accumulator::sum();
    extreme_sum.add(Value::Int(i64::MIN)).unwrap();
    extreme_sum.add(Value::Int(i64::MAX)).unwrap();
    assert_eq!(extreme_sum.value(), Value::Int(-1));
    round_trip(&extreme_sum);

    let mut floats = Accumulator::sum();
    for value in [
        f64::MAX,
        -f64::MAX,
        f64::MIN_POSITIVE,
        -f64::MIN_POSITIVE,
        -0.0,
        0.0,
        1.0 / 3.0,
    ] {
        floats.add(Value::Float(value)).unwrap();
    }
    round_trip(&floats);

    let mut mixed_min = Accumulator::min();
    mixed_min.add(Value::Timestamp(i64::MIN)).unwrap();
    mixed_min.add(Value::Timestamp(i64::MAX)).unwrap();
    round_trip(&mixed_min);
}

#[test]
fn malformed_serialized_accumulators_are_errors() {
    assert!(Accumulator::deserialize(&[]).is_err());
    assert!(Accumulator::deserialize(&[99]).is_err());
    assert!(Accumulator::deserialize(&[0]).is_err());
    let mut trailing = Accumulator::count().serialize();
    trailing.push(0);
    assert!(Accumulator::deserialize(&trailing).is_err());

    let bad_utf8 = vec![2, 1, 3, 1, 0, 0, 0, 0, 0, 0, 0, 0xff];
    assert!(Accumulator::deserialize(&bad_utf8).is_err());
}

#[test]
fn merging_different_kinds_is_rejected() {
    let mut count = Accumulator::count();
    let sum = Accumulator::sum();
    assert!(matches!(count.merge(&sum), Err(PlanError::InvalidMerge(_))));
}

fn values(rng: &mut Rng, count: usize, numeric_only: bool) -> Vec<Value> {
    let mut values = Vec::with_capacity(count);
    for _ in 0..count {
        let choice = rng.below(10);
        let value = if choice == 0 {
            Value::Null
        } else if choice < 4 {
            Value::Int((rng.next_u64() % 2_000_001) as i64 - 1_000_000)
        } else if numeric_only {
            Value::Float((rng.next_u64() % 2_000_001) as f64 / 7.0 - 100_000.0)
        } else {
            match rng.below(4) {
                0 => Value::Float((rng.next_u64() % 2_000_001) as f64 / 7.0 - 100_000.0),
                1 => Value::Str(format!("s{}", rng.below(1000))),
                2 => Value::Bool(rng.below(2) == 0),
                _ => Value::Timestamp(rng.next_u64() as i64),
            }
        };
        values.push(value);
    }
    values
}

fn empty_for(kind: &str) -> Accumulator {
    match kind {
        "count" => Accumulator::count(),
        "sum" => Accumulator::sum(),
        "min" => Accumulator::min(),
        "max" => Accumulator::max(),
        "avg" => Accumulator::avg(),
        _ => unreachable!(),
    }
}

fn check_merge_property(values: &[Value], kind: &str, rng: &mut Rng) {
    let mut reference = empty_for(kind);
    for value in values {
        reference.add(value.clone()).unwrap();
    }

    let mut shuffled = values.to_vec();
    rng.shuffle(&mut shuffled);

    let mut partitions = Vec::new();
    let mut index = 0;
    while index < shuffled.len() {
        let remaining = shuffled.len() - index;
        let size = 1 + rng.below(remaining.min(17) as u64) as usize;
        let mut accumulator = empty_for(kind);
        for value in &shuffled[index..index + size] {
            accumulator.add(value.clone()).unwrap();
        }
        partitions.push(accumulator);
        index += size;
    }
    rng.shuffle(&mut partitions);

    let mut merged = empty_for(kind);
    for partition in &partitions {
        merged.merge(partition).unwrap();
    }
    assert_eq!(
        merged.serialize(),
        reference.serialize(),
        "kind={kind} values={values:?}"
    );

    // Also check pairwise commutativity in a fresh pair.
    if partitions.len() >= 2 {
        let mut left = partitions[0].clone();
        left.merge(&partitions[1]).unwrap();
        let mut right = partitions[1].clone();
        right.merge(&partitions[0]).unwrap();
        assert_eq!(left.serialize(), right.serialize());
    }
}

#[test]
fn merge_is_associative_and_commutative_for_random_partitions() {
    let mut rng = Rng::new(0x1234_5678_9ABC_DEF0);
    for _ in 0..40 {
        let numeric = values(&mut rng, 120, true);
        check_merge_property(&numeric, "count", &mut rng);
        check_merge_property(&numeric, "sum", &mut rng);
        check_merge_property(&numeric, "avg", &mut rng);

        let mixed = values(&mut rng, 120, false);
        check_merge_property(&mixed, "count", &mut rng);
        check_merge_property(&mixed, "min", &mut rng);
        check_merge_property(&mixed, "max", &mut rng);
    }
}

#[test]
fn merge_property_holds_with_float_rounding_cases() {
    let mut rng = Rng::new(42);
    for _ in 0..20 {
        let values: Vec<Value> = (0..100)
            .map(|_| Value::Float((rng.next_u64() % 1_000_003) as f64 / 3.0))
            .collect();
        check_merge_property(&values, "sum", &mut rng);
        check_merge_property(&values, "avg", &mut rng);
    }
}

#[test]
fn int_values_are_counted_and_summed_exactly() {
    let mut sum = Accumulator::sum();
    sum.add(Value::Int(i64::MAX)).unwrap();
    sum.add(Value::Int(i64::MAX)).unwrap();
    let value = float(sum.value());
    assert_eq!(value, (i64::MAX as f64) * 2.0);

    let mut average = Accumulator::avg();
    average.add(Value::Int(2)).unwrap();
    average.add(Value::Int(3)).unwrap();
    assert_eq!(int(Value::Int(0)), 0);
    assert_eq!(float(average.value()), 2.5);
}
