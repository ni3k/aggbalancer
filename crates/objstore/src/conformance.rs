//! The shared adapter conformance suite.
//!
//! Every implementation of [`ObjectStore`] should pass
//! [`run_conformance`]. It covers the safety-relevant behaviour: missing
//! objects, ranges, atomic conditional writes, etag stability, prefix listing
//! and idempotent deletion.
//!
//! [`run_fault_conformance`] additionally exercises the fault-injection
//! wrapper: a write that fails before reaching the store leaves no object, and
//! a "lost response" write really did commit.
//!
//! The suite is deliberately written against only the public trait. Adapters
//! that require an [`Arc`] for the concurrent-writer check receive one from the
//! caller; the same store instance is used for every check.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use aggbalancer_core::{ObjectStore, PutOutcome, StoreError};

use crate::fault::{FaultPlan, FaultyStore, Operation};

/// A human-readable failure from the conformance suite.
pub type ConformanceResult = Result<(), String>;

const CONCURRENT_WRITERS: usize = 32;

/// Runs the full non-fault conformance suite against `store`.
///
/// # Errors
///
/// Returns a description of the first failed expectation.
pub async fn run_conformance<S>(store: Arc<S>) -> ConformanceResult
where
    S: ObjectStore + 'static,
{
    let namespace = namespace("main");
    check_missing_and_ranges(store.as_ref(), &namespace).await?;
    check_put_if_absent(store.as_ref(), &namespace).await?;
    check_concurrent_put_if_absent(&store, &namespace).await?;
    check_put_if_match(store.as_ref(), &namespace).await?;
    check_list_prefix(store.as_ref(), &namespace).await?;
    check_delete_idempotent(store.as_ref(), &namespace).await?;
    check_etag_stability(store.as_ref(), &namespace).await?;
    Ok(())
}

/// Runs the fault-injection checks against `store`.
///
/// # Errors
///
/// Returns a description of the first failed expectation.
pub async fn run_fault_conformance<S>(store: &S) -> ConformanceResult
where
    S: ObjectStore + ?Sized,
{
    let namespace = namespace("fault");

    let failed_key = key(&namespace, "failed");
    let plan = FaultPlan::seeded(7).with_fail_next_for(Operation::PutIfAbsent, 1);
    let faulty = FaultyStore::new(store, plan);
    match faulty
        .put_if_absent(&failed_key, b"never stored".to_vec())
        .await
    {
        Err(StoreError::Injected(_)) => {}
        other => {
            return Err(format!(
                "fault suite: expected injected failure before write, got {other:?}"
            ));
        }
    }
    drop(faulty);
    if store
        .get(&failed_key)
        .await
        .map_err(|error| format!("fault suite: get failed key: {error}"))?
        .is_some()
    {
        return Err("fault suite: failed injected write left an object".to_owned());
    }

    let lost_key = key(&namespace, "lost");
    let plan = FaultPlan::seeded(8).with_lost_response_next_for(Operation::PutIfAbsent, 1);
    let faulty = FaultyStore::new(store, plan);
    match faulty.put_if_absent(&lost_key, b"committed".to_vec()).await {
        Err(StoreError::Injected(_)) => {}
        other => {
            return Err(format!(
                "fault suite: expected lost response after commit, got {other:?}"
            ));
        }
    }
    drop(faulty);
    let stored = store
        .get(&lost_key)
        .await
        .map_err(|error| format!("fault suite: get lost-response key: {error}"))?
        .ok_or_else(|| "fault suite: lost-response write did not commit".to_owned())?;
    if stored.data != b"committed" {
        return Err("fault suite: lost-response object has the wrong body".to_owned());
    }

    Ok(())
}

async fn check_missing_and_ranges<S: ObjectStore + ?Sized>(
    store: &S,
    namespace: &str,
) -> ConformanceResult {
    let missing = key(namespace, "missing");
    if store
        .get(&missing)
        .await
        .map_err(|error| format!("missing get: {error}"))?
        .is_some()
    {
        return Err("get(missing) returned an object".to_owned());
    }
    if store
        .get_range(&missing, 0, 8)
        .await
        .map_err(|error| format!("missing range get: {error}"))?
        .is_some()
    {
        return Err("get_range(missing) returned bytes".to_owned());
    }

    let object = key(namespace, "range");
    let meta = store
        .put(&object, b"0123456789".to_vec())
        .await
        .map_err(|error| format!("range put: {error}"))?;
    if meta.size != 10 {
        return Err(format!(
            "range put reported size {}, expected 10",
            meta.size
        ));
    }
    if meta.etag.is_empty() {
        return Err("range put returned an empty etag".to_owned());
    }

    expect_range(store, &object, 0, 100, b"0123456789", "clamped full range").await?;
    expect_range(store, &object, 3, 7, b"3456", "interior range").await?;
    expect_range(store, &object, 10, 10, b"", "empty boundary range").await?;
    expect_range(store, &object, 20, 30, b"", "range past the end").await?;

    match store.get_range(&object, 5, 2).await {
        Err(_) => {}
        Ok(value) => {
            return Err(format!(
                "inverted range was accepted, returned {} bytes",
                value.map_or(0, |bytes| bytes.len())
            ));
        }
    }

    Ok(())
}

async fn expect_range<S: ObjectStore + ?Sized>(
    store: &S,
    object: &str,
    start: u64,
    end: u64,
    expected: &[u8],
    label: &str,
) -> ConformanceResult {
    let actual = store
        .get_range(object, start, end)
        .await
        .map_err(|error| format!("{label}: {error}"))?
        .ok_or_else(|| format!("{label}: object disappeared"))?;
    if actual != expected {
        return Err(format!(
            "{label}: got {:?}, expected {:?}",
            String::from_utf8_lossy(&actual),
            String::from_utf8_lossy(expected)
        ));
    }
    Ok(())
}

async fn check_put_if_absent<S: ObjectStore + ?Sized>(
    store: &S,
    namespace: &str,
) -> ConformanceResult {
    let object = key(namespace, "absent");
    let first = store
        .put_if_absent(&object, b"first".to_vec())
        .await
        .map_err(|error| format!("first put_if_absent: {error}"))?;
    let PutOutcome::Stored(first_meta) = first else {
        return Err("first put_if_absent did not store".to_owned());
    };
    if first_meta.key != object || first_meta.size != 5 {
        return Err("first put_if_absent returned wrong metadata".to_owned());
    }

    match store
        .put_if_absent(&object, b"second".to_vec())
        .await
        .map_err(|error| format!("second put_if_absent: {error}"))?
    {
        PutOutcome::PreconditionFailed => {}
        PutOutcome::Stored(_) => return Err("second put_if_absent overwrote the object".to_owned()),
    }

    let current = store
        .get(&object)
        .await
        .map_err(|error| format!("get after put_if_absent: {error}"))?
        .ok_or_else(|| "put_if_absent object disappeared".to_owned())?;
    if current.data != b"first" || current.meta != first_meta {
        return Err("put_if_absent object changed after a failed write".to_owned());
    }

    Ok(())
}

async fn check_concurrent_put_if_absent<S: ObjectStore + 'static>(
    store: &Arc<S>,
    namespace: &str,
) -> ConformanceResult {
    let object = key(namespace, "concurrent");
    let mut tasks = tokio::task::JoinSet::new();
    for writer in 0..CONCURRENT_WRITERS {
        let store = Arc::clone(store);
        let object = object.clone();
        tasks.spawn(async move {
            let payload = format!("writer-{writer}").into_bytes();
            store.put_if_absent(&object, payload).await
        });
    }

    let mut stored = 0usize;
    let mut precondition_failed = 0usize;
    let mut winner_etag = None;
    while let Some(joined) = tasks.join_next().await {
        let outcome = joined
            .map_err(|error| format!("concurrent writer task failed: {error}"))?
            .map_err(|error| format!("concurrent put_if_absent: {error}"))?;
        match outcome {
            PutOutcome::Stored(meta) => {
                stored += 1;
                winner_etag = Some(meta.etag);
            }
            PutOutcome::PreconditionFailed => precondition_failed += 1,
        }
    }

    if stored != 1 || precondition_failed != CONCURRENT_WRITERS - 1 {
        return Err(format!(
            "concurrent put_if_absent: {stored} winners and {precondition_failed} precondition failures, expected 1 and {}",
            CONCURRENT_WRITERS - 1
        ));
    }

    let current = store
        .get(&object)
        .await
        .map_err(|error| format!("get concurrent winner: {error}"))?
        .ok_or_else(|| "concurrent put_if_absent left no object".to_owned())?;
    if Some(current.meta.etag) != winner_etag {
        return Err("concurrent put_if_absent winner etag does not match stored object".to_owned());
    }

    Ok(())
}

async fn check_put_if_match<S: ObjectStore + ?Sized>(
    store: &S,
    namespace: &str,
) -> ConformanceResult {
    let object = key(namespace, "cas");
    let PutOutcome::Stored(first) = store
        .put_if_absent(&object, b"one".to_vec())
        .await
        .map_err(|error| format!("cas create: {error}"))?
    else {
        return Err("cas create did not store".to_owned());
    };

    let PutOutcome::Stored(second) = store
        .put_if_match(&object, b"two".to_vec(), &first.etag)
        .await
        .map_err(|error| format!("cas replace: {error}"))?
    else {
        return Err("put_if_match with the current etag did not store".to_owned());
    };
    if second.etag == first.etag {
        return Err("put_if_match did not change the etag".to_owned());
    }

    match store
        .put_if_match(&object, b"stale".to_vec(), &first.etag)
        .await
        .map_err(|error| format!("stale cas: {error}"))?
    {
        PutOutcome::PreconditionFailed => {}
        PutOutcome::Stored(_) => return Err("stale put_if_match overwrote the object".to_owned()),
    }

    let current = store
        .get(&object)
        .await
        .map_err(|error| format!("cas get after stale write: {error}"))?
        .ok_or_else(|| "cas object disappeared after a failed write".to_owned())?;
    if current.data != b"two" || current.meta.etag != second.etag {
        return Err("failed put_if_match left a partial or changed object".to_owned());
    }

    let missing = key(namespace, "cas-missing");
    match store
        .put_if_match(&missing, b"x".to_vec(), "anything")
        .await
        .map_err(|error| format!("put_if_match missing: {error}"))?
    {
        PutOutcome::PreconditionFailed => {}
        PutOutcome::Stored(_) => {
            return Err("put_if_match created an object that did not exist".to_owned());
        }
    }
    if store
        .get(&missing)
        .await
        .map_err(|error| format!("get after missing cas: {error}"))?
        .is_some()
    {
        return Err("failed put_if_match on a missing key created an object".to_owned());
    }

    Ok(())
}

async fn check_list_prefix<S: ObjectStore + ?Sized>(
    store: &S,
    namespace: &str,
) -> ConformanceResult {
    let list_prefix = format!("{namespace}/list/");
    let keys = [
        format!("{list_prefix}a"),
        format!("{list_prefix}b"),
        format!("{list_prefix}sub/c"),
        format!("{namespace}/other/d"),
    ];
    for (index, object) in keys.iter().enumerate() {
        store
            .put(object, vec![b'a' + index as u8])
            .await
            .map_err(|error| format!("list put {object}: {error}"))?;
    }

    let listed = store
        .list(&list_prefix)
        .await
        .map_err(|error| format!("list prefix: {error}"))?;
    let listed_keys: Vec<&str> = listed.iter().map(|meta| meta.key.as_str()).collect();
    let expected = [
        format!("{list_prefix}a"),
        format!("{list_prefix}b"),
        format!("{list_prefix}sub/c"),
    ];
    let expected_refs: Vec<&str> = expected.iter().map(String::as_str).collect();
    if listed_keys != expected_refs {
        return Err(format!(
            "list prefix returned {listed_keys:?}, expected {expected_refs:?}"
        ));
    }
    if !listed_keys.windows(2).all(|pair| pair[0] <= pair[1]) {
        return Err("list prefix is not in lexicographic order".to_owned());
    }

    let nested = store
        .list(&format!("{list_prefix}sub/"))
        .await
        .map_err(|error| format!("nested list: {error}"))?;
    if nested.len() != 1 || nested[0].key != format!("{list_prefix}sub/c") {
        return Err("nested list prefix escaped its scope".to_owned());
    }

    let empty = store
        .list(&format!("{list_prefix}nope"))
        .await
        .map_err(|error| format!("empty list: {error}"))?;
    if !empty.is_empty() {
        return Err("list with a non-matching prefix returned objects".to_owned());
    }

    Ok(())
}

async fn check_delete_idempotent<S: ObjectStore + ?Sized>(
    store: &S,
    namespace: &str,
) -> ConformanceResult {
    let object = key(namespace, "delete");
    store
        .put(&object, b"delete me".to_vec())
        .await
        .map_err(|error| format!("delete setup: {error}"))?;
    store
        .delete(&object)
        .await
        .map_err(|error| format!("first delete: {error}"))?;
    if store
        .get(&object)
        .await
        .map_err(|error| format!("get after delete: {error}"))?
        .is_some()
    {
        return Err("delete left the object behind".to_owned());
    }
    store
        .delete(&object)
        .await
        .map_err(|error| format!("second delete: {error}"))?;

    let missing = key(namespace, "delete-missing");
    store
        .delete(&missing)
        .await
        .map_err(|error| format!("delete missing: {error}"))?;

    // A deleted key must be writable again with put_if_absent.
    match store
        .put_if_absent(&object, b"again".to_vec())
        .await
        .map_err(|error| format!("put_if_absent after delete: {error}"))?
    {
        PutOutcome::Stored(_) => {}
        PutOutcome::PreconditionFailed => {
            return Err("delete did not remove the key for a later put_if_absent".to_owned());
        }
    }

    Ok(())
}

async fn check_etag_stability<S: ObjectStore + ?Sized>(
    store: &S,
    namespace: &str,
) -> ConformanceResult {
    let object = key(namespace, "etag");
    let written = store
        .put(&object, b"stable".to_vec())
        .await
        .map_err(|error| format!("etag put: {error}"))?;

    let first = store
        .get(&object)
        .await
        .map_err(|error| format!("etag get one: {error}"))?
        .ok_or_else(|| "etag object disappeared".to_owned())?;
    let second = store
        .get(&object)
        .await
        .map_err(|error| format!("etag get two: {error}"))?
        .ok_or_else(|| "etag object disappeared".to_owned())?;

    if first.meta != written || second.meta != written {
        return Err("etag changed while the object was unchanged".to_owned());
    }
    if first.meta != second.meta {
        return Err("two reads returned different etags".to_owned());
    }

    let _ = store
        .get_range(&object, 0, 3)
        .await
        .map_err(|error| format!("etag range read: {error}"))?;
    let after_range = store
        .get(&object)
        .await
        .map_err(|error| format!("etag get after range: {error}"))?
        .ok_or_else(|| "etag object disappeared after a range read".to_owned())?;
    if after_range.meta != written {
        return Err("a range read changed the etag".to_owned());
    }

    let listed = store
        .list(namespace)
        .await
        .map_err(|error| format!("etag list: {error}"))?;
    let listed_meta = listed
        .iter()
        .find(|meta| meta.key == object)
        .ok_or_else(|| "etag object missing from list".to_owned())?;
    if listed_meta != &written {
        return Err("list returned a different etag than get".to_owned());
    }

    let rewritten = store
        .put(&object, b"different".to_vec())
        .await
        .map_err(|error| format!("etag rewrite: {error}"))?;
    if rewritten.etag == written.etag {
        return Err("writing different content did not change the etag".to_owned());
    }

    Ok(())
}

fn namespace(tag: &str) -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let sequence = COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    format!("_conformance/{tag}/{nanos:x}-{sequence:x}")
}

fn key(namespace: &str, suffix: &str) -> String {
    format!("{namespace}/{suffix}")
}
