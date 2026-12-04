//! Shared contracts for aggbalancer.
//!
//! Every other crate depends on this one, and this crate depends on nothing
//! outside third-party libraries. Interfaces here are deliberately small: they
//! are the seams that let the storage, compute and control tracks be built and
//! tested independently (see issue #1).

pub mod clock;
pub mod error;
pub mod hash;
pub mod ids;
pub mod object_store;
pub mod placement;
pub mod ring;
pub mod rule;

pub use clock::{Clock, FakeClock, SystemClock};
pub use error::{Error, Result};
pub use hash::{shard_for, weighted_rendezvous};
pub use ids::{Epoch, Incarnation, NodeId, ShardId, StreamName, TenantId};
pub use object_store::{Object, ObjectMeta, ObjectStore, PutOutcome, StoreError};
pub use placement::Placement;
pub use ring::{BalancerConfig, DEFAULT_SHARD_COUNT, Member, MemberState, RingDocument};
pub use rule::{AckMode, Pin, Reserve, Rule, RuleMatch};
