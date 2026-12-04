//! Placement recompute throughput.
//!
//! For every `shards x nodes` combination this measures one full
//! `RendezvousPlacement::assign` of a ring with `nodes` active members. The
//! public placement API is intentional: it compiles the ring's (empty) rule set
//! on every call, which is the path the product uses.
//!
//! `Throughput::Elements(shards * nodes)` reports candidate rendezvous scores
//! per second (one score per shard/node pair). A "recompute" is one full
//! assignment; its rate is `elements_per_second / (shards * nodes)`.
//!
//! Run with:
//!
//! ```sh
//! CARGO_TARGET_DIR=/root/.cache/aggbalancer/target-criterion \
//!   cargo bench -p aggbalancer-bench --bench placement
//! ```

use std::hint::black_box;

use aggbalancer_core::{Incarnation, Member, MemberState, NodeId, RingDocument};
use aggbalancer_placement::RendezvousPlacement;
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};

fn ring(shards: u32, nodes: usize) -> RingDocument {
    let mut ring = RingDocument::new(shards);
    ring.members = (0..nodes)
        .map(|index| Member {
            id: NodeId(format!("n{index}")),
            address: String::new(),
            weight: 1.0,
            state: MemberState::Active,
            incarnation: Incarnation(1),
        })
        .collect();
    ring
}

fn bench_placement(c: &mut Criterion) {
    let mut group = c.benchmark_group("placement");

    let placement = RendezvousPlacement::new();

    for &shards in &[2_000u32, 4_000, 8_000] {
        for &nodes in &[10usize, 50, 100] {
            let ring = ring(shards, nodes);

            // Warm the code path and verify the result shape once, outside the
            // timed region.
            let warm = placement.assign(&ring).expect("warm-up placement");
            assert_eq!(warm.len(), shards as usize);

            group.throughput(Throughput::Elements(u64::from(shards) * nodes as u64));
            group.bench_with_input(
                BenchmarkId::new("recompute", format!("shards{shards}-nodes{nodes}")),
                &ring,
                |bencher, ring| {
                    bencher.iter(|| {
                        let assignment = placement
                            .assign(black_box(ring))
                            .expect("placement must succeed");
                        black_box(assignment)
                    });
                },
            );
        }
    }

    group.finish();
}

criterion_group! {
    name = benches;
    config = Criterion::default().configure_from_args();
    targets = bench_placement
}
criterion_main!(benches);
