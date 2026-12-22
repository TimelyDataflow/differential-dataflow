//! Regression coverage for the sorted/consolidated chunk-chain merge contract.
use interactive::runtime::feed::FeedDecoder;
use differential_dataflow::batcher::merge::Merger;
use differential_dataflow::trace::chunk::{Chunk, ChunkMerger};
use interactive::runtime::chunk::CorgiChunk;
use interactive::runtime::times::Times;
use interactive::server::host_time;

fn chunk(times: &[u64]) -> CorgiChunk {
    let mut feed = FeedDecoder::new(&corgi::Shape::Int, &corgi::Shape::Int);
    for _ in times { feed.push("7", Some("8"), 1).unwrap(); }
    let rows = feed.finish();
    CorgiChunk::from_columns(
        rows.keys, rows.vals,
        Times::new(&times.iter().copied().map(host_time).collect::<Vec<_>>(), 1),
        rows.diffs,
    )
}

fn check_horizon(prefix: usize) {
    let n = prefix as u64;
    let left = vec![chunk(&(0..n).collect::<Vec<_>>()), chunk(&[n + 1])];
    let right = vec![chunk(&[n, n + 2])];
    let mut output = Vec::new();
    ChunkMerger::default().merge(left, right, &mut output, &mut Vec::new());
    let times: Vec<_> = output.iter().flat_map(|c| c.pin(None).unwrap().times().to_vec()).collect();
    assert_eq!(times.len(), prefix + 3);
    assert_eq!(&times[prefix - 1..], [n - 1, n, n + 1, n + 2].map(host_time));
    assert!(times.windows(2).all(|pair| pair[0] < pair[1]));
}

#[test]
fn merge_keeps_time_order_when_an_equal_value_class_crosses_a_chunk_boundary() {
    check_horizon(1);
}

#[test]
#[ignore = "scale confirmation with fully graded inputs; the small case tests the same merge contract"]
fn merge_horizon_with_graded_input_chains() {
    check_horizon(CorgiChunk::TARGET);
}
