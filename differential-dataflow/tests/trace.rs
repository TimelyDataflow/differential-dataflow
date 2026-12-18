use timely::dataflow::operators::generic::OperatorInfo;
use timely::progress::{Antichain, frontier::AntichainRef};

use differential_dataflow::trace::implementations::{ValBatcher, ValSpine};
use differential_dataflow::batcher::{Batcher, Extract};
use differential_dataflow::trace::{Description, Span, Trace, TraceReader};
use differential_dataflow::trace::cursor::{Cursor, cursor_list};
use differential_dataflow::operators::arrange::TraceAgent;

type IntegerTrace = ValSpine<u64, u64, usize, i64>;

fn get_trace() -> ValSpine<u64, u64, usize, i64> {
    let op_info = OperatorInfo::new(0, 0, [].into());
    let mut trace = IntegerTrace::new(op_info, None, None);
    {
        let mut batcher = ValBatcher::<u64,u64,usize,i64>::new(None, 0);

        let mut input: Vec<((u64, u64), usize, i64)> = vec![
            ((1, 2), 0, 1),
            ((2, 3), 1, 1),
            ((2, 3), 2, -1),
        ];
        batcher.insert(&mut input);

        let batch_ts = &[1, 2, 3];
        let mut lower = Antichain::from_elem(0);
        for i in batch_ts {
            let upper = Antichain::from_elem(*i);
            let (batch, _retained) = batcher.extract(upper.borrow());
            let description = Description::new(lower, upper.clone(), Antichain::from_elem(0));
            trace.insert(Span::new(description, batch.map(Into::into)));
            lower = upper;
        }
    }
    trace
}

#[test]
fn test_trace() {
    let mut trace = get_trace();

    let (mut cursor1, storage1) = cursor_list(trace.spans_through(AntichainRef::new(&[1])).unwrap().into_iter().filter_map(|b| b.inner).collect());
    let vec_1 = cursor1.to_vec(&storage1, |k| k.clone(), |v| v.clone());
    assert_eq!(vec_1, vec![((1, 2), vec![(0, 1)])]);

    let (mut cursor2, storage2) = cursor_list(trace.spans_through(AntichainRef::new(&[2])).unwrap().into_iter().filter_map(|b| b.inner).collect());
    let vec_2 = cursor2.to_vec(&storage2, |k| k.clone(), |v| v.clone());
    println!("--> {:?}", vec_2);
    assert_eq!(vec_2, vec![
               ((1, 2), vec![(0, 1)]),
               ((2, 3), vec![(1, 1)]),
    ]);

    let (mut cursor3, storage3) = cursor_list(trace.spans_through(AntichainRef::new(&[3])).unwrap().into_iter().filter_map(|b| b.inner).collect());
    let vec_3 = cursor3.to_vec(&storage3, |k| k.clone(), |v| v.clone());
    assert_eq!(vec_3, vec![
               ((1, 2), vec![(0, 1)]),
               ((2, 3), vec![(1, 1), (2, -1)]),
    ]);

    let batches = trace.spans_through(Antichain::new().borrow()).unwrap();
    let (mut cursor4, storage4) = cursor_list(batches.into_iter().filter_map(|b| b.inner).collect());
    let vec_4 = cursor4.to_vec(&storage4, |k| k.clone(), |v| v.clone());
    assert_eq!(vec_4, vec_3);
}

/// The upper a trace reports, checked against the upper of its last span.
fn check_upper(trace: &impl TraceReader<Time = usize>) {
    let mut walked = Antichain::from_elem(0);
    trace.map_spans(|span| walked.clone_from(span.upper()));
    let mut upper = Antichain::new();
    trace.read_upper(&mut upper);
    assert_eq!(upper, walked);
}

/// The spine reports the upper it records rather than walking its spans.
/// That agrees with the walk as spans with and without updates arrive, merge, compact and close.
#[test]
fn read_upper_matches_the_spans() {
    let op_info = OperatorInfo::new(0, 0, [].into());
    let mut trace = IntegerTrace::new(op_info, None, None);
    check_upper(&trace);

    // No updates at times 2, 5, 8, ..., so every third span is empty.
    let mut batcher = ValBatcher::<u64,u64,usize,i64>::new(None, 0);
    let mut input: Vec<((u64, u64), usize, i64)> = (0 .. 64).filter(|t| t % 3 != 2).map(|t| ((t as u64 % 5, t as u64), t, 1)).collect();
    batcher.insert(&mut input);

    let mut lower = Antichain::from_elem(0);
    for t in 1 .. 65 {
        let upper = Antichain::from_elem(t);
        if t % 3 == 0 {
            trace.insert(Span::empty(lower, upper.clone()));
        } else {
            let (batch, _retained) = batcher.extract(upper.borrow());
            trace.insert(Span::new(Description::new(lower, upper.clone(), Antichain::from_elem(0)), batch.map(Into::into)));
        }
        lower = upper;
        check_upper(&trace);
        if t % 8 == 0 {
            trace.set_logical_compaction(AntichainRef::new(&[t / 2]));
            trace.set_physical_compaction(AntichainRef::new(&[t / 2]));
            trace.exert();
            check_upper(&trace);
        }
    }
    trace.close();
    check_upper(&trace);
}

/// Reading the upper through a trace handle takes a shared borrow, so it nests inside `map_spans`.
#[test]
fn read_upper_nests_inside_map_spans() {
    let op_info = OperatorInfo::new(0, 0, [].into());
    let (agent, mut writer) = TraceAgent::new(IntegerTrace::new(op_info.clone(), None, None), op_info, None);
    writer.seal(Antichain::from_elem(3));
    check_upper(&agent);
    let other = agent.clone();
    let mut upper = Antichain::new();
    agent.map_spans(|_| other.read_upper(&mut upper));
    assert_eq!(upper, Antichain::from_elem(3));
}
