//! Standalone diagnostic. Compile with rustc -O. Run separately from the server.
use std::hint::black_box;
use std::sync::Barrier;
use std::thread;
use std::time::Instant;

fn main() {
    let mut args = std::env::args().skip(1);
    let reads: u64 = args
        .next()
        .unwrap_or_else(|| "200000".into())
        .parse()
        .unwrap();
    let reps: usize = args.next().unwrap_or_else(|| "7".into()).parse().unwrap();
    let threads: Vec<usize> = args.map(|s| s.parse().unwrap()).collect();
    let threads = if threads.is_empty() {
        vec![1, 5]
    } else {
        threads
    };
    println!("rep,readers,thread,reads,empty_ns,instant_ns");
    for rep in 1..=reps {
        let mut order = threads.clone();
        if rep % 2 == 0 {
            order.reverse();
        }
        for readers in order {
            let gate = Barrier::new(readers);
            thread::scope(|scope| {
                let mut workers = Vec::new();
                for _ in 0..readers {
                    workers.push(scope.spawn(|| {
                        gate.wait();
                        let start = Instant::now();
                        for i in 0..reads {
                            black_box(i);
                        }
                        let empty = start.elapsed().as_nanos();
                        gate.wait();
                        let start = Instant::now();
                        for _ in 0..reads {
                            black_box(Instant::now());
                        }
                        (empty, start.elapsed().as_nanos())
                    }));
                }
                for (i, worker) in workers.into_iter().enumerate() {
                    let (empty, clock) = worker.join().unwrap();
                    println!("{rep},{readers},{i},{reads},{empty},{clock}");
                }
            });
        }
    }
}
