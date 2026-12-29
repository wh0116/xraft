//! A resident cross-process leader balancer: the daemon form of
//! [`xraft_runtime::controller::Controller`]. It collects every node's view over
//! the admin endpoint, plans leader moves on the whole picture, and hands them
//! back — round after round, on a fixed interval, until stopped.
//!
//! ```text
//! xraft-controller --admin=127.0.0.1:9101,127.0.0.1:9102,127.0.0.1:9103 \
//!                  --interval-ms=5000 --seconds=0
//! ```
//!
//! `--seconds=0` runs forever (stop the process to end it); a positive value
//! stops after that many seconds, which is how a harness bounds a run. Each
//! round prints one line so a supervisor can watch the balancer without scraping.
#![forbid(unsafe_code)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use xraft_cli::Args;
use xraft_runtime::controller::{Controller, ControllerOptions};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let a = Args::parse()?;
    let admin = a.addrs("admin");
    if admin.is_empty() {
        return Err("--admin=<addr,...> is required (the nodes' admin endpoints)".into());
    }
    let interval = Duration::from_millis(a.num("interval-ms", 5000).max(1));
    let seconds = a.num("seconds", 0);
    let opts = ControllerOptions {
        request_timeout: Duration::from_millis(a.num("request-timeout-ms", 2000).max(1)),
        concurrent: a.num("concurrent", 2).max(1) as usize,
        max_moves: a.num("max-moves", 8) as usize,
        settle: Duration::from_millis(a.num("settle-ms", 2000)),
        min_imbalance: a.num("min-imbalance", 0),
        cooldown: Duration::from_secs(a.num("cooldown-s", 30)),
        #[cfg(feature = "tls")]
        tls: xraft_cli::build_tls(&a)?,
    };
    let mut controller = Controller::new(admin.clone(), opts);

    let stop = Arc::new(AtomicBool::new(false));
    if seconds > 0 {
        let stop = stop.clone();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_secs(seconds));
            stop.store(true, Ordering::SeqCst);
        });
    }

    println!(
        "controller: {} endpoints, interval {} ms, {} mode",
        admin.len(),
        interval.as_millis(),
        if seconds > 0 {
            format!("{seconds} s")
        } else {
            "resident".to_string()
        }
    );
    let _ = std::io::Write::flush(&mut std::io::stdout());

    let rounds = controller.run_loop(interval, &stop, |r| {
        match r.skipped {
            Some(reason) => println!("round: skipped ({reason}) nodes={}", r.nodes.len()),
            None => println!(
                "round: moves={} refused={} deferred={} nodes={}",
                r.moves.len(),
                r.refused,
                r.deferred,
                r.nodes.len()
            ),
        }
        let _ = std::io::Write::flush(&mut std::io::stdout());
    });
    println!("controller: stopped after {rounds} rounds");
    Ok(())
}
