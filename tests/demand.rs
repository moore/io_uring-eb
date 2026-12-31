//! Exercise the exact same independent schedule used by the TCP client.
use serde_json::Value;
use std::process::Command;

fn preview(model: &str, extra: &[&str]) -> Vec<Value> {
    let output = Command::new(env!("CARGO_BIN_EXE_uring-kv"))
        .args(["bench", "--demand-only", "--demand", model])
        .args(extra)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

#[test]
fn deterministic_preview_is_independent_of_workers_windows_and_key_seed() {
    for model in ["poisson", "bursty", "combined"] {
        let run = |workers, cap, key_seed, arrival_seed| {
            preview(
                model,
                &[
                    "--connections",
                    "17",
                    "--generators",
                    workers,
                    "--max-live",
                    cap,
                    "--seed",
                    key_seed,
                    "--arrival-seed",
                    arrival_seed,
                    "--rates",
                    "50000,20000",
                    "--sample-ms",
                    "10",
                ],
            )
        };
        let a = run("1", "1", "42", "314");
        let b = run("6", "19", "47", "314");
        let c = run("6", "19", "47", "315");
        assert_eq!(a[0]["kind"], "demand");
        assert_eq!(a[0]["schedule_id"], b[0]["schedule_id"]);
        assert_eq!(a[0]["offered_per_stream"], b[0]["offered_per_stream"]);
        assert_eq!(a[1..], b[1..]);
        assert_ne!(a[0]["schedule_id"], c[0]["schedule_id"]);
        let total: u64 = a[0]["offered_per_stream"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_u64().unwrap())
            .sum();
        let count = |kind| {
            a.iter()
                .filter(|r| r["kind"] == kind)
                .map(|r| r["offered"].as_u64().unwrap())
                .sum::<u64>()
        };
        assert_eq!(total, count("phase"));
        assert_eq!(total, count("sample"));
        assert_eq!(a.last().unwrap()["phase"], 1);
        assert!(a.iter().all(|r| r.get("sent").is_none()));
    }
}

#[test]
fn traffic_profiles_change_only_client_assignment() {
    let run = |profile: Option<&str>, workers| {
        let mut args = vec![
            "--rates",
            "20000,20000",
            "--phase-ms",
            "2000",
            "--sample-ms",
            "10",
            "--connections",
            "128",
            "--arrival-seed",
            "60100",
            "--generators",
            workers,
        ];
        if let Some(name) = profile {
            args.extend(["--traffic-profile", name]);
        }
        preview("combined", &args)
    };
    let uniform = run(None, "1");
    assert_eq!(uniform, run(Some("uniform"), "6"));
    assert_eq!(uniform[0]["traffic_profile"], "uniform");
    // First archived mmap schedule from the combined-demand comparison.
    assert_eq!(uniform[0]["schedule_id"], "09eba3c040c6277a");
    for profile in ["rotating", "hot"] {
        let rows = run(Some(profile), "1");
        assert_eq!(rows, run(Some(profile), "6"));
        assert_eq!(rows[0]["traffic_profile"], profile);
        assert_ne!(rows[0]["schedule_id"], uniform[0]["schedule_id"]);
        assert_eq!(rows[1..], uniform[1..]);
        let offers = rows[0]["offered_per_stream"].as_array().unwrap();
        let total = offers.iter().map(|v| v.as_u64().unwrap()).sum::<u64>();
        assert!(offers.iter().all(|v| v.as_u64().unwrap() > 0));
        if profile == "hot" {
            let hot = offers[0].as_u64().unwrap() as f64 / total as f64;
            assert!((0.79..0.81).contains(&hot));
        }
    }
}

#[test]
fn stationary_rates_exponential_gaps_and_count_dispersion() {
    // For a stationary two-state rate with autocovariance V exp(-t/tau),
    // integrating over a bin of length T gives this variance / mean.
    let rate = 50_000.;
    let t = 0.001_f64;
    let duty = 0.25;
    let tau = 0.00075;
    let mut on_time = None;
    for (model, share) in [("poisson", 0.), ("bursty", 1.), ("combined", 0.4)] {
        let mut args = vec!["--rates", "50000", "--phase-ms", "8000", "--sample-ms", "1"];
        if share > 0. {
            args.extend(["--burst-on-us", "1000", "--burst-off-us", "3000"]);
        }
        if model == "combined" {
            args.extend(["--burst-share", "0.4"]);
        }
        let rows = preview(model, &args);
        let p = rows.last().unwrap();
        assert_eq!(p["kind"], "phase");
        let rate_diff: f64 = rate * share / duty;
        let v = rate_diff.powi(2) * duty * (1. - duty);
        let expected = 1. + 2. * v * tau / rate * (1. - tau / t * (1. - (-t / tau).exp()));
        let observed = p["offered_fano"].as_f64().unwrap();
        assert!(
            (observed / expected - 1.).abs() < 0.10,
            "{model}: {observed} vs {expected}"
        );
        assert!((p["offered_rate"].as_f64().unwrap() / rate - 1.).abs() < 0.06);
        if share == 0. {
            assert!((p["offered_gap_cv"].as_f64().unwrap() - 1.).abs() < 0.02);
        } else {
            let on = p["on_ns"].as_u64().unwrap();
            assert_eq!(*on_time.get_or_insert(on), on);
            assert_eq!(p["off_rate"], rate * (1. - share));
            assert_eq!(p["on_rate"], rate * (1. - share) + rate_diff);
            let n_on = p["offered_on"].as_u64().unwrap();
            let n_off = p["offered"].as_u64().unwrap() - n_on;
            assert!(
                (n_on as f64 * 1e9 / on as f64 / p["on_rate"].as_f64().unwrap() - 1.).abs() < 0.02
            );
            if share == 1. {
                assert_eq!(n_off, 0);
                assert!(rows.iter().any(|r| r["on_ns"] == 0 && r["offered"] == 0));
            } else {
                assert!(
                    (n_off as f64 * 1e9 / (8e9 - on as f64) / p["off_rate"].as_f64().unwrap() - 1.)
                        .abs()
                        < 0.02
                );
            }
        }
    }
}

#[test]
fn empty_intervals_are_counted_without_faking_dispersion() {
    let rows = preview(
        "poisson",
        &["--rates", "1", "--phase-ms", "1", "--sample-ms", "1"],
    );
    assert_eq!(rows[1]["offered"], 0);
    assert_eq!(rows[2]["offered"], 0);
    assert!(rows[2]["offered_fano"].is_null());
    assert!(rows[2]["offered_gap_cv"].is_null());
}

#[test]
fn invalid_or_irrelevant_parameters_fail_before_connecting() {
    for (model, flag, value) in [
        ("paced", "--arrival-seed", "0"),
        ("paced", "--traffic-profile", "hot"),
        ("poisson", "--traffic-profile", "rotating"),
        ("poisson", "--burst-on-us", "1"),
        ("bursty", "--burst-off-us", "0"),
        ("bursty", "--burst-share", "0.5"),
        ("combined", "--burst-share", "0"),
        ("combined", "--burst-share", "1"),
        ("combined", "--burst-share", "NaN"),
        ("combined", "--max-lag-us", "0"),
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_uring-kv"))
            .args(["bench", "--rates", "1", "--demand", model, flag, value])
            .output()
            .unwrap();
        assert!(!out.status.success() && out.stdout.is_empty());
        let error = String::from_utf8_lossy(&out.stderr);
        assert!(
            error.contains(flag) || error.contains("burst durations"),
            "{error}"
        );
    }
}

#[test]
fn skewed_profiles_require_enough_distinct_clients() {
    for (profile, short, minimum) in [("rotating", "23", "24"), ("hot", "1", "2")] {
        let args = |n| {
            [
                "--traffic-profile",
                profile,
                "--rates",
                "5000",
                "--connections",
                n,
            ]
        };
        let out = Command::new(env!("CARGO_BIN_EXE_uring-kv"))
            .args(["bench", "--demand-only", "--demand", "poisson"])
            .args(args(short))
            .output()
            .unwrap();
        assert!(!out.status.success() && out.stdout.is_empty());
        let error = String::from_utf8_lossy(&out.stderr);
        assert!(
            error.contains(&format!("at least {minimum} connections")),
            "{error}"
        );
        assert_eq!(
            preview("poisson", &args(minimum))[0]["traffic_profile"],
            profile
        );
    }
}
