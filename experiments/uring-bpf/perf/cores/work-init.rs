// Guest startup for fixed-work traces. Each mode gets its own process.
fn run() -> Result<()> {
    setup()?;
    let plan: Vec<Value> = serde_json::from_slice(&fs::read("/ukv-plan.json")?)?;
    let mut check = Some(pmu::check()?);
    let mut built = BTreeSet::new();
    for c in plan {
        let tables = c["tables"].as_u64().context("missing tables")?;
        let file = format!("/tmp/work-{tables}");
        if built.insert(tables) {
            let status = kv(CLIENT)
                .args([
                    "lsm-build",
                    &file,
                    "--tables",
                    &tables.to_string(),
                    "--records",
                    "4096",
                    "--bytes",
                    "4096",
                ])
                .stdout(Stdio::null())
                .status()?;
            ensure!(status.success(), "fixture creation");
        }
        let child = kv(&[2])
            .env("UKV_LOOKUP", c["mode"].as_str().context("backend")?)
            .args(["lookup", &file, &c.to_string()])
            .output()?;
        ensure!(
            child.status.success(),
            "fixed work {:?} {:?}",
            c,
            child.status
        );
        let result: Value = serde_json::from_slice(&child.stdout)?;
        let mut data = json!({"config":c, "lookup":result});
        if let Some(control) = check.take() {
            data["pmu_control"] = control;
        }
        output(&data)?;
    }
    Ok(())
}
