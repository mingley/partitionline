/// Even a single libtest case can overlap allocations by its coordinator.
/// Keep the test name, filtering and diagnostics while isolating the census.
pub fn check(case: &str) {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_check-census"))
        .arg(case)
        .output()
        .expect("launch check-census");
    let stdout = String::from_utf8(output.stdout).expect("census output is UTF-8");
    print!("{stdout}");
    eprint!("{}", String::from_utf8_lossy(&output.stderr));
    assert!(
        output.status.success(),
        "{case} exited with {}",
        output.status
    );
    assert_eq!(
        stdout.lines().last(),
        Some(format!("census passed {case}").as_str())
    );
}
