//! Offline independent count of Qwen3-4B plain-text test vectors. No wallet or network.
use relay_openai::Qwen;
use std::{io::Read, process::ExitCode};
fn verify(encoder: &Qwen, batch: Option<&str>) -> Option<()> {
    let counts = encoder.recount(batch)?;
    println!(
        "{}",
        serde_json::json!({"locked_reference":batch.is_none(),"matched":counts.len(),"counts":counts})
    );
    Some(())
}
fn run() -> Option<()> {
    let mut args = std::env::args_os().skip(1);
    let mut data = vec![];
    std::fs::File::open(args.next()?)
        .ok()?
        .take(11_422_655)
        .read_to_end(&mut data)
        .ok()?;
    let encoder = Qwen::PILOT.load(&data)?;
    let mode = args.next();
    if args.next().is_some() || mode.as_ref().is_some_and(|v| v != "--stdin") {
        return None;
    }
    verify(&encoder, None)?;
    if mode.is_some() {
        let mut batch = String::new();
        std::io::stdin()
            .take(1_048_577)
            .read_to_string(&mut batch)
            .ok()?;
        if batch.len() > 1_048_576 {
            return None;
        }
        verify(&encoder, Some(&batch))?;
    }
    Some(())
}
fn main() -> ExitCode {
    if run().is_some() {
        ExitCode::SUCCESS
    } else {
        eprintln!("recount failed; do not settle");
        ExitCode::FAILURE
    }
}
