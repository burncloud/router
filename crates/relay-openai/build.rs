//! Verify the reconstructed `OpenAI` merge table before building the offline index.
use base64::{engine::general_purpose::STANDARD, Engine};
use sha2::{Digest, Sha256};
use std::{env, fs, path::PathBuf};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    const WORDS: &str = include!("data/o200k_base.rs");
    println!("cargo:rerun-if-changed=data/o200k_base.rs");
    let mut hash = Sha256::new();
    let mut packed = Vec::new();
    for (rank, key) in WORDS.split_ascii_whitespace().enumerate() {
        hash.update(format!("{key} {rank}\n"));
        let bytes = STANDARD.decode(key)?;
        packed.push(u8::try_from(bytes.len())?);
        packed.extend(bytes);
    }
    let digest = hash.finalize();
    assert_eq!(
        digest.as_slice(),
        &[
            68, 106, 149, 56, 203, 108, 52, 142, 53, 22, 18, 13, 124, 8, 176, 159, 87, 195, 100,
            149, 226, 172, 255, 254, 89, 165, 191, 139, 12, 251, 26, 45
        ]
    );
    let out = PathBuf::from(env::var("OUT_DIR")?);
    fs::write(out.join("o200k_base.bin"), packed)?;
    Ok(())
}
