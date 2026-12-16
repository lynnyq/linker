use std::path::PathBuf;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let manifest_dir = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR")?);
    let workspace_root = manifest_dir.parent().unwrap().parent().unwrap();
    let proto_file = workspace_root.join("proto/linker.proto");
    let proto_dir = workspace_root.join("proto");

    println!("cargo:rerun-if-changed={}", proto_file.display());

    prost_build::compile_protos(&[proto_file], &[proto_dir])?;
    Ok(())
}
