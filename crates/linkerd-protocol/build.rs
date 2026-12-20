use std::path::PathBuf;
use std::process::Command;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let manifest_dir = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR")?);
    let workspace_root = manifest_dir.parent().unwrap().parent().unwrap();
    let proto_file = workspace_root.join("proto/linker.proto");
    let proto_dir = workspace_root.join("proto");

    println!("cargo:rerun-if-changed={}", proto_file.display());

    // ---- protoc 可用性检查 + 友好提示 ----
    match Command::new("protoc").arg("--version").output() {
        Ok(output) if output.status.success() => {
            let v = String::from_utf8_lossy(&output.stdout).trim().to_string();
            println!("cargo:warning=using {}", v);
        }
        _ => {
            let hint = r#"
════════════════════════════════════════════════════════════
  protoc 未找到！linkerd-protocol 的 build.rs 需要 protoc 来编译 proto/linker.proto。
  请在编译前安装：

  ┌────────────────────────────────────────────────────────────┐
  │  CentOS / RHEL / Rocky / AlmaLinux 8                       │
  │    sudo dnf install -y epel-release                        │
  │    sudo dnf install -y protobuf-compiler protoc-gen-go      │
  │                                                            │
  │  CentOS / RHEL / Rocky / AlmaLinux 9                       │
  │    sudo dnf install -y protobuf-compiler                   │
  │                                                            │
  │  Ubuntu / Debian                                           │
  │    sudo apt-get update && sudo apt-get install -y protobuf-compiler │
  │                                                            │
  │  macOS (Homebrew)                                          │
  │    brew install protobuf                                   │
  │                                                            │
  │  通用方法（从 GitHub Release 直接下载）                     │
  │    cd /tmp                                                 │
  │    curl -LO https://github.com/protocolbuffers/protobuf/releases/download/v25.3/protoc-25.3-linux-x86_64.zip │
  │    unzip protoc-25.3-linux-x86_64.zip -d $HOME/.local      │
  │    export PATH="$HOME/.local/bin:$PATH"                    │
  │                                                            │
  │  验证: protoc --version                                    │
  └────────────────────────────────────────────────────────────┘
"#
            .to_string();
            eprintln!("{}", hint);
            return Err("protoc not found — see hints above".into());
        }
    }

    prost_build::compile_protos(&[proto_file], &[proto_dir])?;
    Ok(())
}
