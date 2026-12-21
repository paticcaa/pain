fn main() -> Result<(), Box<dyn std::error::Error>> {
    let schema = "../protocols/pain/proto/errno.proto";
    println!("cargo:rerun-if-changed={schema}");
    prost_build::compile_fds(protox::compile([schema], ["../protocols"])?)?;
    Ok(())
}
