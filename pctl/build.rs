fn main() -> Result<(), Box<dyn std::error::Error>> {
    let schemas = [
        "../protocols/pain/proto/errno.proto",
        "src/events/otlp.proto",
    ];
    for schema in schemas {
        println!("cargo:rerun-if-changed={schema}");
    }
    prost_build::compile_fds(protox::compile(schemas, ["../protocols", "src/events"])?)?;
    Ok(())
}
