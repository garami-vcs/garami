//! Generates the Garami protocol bindings.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    tonic_prost_build::compile_protos("proto/garami/v1/repository.proto")?;
    Ok(())
}
