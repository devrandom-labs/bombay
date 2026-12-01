fn main() {
    println!("cargo::rustc-cfg=bombay_layer_check");
    // This kernel check exercises remote-facing ports without the wire codec.
    println!("cargo::rustc-cfg=bombay_runtime_layer_check");
}
