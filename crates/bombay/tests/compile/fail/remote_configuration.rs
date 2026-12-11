use bombay::App;

fn main() {
    let application = App::new();
    let native_configuration = zenoh_config::Config::default();
    let opening = application.open_node(native_configuration);
    drop(opening);
}
