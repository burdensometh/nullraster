#![forbid(unsafe_code)]

mod command;

fn main() -> std::process::ExitCode {
    match command::run(std::env::args_os().skip(1)) {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            std::process::ExitCode::from(error.status())
        }
    }
}
