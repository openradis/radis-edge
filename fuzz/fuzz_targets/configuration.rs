#![no_main]

use clap::Parser;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let Ok(input) = std::str::from_utf8(data) else {
        return;
    };

    // NUL is not legal inside a real argv element, so it acts as the corpus
    // separator. The cap prevents one input from manufacturing an enormous
    // argv before the configuration's own bounds are reached.
    let args = std::iter::once("radis-edge")
        .chain(input.split('\0').filter(|arg| !arg.is_empty()).take(64));
    if let Ok(cli) = radis_edge::config::Cli::try_parse_from(args) {
        let _ = radis_edge::config::Config::from_cli(cli);
    }
});
