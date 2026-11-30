// Copyright (c) The nextest Contributors
// SPDX-License-Identifier: MIT OR Apache-2.0

use crate::{ExpectedError, Result, output::OutputContext};
use camino::Utf8PathBuf;
use clap::Args;
use nextest_runner::double_spawn::{double_spawn_child_init, measurement_path, run_measured};
use std::os::unix::process::CommandExt;

#[derive(Debug, Args)]
pub(crate) struct DoubleSpawnOpts {
    /// The program to execute.
    program: Utf8PathBuf,

    /// The args to execute the program with, provided as a string.
    args: String,
}

impl DoubleSpawnOpts {
    // output is passed in to ensure that the context is initialized.
    pub(crate) fn exec(self, _output: OutputContext) -> Result<i32> {
        double_spawn_child_init();
        let args = shell_words::split(&self.args).map_err(|err| {
            ExpectedError::DoubleSpawnParseArgsError {
                args: self.args,
                err,
            }
        })?;
        let mut command = std::process::Command::new(&self.program);
        command.args(&args);
        // While rationd admits the tests (fork-only), run the test as a
        // child to measure it. This only returns if it can't be spawned.
        if let Some(result_path) = measurement_path() {
            let err = run_measured(command, &result_path);
            let mut command = std::process::Command::new(&self.program);
            command.args(args);
            return Err(ExpectedError::DoubleSpawnExecError {
                command: Box::new(command),
                current_dir: std::env::current_dir(),
                err,
            });
        }
        // Note: exec only returns an error -- in the success case it never returns.
        let err = command.exec();
        Err(ExpectedError::DoubleSpawnExecError {
            command: Box::new(command),
            current_dir: std::env::current_dir(),
            err,
        })
    }
}
