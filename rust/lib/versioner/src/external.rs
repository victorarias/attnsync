// Conversion of lib/versioner/external.go.

use std::collections::HashMap;
use std::fmt;
use std::io::Read;
use std::process::{Command, Stdio};
use std::sync::Arc;

use fs::Filesystem;
use go::context::Context;
use go::errors::{self, Error};
use go::time::Time;

use crate::simple::fs_desc;
use crate::versioner::{ERR_RESTORATION_NOT_SUPPORTED, FileVersion, Versioner};

// Go's init registers newExternal as "external"; see FACTORIES in versioner.rs.

const UNIX_SPECIAL_CHARS: &str = "`\"'<>;!#$&*? ";

pub(crate) struct External {
    pub(crate) command: String,
    pub(crate) filesystem: Arc<dyn Filesystem>,
}

pub(crate) fn new_external(cfg: &config::FolderConfiguration) -> External {
    let mut command = cfg
        .versioning
        .params
        .get("command")
        .cloned()
        .unwrap_or_default();

    if build::IS_WINDOWS {
        command = command.replace('\\', "\\\\");
    }

    let s = External {
        command,
        filesystem: cfg.filesystem(&[]),
    };

    slogutil::adapter(Some(&cfg.logger())).debugf(format_args!("instantiated {s:?}"));
    s
}

impl Versioner for External {
    /// Archive moves the named file away to a version archive. If this function
    /// returns nil, the named file does not exist any more (has been archived).
    fn archive(&self, file_path: &str) -> Result<(), Error> {
        let info = match self.filesystem.lstat(file_path) {
            Err(err) if fs::is_not_exist(&err) => {
                slogutil::adapter(Some(&fs::logger(&*self.filesystem)))
                    .debugln(&[&"not archiving nonexistent file", &file_path]);
                return Ok(());
            }
            Err(err) => return Err(err),
            Ok(info) => info,
        };
        if info.is_symlink() {
            panic!("bug: attempting to version a symlink");
        }

        slogutil::adapter(Some(&fs::logger(&*self.filesystem)))
            .debugln(&[&"archiving", &file_path]);

        if self.command.is_empty() {
            return Err(errors::new(
                "command is empty, please enter a valid command",
            ));
        }

        let cmd = self.prepare_command(file_path)?;

        let (combined_output, res) = combined_output(cmd);
        slogutil::adapter(Some(&fs::logger(&*self.filesystem))).debugln(&[
            &"external command output:",
            &String::from_utf8_lossy(&combined_output),
        ]);
        // Go also appends an *exec.ExitError's Stderr here, but under
        // CombinedOutput that field is never set, so the branch never runs.
        res?;

        // return error if the file was not removed
        if let Err(err) = self.filesystem.lstat(file_path)
            && fs::is_not_exist(&err)
        {
            return Ok(());
        }
        Err(errors::new("file was not removed by external script"))
    }

    fn get_versions(&self) -> Result<HashMap<String, Vec<FileVersion>>, Error> {
        Err(ERR_RESTORATION_NOT_SUPPORTED.clone())
    }

    fn restore(&self, _: &str, _: Time) -> Result<(), Error> {
        Err(ERR_RESTORATION_NOT_SUPPORTED.clone())
    }

    fn clean(&self, _: &Context) -> Result<(), Error> {
        Ok(())
    }
}

impl External {
    /// prepareCommand returns the command with environment for the given file
    /// path.
    pub(crate) fn prepare_command(&self, file_path: &str) -> Result<Command, Error> {
        let mut words = match shell_words::split(&self.command) {
            Ok(words) => words,
            Err(err) => {
                let err = errors::new(err.to_string());
                return Err(go::errorf!(err; "command is invalid: {}", err));
            }
        };
        if words.is_empty() {
            return Err(errors::new("command is empty"));
        }

        // Go's map, whose iteration order is random; a fixed order here.
        let context: [(&str, String); 3] = [
            ("%FOLDER_FILESYSTEM%", self.filesystem.type_().to_string()),
            ("%FOLDER_PATH%", self.filesystem.uri()),
            ("%FILE_PATH%", file_path.to_string()),
        ];

        for word in words.iter_mut() {
            let unsafe_ = go::strings::contains_any(word, UNIX_SPECIAL_CHARS);
            for (key, val) in &context {
                // If the parameter contains both an unsafe character and a
                // template placeholder, we consider it unsafe and reject it.
                // Note that the shell splitting will have already removed outer
                // quotes, so that a command like `foo "%FILE_PATH%"` is fine
                // here, despite the double quote being one of our unsafe
                // characters.
                if unsafe_ && word.contains(key) {
                    return Err(errors::new(
                        "unsafe external versioning command; see https://docs.syncthing.net/users/versioning.html#external-file-versioning",
                    ));
                }
                *word = word.replace(key, val);
            }
        }

        // filter STGUIAUTH and STGUIAPIKEY from environment variables, and add
        // our folder info.
        let mut cmd = Command::new(&words[0]); //nolint:gosec // execution with user tainted data, by design
        cmd.args(&words[1..]);
        cmd.env_clear();
        for (k, v) in std::env::vars_os() {
            if k != "STGUIAUTH" && k != "STGUIAPIKEY" {
                cmd.env(k, v);
            }
        }
        for (k, v) in &context {
            cmd.env(k.trim_matches('%'), v);
        }
        Ok(cmd)
    }
}

/// Go's `cmd.CombinedOutput()`: stdout and stderr interleaved into one
/// buffer, stdin from the null device, and Go's error texts for a command
/// that cannot start or exits unsuccessfully.
fn combined_output(mut cmd: Command) -> (Vec<u8>, Result<(), Error>) {
    let (mut reader, writer) = match std::io::pipe() {
        Ok(pipe) => pipe,
        Err(err) => return (Vec::new(), Err(Error::from(err))),
    };
    let writer2 = match writer.try_clone() {
        Ok(w) => w,
        Err(err) => return (Vec::new(), Err(Error::from(err))),
    };
    cmd.stdin(Stdio::null()).stdout(writer).stderr(writer2);

    let mut child = match cmd.spawn() {
        Ok(child) => child,
        Err(err) => return (Vec::new(), Err(start_error(&cmd, err))),
    };
    // The command holds our copies of the pipe's write end; drop them so the
    // read below ends when the child exits.
    drop(cmd);

    let mut output = Vec::new();
    let read_res = reader.read_to_end(&mut output);
    let status = match child.wait() {
        Ok(status) => status,
        Err(err) => return (output, Err(Error::from(err))),
    };
    if let Err(err) = read_res {
        return (output, Err(Error::from(err)));
    }
    if status.success() {
        return (output, Ok(()));
    }
    (output, Err(errors::new(exit_error_text(status))))
}

/// Go's `*exec.Error` for a name that is not found in $PATH, or the
/// `fork/exec` error for anything else that keeps the command from starting.
fn start_error(cmd: &Command, err: std::io::Error) -> Error {
    let name = cmd.get_program().to_string_lossy();
    if !name.contains('/') && err.kind() == std::io::ErrorKind::NotFound {
        return errors::new(format!(
            "exec: {}: executable file not found in $PATH",
            go::strconv::quote(&name)
        ));
    }
    let err = Error::from(err);
    go::errorf!(err; "fork/exec {}: {}", name, err)
}

/// Go's `*exec.ExitError` text: "exit status N", or "signal: N" for a
/// command killed by a signal (Go names the signal).
fn exit_error_text(status: std::process::ExitStatus) -> String {
    use std::os::unix::process::ExitStatusExt;
    match (status.code(), status.signal()) {
        (Some(code), _) => format!("exit status {code}"),
        (None, Some(sig)) => format!("signal: {sig}"),
        (None, None) => status.to_string(),
    }
}

/// Stands in for Go's `%#v` in the "instantiated" debug line.
impl fmt::Debug for External {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("versioner.external")
            .field("command", &self.command)
            .field("filesystem", &fs_desc(&*self.filesystem))
            .finish()
    }
}
