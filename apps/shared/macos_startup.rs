use std::env;
use std::ffi::OsString;
use std::io;
use std::os::unix::process::CommandExt as _;
use std::process::Command;

const MALLOC_SPACE_EFFICIENT: &str = "MallocSpaceEfficient";

fn should_reexec(value: Option<OsString>) -> bool {
    value.is_none()
}

/// Call first in `main`, before starting any threads. libmalloc reads the
/// setting at process startup. The desktop bundle's `LSEnvironment` supplies
/// it on LaunchServices starts, so the original process handles open-document
/// and open-URL events. Re-exec is a fallback for direct launches with the
/// variable unset. Report a failure once logging is initialized.
pub(crate) fn enable_malloc_space_efficient() -> io::Result<()> {
    if !should_reexec(env::var_os(MALLOC_SPACE_EFFICIENT)) {
        return Ok(());
    }

    let mut command = Command::new(env::current_exe()?);
    let mut args = env::args_os();
    if let Some(arg0) = args.next() {
        command.arg0(arg0);
    }
    Err(command.args(args).env(MALLOC_SPACE_EFFICIENT, "1").exec())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::ffi::OsStringExt as _;

    #[test]
    fn reexecs_only_when_the_variable_is_unset() {
        assert!(should_reexec(None));
        for value in ["0", "1", "", "custom"] {
            assert!(!should_reexec(Some(value.into())));
        }
        assert!(!should_reexec(Some(OsString::from_vec(vec![0xff]))));
    }
}
