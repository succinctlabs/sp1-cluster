use std::{io, mem, ptr};

use tokio::signal::unix::{signal, SignalKind};

// The node links Go through gnark. Go runs goroutines on small stacks.
// Go requires each non-Go signal handler to use SA_ONSTACK. Without that flag,
// a handler can run on a goroutine stack and overflow that stack.
// Go adds the flag only to the handlers that exist when Go starts.
pub fn run_signal_handlers_on_alt_stack() -> io::Result<()> {
    // tokio installs each signal handler once, on first use. tokio::process can
    // install the SIGCHLD handler later. The loop below sets the flag only on
    // handlers that exist, so install SIGCHLD first.
    drop(signal(SignalKind::child())?);

    for signum in 1..=64 {
        let Some(mut action) = current_action(signum)? else {
            continue;
        };
        let is_handler =
            action.sa_sigaction != libc::SIG_DFL && action.sa_sigaction != libc::SIG_IGN;
        if is_handler && action.sa_flags & libc::SA_ONSTACK == 0 {
            action.sa_flags |= libc::SA_ONSTACK;
            if unsafe { libc::sigaction(signum, &action, ptr::null_mut()) } != 0 {
                return Err(io::Error::last_os_error());
            }
        }
    }
    Ok(())
}

fn current_action(signum: libc::c_int) -> io::Result<Option<libc::sigaction>> {
    let mut action: libc::sigaction = unsafe { mem::zeroed() };
    if unsafe { libc::sigaction(signum, ptr::null(), &mut action) } == 0 {
        return Ok(Some(action));
    }
    let err = io::Error::last_os_error();
    // The platform has no such signal, or the C library reserves it.
    if err.raw_os_error() == Some(libc::EINVAL) {
        return Ok(None);
    }
    Err(err)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_later_child_process_keeps_sigchld_on_the_alt_stack() {
        run_signal_handlers_on_alt_stack().unwrap();
        tokio::process::Command::new("true").status().await.unwrap();

        let action = current_action(libc::SIGCHLD).unwrap().unwrap();
        assert_ne!(action.sa_sigaction, libc::SIG_DFL);
        assert_ne!(action.sa_flags & libc::SA_ONSTACK, 0);
    }
}
