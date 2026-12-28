// A container's PID 1 may leave a killed orphan as a zombie. Its PID still
// exists, but it can no longer run or hold a pipe open.
pub(super) fn is_zombie(pid: u32) -> bool {
    // The command name in /proc/<pid>/stat can contain spaces and parentheses.
    std::fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|stat| {
        stat.rsplit_once(')')
            .is_some_and(|(_, fields)| fields.starts_with(" Z "))
    })
}
