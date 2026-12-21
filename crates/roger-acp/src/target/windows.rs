//! A managed donor enters a non-breakaway job before any donor code runs.
use super::Target;
use std::io;
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::ptr::{null, null_mut};
use tokio::process::{Child, Command};
use windows_sys::Win32::{
    Foundation::{FILETIME, INVALID_HANDLE_VALUE, WAIT_TIMEOUT},
    System::{Diagnostics::ToolHelp::*, JobObjects::*, Threading::*},
};

pub(crate) fn start_ticks(pid: u32) -> Option<u64> {
    // SAFETY: the queried handle is owned here and the four output buffers
    // have the layout GetProcessTimes expects. A signalled handle is dead.
    unsafe {
        let raw = OpenProcess(
            PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_SYNCHRONIZE,
            0,
            pid,
        );
        if raw.is_null() {
            return None;
        }
        let process = OwnedHandle::from_raw_handle(raw);
        let [mut created, mut exit, mut kernel, mut user] = [FILETIME::default(); 4];
        if GetProcessTimes(raw, &mut created, &mut exit, &mut kernel, &mut user) == 0
            || WaitForSingleObject(process.as_raw_handle(), 0) != WAIT_TIMEOUT
        {
            return None;
        }
        Some((u64::from(created.dwHighDateTime) << 32) | u64::from(created.dwLowDateTime))
    }
}

pub(super) struct Job(OwnedHandle);

impl Job {
    pub(super) fn prepare(command: &mut Command) -> io::Result<Self> {
        // SAFETY: unnamed non-inheritable job, configured with a complete
        // extended limit structure while this process owns the sole handle.
        unsafe {
            let raw = CreateJobObjectW(null(), null());
            if raw.is_null() {
                return Err(io::Error::last_os_error());
            }
            let job = Self(OwnedHandle::from_raw_handle(raw));
            let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
            limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
            if SetInformationJobObject(
                raw,
                JobObjectExtendedLimitInformation,
                std::ptr::from_ref(&limits).cast(),
                size_of_val(&limits) as u32,
            ) == 0
            {
                return Err(io::Error::last_os_error());
            }
            command.creation_flags(CREATE_SUSPENDED);
            Ok(job)
        }
    }

    pub(super) fn assign_and_resume(&self, child: &Child) -> io::Result<()> {
        let pid = child
            .id()
            .ok_or_else(|| io::Error::other("missing donor PID"))?;
        let handle = child
            .raw_handle()
            .ok_or_else(|| io::Error::other("missing donor handle"))?;
        // Tokio keeps the process handle but not the primary thread handle.
        // SAFETY: only resume the spawned process's suspended thread after
        // assignment. Job close and kill_on_drop cover all launch failures.
        unsafe {
            if AssignProcessToJobObject(self.0.as_raw_handle(), handle) == 0 {
                return Err(io::Error::last_os_error());
            }
            let raw = CreateToolhelp32Snapshot(TH32CS_SNAPTHREAD, 0);
            if raw == INVALID_HANDLE_VALUE {
                return Err(io::Error::last_os_error());
            }
            let snapshot = OwnedHandle::from_raw_handle(raw);
            let mut entry = THREADENTRY32 {
                dwSize: size_of::<THREADENTRY32>() as u32,
                ..Default::default()
            };
            let mut found = Thread32First(snapshot.as_raw_handle(), &mut entry);
            while found != 0 {
                if entry.th32OwnerProcessID == pid {
                    let raw = OpenThread(
                        THREAD_SUSPEND_RESUME | THREAD_QUERY_LIMITED_INFORMATION,
                        0,
                        entry.th32ThreadID,
                    );
                    if raw.is_null() {
                        return Err(io::Error::last_os_error());
                    }
                    let thread = OwnedHandle::from_raw_handle(raw);
                    if GetProcessIdOfThread(thread.as_raw_handle()) != pid || ResumeThread(raw) != 1
                    {
                        return Err(io::Error::other("cannot resume donor primary thread"));
                    }
                    return Ok(());
                }
                found = Thread32Next(snapshot.as_raw_handle(), &mut entry);
            }
            Err(io::Error::other("no donor primary thread"))
        }
    }
}

impl Target {
    pub(super) fn group_empty(&self) -> Option<bool> {
        let job = self.job.as_ref()?;
        let mut info = JOBOBJECT_BASIC_ACCOUNTING_INFORMATION::default();
        // SAFETY: the job stays open while the kernel fills this fixed buffer.
        let ok = unsafe {
            QueryInformationJobObject(
                job.0.as_raw_handle(),
                JobObjectBasicAccountingInformation,
                std::ptr::from_mut(&mut info).cast(),
                size_of_val(&info) as u32,
                null_mut(),
            )
        };
        (ok != 0).then_some(info.ActiveProcesses == 0)
    }

    pub(super) fn stop_group(&mut self) {
        let Some(job) = &self.job else { return };
        if self.group_empty() != Some(true) && self.signals.is_empty() {
            // SAFETY: this handle refers only to our managed donor's job.
            if unsafe { TerminateJobObject(job.0.as_raw_handle(), 1) } != 0 {
                self.signals.push("TERMINATE_JOB");
            }
        }
        self.group_empty_after = self.group_empty();
    }
}
