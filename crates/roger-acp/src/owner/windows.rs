//! Private binding files and a local-only, user-SID restricted byte pipe.
//! "sock" is a readiness marker, not a second authority or transport.
use futures::FutureExt;
use roger_crypto::windows::{owner_sid, pipe_path};
use std::fs::{self, File};
use std::io;
use std::os::windows::{
    ffi::OsStrExt,
    fs::{MetadataExt, OpenOptionsExt},
    io::AsRawHandle,
};
use std::path::{Path, PathBuf};
use std::ptr::{from_mut, null_mut};
use tokio::io::AsyncWriteExt;
use tokio::net::windows::named_pipe::{ClientOptions, ServerOptions};
use windows_sys::Win32::{
    Foundation::{ERROR_PIPE_BUSY, LocalFree},
    Security::{Authorization::*, *},
    Storage::FileSystem::*,
    System::Pipes::{GetNamedPipeServerProcessId, WaitNamedPipeW},
};

pub(super) use tokio::net::windows::named_pipe::{
    NamedPipeClient as Client, NamedPipeServer as Stream,
};
pub(super) type SocketReader = tokio::io::ReadHalf<Stream>;
pub(super) type SocketWriter = tokio::io::WriteHalf<Stream>;

fn secured<T>(
    directory: bool,
    create: impl FnOnce(&mut SECURITY_ATTRIBUTES) -> io::Result<T>,
) -> io::Result<T> {
    let sid = owner_sid()?;
    let ace = if directory { "OICI;FA" } else { ";GA" };
    let sddl = format!("O:{sid}D:P(A;{ace};;;{sid})\0");
    let mut descriptor = null_mut();
    // SAFETY: only the OS-supplied SID varies. The descriptor stays live
    // for the synchronous create call, and no handle is inheritable.
    unsafe {
        if ConvertStringSecurityDescriptorToSecurityDescriptorA(
            sddl.as_ptr(),
            SDDL_REVISION_1,
            &mut descriptor,
            null_mut(),
        ) == 0
        {
            return Err(io::Error::last_os_error());
        }
        let result = create(&mut SECURITY_ATTRIBUTES {
            nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: descriptor,
            bInheritHandle: 0,
        });
        LocalFree(descriptor);
        result
    }
}

fn denied() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "expected private owner binding",
    )
}

pub(super) fn private_dir(dir: &Path) -> io::Result<File> {
    // Pin the directory against replacement while the binding files are used.
    let file = File::options()
        .read(true)
        .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(dir)?;
    let meta = file.metadata()?;
    if !meta.is_dir() || meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
        return Err(denied());
    }
    let sid = format!("{}\0", owner_sid()?);
    let mut expected = null_mut();
    let mut descriptor = null_mut();
    let mut owner = null_mut();
    let mut acl = null_mut();
    let mut ace = null_mut();
    let mut control = 0;
    let mut revision = 0;
    // SAFETY: GetSecurityInfo owns the returned owner and ACL in one
    // LocalAlloc buffer. Inspect only its sole, kernel-validated allow ACE
    // while that buffer and the caller SID are live. Reject a null DACL.
    let private = unsafe {
        if ConvertStringSidToSidA(sid.as_ptr(), &mut expected) == 0 {
            return Err(io::Error::last_os_error());
        }
        let rc = GetSecurityInfo(
            file.as_raw_handle(),
            SE_FILE_OBJECT,
            OWNER_SECURITY_INFORMATION | DACL_SECURITY_INFORMATION,
            &mut owner,
            null_mut(),
            &mut acl,
            null_mut(),
            &mut descriptor,
        );
        let ok = rc == 0
            && !owner.is_null()
            && EqualSid(owner, expected) != 0
            && GetSecurityDescriptorControl(descriptor, &mut control, &mut revision) != 0
            && control & SE_DACL_PROTECTED != 0
            && !acl.is_null()
            && (*acl).AceCount == 1
            && GetAce(acl, 0, &mut ace) != 0
            && (*ace.cast::<ACE_HEADER>()).AceType == 0
            && (*ace.cast::<ACE_HEADER>()).AceFlags
                == (OBJECT_INHERIT_ACE | CONTAINER_INHERIT_ACE) as u8
            && EqualSid(
                std::ptr::addr_of_mut!((*ace.cast::<ACCESS_ALLOWED_ACE>()).SidStart).cast(),
                expected,
            ) != 0;
        LocalFree(expected);
        LocalFree(descriptor);
        ok
    };
    if !private {
        return Err(denied());
    }
    Ok(file)
}

pub(super) fn lock_dir(dir: &Path) -> io::Result<(File, File)> {
    fs::create_dir_all(dir.parent().ok_or_else(denied)?)?;
    let name: Vec<_> = dir.as_os_str().encode_wide().chain([0]).collect();
    secured(true, |attrs| {
        // SAFETY: a terminated path and security descriptor live through creation.
        if unsafe { CreateDirectoryW(name.as_ptr(), attrs) } == 0 {
            let err = io::Error::last_os_error();
            if err.kind() != io::ErrorKind::AlreadyExists {
                return Err(err);
            }
        }
        Ok(())
    })?;
    let directory = private_dir(dir)?;
    let lock = File::options()
        .write(true)
        .create_new(true)
        .share_mode(0)
        .custom_flags(FILE_FLAG_DELETE_ON_CLOSE)
        .open(dir.join("lock"))?;
    Ok((lock, directory))
}

pub(super) struct Listener {
    name: PathBuf,
    pending: Stream,
}

fn instance(name: &Path, first: bool) -> io::Result<Stream> {
    secured(false, |attrs| {
        // SAFETY: the descriptor is valid until CreateNamedPipe returns.
        unsafe {
            ServerOptions::new()
                .first_pipe_instance(first)
                .reject_remote_clients(true)
                .create_with_security_attributes_raw(name, from_mut(attrs).cast())
        }
    })
}

pub(super) fn bind(path: &Path) -> io::Result<Listener> {
    let name = pipe_path(path);
    let pending = instance(&name, true)?;
    File::create_new(path)?;
    Ok(Listener { name, pending })
}

pub(super) async fn accept(listener: &mut Listener) -> io::Result<Stream> {
    let connected = listener.pending.connect().await;
    let next = instance(&listener.name, false)?;
    let stream = std::mem::replace(&mut listener.pending, next);
    connected?;
    Ok(stream)
}

pub(super) fn admit(stream: Stream) -> Option<(SocketReader, SocketWriter)> {
    // The kernel already checked the protected pipe DACL against the
    // connecting token. The shared handshake still checks all binding pins.
    Some(tokio::io::split(stream))
}

pub(super) async fn connect(path: &Path) -> io::Result<Client> {
    let name = pipe_path(path);
    let stream = match ClientOptions::new().open(&name) {
        Err(e) if e.raw_os_error() == Some(ERROR_PIPE_BUSY as i32) => {
            let wide: Vec<_> = name.as_os_str().encode_wide().chain([0]).collect();
            tokio::task::spawn_blocking(move || {
                // SAFETY: terminated name remains live throughout this bounded wait.
                if unsafe { WaitNamedPipeW(wide.as_ptr(), 5000) } == 0 {
                    return Err(io::Error::last_os_error());
                }
                ClientOptions::new().open(&name)
            })
            .await
            .map_err(io::Error::other)?
        }
        result => result,
    }
    .map_err(|e| {
        if e.kind() == io::ErrorKind::NotFound {
            io::Error::new(io::ErrorKind::ConnectionRefused, e)
        } else {
            e
        }
    })?;
    let mut pid = 0;
    let run = fs::read_to_string(path.with_file_name(super::PID_FILE))?;
    // SAFETY: check the connected server before transmitting any bearer.
    if unsafe { GetNamedPipeServerProcessId(stream.as_raw_handle(), &mut pid) } == 0
        || super::live_owner(&run) != Some(pid)
    {
        return Err(denied());
    }
    Ok(stream)
}

pub(super) fn try_send(writer: &mut SocketWriter, bytes: &[u8]) -> bool {
    // One poll, with no future retained across a Synth withdrawal.
    matches!(writer.write(bytes).now_or_never(), Some(Ok(n)) if n == bytes.len())
}
