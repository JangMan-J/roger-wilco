#[cfg(feature = "peer")]
use roger_crypto::windows::owner_sid;
use std::fs::{self, File};
use std::io;
use std::os::windows::{
    ffi::OsStrExt,
    fs::{MetadataExt, OpenOptionsExt},
    io::AsRawHandle,
};
use std::path::Path;
use std::ptr::null_mut;
use windows_sys::Win32::{
    Foundation::LocalFree,
    Security::{Authorization::*, *},
    Storage::FileSystem::*,
};

#[cfg(not(feature = "peer"))]
fn owner_sid() -> io::Result<String> {
    use std::ffi::CStr;
    use std::mem::MaybeUninit;
    use std::os::windows::io::FromRawHandle;
    use std::os::windows::io::OwnedHandle;
    use windows_sys::Win32::System::Threading::{GetCurrentProcess, OpenProcessToken};

    #[repr(C)]
    struct UserInfo {
        user: TOKEN_USER,
        sid: [u8; SECURITY_MAX_SID_SIZE as usize],
    }
    let mut token = null_mut();
    let mut info = MaybeUninit::<UserInfo>::uninit();
    let mut size = 0;
    let mut sid = null_mut();
    // SAFETY: a successful OpenProcessToken transfers ownership of the handle.
    // TokenUser writes a TOKEN_USER followed by a SID in the aligned buffer.
    // ConvertSidToStringSidA allocates a terminated ASCII string with LocalAlloc.
    unsafe {
        if OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) == 0 {
            return Err(io::Error::last_os_error());
        }
        let token = OwnedHandle::from_raw_handle(token);
        if GetTokenInformation(
            token.as_raw_handle(),
            TokenUser,
            info.as_mut_ptr().cast(),
            size_of::<UserInfo>() as u32,
            &mut size,
        ) == 0
        {
            return Err(io::Error::last_os_error());
        }
        let user = (*info.as_ptr()).user.User.Sid;
        if ConvertSidToStringSidA(user, &mut sid) == 0 {
            return Err(io::Error::last_os_error());
        }
        let result = CStr::from_ptr(sid.cast()).to_string_lossy().into_owned();
        LocalFree(sid.cast());
        Ok(result)
    }
}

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
        "expected private ACP directory",
    )
}

fn private_dir(dir: &Path) -> io::Result<File> {
    // Pin the directory against replacement while session files are used.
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

pub(crate) fn private_directory(dir: &Path) -> io::Result<File> {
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
    private_dir(dir)
}
