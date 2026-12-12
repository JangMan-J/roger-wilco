//! Host identity for the Windows owner-only pipe. Both endpoints derive the
//! name without reading or disclosing Roger signing keys.
use roger_wire::sha256::sha256_hex;
use std::ffi::CStr;
use std::io;
use std::mem::MaybeUninit;
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::path::{Path, PathBuf};
use std::ptr::null_mut;
use windows_sys::Win32::{
    Foundation::LocalFree,
    Security::{
        Authorization::ConvertSidToStringSidA, GetTokenInformation, SECURITY_MAX_SID_SIZE,
        TOKEN_QUERY, TOKEN_USER, TokenUser,
    },
    System::Threading::{GetCurrentProcess, OpenProcessToken},
};

pub fn owner_sid() -> io::Result<String> {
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

pub fn pipe_path(dir: &Path) -> PathBuf {
    let dir = std::path::absolute(dir).unwrap_or_else(|_| dir.to_owned());
    let hash = sha256_hex(dir.as_os_str().as_encoded_bytes());
    // If the SID cannot be read, binding the security descriptor also fails.
    let owner = owner_sid().unwrap_or_default();
    PathBuf::from(format!(r"\\.\pipe\roger-{owner}-{}", &hash[..16]))
}
