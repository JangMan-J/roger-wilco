//! Windows `peer.sock` transport. Only the process user's SID can access the
//! pipe, remote connections are rejected, and the first bind is exclusive.
use super::{Node, Transport, serve};
use std::io;
use std::path::{Path, PathBuf};
use std::ptr::null_mut;
use std::sync::Arc;
use tokio::net::windows::named_pipe::ServerOptions;
use windows_sys::Win32::{
    Foundation::LocalFree,
    Security::{
        Authorization::{ConvertStringSecurityDescriptorToSecurityDescriptorA, SDDL_REVISION_1},
        SECURITY_ATTRIBUTES,
    },
};

pub struct Listener {
    path: PathBuf,
    server: Transport,
}

fn instance(path: &Path, first: bool) -> io::Result<Transport> {
    let owner = roger_crypto::windows::owner_sid()?;
    let acl = format!("D:P(A;;GA;;;{owner})\0");
    let mut descriptor = null_mut();
    // SAFETY: the terminated SDDL contains only a system-formatted SID. The
    // converted descriptor lives through the synchronous CreateNamedPipe call.
    unsafe {
        if ConvertStringSecurityDescriptorToSecurityDescriptorA(
            acl.as_ptr(),
            SDDL_REVISION_1,
            &mut descriptor,
            null_mut(),
        ) == 0
        {
            return Err(io::Error::last_os_error());
        }
        let mut security = SECURITY_ATTRIBUTES {
            nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: descriptor,
            bInheritHandle: 0,
        };
        let pipe = ServerOptions::new()
            .first_pipe_instance(first)
            .reject_remote_clients(true)
            .create_with_security_attributes_raw(path, std::ptr::from_mut(&mut security).cast());
        LocalFree(descriptor);
        pipe
    }
}

pub fn bind(path: &Path) -> io::Result<Listener> {
    Ok(Listener {
        path: path.to_owned(),
        server: instance(path, true)?,
    })
}

pub async fn accept_loop(node: Arc<Node>, mut listener: Listener) {
    let broker = super::AcpBroker::new();
    loop {
        let connected = listener.server.connect().await;
        let next = match instance(&listener.path, false) {
            Ok(server) => server,
            Err(e) => {
                eprintln!("wilco: create named pipe: {e}");
                return;
            }
        };
        let stream = std::mem::replace(&mut listener.server, next);
        match connected {
            Ok(()) => {
                tokio::spawn(serve(node.clone(), stream, broker.clone()));
            }
            Err(e) => eprintln!("wilco: pipe connect: {e}"),
        }
    }
}
