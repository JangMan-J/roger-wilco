//! Unix domain socket and private binding directory.
use std::fs::{self, File};
use std::io;
use std::os::unix::fs::{DirBuilderExt, MetadataExt};
use std::path::Path;

pub(super) use tokio::net::{
    UnixListener as Listener, UnixStream as Stream,
    unix::{OwnedReadHalf as SocketReader, OwnedWriteHalf as SocketWriter},
};
pub(super) type Client = Stream;

fn uid() -> u32 {
    // SAFETY: geteuid takes no pointers and cannot fail.
    unsafe { libc::geteuid() }
}

pub(super) fn private_dir(dir: &Path) -> io::Result<File> {
    let meta = fs::symlink_metadata(dir)?;
    if !meta.is_dir() || meta.uid() != uid() || meta.mode() & 0o077 != 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "owner directory must be private",
        ));
    }
    File::open(dir)
}

pub(super) fn lock_dir(dir: &Path) -> io::Result<File> {
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)?;
    let directory = private_dir(dir)?;
    directory.try_lock()?;
    Ok(directory)
}

pub(super) fn bind(path: &Path) -> io::Result<Listener> {
    Listener::bind(path)
}

pub(super) async fn accept(listener: &mut Listener) -> io::Result<Stream> {
    listener.accept().await.map(|(s, _)| s)
}

pub(super) fn admit(stream: Stream) -> Option<(SocketReader, SocketWriter)> {
    (stream.peer_cred().ok()?.uid() == uid()).then(|| stream.into_split())
}

pub(super) async fn connect(path: &Path) -> io::Result<Client> {
    let stream = Client::connect(path).await?;
    if stream.peer_cred()?.uid() != uid() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "wrong owner UID",
        ));
    }
    Ok(stream)
}

pub(super) fn try_send(writer: &mut SocketWriter, bytes: &[u8]) -> bool {
    writer.try_write(bytes).ok() == Some(bytes.len())
}
