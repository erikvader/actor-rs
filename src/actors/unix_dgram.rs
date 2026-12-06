use std::{
    os::{linux::net::SocketAddrExt, unix::net::SocketAddr},
    path::{Path, PathBuf},
};

use async_net::unix::UnixDatagram;
use rootcause::{Report, prelude::ResultExt};
use rootcause_tracing::SpanExt;

use crate::{
    actor::{Actor, HatchControl, Hatchable, LeaveControl, MultiReport, bg_job::Job},
    deferred_info_span,
    kill_switch::{Bomb, Tick},
};

// TODO: secret send should check whether the receiver is closed
pub struct UnixDgram {
    socket: UnixDatagram,
    bomb: Bomb,
}

impl Actor for UnixDgram {
    type Corpse = MultiReport<UnixDgramError>;
    type Aux = ();

    async fn leave(self, ctl: &mut LeaveControl<'_, Self>) {
        if let Ok(addr) = self.socket.local_addr()
            && let Some(path) = addr.as_pathname()
        {
            tracing::debug!("Removing the socket file at: {:?}", path);
            ctl.corpse_mut().capture(|| {
                // NOTE: probably not worth it to use the async wrapper for removing a file
                std::fs::remove_file(path)
                    .context(UnixDgramError::Unlink)
                    .attach_with(|| format!("The socket file at: {:?}", path))?;
                Ok(())
            });
        }
    }
}

#[derive(Debug, Clone, derive_more::Display, derive_more::Error)]
pub enum UnixDgramError {
    #[display("Failed to bind unix socket")]
    Bind,
    #[display("The pathname to bind the unix socket to is invalid")]
    InvalidPathname,
    #[display("Failed to receive data on unix socket")]
    Receive,
    #[display("Failed remove the unix socket file")]
    Unlink,
}

const DEFAULT_BUF_SIZE: usize = 1024;

pub struct UnixDgramEgg {
    addr: SocketAddr,
    buf_size: usize,
}

impl UnixDgramEgg {
    pub fn new(path: impl AsRef<Path>) -> Result<Self, Report<UnixDgramError>> {
        let path = path.as_ref();
        Ok(Self {
            addr: SocketAddr::from_pathname(path)
                .context(UnixDgramError::InvalidPathname)
                .attach_span()
                .attach_with(|| format!("Pathname is: {:?}", path))?,
            buf_size: DEFAULT_BUF_SIZE,
        })
    }

    pub fn new_abstract(path: impl AsRef<[u8]>) -> Result<Self, Report<UnixDgramError>> {
        let path = path.as_ref();
        Ok(Self {
            addr: SocketAddr::from_abstract_name(path)
                .context(UnixDgramError::InvalidPathname)
                .attach_span()
                .attach_with(|| format!("Abstract name is: {}", path.escape_ascii()))?,
            buf_size: DEFAULT_BUF_SIZE,
        })
    }

    pub fn with_buf_size(mut self, buf_size: usize) -> Self {
        self.buf_size = buf_size;
        self
    }
}

impl Hatchable for UnixDgramEgg {
    type Actor = UnixDgram;

    crate::default_span!("unix");

    async fn hatch(
        self,
        ctl: &mut HatchControl<'_, Self::Actor>,
    ) -> Result<Self::Actor, crate::actor_collect!(Self::Actor)> {
        tracing::debug!("Binding unix domain socket to: {:?}", self.addr);

        let socket: UnixDatagram = std::os::unix::net::UnixDatagram::bind_addr(&self.addr)
            .and_then(TryInto::try_into)
            .context(UnixDgramError::Bind)
            .attach_with(|| format!("Binding to: {:?}", self.addr))
            .attach_span()?;

        let bomb = Bomb::new();

        Job::new({
            // RANT: the try-blocks would've been nice here
            // https://github.com/rust-lang/rust/issues/154391
            async fn recv(
                socket: UnixDatagram,
                bomb: Bomb,
                buf_size: usize,
            ) -> Result<(), Report<UnixDgramError>> {
                // RANT: there is no stable api to detect whether the data was truncated, it is
                // possible though with the MSG_TRUNC flag.
                let mut buf = vec![0; buf_size];
                while let Tick::Tock((bytes_read, sending_addr)) = bomb
                    .attach_try_future(socket.recv_from(&mut buf))
                    .await
                    .context(UnixDgramError::Receive)
                    .attach_with(|| format!("Buffer size is {buf_size} bytes"))?
                {}
                Ok(())
            }
            recv(socket.clone(), bomb.clone(), self.buf_size)
        })
        .then(async |_, _, _| {})
        .instrument(deferred_info_span!("recv"))
        .start(ctl);

        Ok(UnixDgram { socket, bomb })
    }
}
