//! Host lifecycle notifications after independent role admission.
use std::{future::Future, io};
#[cfg(target_os = "linux")]
use std::{
    os::{
        linux::net::SocketAddrExt,
        unix::{
            ffi::OsStrExt,
            net::{SocketAddr, UnixDatagram},
        },
    },
    time::Duration,
};

/// The host invokes this only after validating the role, authority and listener or worker.
pub(super) struct Supervision {
    #[cfg(target_os = "linux")]
    channel: Option<Channel>,
}

impl Supervision {
    pub(super) fn ready() -> io::Result<Self> {
        #[cfg(target_os = "linux")]
        let channel = std::env::var_os("NOTIFY_SOCKET")
            .map(|address| {
                let watchdog = std::env::var("WATCHDOG_USEC").ok();
                let pid = std::env::var("WATCHDOG_PID").ok();
                Channel::connect(address.as_bytes(), watchdog.as_deref(), pid.as_deref())
            })
            .transpose()?;
        Ok(Self {
            #[cfg(target_os = "linux")]
            channel,
        })
    }

    /// Heartbeats share the serving loop's executor and stop before the drain starts.
    pub(super) async fn until_stop(
        self,
        stop: impl Future<Output = io::Result<()>>,
    ) -> io::Result<()> {
        #[cfg(target_os = "linux")]
        if let Some(channel) = self.channel {
            tokio::select! {
                result=stop=>return result,
                error=channel.heartbeat()=>return Err(error),
            }
        }
        stop.await
    }
}

#[cfg(target_os = "linux")]
struct Channel {
    socket: UnixDatagram,
    interval: Option<Duration>,
}

#[cfg(target_os = "linux")]
impl Channel {
    fn connect(address: &[u8], watchdog: Option<&str>, pid: Option<&str>) -> io::Result<Self> {
        let target = match address {
            [b'@', name @ ..] if !name.is_empty() => SocketAddr::from_abstract_name(name)?,
            [b'/', ..] => SocketAddr::from_pathname(std::ffi::OsStr::from_bytes(address))?,
            _ => return Err(io::ErrorKind::InvalidInput.into()),
        };
        let interval = Self::interval(watchdog, pid)?;
        let socket = UnixDatagram::unbound()?;
        socket.set_nonblocking(true)?;
        socket.connect_addr(&target)?;
        socket.send(b"READY=1")?;
        Ok(Self { socket, interval })
    }

    fn interval(watchdog: Option<&str>, pid: Option<&str>) -> io::Result<Option<Duration>> {
        let Some(micros) = watchdog else {
            return Ok(None);
        };
        if let Some(pid) = pid {
            let owner = pid
                .parse::<u32>()
                .map_err(|_| io::ErrorKind::InvalidInput)?;
            if owner != std::process::id() {
                return Ok(None);
            }
        }
        let timeout = micros
            .parse::<u64>()
            .map_err(|_| io::ErrorKind::InvalidInput)?;
        if timeout < 2 {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        Ok(Some(Duration::from_micros(timeout / 2)))
    }

    async fn heartbeat(&self) -> io::Error {
        let Some(period) = self.interval else {
            return std::future::pending().await;
        };
        loop {
            tokio::time::sleep(period).await;
            if let Err(error) = self.socket.send(b"WATCHDOG=1") {
                return error;
            }
        }
    }
}

#[cfg(target_os = "linux")]
impl Drop for Channel {
    fn drop(&mut self) {
        // Preserve the original stop reason even when the manager has disappeared.
        let _ = self.socket.send(b"STOPPING=1");
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn admission_watchdog_and_shutdown_reach_the_same_manager() -> io::Result<()> {
        let name = format!("aeq-host-{}", std::process::id());
        let manager = UnixDatagram::bind_addr(&SocketAddr::from_abstract_name(name.as_bytes())?)?;
        manager.set_nonblocking(true)?;
        let receiver = tokio::net::UnixDatagram::from_std(manager)?;
        let receive = async || -> io::Result<Vec<u8>> {
            let mut buffer = vec![0; 64];
            let n =
                tokio::time::timeout(Duration::from_secs(3), receiver.recv(&mut buffer)).await??;
            buffer.truncate(n);
            Ok(buffer)
        };
        let channel = Channel::connect(format!("@{name}").as_bytes(), Some("100000"), None)?;
        assert_eq!(receive().await?, b"READY=1");
        let service = Supervision {
            channel: Some(channel),
        };
        service
            .until_stop(async {
                assert_eq!(receive().await?, b"WATCHDOG=1");
                Ok(())
            })
            .await?;
        assert_eq!(receive().await?, b"STOPPING=1");
        Ok(())
    }

    #[tokio::test]
    async fn manager_loss_stops_admission() -> io::Result<()> {
        let name = format!("aeq-manager-loss-{}", std::process::id());
        let manager = UnixDatagram::bind_addr(&SocketAddr::from_abstract_name(name.as_bytes())?)?;
        let channel = Channel::connect(format!("@{name}").as_bytes(), Some("100000"), None)?;
        drop(manager);
        let service = Supervision {
            channel: Some(channel),
        };
        let result = tokio::time::timeout(
            Duration::from_secs(3),
            service.until_stop(std::future::pending()),
        )
        .await?;
        assert!(result.is_err());
        Ok(())
    }

    #[test]
    fn supervision_requires_manager_owned_polling_and_absolute_routes() -> io::Result<()> {
        assert!(Channel::connect(b"relative", None, None).is_err());
        assert!(Channel::interval(Some("0"), None).is_err());
        assert!(Channel::interval(Some("200"), Some("invalid")).is_err());
        assert_eq!(Channel::interval(Some("200"), Some("0"))?, None);
        assert_eq!(
            Channel::interval(Some("200"), Some(&std::process::id().to_string()))?,
            Some(Duration::from_micros(100))
        );
        Ok(())
    }
}
