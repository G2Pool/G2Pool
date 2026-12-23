use crate::{Error, Result};
use std::{future::Future, io};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::watch,
    task::JoinSet,
};

pub(crate) async fn serve<F: Future<Output = ()> + Send + 'static>(
    listener: std::net::TcpListener,
    mut stop: watch::Receiver<bool>,
    max_connections: usize,
    panic_message: &'static str,
    handle: impl Fn(TcpStream) -> F,
) -> Result<()> {
    let listener = TcpListener::from_std(listener)?;
    let mut workers = JoinSet::new();
    let mut result = async {
        while !*stop.borrow() {
            tokio::select! {
                biased;
                changed = stop.changed() => {
                    if changed.is_err() || *stop.borrow_and_update() {
                        break;
                    }
                },
                Some(worker) = workers.join_next(), if !workers.is_empty() => {
                    worker.map_err(|_| Error::Invalid(panic_message))?;
                },
                accepted = listener.accept() => match accepted {
                    Ok((stream, _)) => {
                        if workers.len() < max_connections {
                            workers.spawn(handle(stream));
                        }
                    },
                    Err(error) if matches!(error.kind(), io::ErrorKind::Interrupted | io::ErrorKind::ConnectionAborted | io::ErrorKind::ConnectionReset) => {},
                    Err(error) => {
                        log::warn!("listener accept failed: {error}");
                        tokio::select! {
                            changed = stop.changed() => {
                                if changed.is_err() || *stop.borrow_and_update() {
                                    break;
                                }
                            }
                            _ = tokio::time::sleep(std::time::Duration::from_millis(50)) => {}
                        }
                    },
                },
            }
        }
        Ok(())
    }
    .await;
    drop(listener);
    workers.abort_all();
    while let Some(worker) = workers.join_next().await {
        if worker.is_err_and(|error| error.is_panic()) && result.is_ok() {
            result = Err(Error::Invalid(panic_message));
        }
    }
    result
}
