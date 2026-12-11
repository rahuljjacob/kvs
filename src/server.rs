use crate::engines::KvsEngine;
use crate::shared::Response;
pub use crate::shared::{CommandSerialized, Get, Result, Rm, Set};
use slog::{Logger, error};
use std::sync::atomic::Ordering;
use std::sync::{Arc, atomic::AtomicBool};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

pub struct KvsServer<E: KvsEngine> {
    pub addr: String,
    pub engine: E,
    pub logger: Logger,
    pub shutdown: Arc<AtomicBool>,
}

pub struct ShutdownHandle {
    pub addr: String,
    pub shutdown: Arc<AtomicBool>,
}

impl<E: KvsEngine> KvsServer<E> {
    pub fn new(addr: String, engine: E, logger: Logger) -> Self {
        KvsServer {
            addr,
            engine,
            logger,
            shutdown: Arc::new(AtomicBool::new(false)),
        }
    }

    pub async fn request_loop(&self) -> Result<()> {
        let listener = TcpListener::bind(&self.addr).await?;

        loop {
            let stream = listener.accept().await;
            if self.shutdown.load(Ordering::Acquire) {
                break;
            }
            match stream {
                Ok((connection, _addr)) => {
                    let engine = self.engine.clone();
                    let logger = self.logger.clone();
                    tokio::spawn(async move {
                        if let Err(e) = handle_request(engine, connection).await {
                            error!(logger, "Request Failed to execute"; "err" => e.to_string())
                        }
                    });
                }
                Err(e) => error!(self.logger, "Connection Failed"; "err" => e.to_string()),
            }
        }

        Ok(())
    }

    pub fn shutdown_handle(&self) -> ShutdownHandle {
        ShutdownHandle {
            addr: self.addr.clone(),
            shutdown: self.shutdown.clone(),
        }
    }
}

impl ShutdownHandle {
    pub fn shutdown_server(self) -> Result<()> {
        self.shutdown.store(true, Ordering::Release);
        let _connection = std::net::TcpStream::connect(&self.addr)?;
        Ok(())
    }
}

async fn handle_request<E: KvsEngine>(engine: E, mut connection: TcpStream) -> Result<()> {
    let (read_half, mut write_half) = connection.split();
    let mut reader = BufReader::new(read_half);
    let mut line = String::new();
    if reader.read_line(&mut line).await? == 0 {
        return Err(failure::format_err!(
            "connection closed before a request was received"
        ));
    }
    let command: CommandSerialized = serde_json::from_str(&line)?;

    let response = match command {
        CommandSerialized::Get(Get { key }) => {
            Response::GetResp(engine.get(key).await.map_err(|e| e.to_string()))
        }
        CommandSerialized::Set(Set { key, value }) => {
            Response::SetResp(engine.set(key, value).await.map_err(|e| e.to_string()))
        }
        CommandSerialized::Rm(Rm { key }) => {
            Response::RmResp(engine.remove(key).await.map_err(|e| e.to_string()))
        }
    };

    let mut buf = serde_json::to_vec(&response)?;
    buf.push(b'\n');
    write_half.write_all(&buf).await?;
    write_half.flush().await?;
    Ok(())
}
