use crate::shared::{CommandSerialized, Get, Response, Result, Rm, Set};
use failure::err_msg;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

pub struct KvsClient {
    addr: String,
}

impl KvsClient {
    pub fn new(addr: String) -> KvsClient {
        KvsClient { addr }
    }

    pub async fn rm(&self, key: String) -> Result<()> {
        match self.request(CommandSerialized::Rm(Rm { key })).await {
            Ok(response) => match response {
                Response::RmResp(result) => result.map_err(err_msg),
                _ => Err(err_msg("Invalid Response")),
            },
            Err(e) => Err(e),
        }
    }

    pub async fn set(&self, key: String, value: String) -> Result<()> {
        match self
            .request(CommandSerialized::Set(Set { key, value }))
            .await
        {
            Ok(response) => match response {
                Response::SetResp(result) => result.map_err(err_msg),
                _ => Err(err_msg("Invalid Response")),
            },
            Err(e) => Err(e),
        }
    }

    pub async fn get(&self, key: String) -> Result<Option<String>> {
        match self.request(CommandSerialized::Get(Get { key })).await {
            Ok(response) => match response {
                Response::GetResp(result) => result.map_err(err_msg),
                _ => Err(err_msg("Invalid Response")),
            },
            Err(e) => Err(e),
        }
    }

    async fn request(&self, command: CommandSerialized) -> Result<Response> {
        let mut connection = TcpStream::connect(&self.addr).await?;

        let (read_half, mut write_half) = connection.split();

        let mut buf = serde_json::to_vec(&command)?;
        buf.push(b'\n');
        write_half.write_all(&buf).await?;

        let mut reader = BufReader::new(read_half);

        let mut line = String::new();
        if reader.read_line(&mut line).await? == 0 {
            return Err(failure::format_err!(
                "connection closed before a response was received"
            ));
        }

        // wait for the server to close first, so TIME_WAIT lands on the server, not our ephemeral port
        reader.read_to_end(&mut Vec::new()).await?;
        Ok(serde_json::from_str(&line)?)
    }
}
