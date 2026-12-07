use crate::shared::{CommandSerialized, Get, Response, Result, Rm, Set};
use failure::err_msg;
use std::{
    io::{BufRead, BufReader, BufWriter, Write},
    net::TcpStream,
};

pub struct KvsClient {
    addr: String,
}

impl KvsClient {
    pub fn new(addr: String) -> KvsClient {
        KvsClient { addr }
    }

    pub fn rm(&self, key: String) -> Result<()> {
        match self.request(CommandSerialized::Rm(Rm { key })) {
            Ok(response) => match response {
                Response::RmResp(result) => result.map_err(err_msg),
                _ => Err(err_msg("Invalid Response")),
            },
            Err(e) => Err(e),
        }
    }

    pub fn set(&self, key: String, value: String) -> Result<()> {
        match self.request(CommandSerialized::Set(Set { key, value })) {
            Ok(response) => match response {
                Response::SetResp(result) => result.map_err(err_msg),
                _ => Err(err_msg("Invalid Response")),
            },
            Err(e) => Err(e),
        }
    }

    pub fn get(&self, key: String) -> Result<Option<String>> {
        match self.request(CommandSerialized::Get(Get { key })) {
            Ok(response) => match response {
                Response::GetResp(result) => result.map_err(err_msg),
                _ => Err(err_msg("Invalid Response")),
            },
            Err(e) => Err(e),
        }
    }

    fn request(&self, command: CommandSerialized) -> Result<Response> {
        let connection = TcpStream::connect(&self.addr)?;

        let mut writer = BufWriter::new(&connection);
        let mut reader = BufReader::new(&connection);

        serde_json::to_writer(&mut writer, &command)?;
        writer.write_all(b"\n")?;
        writer.flush()?;

        let mut line = String::new();
        if reader.read_line(&mut line)? == 0 {
            return Err(failure::format_err!(
                "connection closed before a response was received"
            ));
        }

        Ok(serde_json::from_str(&line)?)
    }
}
