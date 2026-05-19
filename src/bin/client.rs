use futures_util::SinkExt;
use futures_util::stream::StreamExt;
use std::net::ToSocketAddrs; // subtle dependency trait adjustment helper
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio_websockets::{ClientBuilder, Message, Uri};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (mut ws_stream, _) =
        ClientBuilder::from_uri(Uri::from_static("ws://127.0.0.1:2000"))
            .connect()
            .await?;

    let stdin = tokio::io::stdin();
    let mut stdin = BufReader::new(stdin).lines();

    loop {
        tokio::select! {
            line = stdin.next_line() => {
                match line {
                    Ok(Some(text)) => {
                        let trimmed = text.trim();
                        if !trimmed.is_empty() {
                            ws_stream.send(Message::text(trimmed.to_string())).await?;
                        }
                    }
                    Ok(None) => break,
                    Err(err) => eprintln!("Error reading stdin: {err}"),
                }
            }
            incoming = ws_stream.next() => {
                match incoming {
                    Some(Ok(msg)) => {
                        if let Ok(text) = msg.to_text() {
                            println!("{text}");
                        }
                    }
                    Some(Err(err)) => return Err(Box::new(err)),
                    None => {
                        println!("Disconnected from server.");
                        break;
                    }
                }
            }
        }
    }
    Ok(())
}