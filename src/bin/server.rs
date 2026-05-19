use futures_util::sink::SinkExt;
use futures_util::stream::StreamExt;
use std::error::Error;
use std::net::SocketAddr;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast::{Sender, channel};
use tokio_websockets::{Message, ServerBuilder, WebSocketStream};

async fn handle_connection(
    addr: SocketAddr,
    mut ws_stream: WebSocketStream<TcpStream>,
    bcast_tx: Sender<String>,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    // Subscribe to the global broadcast channel
    let mut bcast_rx = bcast_tx.subscribe();

    loop {
        tokio::select! {
            // Task 1: Receive message from this client and broadcast it to others
            incoming = ws_stream.next() => {
                match incoming {
                    Some(Ok(msg)) => {
                        if let Ok(text) = msg.as_text() {
                            // Format the message with the sender's identifier
                            let formatted_msg = format!("[{addr}]: {text}");
                            // Broadcast the text string to the global channel
                            bcast_tx.send(formatted_msg)?;
                        }
                    }
                    Some(Err(err)) => return Err(Box::new(err)),
                    None => break, // Connection closed by client
                }
            }

            // Task 2: Receive message from the global broadcast channel and send to client
            msg = bcast_rx.recv() => {
                match msg {
                    Ok(formatted_msg) => {
                        // Optional Task: Skip sending back to the user who wrote it
                        // Checks if the formatted string contains the current client's unique port signature
                        if !formatted_msg.starts_with(&format!("[{addr}]")) {
                            ws_stream.send(Message::text(formatted_msg)).await?;
                        }
                    }
                    Err(err) => return Err(Box::new(err)),
                }
            }
        }
    }

    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    let (bcast_tx, _) = channel(16);

    let listener = TcpListener::bind("127.0.0.1:2000").await?;
    println!("listening on port 2000");

    loop {
        let (socket, addr) = listener.accept().await?;
        println!("New connection from {addr:?}");
        let bcast_tx = bcast_tx.clone();
        tokio::spawn(async move {
            let (_req, ws_stream) = ServerBuilder::new().accept(socket).await.unwrap();

            if let Err(err) = handle_connection(addr, ws_stream, bcast_tx).await {
                eprintln!("Error handling connection from {addr}: {err}");
            }
        });
    }
}