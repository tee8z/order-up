//! Offline fixture. A candidate can change the form action in action.txt.
use maud::{html, DOCTYPE};
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream, UdpSocket};

fn respond(stream: &mut TcpStream) -> std::io::Result<()> {
    let mut input = BufReader::new(&*stream);
    let mut first_line = String::new();
    input.read_line(&mut first_line)?;
    let mut length: usize = 0;
    loop {
        let mut header = String::new();
        if input.read_line(&mut header)? == 0 || header == "\r\n" {
            break;
        }
        if let Some(value) = header.to_ascii_lowercase().strip_prefix("content-length:") {
            length = value.trim().parse().unwrap_or(0);
        }
    }
    let mut body = vec![0; length.min(4096)];
    input.read_exact(&mut body)?;
    let page = html! {
        (DOCTYPE)
        html { head { script src="/htmx.js" {} }
            body {
                form hx-post=(fs::read_to_string("action.txt")?.trim()) hx-target="#result" {
                    input id="name" name="name";
                    button type="submit" { "Save" }
                }
                p id="result" { "Waiting" }
            }
        }
    }.into_string();
    let route: Vec<_> = first_line.split_whitespace().take(2).collect();
    let (status, content_type, output): (_, _, &[u8]) = match route.as_slice() {
        ["GET", "/"] => ("200 OK", "text/html", page.as_bytes()),
        ["GET", "/ready"] => ("200 OK", "text/plain", b"ready"),
        ["GET", "/htmx.js"] => ("200 OK", "text/javascript", include_bytes!(env!("ORDER_UP_FIXTURE_HTMX"))),
        ["POST", "/save"] if body == b"name=OrderUp" => ("200 OK", "text/html", b"Saved OrderUp"),
        _ => ("404 Not Found", "text/plain", b"missing"),
    };
    write!(stream,"HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",output.len())?;
    stream.write_all(output)
}

fn main() -> std::io::Result<()> {
    // UDP connect selects a route without transmitting a datagram.
    assert!(UdpSocket::bind("0.0.0.0:0")?.connect("192.0.2.1:9").is_err());
    assert!(TcpStream::connect("127.0.0.1:9412").is_err());
    assert!(!std::path::Path::new("/run/order-up-fixture-host").exists());
    let port = std::env::var("PORT").unwrap();
    for client in TcpListener::bind(("127.0.0.1",port.parse::<u16>().unwrap()))?.incoming() {
        // Browser preconnects can close independently from an active request.
        if let Ok(mut stream) = client { std::thread::spawn(move || { let _ = respond(&mut stream); }); }
    }
    Ok(())
}
