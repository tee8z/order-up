#![cfg(unix)]

use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Command};
use std::thread;
use std::time::{Duration, Instant};

const POLL_INTERVAL: Duration = Duration::from_millis(10);
const STARTUP_TIMEOUT: Duration = Duration::from_secs(10);
const EXIT_TIMEOUT: Duration = Duration::from_secs(6);

struct BoardProcess(Child);

impl BoardProcess {
    fn start(addr: SocketAddr, data: &Path) -> Self {
        Self(
            Command::new(env!("CARGO_BIN_EXE_order-up-board"))
                .arg("--listen")
                .arg(addr.to_string())
                .arg("--home")
                .arg(data)
                .arg("--policy")
                .arg(data.join("policy.toml"))
                .arg("--cgroup-root")
                .arg(data.join("app.slice"))
                .arg("--paseo-cgroup")
                .arg(data.join("paseo.service"))
                .spawn()
                .expect("start test board"),
        )
    }

    fn connect(&mut self, addr: SocketAddr) -> TcpStream {
        let deadline = Instant::now() + STARTUP_TIMEOUT;
        loop {
            assert_eq!(self.0.try_wait().unwrap(), None, "test board exited");
            match TcpStream::connect_timeout(&addr, POLL_INTERVAL) {
                Ok(stream) => {
                    stream.set_read_timeout(Some(STARTUP_TIMEOUT)).unwrap();
                    stream.set_write_timeout(Some(STARTUP_TIMEOUT)).unwrap();
                    return stream;
                }
                Err(error) if Instant::now() < deadline => {
                    assert!(
                        matches!(
                            error.kind(),
                            io::ErrorKind::ConnectionRefused | io::ErrorKind::TimedOut
                        ),
                        "connect to test board: {error}"
                    );
                    thread::sleep(POLL_INTERVAL);
                }
                Err(error) => panic!("test board did not start: {error}"),
            }
        }
    }

    fn terminate(&mut self) {
        assert_eq!(self.0.try_wait().unwrap(), None, "test board exited early");
        // This child remains ours until reaped, even if it exits before kill.
        let pid = libc::pid_t::try_from(self.0.id()).unwrap();
        assert_eq!(unsafe { libc::kill(pid, libc::SIGTERM) }, 0);
        let start = Instant::now();
        loop {
            if let Some(status) = self.0.try_wait().unwrap() {
                assert!(status.success(), "test board exited with {status}");
                eprintln!("test board exited after {:?} from SIGTERM", start.elapsed());
                return;
            }
            assert!(
                start.elapsed() < EXIT_TIMEOUT,
                "test board still running {EXIT_TIMEOUT:?} after SIGTERM"
            );
            thread::sleep(POLL_INTERVAL);
        }
    }
}

impl Drop for BoardProcess {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn request(mut stream: TcpStream, path: &str) -> BufReader<TcpStream> {
    write!(stream, "GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").unwrap();
    BufReader::new(stream)
}

fn response_headers(stream: &mut BufReader<TcpStream>, status: &str) -> String {
    let mut headers = String::new();
    while !headers.ends_with("\r\n\r\n") {
        assert_ne!(stream.read_line(&mut headers).unwrap(), 0, "{headers}");
    }
    assert!(headers.starts_with(status), "{headers}");
    headers.to_ascii_lowercase()
}

fn streaming(stream: TcpStream, path: &str, event: &str) -> BufReader<TcpStream> {
    let mut response = request(stream, path);
    let headers = response_headers(&mut response, "HTTP/1.1 200");
    assert!(headers.contains("content-type: text/event-stream"));
    let event_line = format!("event: {event}\n");
    let mut frame = String::new();
    while !frame.contains(&event_line) || !frame.contains("\n\n") {
        assert_ne!(response.read_line(&mut frame).unwrap(), 0, "{frame}");
    }
    assert!(frame.contains("data: "));
    response
}

fn assert_closed(mut stream: impl Read) {
    match stream.read(&mut [0]) {
        Ok(0) => {}
        Err(error) if error.kind() == io::ErrorKind::ConnectionReset => {}
        result => panic!("expected socket closure, got {result:?}"),
    }
}

#[test]
fn sigterm_closes_streams_and_idle_connections_and_allows_restart() {
    let data = tempfile::tempdir().unwrap();
    let reservation = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = reservation.local_addr().unwrap();
    drop(reservation);

    let mut board = BoardProcess::start(addr, data.path());
    let fragment = streaming(board.connect(addr), "/events", "fragment");
    let api = streaming(board.connect(addr), "/api/events", "board");
    let raw = board.connect(addr);
    let mut partial = board.connect(addr);
    partial
        .write_all(b"GET / HTTP/1.1\r\nHost: 127.0.0.1\r\n")
        .unwrap();
    let mut keep_alive = request(board.connect(addr), "/favicon.ico");
    let headers = response_headers(&mut keep_alive, "HTTP/1.1 204");
    assert!(!headers.contains("connection: close"));

    board.terminate();

    for mut stream in [fragment, api] {
        let mut tail = Vec::new();
        stream.read_to_end(&mut tail).unwrap();
        assert!(tail.ends_with(b"0\r\n\r\n"), "incomplete chunked SSE body");
    }
    assert_closed(raw);
    assert_closed(partial);
    assert_closed(keep_alive);

    let mut restarted = BoardProcess::start(addr, data.path());
    let mut response = request(restarted.connect(addr), "/favicon.ico");
    response_headers(&mut response, "HTTP/1.1 204");
    restarted.terminate();
}
