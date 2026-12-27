use std::sync::{Arc, Mutex};
use vedb::{Database, Session};
type Shared = Arc<Mutex<Database>>;

use std::io::{self, ErrorKind};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufWriter};
use tokio::net::{TcpListener, TcpStream};

#[tokio::main]
async fn main() -> io::Result<()> {
    let port: u16 = std::env::var("VEDB_PORT")
        .unwrap_or_else(|_| "55432".into())
        .parse()
        .map_err(|_| io::Error::new(ErrorKind::InvalidInput, "invalid VEDB_PORT"))?;
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, port)).await?;
    let path = std::env::var_os("VEDB_DATA_DIR").unwrap_or_else(|| "vedb-data".into());
    let db = Arc::new(Mutex::new(Database::open(std::path::Path::new(&path))?));
    println!("Listening on {}", listener.local_addr()?);
    loop {
        let (socket, _) = listener.accept().await?;
        let db = db.clone();
        tokio::spawn(async move {
            if let Err(error) = session(socket, db).await
                && !matches!(
                    error.kind(),
                    ErrorKind::UnexpectedEof | ErrorKind::ConnectionReset
                )
            {
                eprintln!("Session ended with {error}");
            }
        });
    }
}

type Connection = BufWriter<TcpStream>;

async fn payload(conn: &mut Connection, max: u32) -> io::Result<Vec<u8>> {
    let length = conn.read_u32().await?;
    if !(4..=max).contains(&length) {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "invalid message length",
        ));
    }
    let mut body = vec![0; length as usize - 4];
    conn.read_exact(&mut body).await?;
    Ok(body)
}

async fn send(conn: &mut Connection, tag: u8, body: &[u8]) -> io::Result<()> {
    conn.write_u8(tag).await?;
    conn.write_u32(4 + body.len() as u32).await?;
    conn.write_all(body).await
}

async fn startup(conn: &mut Connection) -> io::Result<()> {
    loop {
        let body = payload(conn, 10000).await?;
        let mut bytes = body.as_slice();
        match bytes.read_u32().await? {
            80877103 | 80877104 if bytes.is_empty() => {
                // Decline SSLRequest and GSSENCRequest.
                conn.write_all(b"N").await?;
                conn.flush().await?;
            }
            version if version >> 16 == 3 && bytes.ends_with(&[0]) => {
                if version != 3 << 16 {
                    // Negotiate protocol 3.0, zero unrecognized options.
                    send(conn, b'v', &[0, 3, 0, 0, 0, 0, 0, 0]).await?;
                }
                break;
            }
            _ => {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "invalid startup packet",
                ));
            }
        }
    }
    send(conn, b'R', &0u32.to_be_bytes()).await?;
    for parameter in [
        "server_version\x0018.0\0",
        "server_encoding\0UTF8\0",
        "client_encoding\0UTF8\0",
        "standard_conforming_strings\0on\0",
    ] {
        send(conn, b'S', parameter.as_bytes()).await?;
    }
    Ok(())
}

async fn query(
    conn: &mut Connection,
    sql: &str,
    db: Shared,
    state: &mut Session,
) -> io::Result<()> {
    let sql = sql.to_owned();
    let mut session = std::mem::take(state);
    let (session, result) = tokio::task::spawn_blocking(move || {
        let result = db.lock().unwrap().execute_in(&mut session, &sql);
        (session, result)
    })
    .await?;
    *state = session;
    let result = match result {
        Ok(rows) => rows,
        Err(error) => {
            let fields = format!(
                "SERROR\0VERROR\0C{}\0M{}\0P{}\0\0",
                error.code, error.message, error.position
            );
            return send(conn, b'E', fields.as_bytes()).await;
        }
    };
    if let Some(column) = result.column {
        let mut description = Vec::new();
        description.write_u16(1).await?;
        description.extend_from_slice(column.as_bytes());
        description.push(0);
        description.write_u32(0).await?; // no table
        description.write_u16(0).await?; // no attribute
        description.write_u32(23).await?; // int4
        description.write_u16(4).await?;
        description.write_i32(-1).await?; // no type modifier
        description.write_u16(0).await?; // text format
        send(conn, b'T', &description).await?;
    }
    for value in result.rows {
        let text = value.to_string();
        let mut row = Vec::new();
        row.write_u16(1).await?;
        row.write_u32(text.len() as u32).await?;
        row.extend_from_slice(text.as_bytes());
        send(conn, b'D', &row).await?;
    }
    if result.tag.is_empty() {
        send(conn, b'I', &[]).await
    } else {
        send(conn, b'C', format!("{}\0", result.tag).as_bytes()).await
    }
}

async fn session(socket: TcpStream, db: Shared) -> io::Result<()> {
    let mut state = Session::default();
    let result = serve(socket, &db, &mut state).await;
    if state.status() != b'I' {
        tokio::task::spawn_blocking(move || {
            let _ = db.lock().unwrap().execute_in(&mut state, "ROLLBACK");
        })
        .await?;
    }
    result
}

async fn serve(socket: TcpStream, db: &Shared, state: &mut Session) -> io::Result<()> {
    let mut conn = BufWriter::new(socket);
    startup(&mut conn).await?;
    loop {
        send(&mut conn, b'Z', &[state.status()]).await?;
        conn.flush().await?;
        let tag = conn.read_u8().await?;
        let body = payload(&mut conn, 1024 * 1024).await?;
        match tag {
            b'X' => return Ok(()),
            b'Q' => {
                let sql = std::ffi::CStr::from_bytes_with_nul(&body)
                    .ok()
                    .and_then(|s| s.to_str().ok())
                    .ok_or_else(|| {
                        io::Error::new(ErrorKind::InvalidData, "invalid query string")
                    })?;
                query(&mut conn, sql, db.clone(), state).await?;
            }
            _ => {
                send(
                    &mut conn,
                    b'E',
                    b"SFATAL\0C08P01\0Mexpected simple query\0\0",
                )
                .await?;
                return conn.flush().await;
            }
        }
    }
}
