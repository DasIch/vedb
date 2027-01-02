use super::*;
struct Startup<'a> {
    database: &'a str,
    user: &'a str,
    application: &'a str,
    replication: bool,
}

fn startup_parameters(parameters: &[u8]) -> io::Result<Startup<'_>> {
    let invalid = || io::Error::new(ErrorKind::InvalidData, "invalid startup parameters");
    let mut fields = parameters.split_inclusive(|&byte| byte == 0);
    let mut user = None;
    let mut database = None;
    let mut replication = false;
    let mut application = "";
    loop {
        let key = fields.next().ok_or_else(invalid)?;
        if key == b"\0" {
            if fields.next().is_some() {
                return Err(invalid());
            }
            break;
        }
        let value = fields.next().ok_or_else(invalid)?;
        let value = value.strip_suffix(&[0]).ok_or_else(invalid)?;
        match key {
            b"user\0" if user.is_some() => return Err(invalid()),
            b"user\0" => user = Some(value),
            b"replication\0" => match value {
                b"database" => replication = true,
                b"0" | b"false" | b"off" => (),
                _ => return Err(invalid()),
            },
            b"database\0" => database = Some(value),
            b"application_name\0" => {
                application = std::str::from_utf8(value).map_err(|_| invalid())?;
            }
            _ => {}
        }
    }
    let name = database
        .filter(|name| !name.is_empty())
        .or(user)
        .unwrap_or_default();
    Ok(Startup {
        database: std::str::from_utf8(name).map_err(|_| invalid())?,
        user: std::str::from_utf8(user.unwrap_or_default()).map_err(|_| invalid())?,
        application,
        replication,
    })
}

pub(super) async fn reject(conn: &mut Connection, fields: &[u8]) -> io::Result<()> {
    send(conn, b'E', fields).await?;
    conn.flush().await
}

pub(super) async fn negotiate(
    socket: TcpStream,
    auth: Option<&auth::Auth>,
) -> io::Result<Option<(Connection, String, locks::Client, Option<auth::Identity>)>> {
    let peer = socket.peer_addr()?;
    let mut conn: Connection = BufWriter::new(Box::new(socket));
    let mut secure = false;
    let mut client_cert = None;
    for _ in 0..3 {
        let body = payload(&mut conn, 10000).await?;
        let mut bytes = body.as_slice();
        match bytes.read_u32().await? {
            80877102 if bytes.len() == 8 => {
                if secure || auth.is_none() {
                    cancel::request(bytes.try_into().unwrap());
                }
                // EOF acknowledges cancellation. TLS needs close_notify for
                // libpq to distinguish that acknowledgement from truncation.
                conn.shutdown().await?;
                return Ok(None);
            }
            80877103 if bytes.is_empty() && !secure && auth.is_some() => {
                conn.write_all(b"S").await?;
                conn.flush().await?;
                let tls = auth.unwrap().tls.accept(conn.into_inner()).await?;
                client_cert = tls
                    .get_ref()
                    .1
                    .peer_certificates()
                    .and_then(|chain| chain.first())
                    .cloned();
                conn = BufWriter::new(Box::new(tls));
                secure = true;
            }
            80877103 | 80877104 if bytes.is_empty() && !secure => {
                conn.write_all(b"N").await?;
                conn.flush().await?;
            }
            version if version >> 16 == 3 && bytes.ends_with(&[0]) => {
                if auth.is_some() && !secure {
                    reject(&mut conn, b"SFATAL\0C28000\0MTLS required\0\0").await?;
                    return Ok(None);
                }
                if version != 3 << 16 {
                    send(&mut conn, b'v', &[0, 3, 0, 0, 0, 0, 0, 0]).await?;
                }
                let startup = startup_parameters(bytes)?;
                if startup.replication && (auth.is_none() || startup.database != "postgres") {
                    reject(
                        &mut conn,
                        b"SFATAL\0C28000\0Mreplication unavailable on SQL listeners\0\0",
                    )
                    .await?;
                    return Ok(None);
                }
                let role = if let Some(auth) = auth {
                    let mut role = match auth
                        .authenticate(&mut conn, startup.user, client_cert.as_ref())
                        .await
                    {
                        Ok(role) => role,
                        Err(failure) => {
                            reject(&mut conn, login_error(failure)).await?;
                            return Ok(None);
                        }
                    };
                    if startup.replication && role.publication.is_none() {
                        reject(
                            &mut conn,
                            b"SFATAL\0C42501\0Mreplication identity required\0\0",
                        )
                        .await?;
                        return Ok(None);
                    }
                    role.streaming = startup.replication;
                    Some(role)
                } else {
                    None
                };
                return Ok(Some((
                    conn,
                    startup.database.into(),
                    locks::Client {
                        user: startup.user[..startup.user.floor_char_boundary(63)].into(),
                        application: startup.application
                            [..startup.application.floor_char_boundary(63)]
                            .into(),
                        peer,
                    },
                    role,
                )));
            }
            _ => break,
        }
    }
    Err(io::Error::new(
        ErrorKind::InvalidData,
        "invalid startup packet",
    ))
}

pub(super) async fn startup(conn: &mut Connection) -> io::Result<()> {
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

#[test]
fn pgoutput_startup_allows_only_database_replication() {
    for mode in ["0", "off", "false", "database", "true", "1", "physical", ""] {
        let packet = format!("user\0cdc\0database\0postgres\0replication\0{mode}\0\0");
        let result = startup_parameters(packet.as_bytes());
        match mode {
            "database" => assert!(result.unwrap().replication),
            "0" | "off" | "false" => assert!(!result.unwrap().replication),
            _ => assert!(result.is_err(), "{mode}"),
        }
    }
}

#[test]
fn application_name_is_optional_utf8() {
    assert_eq!(
        startup_parameters(b"user\0app\0\0").unwrap().application,
        ""
    );
    assert_eq!(
        startup_parameters(b"application_name\0probe\0\0")
            .unwrap()
            .application,
        "probe"
    );
    assert!(startup_parameters(b"application_name\0\xff\0\0").is_err());
}

fn login_error(failure: auth::LoginFailure) -> &'static [u8] {
    match failure {
        auth::LoginFailure::ChannelBinding => {
            b"SFATAL\0C28000\0MSCRAM channel binding check failed\0\0"
        }
        auth::LoginFailure::Certificate => {
            b"SFATAL\0C28000\0Mcertificate authentication failed\0\0"
        }
        auth::LoginFailure::Credentials => b"SFATAL\0C28P01\0Mauthentication failed\0\0",
    }
}

#[cfg(test)]
mod login_tests {
    use super::*;
    use pgwire::error::PgWireError;

    #[test]
    fn login_errors_distinguish_binding_and_certificate_failures() {
        let scram =
            |detail: &str| login_error(PgWireError::InvalidScramMessage(detail.into()).into());
        assert_eq!(
            scram("Channel binding mismatch"),
            b"SFATAL\0C28000\0MSCRAM channel binding check failed\0\0"
        );
        assert_eq!(
            login_error(auth::LoginFailure::Certificate),
            b"SFATAL\0C28000\0Mcertificate authentication failed\0\0"
        );
        let generic = b"SFATAL\0C28P01\0Mauthentication failed\0\0";
        assert_eq!(scram("Nonce mismatch"), generic);
        assert_eq!(login_error(io::Error::other("private").into()), generic);
    }
}
