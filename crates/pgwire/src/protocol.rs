//! Postgres frontend/backend protocol 3.0 framing, from
//! https://www.postgresql.org/docs/current/protocol-message-formats.html.

use std::collections::BTreeMap;

use bytes::{Buf, BufMut, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// The largest message a client may send. Statements and bind values beyond it are refused.
const MAX_MESSAGE: usize = 16 << 20;

pub(crate) const SSL_REQUEST: i32 = 80_877_103;
pub(crate) const GSSENC_REQUEST: i32 = 80_877_104;
pub(crate) const CANCEL_REQUEST: i32 = 80_877_102;

#[derive(Debug)]
pub(crate) enum Startup {
    Ssl,
    GssEnc,
    Cancel,
    /// Protocol 3.x with its minor version and parameters.
    Start(u16, BTreeMap<String, String>),
    Unsupported,
}

pub(crate) async fn read_startup<S: AsyncRead + Unpin>(stream: &mut S) -> std::io::Result<Startup> {
    let len = stream.read_i32().await?;
    let len = usize::try_from(len)
        .ok()
        .filter(|l| (8..=10_000).contains(l))
        .ok_or_else(|| invalid("startup packet length"))?;
    let mut body = vec![0; len - 4];
    stream.read_exact(&mut body).await?;
    let mut body = &body[..];
    let code = body.get_i32();
    Ok(match code {
        SSL_REQUEST => Startup::Ssl,
        GSSENC_REQUEST => Startup::GssEnc,
        CANCEL_REQUEST => Startup::Cancel,
        c if c >> 16 == 3 => {
            let mut params = BTreeMap::new();
            loop {
                let key = cstr(&mut body)?;
                if key.is_empty() {
                    break;
                }
                let value = cstr(&mut body)?;
                params.insert(key, value);
            }
            Startup::Start(u16::try_from(c & 0xffff).unwrap_or(u16::MAX), params)
        }
        _ => Startup::Unsupported,
    })
}

#[derive(Debug)]
pub(crate) enum Frontend {
    Query(String),
    Parse {
        name: String,
        sql: String,
        types: Vec<u32>,
    },
    Bind {
        portal: String,
        statement: String,
        formats: Vec<i16>,
        values: Vec<Option<Vec<u8>>>,
        results: Vec<i16>,
    },
    Describe {
        portal: bool,
        name: String,
    },
    Execute {
        portal: String,
        max_rows: i32,
    },
    Close {
        portal: bool,
        name: String,
    },
    Sync,
    Flush,
    Terminate,
    Password(String),
    Other,
}

/// Reads one message, or `None` at end of stream.
pub(crate) async fn read<S: AsyncRead + Unpin>(
    stream: &mut S,
) -> std::io::Result<Option<Frontend>> {
    let tag = match stream.read_u8().await {
        Ok(tag) => tag,
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e),
    };
    let len = stream.read_i32().await?;
    let len = usize::try_from(len)
        .ok()
        .filter(|l| (4..=MAX_MESSAGE).contains(l))
        .ok_or_else(|| invalid("message length"))?;
    let mut body = vec![0; len - 4];
    stream.read_exact(&mut body).await?;
    let mut b = &body[..];
    let message = match tag {
        b'Q' => Frontend::Query(cstr(&mut b)?),
        b'P' => {
            let name = cstr(&mut b)?;
            let sql = cstr(&mut b)?;
            let n = i16_count(&mut b)?;
            let types = (0..n).map(|_| u32_of(&mut b)).collect::<Result<_, _>>()?;
            Frontend::Parse { name, sql, types }
        }
        b'B' => {
            let portal = cstr(&mut b)?;
            let statement = cstr(&mut b)?;
            let n = i16_count(&mut b)?;
            let formats = (0..n).map(|_| i16_of(&mut b)).collect::<Result<_, _>>()?;
            let n = i16_count(&mut b)?;
            let mut values = Vec::with_capacity(n);
            for _ in 0..n {
                let len = i32_of(&mut b)?;
                if len < 0 {
                    values.push(None);
                } else {
                    let len = usize::try_from(len).map_err(|_| invalid("value length"))?;
                    if b.remaining() < len {
                        return Err(invalid("value length"));
                    }
                    values.push(Some(b.copy_to_bytes(len).to_vec()));
                }
            }
            let n = i16_count(&mut b)?;
            let results = (0..n).map(|_| i16_of(&mut b)).collect::<Result<_, _>>()?;
            Frontend::Bind {
                portal,
                statement,
                formats,
                values,
                results,
            }
        }
        b'D' | b'C' => {
            let kind = u8_of(&mut b)?;
            let portal = match kind {
                b'P' => true,
                b'S' => false,
                _ => return Err(invalid("describe or close target")),
            };
            let name = cstr(&mut b)?;
            if tag == b'D' {
                Frontend::Describe { portal, name }
            } else {
                Frontend::Close { portal, name }
            }
        }
        b'E' => {
            let portal = cstr(&mut b)?;
            let max_rows = i32_of(&mut b)?;
            Frontend::Execute { portal, max_rows }
        }
        b'S' => Frontend::Sync,
        b'H' => Frontend::Flush,
        b'X' => Frontend::Terminate,
        b'p' => Frontend::Password(cstr(&mut b)?),
        _ => Frontend::Other,
    };
    Ok(Some(message))
}

fn invalid(what: &str) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, format!("invalid {what}"))
}

fn cstr(b: &mut &[u8]) -> std::io::Result<String> {
    let end = b
        .iter()
        .position(|c| *c == 0)
        .ok_or_else(|| invalid("string"))?;
    let s = std::str::from_utf8(&b[..end])
        .map_err(|_| invalid("UTF-8 string"))?
        .to_owned();
    b.advance(end + 1);
    Ok(s)
}

fn u8_of(b: &mut &[u8]) -> std::io::Result<u8> {
    if b.remaining() < 1 {
        return Err(invalid("message"));
    }
    Ok(b.get_u8())
}

fn i16_of(b: &mut &[u8]) -> std::io::Result<i16> {
    if b.remaining() < 2 {
        return Err(invalid("message"));
    }
    Ok(b.get_i16())
}

fn i16_count(b: &mut &[u8]) -> std::io::Result<usize> {
    usize::try_from(i16_of(b)?).map_err(|_| invalid("count"))
}

fn i32_of(b: &mut &[u8]) -> std::io::Result<i32> {
    if b.remaining() < 4 {
        return Err(invalid("message"));
    }
    Ok(b.get_i32())
}

fn u32_of(b: &mut &[u8]) -> std::io::Result<u32> {
    if b.remaining() < 4 {
        return Err(invalid("message"));
    }
    Ok(b.get_u32())
}

/// A column of a row description.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Field {
    pub name: String,
    pub oid: u32,
    pub size: i16,
}

/// Backend messages, buffered until [`Out::flush`].
#[derive(Default)]
pub(crate) struct Out {
    buf: BytesMut,
}

impl Out {
    fn message(&mut self, tag: u8, body: impl FnOnce(&mut BytesMut)) {
        self.buf.put_u8(tag);
        let at = self.buf.len();
        self.buf.put_i32(0);
        body(&mut self.buf);
        let len = i32::try_from(self.buf.len() - at).expect("messages are under 2 GiB");
        self.buf[at..at + 4].copy_from_slice(&len.to_be_bytes());
    }

    pub fn len(&self) -> usize {
        self.buf.len()
    }

    pub async fn flush<S: AsyncWrite + Unpin>(&mut self, stream: &mut S) -> std::io::Result<()> {
        stream.write_all(&self.buf).await?;
        self.buf.clear();
        stream.flush().await
    }

    pub fn authentication(&mut self, code: i32) {
        self.message(b'R', |b| b.put_i32(code));
    }

    pub fn parameter_status(&mut self, name: &str, value: &str) {
        self.message(b'S', |b| {
            put_cstr(b, name);
            put_cstr(b, value);
        });
    }

    pub fn negotiate_protocol(&mut self, minor: i32, unrecognized: &[&str]) {
        self.message(b'v', |b| {
            b.put_i32(minor);
            b.put_i32(i32::try_from(unrecognized.len()).unwrap_or(i32::MAX));
            for option in unrecognized {
                put_cstr(b, option);
            }
        });
    }

    pub fn backend_key(&mut self, process: i32, secret: i32) {
        self.message(b'K', |b| {
            b.put_i32(process);
            b.put_i32(secret);
        });
    }

    pub fn ready(&mut self, status: u8) {
        self.message(b'Z', |b| b.put_u8(status));
    }

    pub fn row_description(&mut self, fields: &[Field], formats: &[i16]) {
        self.message(b'T', |b| {
            b.put_i16(i16::try_from(fields.len()).unwrap_or(i16::MAX));
            for (i, f) in fields.iter().enumerate() {
                put_cstr(b, &f.name);
                b.put_i32(0);
                b.put_i16(0);
                b.put_u32(f.oid);
                b.put_i16(f.size);
                b.put_i32(-1);
                b.put_i16(format_of(formats, i));
            }
        });
    }

    pub fn data_row(&mut self, values: &[Option<Vec<u8>>]) {
        self.message(b'D', |b| {
            b.put_i16(i16::try_from(values.len()).unwrap_or(i16::MAX));
            for v in values {
                match v {
                    None => b.put_i32(-1),
                    Some(v) => {
                        b.put_i32(i32::try_from(v.len()).unwrap_or(i32::MAX));
                        b.put_slice(v);
                    }
                }
            }
        });
    }

    pub fn command_complete(&mut self, tag: &str) {
        self.message(b'C', |b| put_cstr(b, tag));
    }

    pub fn error(&mut self, severity: &str, code: &str, message: &str) {
        self.message(b'E', |b| {
            for (field, value) in [
                (b'S', severity),
                (b'V', severity),
                (b'C', code),
                (b'M', message),
            ] {
                b.put_u8(field);
                put_cstr(b, value);
            }
            b.put_u8(0);
        });
    }

    pub fn empty_query(&mut self) {
        self.message(b'I', |_| {});
    }

    pub fn parse_complete(&mut self) {
        self.message(b'1', |_| {});
    }

    pub fn bind_complete(&mut self) {
        self.message(b'2', |_| {});
    }

    pub fn close_complete(&mut self) {
        self.message(b'3', |_| {});
    }

    pub fn no_data(&mut self) {
        self.message(b'n', |_| {});
    }

    pub fn portal_suspended(&mut self) {
        self.message(b's', |_| {});
    }

    pub fn parameter_description(&mut self, types: &[u32]) {
        self.message(b't', |b| {
            b.put_i16(i16::try_from(types.len()).unwrap_or(i16::MAX));
            for t in types {
                b.put_u32(*t);
            }
        });
    }
}

/// The format of column `i` under a Bind's result format codes: none means text, one applies to
/// every column, otherwise one per column.
pub(crate) fn format_of(formats: &[i16], i: usize) -> i16 {
    match formats {
        [] => 0,
        [one] => *one,
        many => many.get(i).copied().unwrap_or(0),
    }
}

fn put_cstr(b: &mut BytesMut, s: &str) {
    b.put_slice(s.replace('\0', "").as_bytes());
    b.put_u8(0);
}
