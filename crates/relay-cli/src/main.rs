#![forbid(unsafe_code)]
#![deny(warnings)]
//! 运营管理最小 CLI：直接调管理接口完成开户、充值、发 key。
//!
//! 管理凭证只从 `--token-file` 或环境变量 `RELAY_ADMIN_TOKEN` 读取，不接受命令行参数，也不输出到标准输出或错误输出。

use std::env;
use std::fmt;
use std::fs;
use std::io::{self, Read, Write};
use std::net::TcpStream;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use relay_admin::{
    AccountWire, CreditIdWire, CreditRequest, CreditResponse, CurrencyCode, ErrorBody, ErrorCode,
    IssueKeyRequest, IssueKeyResponse, MoneyWire, OpenAccountRequest, OpenAccountResponse, Route,
    CREDIT, ISSUE_KEY, OPEN_ACCOUNT,
};
use serde::de::DeserializeOwned;
use serde::Serialize;

const ENV_URL: &str = "RELAY_ADMIN_URL";
const ENV_TOKEN: &str = "RELAY_ADMIN_TOKEN";
const IO_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_RESPONSE_BYTES: u64 = 1024 * 1024;
const USAGE: &str = "usage: relay-cli [--url <http://host[:port]>] [--token-file <path>] \
    <open-account <account> <USD|CNY> | credit <account> <credit_id> <USD|CNY> <minor_units> \
    | issue-key <account>>";
fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            error.exit_code()
        }
    }
}
fn run() -> Result<(), CliError> {
    let options = parse_args()?;
    let base = load_url(options.url)?;
    let token = load_token(options.token_file.as_deref())?;
    let output = execute(&base, &token, options.command)?;
    let mut stdout = io::stdout();
    writeln!(stdout, "{output}").map_err(CliError::Write)?;
    stdout.flush().map_err(CliError::Write)
}
struct NonEmpty(String);
impl NonEmpty {
    fn parse(raw: &str, field: &'static str) -> Result<Self, CliError> {
        if raw.is_empty() {
            return Err(CliError::InvalidArg(field));
        }
        Ok(Self(raw.to_owned()))
    }
}
struct AdminToken(String);
impl fmt::Debug for AdminToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AdminToken(..)")
    }
}
impl AdminToken {
    fn parse(raw: &str) -> Result<Self, CliError> {
        let trimmed = raw.trim();
        let bad = trimmed.bytes().any(|b| matches!(b, b'\r' | b'\n' | 0));
        if trimmed.is_empty() || bad {
            return Err(CliError::InvalidToken);
        }
        Ok(Self(trimmed.to_owned()))
    }
}
struct BaseUrl {
    connect: String,
    host_header: String,
    prefix: String,
}
impl BaseUrl {
    fn parse(raw: &str) -> Result<Self, CliError> {
        let rest = raw.strip_prefix("http://").ok_or(CliError::InvalidUrl)?;
        if raw.bytes().any(|b| b <= b' ' || b == 0x7f) || rest.contains(['?', '#']) {
            return Err(CliError::InvalidUrl);
        }
        let (authority, prefix) = match rest.split_once('/') {
            Some((auth, tail)) => match tail.trim_end_matches('/') {
                "" => (auth, String::new()),
                clean => (auth, format!("/{clean}")),
            },
            None => (rest, String::new()),
        };
        if authority.is_empty() || authority.contains('@') {
            return Err(CliError::InvalidUrl);
        }
        let (connect, port) = parse_authority(authority).ok_or(CliError::InvalidUrl)?;
        if port == 0 {
            return Err(CliError::InvalidUrl);
        }
        Ok(Self {
            connect,
            host_header: authority.to_owned(),
            prefix,
        })
    }
}
fn parse_authority(authority: &str) -> Option<(String, u16)> {
    if let Some(rest) = authority.strip_prefix('[') {
        let (host, suffix) = rest.split_once(']')?;
        let port = match suffix {
            "" => 80,
            _ => suffix.strip_prefix(':')?.parse::<u16>().ok()?,
        };
        return (!host.is_empty()).then(|| (format!("[{host}]:{port}"), port));
    }
    let (host, port) = match authority.split_once(':') {
        Some((h, p)) => (h, p.parse::<u16>().ok()?),
        None => (authority, 80),
    };
    (!host.is_empty() && !host.contains(':')).then(|| (format!("{host}:{port}"), port))
}
enum Command {
    OpenAccount {
        account: NonEmpty,
        currency: CurrencyCode,
    },
    Credit {
        account: NonEmpty,
        credit_id: NonEmpty,
        currency: CurrencyCode,
        minor_units: NonZeroU64,
    },
    IssueKey {
        account: NonEmpty,
    },
}
struct Options {
    url: Option<String>,
    token_file: Option<PathBuf>,
    command: Command,
}
fn parse_args() -> Result<Options, CliError> {
    let mut args = env::args_os().skip(1);
    let (mut url, mut token_file, mut positional) = (None, None, Vec::new());
    while let Some(raw) = args.next() {
        match raw.to_str() {
            Some("--url") => {
                let next = args.next().ok_or(CliError::Usage)?;
                url = Some(next.into_string().map_err(|_| CliError::Usage)?);
            }
            Some("--token-file") => {
                token_file = Some(PathBuf::from(args.next().ok_or(CliError::Usage)?));
            }
            Some(flag) if flag.starts_with('-') => return Err(CliError::Usage),
            Some(text) => positional.push(text.to_owned()),
            None => return Err(CliError::Usage),
        }
    }
    let slices: Vec<&str> = positional.iter().map(String::as_str).collect();
    let command = match slices.as_slice() {
        ["open-account", account, currency] => Command::OpenAccount {
            account: NonEmpty::parse(account, "account")?,
            currency: parse_currency(currency)?,
        },
        ["credit", account, credit_id, currency, minor_units] => Command::Credit {
            account: NonEmpty::parse(account, "account")?,
            credit_id: NonEmpty::parse(credit_id, "credit_id")?,
            currency: parse_currency(currency)?,
            minor_units: parse_minor_units(minor_units)?,
        },
        ["issue-key", account] => Command::IssueKey {
            account: NonEmpty::parse(account, "account")?,
        },
        _ => return Err(CliError::Usage),
    };
    Ok(Options {
        url,
        token_file,
        command,
    })
}
fn parse_currency(raw: &str) -> Result<CurrencyCode, CliError> {
    match raw {
        "USD" => Ok(CurrencyCode::Usd),
        "CNY" => Ok(CurrencyCode::Cny),
        _ => Err(CliError::InvalidArg("currency")),
    }
}
fn parse_minor_units(raw: &str) -> Result<NonZeroU64, CliError> {
    let Ok(units) = raw.parse::<u64>() else {
        return Err(CliError::InvalidArg("minor_units"));
    };
    NonZeroU64::new(units).ok_or(CliError::InvalidArg("minor_units"))
}
fn load_url(flag: Option<String>) -> Result<BaseUrl, CliError> {
    let raw = match flag {
        Some(value) => value,
        None => env::var(ENV_URL).map_err(|error| match error {
            env::VarError::NotPresent => CliError::MissingUrl,
            env::VarError::NotUnicode(_) => CliError::InvalidUrl,
        })?,
    };
    BaseUrl::parse(&raw)
}
fn load_token(file: Option<&Path>) -> Result<AdminToken, CliError> {
    let raw = match file {
        Some(path) => fs::read_to_string(path).map_err(|source| CliError::TokenFile {
            path: path.to_path_buf(),
            source,
        })?,
        None => env::var(ENV_TOKEN).map_err(|error| match error {
            env::VarError::NotPresent => CliError::MissingToken,
            env::VarError::NotUnicode(_) => CliError::InvalidToken,
        })?,
    };
    AdminToken::parse(&raw)
}
fn execute(base: &BaseUrl, token: &AdminToken, command: Command) -> Result<String, CliError> {
    match command {
        Command::OpenAccount { account, currency } => {
            let req = OpenAccountRequest {
                account: AccountWire(account.0),
                currency,
            };
            post_json::<_, OpenAccountResponse>(base, token, OPEN_ACCOUNT, &req)
        }
        Command::Credit {
            account,
            credit_id,
            currency,
            minor_units,
        } => {
            let req = CreditRequest {
                account: AccountWire(account.0),
                credit_id: CreditIdWire(credit_id.0),
                amount: MoneyWire {
                    currency,
                    minor_units: minor_units.get(),
                },
            };
            post_json::<_, CreditResponse>(base, token, CREDIT, &req)
        }
        Command::IssueKey { account } => {
            let req = IssueKeyRequest {
                account: AccountWire(account.0),
            };
            post_json::<_, IssueKeyResponse>(base, token, ISSUE_KEY, &req)
        }
    }
}
fn post_json<Req: Serialize, Resp: DeserializeOwned + Serialize>(
    base: &BaseUrl,
    token: &AdminToken,
    route: Route,
    body: &Req,
) -> Result<String, CliError> {
    let payload = serde_json::to_vec(body).map_err(CliError::Json)?;
    let mut stream = TcpStream::connect(&base.connect).map_err(CliError::Io)?;
    let timeout = Some(IO_TIMEOUT);
    stream.set_read_timeout(timeout).map_err(CliError::Io)?;
    stream.set_write_timeout(timeout).map_err(CliError::Io)?;
    let mut request = Vec::with_capacity(160 + payload.len());
    let (method, prefix, path) = (route.method, &base.prefix, route.path);
    let (host, secret, len) = (&base.host_header, token.0.as_str(), payload.len());
    write!(
        request,
        "{method} {prefix}{path} HTTP/1.1\r\nHost: {host}\r\nAuthorization: Bearer {secret}\r\n\
         Content-Type: application/json\r\nContent-Length: {len}\r\nConnection: close\r\n\r\n"
    )
    .map_err(CliError::Io)?;
    request.extend_from_slice(&payload);
    stream.write_all(&request).map_err(CliError::Io)?;
    let mut raw = Vec::new();
    let mut limited = stream.take(MAX_RESPONSE_BYTES + 1);
    limited.read_to_end(&mut raw).map_err(CliError::Io)?;
    let Ok(read_len) = u64::try_from(raw.len()) else {
        return Err(CliError::InvalidResponse);
    };
    if read_len > MAX_RESPONSE_BYTES {
        return Err(CliError::InvalidResponse);
    }
    let response: Resp = parse_response(&raw)?;
    serde_json::to_string(&response).map_err(CliError::Json)
}
fn parse_response<Resp: DeserializeOwned>(raw: &[u8]) -> Result<Resp, CliError> {
    let mut headers = [httparse::EMPTY_HEADER; 64];
    let mut parsed = httparse::Response::new(&mut headers);
    let offset = match parsed.parse(raw).map_err(|_| CliError::InvalidResponse)? {
        httparse::Status::Complete(offset) => offset,
        httparse::Status::Partial => return Err(CliError::InvalidResponse),
    };
    let status = parsed.code.ok_or(CliError::InvalidResponse)?;
    let chunked = parsed.headers.iter().any(|h| {
        let Ok(v) = std::str::from_utf8(h.value) else {
            return false;
        };
        h.name.eq_ignore_ascii_case("transfer-encoding")
            && v.to_ascii_lowercase().contains("chunked")
    });
    let raw_body = raw.get(offset..).ok_or(CliError::InvalidResponse)?;
    let decoded;
    let body = if chunked {
        decoded = decode_chunked(raw_body)?;
        decoded.as_slice()
    } else {
        raw_body
    };
    if status != 200 {
        if let Ok(err) = serde_json::from_slice::<ErrorBody>(body) {
            return Err(CliError::Remote {
                status,
                code: err.code,
            });
        }
        return Err(CliError::Status(status));
    }
    serde_json::from_slice(body).map_err(|_| CliError::InvalidResponse)
}
fn decode_chunked(mut input: &[u8]) -> Result<Vec<u8>, CliError> {
    let mut out = Vec::new();
    loop {
        let Some(crlf) = input.windows(2).position(|p| p == b"\r\n") else {
            return Err(CliError::InvalidResponse);
        };
        let bytes = input.get(..crlf).ok_or(CliError::InvalidResponse)?;
        let line = std::str::from_utf8(bytes).map_err(|_| CliError::InvalidResponse)?;
        let head = line.split_once(';').map_or(line, |(h, _)| h);
        let len = usize::from_str_radix(head.trim(), 16).map_err(|_| CliError::InvalidResponse)?;
        input = input.get(crlf + 2..).ok_or(CliError::InvalidResponse)?;
        if len == 0 {
            return Ok(out);
        }
        let next = len.checked_add(2).ok_or(CliError::InvalidResponse)?;
        out.extend_from_slice(input.get(..len).ok_or(CliError::InvalidResponse)?);
        if input.get(len..next) != Some(b"\r\n".as_slice()) {
            return Err(CliError::InvalidResponse);
        }
        input = input.get(next..).ok_or(CliError::InvalidResponse)?;
    }
}
#[derive(Debug, thiserror::Error)]
enum CliError {
    #[error("{USAGE}")]
    Usage,
    #[error("invalid argument: {0}")]
    InvalidArg(&'static str),
    #[error("missing server URL: pass --url or set {ENV_URL}")]
    MissingUrl,
    #[error("invalid server URL: expected http://host[:port][/prefix]")]
    InvalidUrl,
    #[error("missing admin credential: pass --token-file or set {ENV_TOKEN}")]
    MissingToken,
    #[error("failed to read credential file {path}: {source}")]
    TokenFile { path: PathBuf, source: io::Error },
    #[error("admin credential must be non-empty single-line text")]
    InvalidToken,
    #[error("request failed: {0}")]
    Io(io::Error),
    #[error("json error: {0}")]
    Json(serde_json::Error),
    #[error("invalid HTTP response from server")]
    InvalidResponse,
    #[error("server returned HTTP {status}: {code}")]
    Remote { status: u16, code: ErrorCode },
    #[error("server returned HTTP {0}")]
    Status(u16),
    #[error("failed to write output: {0}")]
    Write(io::Error),
}
impl CliError {
    fn exit_code(&self) -> ExitCode {
        match self {
            Self::Usage | Self::InvalidArg(_) => ExitCode::from(2),
            Self::MissingUrl
            | Self::InvalidUrl
            | Self::MissingToken
            | Self::TokenFile { .. }
            | Self::InvalidToken
            | Self::Io(_)
            | Self::Json(_)
            | Self::InvalidResponse
            | Self::Remote { .. }
            | Self::Status(_)
            | Self::Write(_) => ExitCode::FAILURE,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error;
    use std::io::{self, Read, Write};
    use std::net::{Shutdown, TcpListener};
    use std::thread;
    use std::time::{Duration, Instant};

    use relay_admin::{
        AccountWire, CurrencyCode, OpenAccountRequest, OpenAccountResponse, OpenedOutcome,
        OPEN_ACCOUNT,
    };

    use super::{
        decode_chunked, parse_authority, parse_currency, parse_response, post_json, AdminToken,
        BaseUrl, CliError,
    };

    type TestResult<T = ()> = Result<T, Box<dyn Error>>;

    fn serve_once_and_post(raw_response: Vec<u8>) -> TestResult<Result<String, CliError>> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        listener.set_nonblocking(true)?;
        let addr = listener.local_addr()?;
        let base = BaseUrl::parse(&format!("http://{addr}"))?;
        let token = AdminToken::parse("tok-test")?;
        let req = OpenAccountRequest {
            account: AccountWire("alice".to_owned()),
            currency: CurrencyCode::Usd,
        };
        let expected_body = serde_json::to_vec(&req)?.len();
        let server = thread::spawn(move || -> io::Result<()> {
            let limit = Duration::from_secs(5);
            let start = Instant::now();
            let mut stream = loop {
                match listener.accept() {
                    Ok((stream, _)) => break stream,
                    Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                        if start.elapsed() >= limit {
                            return Err(io::Error::new(
                                io::ErrorKind::TimedOut,
                                "timed out waiting for client connection",
                            ));
                        }
                        thread::sleep(Duration::from_millis(10));
                    }
                    Err(err) => return Err(err),
                }
            };
            stream.set_nonblocking(false)?;
            stream.set_read_timeout(Some(limit))?;
            stream.set_write_timeout(Some(limit))?;
            let mut req_buf = Vec::new();
            let mut chunk = [0_u8; 512];
            loop {
                let n = stream.read(&mut chunk)?;
                if n == 0 {
                    break;
                }
                req_buf.extend_from_slice(&chunk[..n]);
                if let Some(pos) = req_buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    if req_buf.len() >= pos + 4 + expected_body {
                        break;
                    }
                }
            }
            drop(stream.write_all(&raw_response));
            drop(stream.flush());
            drop(stream.shutdown(Shutdown::Write));
            Ok(())
        });
        let result = post_json::<_, OpenAccountResponse>(&base, &token, OPEN_ACCOUNT, &req);
        let join_res = server.join().map_err(|_| "server thread panicked")?;
        join_res?;
        Ok(result)
    }

    #[test]
    fn admin_token_parse_rejects_empty_and_control_bytes() {
        assert!(matches!(AdminToken::parse(""), Err(CliError::InvalidToken)));
        assert!(matches!(
            AdminToken::parse(" \t\r\n "),
            Err(CliError::InvalidToken)
        ));
        for bad in ["tok\nnext", "tok\rnext", "tok\0next"] {
            assert!(matches!(
                AdminToken::parse(bad),
                Err(CliError::InvalidToken)
            ));
        }
        let parsed = AdminToken::parse("  tok-ok \n");
        assert!(matches!(parsed, Ok(ref t) if t.0 == "tok-ok"));
        if let Ok(token) = parsed {
            assert_eq!(format!("{token:?}"), "AdminToken(..)");
        }
    }

    #[test]
    fn base_url_parse_rejects_invalid_chars_queries_and_userinfo() {
        for bad in [
            "http://127.0.0.1:8080/a b",
            "http://127.0.0.1:8080/a\x1fb",
            "http://127.0.0.1:8080/a\x7fb",
            "http://127.0.0.1:8080/v1?x=1",
            "http://127.0.0.1:8080/v1#frag",
            "http://",
            "http:///v1",
            "http://user@127.0.0.1:8080",
            "http://user:pass@127.0.0.1:8080/v1",
            "http://:8080",
            "http://127.0.0.1:0",
        ] {
            assert!(
                matches!(BaseUrl::parse(bad), Err(CliError::InvalidUrl)),
                "expected InvalidUrl for {bad:?}"
            );
        }
        let parsed = BaseUrl::parse("http://127.0.0.1:8080/v1/~ok!/");
        assert!(matches!(
            parsed,
            Ok(ref u)
                if u.connect == "127.0.0.1:8080"
                    && u.host_header == "127.0.0.1:8080"
                    && u.prefix == "/v1/~ok!"
        ));
    }

    #[test]
    fn parse_authority_handles_ipv6_default_port_and_empty_hosts() {
        assert_eq!(parse_authority("[::1]"), Some(("[::1]:80".to_owned(), 80)));
        assert_eq!(
            parse_authority("[::1]:8080"),
            Some(("[::1]:8080".to_owned(), 8080))
        );
        assert_eq!(parse_authority("[]"), None);
        assert_eq!(parse_authority("[]:8080"), None);
        assert_eq!(parse_authority(""), None);
        assert_eq!(parse_authority(":8080"), None);
        assert_eq!(
            parse_authority("127.0.0.1"),
            Some(("127.0.0.1:80".to_owned(), 80))
        );
        assert_eq!(
            parse_authority("127.0.0.1:9000"),
            Some(("127.0.0.1:9000".to_owned(), 9000))
        );
    }

    #[test]
    fn parse_currency_accepts_usd_and_cny_only() {
        assert!(matches!(parse_currency("USD"), Ok(CurrencyCode::Usd)));
        assert!(matches!(parse_currency("CNY"), Ok(CurrencyCode::Cny)));
        assert!(matches!(
            parse_currency("EUR"),
            Err(CliError::InvalidArg("currency"))
        ));
    }

    #[test]
    fn post_json_enforces_exact_one_mib_response_limit() -> TestResult {
        const ONE_MIB: usize = 1_048_576;
        let head = b"HTTP/1.1 200 OK\r\n\r\n";
        let body = br#"{"outcome":"created"}"#;

        let mut exact = Vec::with_capacity(ONE_MIB);
        exact.extend_from_slice(head);
        exact.resize(ONE_MIB - body.len(), b' ');
        exact.extend_from_slice(body);
        assert_eq!(exact.len(), ONE_MIB);
        let ok_res = serve_once_and_post(exact)?;
        assert_eq!(ok_res?, r#"{"outcome":"created"}"#);

        let mut over = Vec::with_capacity(ONE_MIB + 1);
        over.extend_from_slice(head);
        over.extend_from_slice(body);
        over.resize(ONE_MIB + 1, b' ');
        assert_eq!(over.len(), ONE_MIB + 1);
        let err_res = serve_once_and_post(over)?;
        assert!(matches!(err_res, Err(CliError::InvalidResponse)));
        Ok(())
    }

    #[test]
    fn parse_response_only_decodes_chunked_transfer_encoding() -> TestResult {
        let non_chunked_te =
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: identity\r\n\r\n{\"outcome\":\"created\"}";
        let resp: OpenAccountResponse = parse_response(non_chunked_te)?;
        assert_eq!(resp.outcome, OpenedOutcome::Created);

        let unrelated_header =
            b"HTTP/1.1 200 OK\r\nX-Note: chunked\r\n\r\n{\"outcome\":\"created\"}";
        let resp: OpenAccountResponse = parse_response(unrelated_header)?;
        assert_eq!(resp.outcome, OpenedOutcome::Created);

        let chunked = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: Chunked\r\n\r\n15\r\n{\"outcome\":\"created\"}\r\n0\r\n\r\n";
        let resp: OpenAccountResponse = parse_response(chunked)?;
        assert_eq!(resp.outcome, OpenedOutcome::Created);
        Ok(())
    }

    #[test]
    fn decode_chunked_parses_chunks_and_rejects_malformed_framing() -> TestResult {
        assert_eq!(decode_chunked(b"0\r\n\r\n")?, b"");
        assert_eq!(decode_chunked(b"5\r\nhello\r\n0\r\n\r\n")?, b"hello");
        assert_eq!(
            decode_chunked(b"3;ext=1\r\nabc\r\n4\r\ndefg\r\n0\r\n\r\n")?,
            b"abcdefg"
        );
        assert!(matches!(
            decode_chunked(b"5\r\nhelloXX0\r\n\r\n"),
            Err(CliError::InvalidResponse)
        ));
        assert!(matches!(
            decode_chunked(b"5\r\nhel"),
            Err(CliError::InvalidResponse)
        ));
        assert!(matches!(
            decode_chunked(b"no-crlf"),
            Err(CliError::InvalidResponse)
        ));
        Ok(())
    }
}
