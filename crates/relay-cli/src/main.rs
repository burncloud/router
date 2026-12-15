#![forbid(unsafe_code)]
#![deny(warnings)]
//! 运营管理最小 CLI：直接调管理接口完成开户、充值、发 key、查余额与账本、上架/下架目录、处理挂起冻结与审核待确认新价。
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
    HoldWire, IssueKeyRequest, IssueKeyResponse, ListHoldsRequest, ListHoldsResponse, MoneyWire,
    OpenAccountRequest, OpenAccountResponse, PriceReview, PriceReviewAction, PriceReviewList,
    QuoteWire, ReleaseHoldRequest, ReleaseHoldResponse, Route, SettleHoldRequest,
    SettleHoldResponse, CONFIRM_PRICE_REVIEW, CREDIT, ISSUE_KEY, LIST_HOLDS, LIST_PRICE_REVIEWS,
    OPEN_ACCOUNT, REJECT_PRICE_REVIEW, RELEASE_HOLD, SETTLE_HOLD,
};
use relay_admin::{BalanceRequest, BalanceResponse, LedgerQuery, LedgerResponse, BALANCE, LEDGER};
use relay_admin::{CatalogStatusWire, UpsertCatalogRequest, UpsertCatalogResponse, UPSERT_CATALOG};
use serde::de::DeserializeOwned;
use serde::Serialize;

const ENV_URL: &str = "RELAY_ADMIN_URL";
const ENV_TOKEN: &str = "RELAY_ADMIN_TOKEN";
const IO_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_RESPONSE_BYTES: u64 = 1024 * 1024;
const USAGE: &str = "usage: relay-cli [--url <http://host[:port]>] [--token-file <path>] \
    <open-account <account> <USD|CNY> | credit <account> <credit_id> <USD|CNY> <minor_units> \
    | issue-key <account> | balance <account> <USD|CNY> | ledger <account> [<since> <until>] \
    | upsert-catalog <model> <channel> <listed|delisted> <max_output_tokens> \
    | list-holds | settle-hold <hold_id> <USD|CNY> <minor_units> | release-hold <hold_id> \
    | list-price-reviews | confirm-price-review <id> | reject-price-review <id>>";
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
#[derive(Debug, PartialEq, Eq)]
struct NonEmpty(String);
impl NonEmpty {
    fn parse(raw: &str, field: &'static str) -> Result<Self, CliError> {
        if raw.is_empty() {
            return Err(CliError::InvalidArg(field));
        }
        Ok(Self(raw.to_owned()))
    }
}
#[derive(Debug, PartialEq, Eq)]
struct HoldIdArg(String);
impl HoldIdArg {
    fn parse(raw: &str) -> Result<Self, CliError> {
        if raw.is_empty() || !raw.as_bytes().iter().all(u8::is_ascii_graphic) {
            return Err(CliError::InvalidArg("hold_id"));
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
#[derive(Debug, PartialEq, Eq)]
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
    Balance(NonEmpty, CurrencyCode),
    Ledger(NonEmpty, u64, u64),
    UpsertCatalog(NonEmpty, NonEmpty, CatalogStatusWire, u64),
    ListHolds,
    SettleHold {
        hold_id: HoldIdArg,
        currency: CurrencyCode,
        minor_units: u64,
    },
    ReleaseHold {
        hold_id: HoldIdArg,
    },
    ListPriceReviews,
    ConfirmPriceReview {
        id: NonEmpty,
    },
    RejectPriceReview {
        id: NonEmpty,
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
    let command = parse_command(&slices)?;
    Ok(Options {
        url,
        token_file,
        command,
    })
}
fn parse_command(slices: &[&str]) -> Result<Command, CliError> {
    match slices {
        ["open-account", account, currency] => Ok(Command::OpenAccount {
            account: NonEmpty::parse(account, "account")?,
            currency: parse_currency(currency)?,
        }),
        ["credit", account, credit_id, currency, minor_units] => Ok(Command::Credit {
            account: NonEmpty::parse(account, "account")?,
            credit_id: NonEmpty::parse(credit_id, "credit_id")?,
            currency: parse_currency(currency)?,
            minor_units: parse_minor_units(minor_units)?,
        }),
        ["issue-key", account] => Ok(Command::IssueKey {
            account: NonEmpty::parse(account, "account")?,
        }),
        ["balance", a, c] => Ok(Command::Balance(
            NonEmpty::parse(a, "account")?,
            parse_currency(c)?,
        )),
        ["ledger", a] => Ok(Command::Ledger(NonEmpty::parse(a, "account")?, 0, u64::MAX)),
        ["ledger", a, s, u] => Ok(Command::Ledger(
            NonEmpty::parse(a, "account")?,
            parse_millis(s, "since")?,
            parse_millis(u, "until")?,
        )),
        ["upsert-catalog", m, c, s, t] => Ok(Command::UpsertCatalog(
            NonEmpty::parse(m, "model")?,
            NonEmpty::parse(c, "channel")?,
            parse_catalog_status(s)?,
            parse_positive_i64(t, "max_output_tokens")?,
        )),
        ["list-holds"] => Ok(Command::ListHolds),
        ["settle-hold", hold_id, currency, minor_units] => Ok(Command::SettleHold {
            hold_id: HoldIdArg::parse(hold_id)?,
            currency: parse_currency(currency)?,
            minor_units: minor_units
                .parse()
                .map_err(|_| CliError::InvalidArg("minor_units"))?,
        }),
        ["release-hold", hold_id] => Ok(Command::ReleaseHold {
            hold_id: HoldIdArg::parse(hold_id)?,
        }),
        ["list-price-reviews"] => Ok(Command::ListPriceReviews),
        ["confirm-price-review", id] => Ok(Command::ConfirmPriceReview {
            id: NonEmpty::parse(id, "id")?,
        }),
        ["reject-price-review", id] => Ok(Command::RejectPriceReview {
            id: NonEmpty::parse(id, "id")?,
        }),
        _ => Err(CliError::Usage),
    }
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
fn parse_millis(raw: &str, field: &'static str) -> Result<u64, CliError> {
    raw.parse::<u64>().map_err(|_| CliError::InvalidArg(field))
}
fn parse_catalog_status(raw: &str) -> Result<CatalogStatusWire, CliError> {
    match raw {
        "listed" => Ok(CatalogStatusWire::Listed),
        "delisted" => Ok(CatalogStatusWire::Delisted),
        _ => Err(CliError::InvalidArg("status")),
    }
}
fn parse_positive_i64(raw: &str, field: &'static str) -> Result<u64, CliError> {
    let val = raw
        .parse::<i64>()
        .map_err(|_| CliError::InvalidArg(field))?;
    if val <= 0 {
        return Err(CliError::InvalidArg(field));
    }
    Ok(val.cast_unsigned())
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
        Command::Balance(a, currency) => {
            let r = BalanceRequest {
                account: AccountWire(a.0),
                currency,
            };
            post_json::<_, BalanceResponse>(base, token, BALANCE, &r)
        }
        Command::Ledger(a, since, until) => {
            let r = LedgerQuery {
                account: AccountWire(a.0),
                since,
                until,
            };
            post_json::<_, LedgerResponse>(base, token, LEDGER, &r)
        }
        Command::UpsertCatalog(m, c, status, max_output_tokens) => {
            let r = UpsertCatalogRequest {
                model: m.0,
                channel: c.0,
                status,
                max_output_tokens,
            };
            post_json::<_, UpsertCatalogResponse>(base, token, UPSERT_CATALOG, &r)
        }
        Command::ListHolds => {
            post_json::<_, ListHoldsResponse>(base, token, LIST_HOLDS, &ListHoldsRequest {})
        }
        Command::SettleHold {
            hold_id,
            currency,
            minor_units,
        } => {
            let hold = find_hold(base, token, &hold_id)?;
            let req = SettleHoldRequest {
                hold,
                quote: QuoteWire::Priced(MoneyWire {
                    currency,
                    minor_units,
                }),
            };
            post_json::<_, SettleHoldResponse>(base, token, SETTLE_HOLD, &req)
        }
        Command::ReleaseHold { hold_id } => {
            let hold = find_hold(base, token, &hold_id)?;
            let req = ReleaseHoldRequest { hold };
            post_json::<_, ReleaseHoldResponse>(base, token, RELEASE_HOLD, &req)
        }
        Command::ListPriceReviews => {
            post_json::<_, PriceReviewList>(base, token, LIST_PRICE_REVIEWS, &serde_json::json!({}))
        }
        Command::ConfirmPriceReview { id } => post_json::<_, PriceReview>(
            base,
            token,
            CONFIRM_PRICE_REVIEW,
            &PriceReviewAction { id: id.0 },
        ),
        Command::RejectPriceReview { id } => post_json::<_, PriceReview>(
            base,
            token,
            REJECT_PRICE_REVIEW,
            &PriceReviewAction { id: id.0 },
        ),
    }
}
fn find_hold(
    base: &BaseUrl,
    token: &AdminToken,
    hold_id: &HoldIdArg,
) -> Result<HoldWire, CliError> {
    let listed: ListHoldsResponse = send_json(base, token, LIST_HOLDS, &ListHoldsRequest {})?;
    let mut matches = listed
        .holds
        .into_iter()
        .map(|item| item.hold().clone())
        .filter(|hold| hold.hold_id == hold_id.0);
    let Some(first) = matches.next() else {
        return Err(CliError::HoldNotFound);
    };
    if matches.next().is_some() {
        return Err(CliError::AmbiguousHold);
    }
    Ok(first)
}
fn send_json<Req: Serialize, Resp: DeserializeOwned>(
    base: &BaseUrl,
    token: &AdminToken,
    route: Route,
    body: &Req,
) -> Result<Resp, CliError> {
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
        return Err(CliError::ResponseTooLarge);
    };
    if read_len > MAX_RESPONSE_BYTES {
        return Err(CliError::ResponseTooLarge);
    }
    parse_response(&raw)
}
fn post_json<Req: Serialize, Resp: DeserializeOwned + Serialize>(
    base: &BaseUrl,
    token: &AdminToken,
    route: Route,
    body: &Req,
) -> Result<String, CliError> {
    let response: Resp = send_json(base, token, route, body)?;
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
    #[error("server response exceeded 1 MiB limit; for `ledger`, narrow the range with <since_ms> <until_ms>")]
    ResponseTooLarge,
    #[error("hold not found")]
    HoldNotFound,
    #[error("multiple open holds matched hold_id")]
    AmbiguousHold,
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
            | Self::ResponseTooLarge
            | Self::HoldNotFound
            | Self::AmbiguousHold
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
    use std::num::NonZeroU64;
    use std::process::ExitCode;
    use std::thread;
    use std::time::{Duration, Instant};

    use relay_admin::{
        AccountWire, CurrencyCode, ErrorCode, HoldWire, KeyIdWire, ListHoldsResponse, MoneyWire,
        OpenAccountRequest, OpenAccountResponse, OpenedOutcome, PriceReview, PriceReviewAction,
        PriceReviewList, QuoteWire, ReleaseHoldRequest, ReleaseHoldResponse, ReviewState,
        SettleHoldRequest, SettleHoldResponse, SuspendedWire, OPEN_ACCOUNT,
    };

    use super::{
        decode_chunked, execute, parse_authority, parse_command, parse_currency, parse_response,
        post_json, AdminToken, BaseUrl, CliError, Command, HoldIdArg, NonEmpty, USAGE,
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
        let Err(err) = err_res else {
            return Err("expected ResponseTooLarge".into());
        };
        assert!(matches!(err, CliError::ResponseTooLarge));
        let msg = err.to_string();
        assert!(msg.contains("1 MiB") && msg.contains("<since_ms> <until_ms>"));
        assert_eq!(err.exit_code(), ExitCode::FAILURE);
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

    type RawReq = (String, Vec<u8>);

    const fn money(currency: CurrencyCode, minor_units: u64) -> MoneyWire {
        MoneyWire {
            currency,
            minor_units,
        }
    }

    fn http_json(status: u16, body: &str) -> Vec<u8> {
        let len = body.len();
        format!("HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {len}\r\n\r\n{body}")
            .into_bytes()
    }

    fn sample_hold(hold_id: &str, request_id: &str, minor_units: u64) -> HoldWire {
        HoldWire {
            hold_id: hold_id.to_owned(),
            account: AccountWire("alice".to_owned()),
            request_id: request_id.to_owned(),
            key_id: KeyIdWire("key-1".to_owned()),
            amount: money(CurrencyCode::Usd, minor_units),
            created_at: 1_700_000_000_000,
        }
    }

    fn serve_seq(
        prefix: &str,
        token_raw: &str,
        resps: Vec<Vec<u8>>,
        cmd: Command,
    ) -> TestResult<(Result<String, CliError>, Vec<RawReq>)> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        listener.set_nonblocking(true)?;
        let base = BaseUrl::parse(&format!("http://{}{prefix}", listener.local_addr()?))?;
        let token = AdminToken::parse(token_raw)?;
        let server = thread::spawn(move || -> io::Result<Vec<RawReq>> {
            let limit = Duration::from_secs(5);
            let mut captured = Vec::with_capacity(resps.len());
            for response in resps {
                let start = Instant::now();
                let mut stream = loop {
                    match listener.accept() {
                        Ok((s, _)) => break s,
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                            if start.elapsed() >= limit {
                                return Err(io::Error::new(io::ErrorKind::TimedOut, "timeout"));
                            }
                            thread::sleep(Duration::from_millis(10));
                        }
                        Err(e) => return Err(e),
                    }
                };
                stream.set_nonblocking(false)?;
                stream.set_read_timeout(Some(limit))?;
                stream.set_write_timeout(Some(limit))?;
                let (mut buf, mut chunk) = (Vec::new(), [0_u8; 512]);
                let req = loop {
                    let n = stream.read(&mut chunk)?;
                    if n == 0 {
                        return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "eof"));
                    }
                    buf.extend_from_slice(&chunk[..n]);
                    let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") else {
                        continue;
                    };
                    let head = String::from_utf8_lossy(&buf[..pos]).into_owned();
                    let len = head
                        .lines()
                        .find_map(|l| l.strip_prefix("Content-Length: "))
                        .and_then(|v| v.trim().parse::<usize>().ok())
                        .unwrap_or(0);
                    if buf.len() >= pos + 4 + len {
                        break (head, buf[pos + 4..pos + 4 + len].to_vec());
                    }
                };
                captured.push(req);
                drop(stream.write_all(&response));
                drop(stream.flush());
                drop(stream.shutdown(Shutdown::Write));
            }
            Ok(captured)
        });
        let result = execute(&base, &token, cmd);
        let captured = server.join().map_err(|_| "server thread panicked")??;
        Ok((result, captured))
    }

    fn settle_cmd(id: &str, currency: CurrencyCode, minor_units: u64) -> Command {
        Command::SettleHold {
            hold_id: HoldIdArg(id.to_owned()),
            currency,
            minor_units,
        }
    }

    fn release_cmd(id: &str) -> Command {
        Command::ReleaseHold {
            hold_id: HoldIdArg(id.to_owned()),
        }
    }

    #[test]
    fn parse_hold_id_accepts_ascii_graphic_and_rejects_invalid() {
        for ok in [
            "h-1",
            "hold_01",
            "550e8400-e29b-41d4-a716-446655440000",
            "!~",
        ] {
            assert_eq!(HoldIdArg::parse(ok).ok(), Some(HoldIdArg(ok.to_owned())));
        }
        let bads = [
            "", " ", " \t", "h 1", "h\t1", "h\n1", "h\r1", "h\0x", "h\x1f1", "h\x7f1", "冻结",
        ];
        for bad in bads {
            let res = HoldIdArg::parse(bad);
            assert!(matches!(res, Err(CliError::InvalidArg("hold_id"))));
        }
    }

    #[test]
    fn parse_command_handles_all_subcommands_missing_and_invalid_args() -> TestResult {
        let (s, r) = ("settle-hold", "release-hold");
        let ne = |v: &str| NonEmpty(v.to_owned());
        let sixty = NonZeroU64::new(60).ok_or("nonzero")?;
        let open = Command::OpenAccount {
            account: ne("a"),
            currency: CurrencyCode::Usd,
        };
        let cred = Command::Credit {
            account: ne("a"),
            credit_id: ne("c"),
            currency: CurrencyCode::Cny,
            minor_units: sixty,
        };
        assert_eq!(parse_command(&["open-account", "a", "USD"])?, open);
        assert_eq!(parse_command(&["credit", "a", "c", "CNY", "60"])?, cred);
        let ik = Command::IssueKey { account: ne("a") };
        assert_eq!(parse_command(&["issue-key", "a"])?, ik);
        assert_eq!(parse_command(&["list-holds"])?, Command::ListHolds);
        let s1 = settle_cmd("h-1", CurrencyCode::Usd, 60);
        let s2 = settle_cmd("h-2", CurrencyCode::Cny, 1);
        assert_eq!(parse_command(&[s, "h-1", "USD", "60"])?, s1);
        assert_eq!(parse_command(&[s, "h-2", "CNY", "1"])?, s2);
        assert_eq!(parse_command(&[r, "h-3"])?, release_cmd("h-3"));
        let bad_usage: [&[&str]; 9] = [
            &[],
            &["unknown"],
            &["list-holds", "2026"],
            &[s],
            &[s, "h-1"],
            &[s, "h-1", "USD"],
            &[s, "h-1", "USD", "60", "x"],
            &[r],
            &[r, "h-1", "x"],
        ];
        for bad in bad_usage {
            assert!(
                matches!(parse_command(bad), Err(CliError::Usage)),
                "{bad:?}"
            );
        }
        let bad_args: [(&[&str], &str); 9] = [
            (&[s, "", "USD", "60"], "hold_id"),
            (&[s, "h 1", "USD", "60"], "hold_id"),
            (&[s, "h-1", "EUR", "60"], "currency"),
            (&[s, "h-1", "USD", "18446744073709551616"], "minor_units"),
            (&[s, "h-1", "USD", "-5"], "minor_units"),
            (&[s, "h-1", "USD", "1.5"], "minor_units"),
            (&[s, "h-1", "USD", "abc"], "minor_units"),
            (&[r, ""], "hold_id"),
            (&[r, "h\n1"], "hold_id"),
        ];
        for (args, field) in bad_args {
            assert!(matches!(parse_command(args), Err(CliError::InvalidArg(f)) if f == field));
        }
        let inv = CliError::InvalidArg("hold_id");
        assert_eq!(
            (CliError::Usage.exit_code(), inv.exit_code()),
            (ExitCode::from(2), ExitCode::from(2))
        );
        assert_eq!(CliError::HoldNotFound.exit_code(), ExitCode::FAILURE);
        assert_eq!(CliError::HoldNotFound.to_string(), "hold not found");
        assert_eq!(CliError::AmbiguousHold.exit_code(), ExitCode::FAILURE);
        let amb = CliError::AmbiguousHold.to_string();
        assert_eq!(amb, "multiple open holds matched hold_id");
        Ok(())
    }

    #[test]
    fn zero_settlement_sends_priced_zero_but_credit_still_requires_positive_units() -> TestResult {
        assert!(matches!(
            parse_command(&["credit", "alice", "dep", "USD", "0"]),
            Err(CliError::InvalidArg("minor_units"))
        ));
        let cmd = parse_command(&["settle-hold", "h-1", "USD", "0"])?;
        let hold = sample_hold("h-1", "req-1", 100);
        let amount = money(CurrencyCode::Usd, 0);
        let list = serde_json::to_string(&ListHoldsResponse {
            holds: vec![SuspendedWire::SettleUnfinished {
                hold: hold.clone(),
                amount,
            }],
        })?;
        let response = serde_json::to_string(&SettleHoldResponse {
            hold_id: hold.hold_id.clone(),
            amount,
        })?;
        let replies = vec![http_json(200, &list), http_json(200, &response)];
        let (out, calls) = serve_seq("", "tok", replies, cmd)?;
        assert_eq!((out?, calls.len()), (response, 2));
        assert!(calls[1]
            .0
            .starts_with("POST /admin/v1/holds/settle HTTP/1.1\r\n"));
        let sent: SettleHoldRequest = serde_json::from_slice(&calls[1].1)?;
        assert_eq!(sent.hold, hold);
        assert_eq!(sent.quote, QuoteWire::Priced(amount));
        Ok(())
    }

    #[test]
    fn execute_hold_commands_verify_paths_headers_and_request_bodies() -> TestResult {
        let h1 = sample_hold("h-1", "req-1", 100);
        let h2 = sample_hold("h-2", "req-2", 80);
        let h3 = sample_hold("h-3", "req-3", 50);
        let cny42 = money(CurrencyCode::Cny, 42);
        let list_json = serde_json::to_string(&ListHoldsResponse {
            holds: vec![
                SuspendedWire::UsageUnreadable(h1),
                SuspendedWire::SettleUnfinished {
                    hold: h2.clone(),
                    amount: money(CurrencyCode::Usd, 40),
                },
                SuspendedWire::ReleaseUnfinished(h3.clone()),
            ],
        })?;
        let check = |req: &RawReq, path: &str| {
            assert!(req.0.starts_with(&format!("POST {path} HTTP/1.1\r\n")));
            assert!(req.0.contains("\r\nAuthorization: Bearer tok-h\r\n"));
            assert!(req.0.contains("\r\nContent-Type: application/json\r\n"));
        };
        let ops = |resps, cmd| serve_seq("/ops", "tok-h", resps, cmd);
        let l200 = || http_json(200, &list_json);

        let (out, calls) = ops(vec![l200()], Command::ListHolds)?;
        assert_eq!((out?, calls.len()), (list_json.clone(), 1));
        assert_eq!(calls[0].1, b"{}");
        check(&calls[0], "/ops/admin/v1/holds");

        let s_resp = SettleHoldResponse {
            hold_id: "h-2".to_owned(),
            amount: cny42,
        };
        let s_json = serde_json::to_string(&s_resp)?;
        let s_cmd = settle_cmd("h-2", CurrencyCode::Cny, 42);
        let (out, calls) = ops(vec![l200(), http_json(200, &s_json)], s_cmd)?;
        assert_eq!((out?, calls.len()), (s_json, 2));
        assert_eq!(calls[0].1, b"{}");
        check(&calls[0], "/ops/admin/v1/holds");
        check(&calls[1], "/ops/admin/v1/holds/settle");
        let sent_s: SettleHoldRequest = serde_json::from_slice(&calls[1].1)?;
        let want_s = SettleHoldRequest {
            hold: h2,
            quote: QuoteWire::Priced(cny42),
        };
        assert_eq!(sent_s, want_s);

        let r_json = serde_json::to_string(&ReleaseHoldResponse {
            hold_id: "h-3".to_owned(),
        })?;
        let (out, calls) = ops(vec![l200(), http_json(200, &r_json)], release_cmd("h-3"))?;
        assert_eq!((out?, calls.len()), (r_json, 2));
        assert_eq!(calls[0].1, b"{}");
        check(&calls[0], "/ops/admin/v1/holds");
        check(&calls[1], "/ops/admin/v1/holds/release");
        let sent_r: ReleaseHoldRequest = serde_json::from_slice(&calls[1].1)?;
        assert_eq!(sent_r, ReleaseHoldRequest { hold: h3 });
        Ok(())
    }

    #[test]
    fn execute_hold_commands_handle_not_found_ambiguous_and_server_errors() -> TestResult {
        use relay_admin::ErrorBody;
        let h1 = sample_hold("h-1", "req-1", 100);
        let one = serde_json::to_string(&ListHoldsResponse {
            holds: vec![SuspendedWire::UsageUnreadable(h1.clone())],
        })?;
        let dup = serde_json::to_string(&ListHoldsResponse {
            holds: vec![
                SuspendedWire::UsageUnreadable(h1.clone()),
                SuspendedWire::ReleaseUnfinished(h1),
            ],
        })?;
        let run = |resps, cmd| serve_seq("", "tok", resps, cmd);
        let s = || settle_cmd("h-1", CurrencyCode::Usd, 10);

        let (o, c) = run(
            vec![http_json(200, &one)],
            settle_cmd("x", CurrencyCode::Usd, 10),
        )?;
        assert!(matches!(o, Err(CliError::HoldNotFound)) && c.len() == 1);
        let (o, c) = run(vec![http_json(200, r#"{"holds":[]}"#)], release_cmd("x"))?;
        assert!(matches!(o, Err(CliError::HoldNotFound)) && c.len() == 1);
        let (o, c) = run(vec![http_json(200, &dup)], release_cmd("h-1"))?;
        assert!(matches!(o, Err(CliError::AmbiguousHold)) && c.len() == 1);

        let raw_502 = b"HTTP/1.1 502 Bad\r\nContent-Length: 3\r\n\r\nbad".to_vec();
        let err_502 = run(vec![raw_502], Command::ListHolds)?.0;
        assert!(matches!(err_502, Err(CliError::Status(502))));
        let bad = vec![http_json(200, r#"{"unexpected":1}"#)];
        let err_bad = run(bad, Command::ListHolds)?.0;
        assert!(matches!(err_bad, Err(CliError::InvalidResponse)));

        let cases = [
            (false, Command::ListHolds, ErrorCode::Unauthorized),
            (false, Command::ListHolds, ErrorCode::Storage),
            (false, s(), ErrorCode::Unauthorized),
            (false, release_cmd("h-1"), ErrorCode::Storage),
            (true, s(), ErrorCode::OverdraftLimitExceeded),
            (true, s(), ErrorCode::AlreadySettled),
            (true, s(), ErrorCode::CurrencyMismatch),
            (true, release_cmd("h-1"), ErrorCode::AlreadyReleased),
        ];
        for (with_list, cmd, expected) in cases {
            let body = serde_json::to_string(&ErrorBody { code: expected })?;
            let err_resp = http_json(expected.status(), &body);
            let resps = if with_list {
                vec![http_json(200, &one), err_resp]
            } else {
                vec![err_resp]
            };
            let want = resps.len();
            let (outcome, calls) = run(resps, cmd)?;
            assert!(
                matches!(outcome, Err(CliError::Remote { status, code }) if status == expected.status() && code == expected)
            );
            assert_eq!(calls.len(), want);
        }
        Ok(())
    }

    fn confirm_pr_cmd(id: &str) -> Command {
        Command::ConfirmPriceReview {
            id: NonEmpty(id.to_owned()),
        }
    }

    fn reject_pr_cmd(id: &str) -> Command {
        Command::RejectPriceReview {
            id: NonEmpty(id.to_owned()),
        }
    }

    #[test]
    fn parse_price_review_commands_handles_valid_missing_and_invalid_args() -> TestResult {
        let (l, c, r) = (
            "list-price-reviews",
            "confirm-price-review",
            "reject-price-review",
        );
        assert!(USAGE.contains(l) && USAGE.contains(c) && USAGE.contains(r));
        assert_eq!(parse_command(&[l])?, Command::ListPriceReviews);
        assert_eq!(parse_command(&[c, "p-1"])?, confirm_pr_cmd("p-1"));
        assert_eq!(parse_command(&[r, "p-2"])?, reject_pr_cmd("p-2"));
        let bad_usage: [&[&str]; 5] = [
            &[l, "extra"],
            &[c],
            &[c, "p-1", "extra"],
            &[r],
            &[r, "p-2", "extra"],
        ];
        for bad in bad_usage {
            assert!(
                matches!(parse_command(bad), Err(CliError::Usage)),
                "{bad:?}"
            );
        }
        for bad in [[c, ""], [r, ""]] {
            assert!(matches!(
                parse_command(&bad),
                Err(CliError::InvalidArg("id"))
            ));
        }
        Ok(())
    }

    #[test]
    fn execute_price_review_commands_verify_paths_headers_and_request_bodies() -> TestResult {
        let check = |req: &RawReq, path: &str| {
            assert!(req.0.starts_with(&format!("POST {path} HTTP/1.1\r\n")));
            assert!(req.0.contains("\r\nAuthorization: Bearer tok-pr\r\n"));
            assert!(req.0.contains("\r\nContent-Type: application/json\r\n"));
        };
        let ops = |resps, cmd| serve_seq("/ops", "tok-pr", resps, cmd);

        let empty_json = serde_json::to_string(&PriceReviewList { items: vec![] })?;
        let (out, calls) = ops(vec![http_json(200, &empty_json)], Command::ListPriceReviews)?;
        assert_eq!((out?, calls.len()), (empty_json, 1));
        assert_eq!(calls[0].1, b"{}");
        check(&calls[0], "/ops/admin/v1/price-reviews");

        let list_json = serde_json::to_string(&PriceReviewList {
            items: vec![PriceReview {
                id: "p-1".to_owned(),
                state: ReviewState::Pending,
            }],
        })?;
        let (out, calls) = ops(vec![http_json(200, &list_json)], Command::ListPriceReviews)?;
        assert_eq!((out?, calls.len()), (list_json, 1));
        assert_eq!(calls[0].1, b"{}");
        check(&calls[0], "/ops/admin/v1/price-reviews");

        let conf_json = serde_json::to_string(&PriceReview {
            id: "p-1".to_owned(),
            state: ReviewState::Confirmed,
        })?;
        let (out, calls) = ops(vec![http_json(200, &conf_json)], confirm_pr_cmd("p-1"))?;
        assert_eq!((out?, calls.len()), (conf_json, 1));
        check(&calls[0], "/ops/admin/v1/price-reviews/confirm");
        let sent_c: PriceReviewAction = serde_json::from_slice(&calls[0].1)?;
        assert_eq!(sent_c, PriceReviewAction { id: "p-1".into() });

        let rej_json = serde_json::to_string(&PriceReview {
            id: "p-2".to_owned(),
            state: ReviewState::Rejected,
        })?;
        let (out, calls) = ops(vec![http_json(200, &rej_json)], reject_pr_cmd("p-2"))?;
        assert_eq!((out?, calls.len()), (rej_json, 1));
        check(&calls[0], "/ops/admin/v1/price-reviews/reject");
        let sent_r: PriceReviewAction = serde_json::from_slice(&calls[0].1)?;
        assert_eq!(sent_r, PriceReviewAction { id: "p-2".into() });
        Ok(())
    }

    #[test]
    fn execute_price_review_commands_handle_bare_404_and_server_errors() -> TestResult {
        use relay_admin::ErrorBody;
        let run = |resp, cmd| serve_seq("", "tok", vec![resp], cmd);
        let bare_404 = b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n".to_vec();
        for cmd in [confirm_pr_cmd("missing"), reject_pr_cmd("missing")] {
            let (out, calls) = run(bare_404.clone(), cmd)?;
            assert_eq!(calls.len(), 1);
            let Err(err) = out else {
                return Err("expected 404 error".into());
            };
            assert!(matches!(err, CliError::Status(404)));
            assert_eq!(err.exit_code(), ExitCode::FAILURE);
            assert_eq!(err.to_string(), "server returned HTTP 404");
        }
        let cases = [
            (Command::ListPriceReviews, ErrorCode::Unauthorized),
            (Command::ListPriceReviews, ErrorCode::Storage),
            (confirm_pr_cmd("p-1"), ErrorCode::WrongAction),
            (confirm_pr_cmd("p-1"), ErrorCode::Unauthorized),
            (confirm_pr_cmd("p-1"), ErrorCode::Storage),
            (confirm_pr_cmd("p-1"), ErrorCode::MissingPrice),
            (confirm_pr_cmd("p-1"), ErrorCode::ZeroPrice),
            (reject_pr_cmd("p-2"), ErrorCode::WrongAction),
            (reject_pr_cmd("p-2"), ErrorCode::Unauthorized),
            (reject_pr_cmd("p-2"), ErrorCode::Storage),
        ];
        for (cmd, expected) in cases {
            let body = serde_json::to_string(&ErrorBody { code: expected })?;
            let (out, calls) = run(http_json(expected.status(), &body), cmd)?;
            assert_eq!(calls.len(), 1);
            let Err(err) = out else {
                return Err("expected remote error".into());
            };
            assert!(
                matches!(err, CliError::Remote { status, code } if status == expected.status() && code == expected)
            );
            assert_eq!(err.exit_code(), ExitCode::FAILURE);
        }
        for cmd in [
            Command::ListPriceReviews,
            confirm_pr_cmd("p-1"),
            reject_pr_cmd("p-2"),
        ] {
            let bad = http_json(200, r#"{"unexpected":1}"#);
            assert!(matches!(run(bad, cmd)?.0, Err(CliError::InvalidResponse)));
        }
        Ok(())
    }

    #[test]
    fn parse_balance_and_ledger_commands() -> TestResult {
        let p = parse_command;
        let (a, u) = (|| NonEmpty("alice".into()), CurrencyCode::Usd);
        assert!(USAGE.contains("balance") && USAGE.contains("ledger"));
        assert_eq!(p(&["balance", "alice", "USD"])?, Command::Balance(a(), u));
        assert_eq!(p(&["ledger", "alice"])?, Command::Ledger(a(), 0, u64::MAX));
        let win = p(&["ledger", "alice", "10", "20"])?;
        assert_eq!(win, Command::Ledger(a(), 10, 20));
        for bad in [
            &["balance"][..],
            &["balance", "a"],
            &["balance", "a", "USD", "x"],
            &["ledger"],
            &["ledger", "a", "10"],
            &["ledger", "a", "10", "20", "30"],
        ] {
            assert!(matches!(p(bad), Err(CliError::Usage)));
        }
        for (args, field) in [
            (&["balance", "", "USD"][..], "account"),
            (&["balance", "a", "EUR"], "currency"),
            (&["ledger", ""], "account"),
            (&["ledger", "a", "x", "20"], "since"),
            (&["ledger", "a", "10", "-1"], "until"),
        ] {
            assert!(matches!(p(args), Err(CliError::InvalidArg(f)) if f == field));
        }
        Ok(())
    }

    #[test]
    fn execute_balance_and_ledger_commands_verify_wire_and_errors() -> TestResult {
        use relay_admin::{BalanceRequest, ErrorBody, LedgerQuery};
        let u = CurrencyCode::Usd;
        let ops = |resp, cmd| serve_seq("/ops", "tok-q", vec![resp], cmd);
        let bal = || Command::Balance(NonEmpty("alice".into()), u);
        let led = |s, e| Command::Ledger(NonEmpty("alice".into()), s, e);
        let bj = r#"{"amount":{"currency":"USD","minor_units":900}}"#;
        let (out, c) = ops(http_json(200, bj), bal())?;
        let head = &c[0].0;
        assert_eq!((out?, c.len()), (bj.into(), 1));
        assert!(head.starts_with("POST /ops/admin/v1/balances HTTP/1.1\r\n"));
        assert!(head.contains("\r\nAuthorization: Bearer tok-q\r\n"));
        let sb: BalanceRequest = serde_json::from_slice(&c[0].1)?;
        assert_eq!((sb.account.0.as_str(), sb.currency), ("alice", u));
        let lj = r#"{"entries":[{"reference":{"credit":"d1"},"account":{"available":"alice"},"key_id":null,"direction":"credit","amount":{"currency":"USD","minor_units":1000},"at":15}]}"#;
        let (out, c) = ops(http_json(200, lj), led(10, 20))?;
        assert_eq!((out?, c.len()), (lj.into(), 1));
        assert!(c[0].0.starts_with("POST /ops/admin/v1/ledger HTTP/1.1\r\n"));
        let sl: LedgerQuery = serde_json::from_slice(&c[0].1)?;
        assert_eq!(
            (sl.account.0.as_str(), sl.since, sl.until),
            ("alice", 10, 20)
        );
        let (out, c) = ops(http_json(200, r#"{"entries":[]}"#), led(0, u64::MAX))?;
        assert_eq!((out?, c.len()), (r#"{"entries":[]}"#.into(), 1));
        let sa: LedgerQuery = serde_json::from_slice(&c[0].1)?;
        assert_eq!((sa.since, sa.until), (0, u64::MAX));
        for (cmd, code) in [
            (bal(), ErrorCode::NotOpened),
            (bal(), ErrorCode::Unauthorized),
            (led(0, u64::MAX), ErrorCode::NotOpened),
            (led(0, u64::MAX), ErrorCode::Unauthorized),
            (led(0, u64::MAX), ErrorCode::Storage),
        ] {
            let body = serde_json::to_string(&ErrorBody { code })?;
            let (out, _) = ops(http_json(code.status(), &body), cmd)?;
            assert!(
                matches!(out, Err(CliError::Remote { status, code: c }) if status == code.status() && c == code)
            );
        }
        Ok(())
    }

    #[test]
    fn parse_and_execute_upsert_catalog_command() -> TestResult {
        use relay_admin::{CatalogStatusWire as S, ErrorBody, UpsertCatalogRequest};
        let p = parse_command;
        let ne = |v: &str| NonEmpty(v.into());
        assert!(USAGE.contains("upsert-catalog"));
        let c1 = p(&["upsert-catalog", "gpt-4o-mini", "qiniu", "listed", "16384"])?;
        assert_eq!(
            c1,
            Command::UpsertCatalog(ne("gpt-4o-mini"), ne("qiniu"), S::Listed, 16384)
        );
        let c2 = p(&["upsert-catalog", "m", "c", "delisted", "1"])?;
        assert_eq!(c2, Command::UpsertCatalog(ne("m"), ne("c"), S::Delisted, 1));
        let max_s = i64::MAX.to_string();
        assert_eq!(
            p(&["upsert-catalog", "m", "c", "listed", &max_s])?,
            Command::UpsertCatalog(ne("m"), ne("c"), S::Listed, i64::MAX.cast_unsigned())
        );
        for bad in [
            &["upsert-catalog"][..],
            &["upsert-catalog", "m", "c", "listed"],
            &["upsert-catalog", "m", "c", "listed", "1", "x"],
        ] {
            assert!(matches!(p(bad), Err(CliError::Usage)));
        }
        let over = (i64::MAX.cast_unsigned() + 1).to_string();
        for (args, field) in [
            (&["upsert-catalog", "", "c", "listed", "1"][..], "model"),
            (&["upsert-catalog", "m", "", "listed", "1"], "channel"),
            (&["upsert-catalog", "m", "c", "active", "1"], "status"),
            (
                &["upsert-catalog", "m", "c", "listed", "0"],
                "max_output_tokens",
            ),
            (
                &["upsert-catalog", "m", "c", "listed", "-1"],
                "max_output_tokens",
            ),
            (
                &["upsert-catalog", "m", "c", "listed", &over],
                "max_output_tokens",
            ),
            (
                &["upsert-catalog", "m", "c", "listed", "abc"],
                "max_output_tokens",
            ),
        ] {
            assert!(matches!(p(args), Err(CliError::InvalidArg(f)) if f == field));
        }
        let ops = |resp, cmd| serve_seq("/ops", "tok-c", vec![resp], cmd);
        let ok_json = r#"{"model":"gpt-4o-mini","channel":"qiniu","status":"listed","max_output_tokens":16384,"updated_at":1700000000000}"#;
        let (out, calls) = ops(http_json(200, ok_json), c1)?;
        assert_eq!((out?, calls.len()), (ok_json.into(), 1));
        assert!(calls[0]
            .0
            .starts_with("POST /ops/admin/v1/catalog HTTP/1.1\r\n"));
        assert!(calls[0].0.contains("\r\nAuthorization: Bearer tok-c\r\n"));
        let sent: UpsertCatalogRequest = serde_json::from_slice(&calls[0].1)?;
        assert_eq!(
            (
                sent.model.as_str(),
                sent.channel.as_str(),
                sent.status,
                sent.max_output_tokens
            ),
            ("gpt-4o-mini", "qiniu", S::Listed, 16384)
        );
        let u401 = serde_json::to_string(&ErrorBody {
            code: ErrorCode::Unauthorized,
        })?;
        let (out, _) = ops(http_json(401, &u401), c2)?;
        assert!(matches!(
            out,
            Err(CliError::Remote {
                status: 401,
                code: ErrorCode::Unauthorized
            })
        ));
        let raw_400 = b"HTTP/1.1 400 Bad\r\nContent-Length: 0\r\n\r\n".to_vec();
        let cmd3 = Command::UpsertCatalog(ne("m"), ne("c"), S::Listed, 1);
        assert!(matches!(ops(raw_400, cmd3)?.0, Err(CliError::Status(400))));
        Ok(())
    }
}
