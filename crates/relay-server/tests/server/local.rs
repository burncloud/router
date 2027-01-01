//! Two synthetic loopback services. Any request reaching the cheap service for
//! the protected public ID is a failure, even when the client sees an error.
use super::{
    exchange, fixtures, get_req, post_json_ok, post_json_req, secret, sha256_hex,
    start_database_child, wait_exit, LeaseProcessFixture, Reap, TempFile,
};
use axum::body::Body;
use axum::http::StatusCode;
use axum::routing::{get, post};
use relay_admin::{CREDIT, ISSUE_KEY, OPEN_ACCOUNT, REVOKE_KEY, UPSERT_CATALOG};
use relay_server::chat::{CHAT_COMPLETIONS_PATH as CHAT, MODELS_PATH as MODELS};
use serde_json::{json, Value};
use sqlx::PgPool;
use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::process::Stdio;
use std::sync::atomic::{AtomicU16, AtomicUsize, Ordering::SeqCst};
use std::sync::Arc;

const BODY: &str =
    r#"{"model":"pilot","max_tokens":16,"messages":[{"role":"user","content":"7 * 8"}]}"#;
const ANSWER: &str = r#"{"id":"chatcmpl-pilot","model":"loaded","object":"chat.completion","choices":[{"message":{"content":"56","role":"assistant"},"finish_reason":"stop","index":0}],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15,"prompt_tokens_details":{"cached_tokens":0},"completion_tokens_details":{}}}"#;

struct Endpoint {
    url: String,
    hits: Arc<AtomicUsize>,
    status: Arc<AtomicU16>,
    task: tokio::task::JoinHandle<()>,
}

impl Endpoint {
    async fn start(alias: &'static str) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}{CHAT}", listener.local_addr().unwrap());
        let hits = Arc::new(AtomicUsize::new(0));
        let status = Arc::new(AtomicU16::new(200));
        let (count, reply) = (hits.clone(), status.clone());
        let app = axum::Router::new()
            .route(
                MODELS,
                get(|| async { r#"{"ready":true,"data":[{"id":"loaded"}]}"# }),
            )
            .route(
                CHAT,
                post(move |body: String| async move {
                    count.fetch_add(1, SeqCst);
                    let request = serde_json::from_str::<Value>(&body).unwrap();
                    assert_eq!(request["model"], alias);
                    if alias == "loaded" {
                        assert_eq!(
                            request["max_tokens"],
                            if body.contains("sample-a") { 21 } else { 16 }
                        );
                        assert!(request.get("max_completion_tokens").is_none());
                    }
                    if request["stream"] == true {
                        assert_eq!(request["stream_options"]["include_usage"], true);
                        return (
                            StatusCode::OK,
                            [
                                ("content-type", "text/event-stream"),
                                ("connection", "close"),
                            ],
                            events(&request),
                        );
                    }
                    let answer = if body.contains("wrong-alias") {
                        ANSWER.replace("loaded", "unknown")
                    } else {
                        ANSWER.to_owned()
                    };
                    (
                        StatusCode::from_u16(reply.load(SeqCst)).unwrap(),
                        [
                            ("content-type", "application/json"),
                            ("connection", "close"),
                        ],
                        Body::from(answer),
                    )
                }),
            );
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self {
            url,
            hits,
            status,
            task,
        }
    }
}

async fn seed(addr: SocketAddr, token: &str) -> String {
    let adm = format!("Bearer {token}");
    for (path, body) in [
        (OPEN_ACCOUNT.path, r#"{"account":"alice","currency":"USD"}"#),
        (
            CREDIT.path,
            r#"{"account":"alice","credit_id":"test","amount":{"currency":"USD","minor_units":1000000}}"#,
        ),
    ] {
        post_json_ok::<Value>(addr, path, &adm, body).await.unwrap();
    }
    for (model, channel) in [
        ("pilot", "a-cheap"),
        ("pilot", "z-local"),
        ("other", "a-cheap"),
    ] {
        let row =
            json!({"model":model,"channel":channel,"status":"listed","max_output_tokens":100});
        post_json_ok::<Value>(addr, UPSERT_CATALOG.path, &adm, &row.to_string())
            .await
            .unwrap();
    }
    let key = post_json_ok::<Value>(addr, ISSUE_KEY.path, &adm, r#"{"account":"alice"}"#)
        .await
        .unwrap();
    format!("Bearer {}", key["plaintext"].as_str().unwrap())
}

async fn price(pool: &PgPool, model: &str, channel: &str, rate: u64) {
    let prices = relay_server::pricing::from_pool(pool.clone())
        .await
        .unwrap();
    let v = fixtures::sale_at_cost(
        fixtures::price(format!("{model}-{channel}")),
        fixtures::channel(channel),
        fixtures::model(model),
        fixtures::prices(rate, 0, rate),
        fixtures::at(1),
        fixtures::official("v1"),
        fixtures::discount("pricing:no-discount"),
    );
    prices.store().insert_selling(v).await.unwrap();
}

async fn stale_probe(pool: &PgPool) -> String {
    sqlx::query_scalar(
        "UPDATE relay_local_grants SET probe_id=gen_random_uuid(),
         heartbeat_at=clock_timestamp()-interval '31 seconds'
         WHERE model='pilot' RETURNING probe_id::text",
    )
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn check_idle_expiry(pool: &PgPool) {
    let probe = stale_probe(pool).await;
    tokio::time::timeout(super::LIMIT, async {
        while !sqlx::query_scalar::<_, bool>(
            "SELECT probe_id IS NULL AND heartbeat_at IS NULL AND EXISTS (
                SELECT FROM relay_local_alerts WHERE probe_id=$1::text::uuid
                AND reason='heartbeat' AND isolated AND trace IS NULL
             ) FROM relay_local_grants WHERE model='pilot'",
        )
        .bind(&probe)
        .fetch_one(pool)
        .await
        .unwrap()
        {
            tokio::time::sleep(super::Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("idle heartbeat sweep did not isolate the stale proof");
}

async fn grant(pool: &PgPool, binding: &Value, seconds: i32) {
    let row=sqlx::query("UPDATE relay_local_grants SET binding=$1::text::jsonb,
        expires_at=clock_timestamp()+make_interval(secs=>$2::int), revoked=FALSE WHERE model='pilot'")
        .bind(binding.to_string()).bind(seconds).execute(pool).await.unwrap();
    assert_eq!(row.rows_affected(), 1);
}

const PROVE: &str = "UPDATE relay_local_grants SET probe_id=gen_random_uuid(),
    heartbeat_at=clock_timestamp() WHERE model='pilot' RETURNING probe_id::text";

async fn prove(pool: &PgPool) -> String {
    sqlx::query_scalar(PROVE).fetch_one(pool).await.unwrap()
}

async fn check_bad_claims(addr: SocketAddr, key: &str, pool: &PgPool, binding: &Value) {
    for field in [
        "node", "gpu", "region", "sha256", "revision", "endpoint", "key_ref",
    ] {
        let mut mismatch = binding.clone();
        if matches!(field, "endpoint" | "key_ref") {
            mismatch[field] = json!("wrong");
        } else {
            mismatch["identity"][field] = json!("wrong");
        }
        grant(pool, &mismatch, 600).await;
        assert!(sqlx::query(PROVE).execute(pool).await.is_err());
        check(addr, key, false, 503).await;
    }
    grant(pool, binding, -1).await;
    check(addr, key, false, 503).await;
}

async fn check_health(token: &str, addr: SocketAddr, key: &str, pool: &PgPool, own: &Endpoint) {
    check(addr, key, false, 503).await;
    sqlx::query(
        "UPDATE relay_local_grants SET probe_id=gen_random_uuid(),
         heartbeat_at=clock_timestamp()-interval '31 seconds'",
    )
    .execute(pool)
    .await
    .unwrap();
    check(addr, key, false, 503).await;
    let beat = "UPDATE relay_local_grants SET heartbeat_at=clock_timestamp()";
    sqlx::query(beat).execute(pool).await.unwrap();
    check(addr, key, false, 503).await;
    check_idle_expiry(pool).await;
    let probe = prove(pool).await;
    sqlx::query(beat).execute(pool).await.unwrap();
    quota_checks(addr, key, pool, own).await;
    check_replies(addr, token, key, own, pool).await;
    check(addr, key, false, 503).await;
    sqlx::query(beat).execute(pool).await.unwrap();
    assert!(sqlx::query(
        "UPDATE relay_local_grants SET probe_id=$1::text::uuid,heartbeat_at=clock_timestamp()"
    )
    .bind(probe)
    .execute(pool)
    .await
    .is_err());
    check(addr, key, false, 503).await;
    prove(pool).await;
    own.task.abort();
    check(addr, key, true, 502).await;
    check(addr, key, false, 503).await;
    let alerts: Vec<(String, bool)> =
        sqlx::query_as("SELECT reason,isolated FROM relay_local_alerts ORDER BY reason")
            .fetch_all(pool)
            .await
            .unwrap();
    assert_eq!(
        alerts,
        [
            ("connection".into(), true),
            ("heartbeat".into(), true),
            ("heartbeat".into(), true),
            ("rate_limit".into(), false),
            ("upstream_5xx".into(), true)
        ]
    );
    assert!(sqlx::query("UPDATE relay_local_alerts SET isolated=false")
        .execute(pool)
        .await
        .is_err());
    prove(pool).await;
}

async fn check(addr: SocketAddr, key: &str, visible: bool, status: u16) {
    let listed = exchange(addr, &get_req(MODELS, Some(key))).await;
    assert!(
        listed.starts_with("HTTP/1.1 200") && listed.contains("\"other\""),
        "{listed}"
    );
    assert_eq!(listed.contains("\"pilot\""), visible, "{listed}");
    let result = exchange(addr, &post_json_req(CHAT, Some(key), BODY)).await;
    if status == 200 {
        assert!(result.contains(r#""model":"pilot""#), "{result}");
        assert!(!result.contains("loaded"));
        let answer: Value = serde_json::from_str(&payload(&result)).unwrap();
        assert_eq!(answer["choices"][0]["message"]["content"], "56");
        assert_eq!(answer["choices"][0]["finish_reason"], "stop");
    }
    assert!(
        result.starts_with(&format!("HTTP/1.1 {status}")),
        "expected {status}, received {result}"
    );
    if status == 403 {
        assert!(result.contains("model_not_authorized") && result.contains("permission_error"));
    }
    assert!(!result.contains("node-1"));
}

async fn check_customers(addr: SocketAddr, token: &str, key: &str, pool: &PgPool) {
    let adm = format!("Bearer {token}");
    post_json_ok::<Value>(
        addr,
        OPEN_ACCOUNT.path,
        &adm,
        r#"{"account":"bob","currency":"USD"}"#,
    )
    .await
    .unwrap();
    let issued = post_json_ok::<Value>(addr, ISSUE_KEY.path, &adm, r#"{"account":"bob"}"#)
        .await
        .unwrap();
    let other = format!("Bearer {}", issued["plaintext"].as_str().unwrap());
    check(addr, key, false, 403).await;
    sqlx::query(
        "INSERT INTO relay_local_customers(model,account,revision,expires_at,revoked)
                 VALUES('pilot','alice',1,clock_timestamp()+interval '1 hour',FALSE)",
    )
    .execute(pool)
    .await
    .unwrap();
    check(addr, key, false, 403).await;
    sqlx::query("UPDATE relay_local_customers SET revision=2, revoked=TRUE")
        .execute(pool)
        .await
        .unwrap();
    check(addr, key, false, 403).await;
    sqlx::query("UPDATE relay_local_customers SET revoked=FALSE,expires_at=clock_timestamp()-interval '1 hour'")
        .execute(pool).await.unwrap();
    check(addr, key, false, 403).await;
    sqlx::query("UPDATE relay_local_customers SET expires_at=clock_timestamp()+interval '1 hour'")
        .execute(pool)
        .await
        .unwrap();
    check(addr, &other, false, 403).await;
    check(addr, key, false, 403).await;
    sqlx::query("INSERT INTO relay_prepaid_limits VALUES ('alice','',0,100,8,45),('alice','*',100000,100,6,21)").execute(pool).await.unwrap();
}

fn payload(raw: &str) -> String {
    let (head, mut data) = raw.split_once("\r\n\r\n").unwrap();
    if !head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        return data.to_owned();
    }
    let mut output = String::new();
    loop {
        let (length, remaining) = data.split_once("\r\n").unwrap();
        let size = usize::from_str_radix(length, 16).unwrap();
        let (chunk, rest) = remaining.split_at(size);
        data = rest.strip_prefix("\r\n").unwrap();
        if size == 0 {
            assert_eq!(data, "");
            return output;
        }
        output.push_str(chunk);
    }
}

fn events(request: &Value) -> Body {
    let marker = request["messages"][0]["content"].as_str().unwrap();
    let frame = |choices: Value, usage: Value| {
        let value = json!({"object":"chat.completion.chunk","id":marker,"model":"loaded",
            "choices":choices,"usage":usage});
        format!("data: {value}\n\n")
    };
    let delta = |value: Value, reason: Value| {
        frame(
            json!([{"index":0,"delta":value,"finish_reason":reason}]),
            Value::Null,
        )
    };
    let reading: Value = serde_json::from_str(ANSWER).unwrap();
    let chunks = [
        delta(json!({"role":"assistant","content":"5"}), Value::Null),
        delta(json!({"content":"6"}), Value::Null),
        delta(json!({}), json!("stop")),
        frame(json!([]), reading["usage"].clone()),
        "data: [DONE]\n\n".to_owned(),
    ];
    Body::from_stream(futures_util::stream::iter(
        chunks.map(Ok::<_, std::convert::Infallible>),
    ))
}

async fn stream_answer(addr: SocketAddr, key: &str, include: bool) {
    let marker = if include { "sample-a" } else { "sample-b" };
    let mut input = json!({"model":"pilot","messages":[{"role":"system","content":marker},{"role":"user","content":"7 * 8"}],
        "stream":true,"stream_options":{"include_usage":include}});
    if !include {
        input["max_completion_tokens"] = json!(16);
    }
    let reply = exchange(addr, &post_json_req(CHAT, Some(key), &input.to_string())).await;
    assert!(reply.starts_with("HTTP/1.1 200"), "{reply}");
    assert!(reply
        .to_ascii_lowercase()
        .contains("content-type: text/event-stream"));
    let data = payload(&reply);
    let mut answer = String::new();
    let (mut finished, mut metered) = (false, false);
    let prefix = data.strip_suffix("data: [DONE]\n\n").unwrap();
    for event in prefix.split_terminator("\n\n") {
        let chunk: Value = serde_json::from_str(event.strip_prefix("data: ").unwrap()).unwrap();
        assert_eq!(chunk["object"], "chat.completion.chunk");
        assert_eq!(chunk["model"], "pilot");
        assert_eq!(chunk["id"], marker);
        assert_eq!(chunk.get("usage").is_some(), include);
        if !chunk["usage"].is_null() {
            assert!(finished && !metered && chunk["choices"] == json!([]));
            assert_eq!(chunk["usage"]["total_tokens"], 15);
            metered = true;
            continue;
        }
        assert!(!finished);
        let choice = &chunk["choices"][0];
        if let Some(content) = choice["delta"]["content"].as_str() {
            answer.push_str(content);
        }
        if !choice["finish_reason"].is_null() {
            assert_eq!(choice["finish_reason"], "stop");
            finished = true;
        }
    }
    assert_eq!(answer, "56");
    assert!(finished);
    assert_eq!(metered, include, "{data}");
}

async fn revoke(addr: SocketAddr, token: &str) {
    let admin = format!("Bearer {token}");
    let issued = post_json_ok::<Value>(addr, ISSUE_KEY.path, &admin, r#"{"account":"alice"}"#)
        .await
        .unwrap();
    let key = format!("Bearer {}", issued["plaintext"].as_str().unwrap());
    let list = get_req(MODELS, Some(&key));
    let reply = exchange(addr, &list).await;
    let catalog: Value = serde_json::from_str(&payload(&reply)).unwrap();
    assert_eq!(catalog["object"], "list");
    assert!(catalog["data"]
        .as_array()
        .unwrap()
        .iter()
        .any(|m| m["id"] == "pilot" && m["owned_by"] == "burncloud"));
    let payload = json!({"key_id":issued["key_id"]}).to_string();
    post_json_ok::<Value>(addr, REVOKE_KEY.path, &admin, &payload)
        .await
        .unwrap();
    for req in [list, post_json_req(CHAT, Some(&key), BODY)] {
        let denied = exchange(addr, &req).await;
        assert!(denied.starts_with("HTTP/1.1 401"), "{denied}");
        assert!(denied.contains("authentication_error"));
    }
}

async fn quota_checks(addr: SocketAddr, key: &str, pool: &PgPool, own: &Endpoint) {
    check(addr, key, true, 402).await;
    sqlx::query("UPDATE relay_prepaid_limits SET budget_24h=100000 WHERE scope_key=''")
        .execute(pool)
        .await
        .unwrap();
    let too_long = BODY.replace(":16", ":22");
    let reply = exchange(addr, &post_json_req(CHAT, Some(key), &too_long)).await;
    assert!(
        reply.starts_with("HTTP/1.1 400") && reply.contains("max_tokens_exceeds_model_limit"),
        "{reply}"
    );
    let stats:(i64,i64,i64,i64)=sqlx::query_as("SELECT available,held,(SELECT count(*) FROM holds),(SELECT count(*) FROM relay_prepaid_admissions) FROM balances WHERE account='alice'").fetch_one(pool).await.unwrap();
    assert_eq!(stats, (1_000_000, 0, 0, 0));
    assert_eq!(own.hits.load(SeqCst), 0);
}

async fn check_replies(addr: SocketAddr, token: &str, key: &str, own: &Endpoint, pool: &PgPool) {
    revoke(addr, token).await;
    tokio::join!(
        stream_answer(addr, key, true),
        stream_answer(addr, key, false)
    );
    sqlx::query("UPDATE relay_prepaid_limits SET rpm=2")
        .execute(pool)
        .await
        .unwrap();
    check(addr, key, true, 429).await;
    assert_eq!(own.hits.load(SeqCst), 2);
    sqlx::query("UPDATE relay_prepaid_limits SET rpm=100")
        .execute(pool)
        .await
        .unwrap();
    let bad = BODY.replace("7 * 8", "wrong-alias");
    let reply = exchange(addr, &post_json_req(CHAT, Some(key), &bad)).await;
    assert!(reply.starts_with("HTTP/1.1 502"), "{reply}");
    assert!(!reply.contains("unknown"));
    sqlx::query(
        "ALTER TABLE relay_pending_charges ADD CONSTRAINT fail_delivery CHECK(FALSE) NOT VALID",
    )
    .execute(pool)
    .await
    .unwrap();
    let failed = exchange(addr, &post_json_req(CHAT, Some(key), BODY)).await;
    assert!(failed.starts_with("HTTP/1.1 502"), "{failed}");
    let response: Value = serde_json::from_str(&payload(&failed)).unwrap();
    assert_eq!(response["error"]["code"], "local_delivery_unverified");
    assert!(response.get("choices").is_none() && response.get("usage").is_none());
    sqlx::query("ALTER TABLE relay_pending_charges DROP CONSTRAINT fail_delivery")
        .execute(pool)
        .await
        .unwrap();
    refuse_manual_charge(addr, token, pool).await;
    for status in [200, 429, 503] {
        own.status.store(status, SeqCst);
        check(addr, key, true, status).await;
    }
}

async fn refuse_manual_charge(addr: SocketAddr, token: &str, pool: &PgPool) {
    use relay_admin::{ListHoldsResponse, LIST_HOLDS, SETTLE_HOLD};
    let adm = format!("Bearer {token}");
    let hold = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let pending: Option<String> = sqlx::query_scalar(
                "SELECT request FROM relay_local_review_events WHERE action='pending_review'",
            )
            .fetch_optional(pool)
            .await
            .unwrap();
            if let Some(req) = pending {
                let open: ListHoldsResponse = post_json_ok(addr, LIST_HOLDS.path, &adm, "{}")
                    .await
                    .unwrap();
                if let Some(h) = open
                    .holds
                    .iter()
                    .map(relay_admin::SuspendedWire::hold)
                    .find(|h| h.request_id == req)
                {
                    break h.clone();
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let command = json!({"hold":hold, "quote":{"priced":{"currency":"USD","minor_units":135}}});
    let raw = exchange(
        addr,
        &post_json_req(SETTLE_HOLD.path, Some(&adm), &command.to_string()),
    )
    .await;
    assert!(raw.starts_with("HTTP/1.1 409"));
    let response: Value = serde_json::from_str(&payload(&raw)).unwrap();
    assert_eq!(response, json!({"code":"wrong_action"}));
    let clean: bool = sqlx::query_scalar(
        "SELECT h.state='open' AND c.resolved_amount IS NULL AND u.request IS NULL
         FROM holds h JOIN hold_settlement_contexts c USING(account,request)
         LEFT JOIN relay_console_usage u USING(account,request)
         WHERE account='alice' AND request=$1",
    )
    .bind(hold.request_id)
    .fetch_one(pool)
    .await
    .unwrap();
    assert!(clean);
}

async fn stop(mut child: Reap) {
    let pid = child.0.as_ref().unwrap().id().to_string();
    assert!(std::process::Command::new("kill")
        .args(["-TERM", &pid])
        .status()
        .unwrap()
        .success());
    assert!(wait_exit(&mut child).await.success());
}

async fn restart_with_sweep_failure(pool: &PgPool, cfg: &TempFile) -> (Reap, SocketAddr) {
    sqlx::query(
        "CREATE TRIGGER fail_sweep BEFORE UPDATE OF probe_id ON relay_local_grants
         FOR EACH STATEMENT EXECUTE FUNCTION relay_local_keep()",
    )
    .execute(pool)
    .await
    .unwrap();
    let _slot = super::database_start_slot().await;
    let mut process = super::Command::new(super::EXE)
        .arg(&cfg.0)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stderr = process.stderr.take().unwrap();
    let mut child = Reap(Some(process));
    let failed = Arc::new(tokio::sync::Notify::new());
    let signal = failed.clone();
    let _reader = tokio::task::spawn_blocking(move || {
        for line in BufReader::new(stderr).lines() {
            if line.unwrap() == "local heartbeat sweep failed" {
                signal.notify_one();
            }
        }
    });
    let addr = child.addr().await;
    tokio::time::timeout(super::LIMIT, failed.notified())
        .await
        .expect("failed heartbeat sweep went unreported");
    (child, addr)
}

#[tokio::test]
async fn local_model_never_fails_over_to_a_cheaper_external_alias() {
    let Some(db) = LeaseProcessFixture::create("local_only").await else {
        return;
    };
    let own = Endpoint::start("loaded").await;
    let other = Endpoint::start("other").await;
    let token = secret();
    let hash = TempFile::write("local-token", &sha256_hex(&token));
    let sep = if db.url.contains('?') { '&' } else { '?' };
    let base=format!(
        "[server]\nlisten='127.0.0.1:0'\n[admin]\ncredential_sha256_file='{}'\n\
         [database]\nurl='{}'\nidentity_url='{}{sep}options=-c%20search_path%3D{}'\n\
         [[channels]]\nchannel='a-cheap'\nurl='{}'\nkey_file='fixture.key'\n\
         [[models]]\nid='pilot'\nmax_output_tokens=100\ninput_minor=1\ncached_minor=0\noutput_minor=1\n\
         [[models]]\nid='other'\nmax_output_tokens=100\ninput_minor=1\ncached_minor=0\noutput_minor=1\n",
        hash.0.display(), db.scoped,db.url,db.identity,other.url);
    let sha = "a".repeat(64);
    let text=format!("{base}[[channels]]\nchannel='z-local'\nurl='{}'\nkey_file='fixture.key'\n\
          local_engine=true\nmodels={{pilot='loaded'}}\n\
          [channels.local_identity]\nnode='node-1'\ngpu='gpu-7'\nregion='us-west'\nsha256='{sha}'\nrevision=2\n",own.url);
    let cfg = TempFile::provider("local-only", &text, "test-only");
    let (child, addr) = start_database_child(&cfg).await;
    let pool = PgPool::connect(&db.scoped).await.unwrap();
    let key = seed(addr, &token).await;
    price(&pool, "other", "a-cheap", 1_000_000).await;
    price(&pool, "pilot", "a-cheap", 1_000_000).await;
    let binding = json!({"channel":"z-local","model":"pilot","alias":"loaded","endpoint":own.url,
       "key_ref":"fixture.key","identity":{"node":"node-1","gpu":"gpu-7","region":"us-west","sha256":sha,"revision":2}});
    check(addr, &key, false, 503).await;
    grant(&pool, &binding, 600).await;
    check(addr, &key, false, 503).await;
    prove(&pool).await;
    check_customers(addr, &token, &key, &pool).await;
    check(addr, &key, false, 503).await;
    price(&pool, "pilot", "z-local", 9_000_000).await;
    check_bad_claims(addr, &key, &pool, &binding).await;
    let before: i64 = sqlx::query_scalar("SELECT count(*) FROM holds")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(before, 0);
    grant(&pool, &binding, 600).await;
    check_health(&token, addr, &key, &pool, &own).await;
    sqlx::query("UPDATE relay_local_grants SET revoked=TRUE")
        .execute(&pool)
        .await
        .unwrap();
    check(addr, &key, false, 503).await;
    grant(&pool, &binding, 600).await;
    prove(&pool).await;
    sqlx::query("UPDATE catalog SET status='delisted' WHERE channel='z-local'")
        .execute(&pool)
        .await
        .unwrap();
    check(addr, &key, false, 503).await;
    assert_eq!(own.hits.load(SeqCst), 7);
    assert_eq!(other.hits.load(SeqCst), 0);
    check_local_lookup(&pool).await;
    let matched: i64 = sqlx::query_scalar(
        "SELECT count(DISTINCT trace) FROM relay_attempts
        WHERE channel='z-local' AND local_binding=$1::text::jsonb",
    )
    .bind(binding.to_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(matched, 8);
    stop(child).await;
    let usage: Vec<(i64, i64, i64, i64)> = sqlx::query_as(
        "SELECT u.input_tokens,u.cached_input_tokens,u.output_tokens,e.amount
           FROM relay_console_usage u JOIN holds h USING(account,request)
           JOIN entries e ON e.reference=u.request AND e.reference_kind='request'
          WHERE u.account='alice' AND h.state='settled'
            AND e.account_kind='revenue' AND e.direction='credit'",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(usage, [(10, 0, 5, 135); 3]);
    let without_local = TempFile::provider("local-gone", &base, "test-only");
    let (child, addr) = restart_with_sweep_failure(&pool, &without_local).await;
    check(addr, &key, false, 503).await;
    check_external_model(addr, &key, &other).await;
    stop(child).await;
    own.task.abort();
    other.task.abort();
    pool.close().await;
    db.cleanup().await;
}

async fn check_local_lookup(pool: &PgPool) {
    let required: Option<bool> = sqlx::query_scalar(
        "SELECT bool_or(lookup_required) FROM relay_dispatches WHERE channel='z-local'",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(required, Some(false));
}

async fn check_external_model(addr: SocketAddr, key: &str, other: &Endpoint) {
    assert_eq!(other.hits.load(SeqCst), 0);
    let ordinary = exchange(
        addr,
        &post_json_req(CHAT, Some(key), &BODY.replace("pilot", "other")),
    )
    .await;
    assert!(ordinary.starts_with("HTTP/1.1 200"), "{ordinary}");
    assert_eq!(other.hits.load(SeqCst), 1);
}
