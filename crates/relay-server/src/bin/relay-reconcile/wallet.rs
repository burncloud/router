//! 在同一快照对比凭证、余额、各请求的分录及全库借贷。
//! 退款扩展须整套安装。`pg_trigger.tgtype` 的 58 表示按语句执行的 BEFORE DELETE、
//! UPDATE 和 TRUNCATE 保护。核账不执行安装或修复。
use super::{Error, Verdict};
use sqlx::PgConnection;

pub(super) async fn check(db: &mut PgConnection) -> Result<Verdict, Error> {
    let prefix = if refunds_enabled(db).await? {
        REFUNDS
    } else {
        LEGACY
    };
    let query = sqlx::AssertSqlSafe(format!("{prefix} {WALLET}"));
    let (clean, document): (bool, String) = sqlx::query_as(query).fetch_one(db).await?;
    let data = serde_json::from_str(&document).map_err(|_| Error::Database)?;
    Ok(Verdict { clean, data })
}

async fn refunds_enabled(db: &mut PgConnection) -> Result<bool, Error> {
    let (present, complete, expected): (i64, i64, i64) = sqlx::query_as(
        "WITH required(name,kind) AS (VALUES
          ('billing_refund_orders','r'),('billing_refund_results','r'),
          ('billing_refund_events','r'),('billing_refund_entries','r'),
          ('billing_refundable_credits','v'),('billing_refund_status','v'),
          ('billing_refund_expected','v'),('billing_refund_issues','v'),
          ('billing_wallet_journal','v'),('billing_refund_schema','v'))
         SELECT count(c.oid), count(*) FILTER (
            WHERE c.relkind::text=r.kind AND c.relnamespace=base.relnamespace
              AND (r.kind='v' OR EXISTS (
                 SELECT FROM pg_catalog.pg_trigger t WHERE t.tgrelid=c.oid
                   AND t.tgname='preserve_refund' AND t.tgenabled='A'
                   AND t.tgtype=58 AND t.tgqual IS NULL
                   AND t.tgfoid=to_regprocedure('burncloud_reject_ledger_mutation()')))),
            count(*)
         FROM required r LEFT JOIN pg_catalog.pg_class c ON c.oid=to_regclass(r.name)
         JOIN pg_catalog.pg_class base ON base.oid='entries'::regclass",
    )
    .fetch_one(&mut *db)
    .await?;
    if present == 0 {
        return Ok(false);
    }
    if complete != expected {
        return Err(Error::Database);
    }
    let supported: bool = sqlx::query_scalar(
        "SELECT count(*)=1 AND bool_and(version IS NOT DISTINCT FROM 1) FROM billing_refund_schema",
    )
    .fetch_one(db)
    .await?;
    if !supported {
        return Err(Error::Database);
    }
    Ok(true)
}

const LEGACY: &str = "WITH journal AS (TABLE entries),
    refunds AS (SELECT account,currency,amount,NULL::text AS status FROM holds WHERE false),
    expected_refunds AS (SELECT reference AS refund_id,currency,amount,at,account_kind,account_id,
        direction FROM entries WHERE false),
    refund_issues AS (SELECT NULL::text AS reason WHERE false),";

const REFUNDS: &str = "WITH journal AS (TABLE billing_wallet_journal),
    refunds AS (TABLE billing_refund_status),
    expected_refunds AS (TABLE billing_refund_expected),
    refund_issues AS (TABLE billing_refund_issues),";

const WALLET: &str = r"activity AS (
    SELECT account_id AS account, reference AS request, currency, entry_key AS hold_key,
        sum(CASE WHEN account_kind='held' AND direction='debit' THEN amount::numeric
                 WHEN account_kind='available' AND direction='credit' THEN -amount::numeric
                 ELSE 0 END) AS net,
        min(at) FILTER (WHERE account_kind='held' AND direction='debit') AS closed_at,
        min(id) FILTER (WHERE account_kind='held' AND direction='debit') AS first_debit,
        min(basis_id) AS price
    FROM entries WHERE reference_kind='request' AND account_id IS NOT NULL
    GROUP BY account_id,reference,currency,entry_key
), tickets AS (
    SELECT h.*,a.closed_at,a.price,a.first_debit,coalesce(a.net,0::numeric) AS charged
    FROM holds h LEFT JOIN activity a USING(account,request,currency,hold_key)
), unverified AS (
    SELECT t.account,t.request FROM tickets t
    LEFT JOIN hold_settlement_contexts c USING(account,request)
    LEFT JOIN relay_console_usage u USING(account,request)
    WHERE t.state='settled' AND c.resolved_amount IS NULL AND u.request IS NULL
), invoice_errors AS (
    SELECT t.account,t.request FROM tickets t
    LEFT JOIN hold_settlement_contexts c USING(account,request)
    LEFT JOIN relay_console_usage u USING(account,request)
    LEFT JOIN settlement_bases saved ON saved.id=c.basis_id
    LEFT JOIN settlement_bases b ON b.id=t.price
    LEFT JOIN entries first ON first.id=t.first_debit
    WHERE (t.state='released' AND (c.resolved_amount IS NOT NULL
        OR u.input_tokens>0 OR u.cached_input_tokens>0 OR u.output_tokens>0))
       OR (t.state='settled' AND (
            (c.resolved_amount IS NOT NULL AND (
                 c.resolved_amount<>t.charged OR c.resolved_currency IS DISTINCT FROM t.currency
                 OR saved.id IS NULL
                 OR (b.id IS NOT NULL AND (to_jsonb(saved)-'id')<>(to_jsonb(b)-'id'))))
            OR (b.id IS NULL AND (t.amount<>0 OR t.charged<>0)
                AND (c.resolved_amount IS NOT NULL OR u.request IS NOT NULL))
            OR (t.charged>0 AND first.amount IS DISTINCT FROM t.charged)
            OR (u.request IS NOT NULL AND (
                (b.id IS NULL AND (u.input_tokens<>0 OR u.cached_input_tokens<>0 OR u.output_tokens<>0))
                OR b.selling_input_currency<>t.currency OR b.selling_cached_input_currency<>t.currency
                OR b.selling_output_currency<>t.currency OR b.selling_input<=0 OR b.selling_output<=0
                OR b.selling_cached_input>b.selling_input
                OR div(u.input_tokens::numeric*b.selling_input
                       + u.cached_input_tokens::numeric*coalesce(nullif(b.selling_cached_input,0),b.selling_input)
                       + u.output_tokens::numeric*b.selling_output + 999999,1000000)<>t.charged))
       ))
), source AS (
    SELECT c.credit_id AS reference, 'credit'::text AS reference_kind, c.currency,
        NULL::text AS entry_key, c.at, c.amount::numeric AS amount,
        v.account_kind,v.account_id,v.direction,NULL::bigint AS basis_id
    FROM credits c CROSS JOIN LATERAL (
        VALUES ('funding',NULL::text,'debit'), ('available',c.account,'credit')
    ) v(account_kind,account_id,direction)
    UNION ALL
    SELECT t.request,'request',t.currency,t.hold_key,v.at,v.amount,
        v.account_kind,v.account_id,v.direction,v.basis_id
    FROM tickets t CROSS JOIN LATERAL (
        VALUES
          (t.created_at,t.amount,'available',t.account,'debit',NULL::bigint),
          (t.created_at,t.amount,'held',t.account,'credit',NULL::bigint),
          (t.closed_at,t.charged-t.amount,'available',t.account,'debit',t.price),
          (t.closed_at,t.charged-t.amount,'held',t.account,'credit',t.price),
          (t.closed_at,t.charged,'held',t.account,'debit',t.price),
          (t.closed_at,t.charged,'revenue',NULL::text,'credit',t.price),
          (t.closed_at,t.amount-t.charged,'held',t.account,'debit',t.price),
          (t.closed_at,t.amount-t.charged,'available',t.account,'credit',t.price)
    ) v(at,amount,account_kind,account_id,direction,basis_id)
    WHERE v.amount>0 AND (v.at IS NOT NULL OR t.state<>'open')
    UNION ALL
    SELECT refund_id,'refund',currency,NULL,at,amount::numeric,account_kind,account_id,direction,NULL
    FROM expected_refunds
), actual AS (
    SELECT reference,reference_kind,currency,entry_key,at,amount::numeric,account_kind,account_id,direction,basis_id
    FROM journal
), missing AS (
    SELECT * FROM source EXCEPT ALL SELECT * FROM actual
), excess AS (
    SELECT * FROM actual EXCEPT ALL SELECT * FROM source
), positions AS (
    SELECT account_id AS account,currency,
        sum(CASE WHEN account_kind='available' THEN
            CASE WHEN direction='credit' THEN amount::numeric ELSE -amount::numeric END ELSE 0 END) AS available,
        sum(CASE WHEN account_kind='held' THEN
            CASE WHEN direction='credit' THEN amount::numeric ELSE -amount::numeric END ELSE 0 END) AS held
    FROM actual WHERE account_id IS NOT NULL GROUP BY account_id,currency
), funding AS (
    SELECT account,currency,sum(amount::numeric) AS deposited FROM credits GROUP BY account,currency
), outstanding AS (
    SELECT account,currency,sum(amount::numeric) AS held FROM (
        SELECT account,currency,CASE WHEN state='open' THEN amount ELSE 0 END AS amount FROM holds
        UNION ALL SELECT account,currency,amount FROM refunds WHERE status='pending'
    ) obligations GROUP BY account,currency
), invalid_balances AS (
    SELECT b.account FROM balances b
    FULL JOIN positions p USING(account,currency)
    FULL JOIN outstanding o USING(account,currency)
    FULL JOIN funding f USING(account,currency)
    WHERE b.account IS NULL OR b.available<>coalesce(p.available,0)
       OR b.deposited<>coalesce(f.deposited,0) OR b.held<>coalesce(o.held,0)
       OR b.held<>coalesce(p.held,0)
), totals AS (
    SELECT currency,sum(CASE WHEN direction='credit' THEN amount::numeric ELSE -amount::numeric END) AS net
    FROM actual GROUP BY currency
), checks AS (
    SELECT (SELECT count(*) FROM invoice_errors) AS settlement_errors,
           (SELECT count(*) FROM unverified) AS unverified_settlements,
           (SELECT count(*) FROM refunds WHERE status='pending') AS pending_refunds,
           (SELECT count(*) FROM refunds WHERE status='succeeded') AS completed_refunds,
           (SELECT count(*) FROM refunds WHERE status='failed') AS failed_refunds,
           (SELECT count(*) FROM actual WHERE reference_kind='refund') AS refund_entries,
           (SELECT count(*) FROM refund_issues WHERE reason='overdue') AS overdue_refunds,
           (SELECT count(*) FROM refund_issues) AS refund_errors,
           (SELECT count(*) FROM missing) AS missing_entries,
           (SELECT count(*) FROM excess) AS extra_entries,
           (SELECT count(*) FROM invalid_balances) AS invalid_balances,
           (SELECT count(*) FROM tickets WHERE charged<0 OR (state<>'settled' AND charged<>0)
               OR (state='open' AND closed_at IS NOT NULL)
               OR (state='released' AND price IS NOT NULL)) AS invalid_holds,
           (SELECT count(*) FROM totals WHERE net<>0) AS unbalanced_currencies
), outcome AS (
    SELECT c.*,c.settlement_errors=0 AND c.missing_entries=0 AND c.extra_entries=0 AND c.invalid_balances=0
       AND c.invalid_holds=0 AND c.unbalanced_currencies=0 AND c.refund_errors=0 AS balanced
    FROM checks c
)
SELECT balanced AND unverified_settlements=0, (to_jsonb(o) || jsonb_build_object(
    'action','wallet','verified',balanced AND unverified_settlements=0,'accounts',(SELECT count(*) FROM balances),
    'entries',(SELECT count(*) FROM entries),'credits',(SELECT count(*) FROM credits),
    'holds',(SELECT count(*) FROM holds),'open_holds',(SELECT count(*) FROM holds WHERE state='open'),
    'mismatch_entry_ids',coalesce((SELECT jsonb_agg(sample.id ORDER BY sample.id) FROM (
        SELECT e.id FROM entries e WHERE EXISTS (
            SELECT 1 FROM excess x WHERE x.reference=e.reference AND x.reference_kind=e.reference_kind
              AND x.currency=e.currency AND x.at=e.at AND x.amount=e.amount
              AND x.account_kind=e.account_kind AND x.direction=e.direction
              AND x.account_id IS NOT DISTINCT FROM e.account_id
              AND x.entry_key IS NOT DISTINCT FROM e.entry_key
              AND x.basis_id IS NOT DISTINCT FROM e.basis_id)
        ORDER BY e.id LIMIT 50) sample),'[]'::jsonb)))::text
FROM outcome o
";
