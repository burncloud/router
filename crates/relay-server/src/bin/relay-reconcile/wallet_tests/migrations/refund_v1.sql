CREATE TABLE billing_refund_orders (
    refund_id text PRIMARY KEY CHECK (refund_id ~ '^[A-Za-z0-9_-]{1,96}$'),
    account text NOT NULL, credit_id text NOT NULL, payment_id text NOT NULL,
    currency text NOT NULL CHECK(currency='usd'),
    amount bigint NOT NULL CHECK(amount>0 AND amount%10000000=0),
    owner text NOT NULL CHECK(owner ~ '^[A-Za-z0-9_.-]{1,96}$'),
    opened_at bigint NOT NULL CHECK(opened_at>=0),
    due_at bigint NOT NULL CHECK(due_at>opened_at),
    FOREIGN KEY(account,credit_id) REFERENCES credits(account,credit_id)
);
CREATE INDEX billing_refund_source ON billing_refund_orders(account,credit_id);
CREATE TABLE billing_refund_results (
    refund_id text PRIMARY KEY REFERENCES billing_refund_orders,
    provider_ref text UNIQUE NOT NULL CHECK(provider_ref ~ '^re_[A-Za-z0-9_]{1,96}$'),
    status text NOT NULL CHECK(status IN ('succeeded','failed')),
    resolved_at bigint NOT NULL CHECK(resolved_at>=0)
);
CREATE TABLE billing_refund_events (
    event_id text PRIMARY KEY CHECK(event_id ~ '^evt_[A-Za-z0-9_]{1,96}$'),
    refund_id text NOT NULL REFERENCES billing_refund_results
);
CREATE INDEX billing_refund_notices ON billing_refund_events(refund_id);
CREATE TABLE billing_refund_entries (
    refund_id text NOT NULL REFERENCES billing_refund_orders,
    terminal boolean NOT NULL, account_kind text NOT NULL, account_id text,
    direction text NOT NULL CHECK(direction IN ('credit','debit')),
    currency text NOT NULL CHECK(currency='usd'), amount bigint NOT NULL CHECK(amount>0),
    at bigint NOT NULL CHECK(at>=0),
    PRIMARY KEY(refund_id,terminal,direction),
    CHECK((account_kind='funding' AND account_id IS NULL) OR
          (account_kind IN ('available','held') AND account_id IS NOT NULL))
);
DO $$
DECLARE tab text;
BEGIN
    FOREACH tab IN ARRAY ARRAY['billing_refund_orders','billing_refund_results',
                                'billing_refund_events','billing_refund_entries'] LOOP
        EXECUTE format('CREATE TRIGGER preserve_refund BEFORE UPDATE OR DELETE OR TRUNCATE ON %I
            FOR EACH STATEMENT EXECUTE FUNCTION burncloud_reject_ledger_mutation()',tab);
        EXECUTE format('ALTER TABLE %I ENABLE ALWAYS TRIGGER preserve_refund',tab);
    END LOOP;
END $$;

CREATE VIEW billing_refundable_credits AS
SELECT c.account,c.credit_id,c.currency,c.amount,c.at,p.id AS payment_id
FROM credits c JOIN console_stripe_payments p ON p.account=c.account AND p.credit_id=c.credit_id
WHERE p.status='credited' AND p.credited_at IS NOT NULL AND p.amount_nanos=c.amount
  AND p.amount_cents::numeric*10000000=c.amount AND c.currency='usd'
  AND c.credit_id='stripe-'||p.session_id AND p.session_id ~ '^cs_(test|live)_[A-Za-z0-9_]+$'
  AND EXISTS(SELECT FROM console_stripe_events WHERE payment_id=p.id)
  AND NOT EXISTS(SELECT FROM credits d WHERE d.credit_id=c.credit_id AND d.account<>c.account)
  AND (SELECT count(*)=2 AND count(*) FILTER(WHERE e.currency=c.currency AND e.amount=c.amount
       AND e.at=c.at AND e.entry_key IS NULL AND e.basis_id IS NULL
       AND ((e.account_kind='available' AND e.account_id=c.account AND e.direction='credit')
        OR (e.account_kind='funding' AND e.account_id IS NULL AND e.direction='debit')))=2
       AND count(DISTINCT e.direction)=2 FROM entries e
       WHERE e.reference_kind='credit' AND e.reference=c.credit_id);

CREATE VIEW billing_refund_status AS
SELECT o.*,coalesce(r.status,'pending') AS status,r.provider_ref,r.resolved_at,
    r.refund_id IS NULL AND o.due_at<=floor(extract(epoch FROM transaction_timestamp())*1000) AS overdue
FROM billing_refund_orders o LEFT JOIN billing_refund_results r USING(refund_id);
CREATE VIEW billing_refund_expected AS
SELECT s.refund_id,v.terminal,v.kind AS account_kind,v.holder AS account_id,
       v.side AS direction,s.currency,s.amount,v.at
FROM billing_refund_status s CROSS JOIN LATERAL (VALUES
    (false,'available',s.account,'debit',s.opened_at),
    (false,'held',s.account,'credit',s.opened_at),
    (true,'held',s.account,'debit',s.resolved_at),
    (true,CASE WHEN s.status='failed' THEN 'available' ELSE 'funding' END,
          CASE WHEN s.status='failed' THEN s.account END,'credit',s.resolved_at)
) v(terminal,kind,holder,side,at) WHERE v.at IS NOT NULL;

CREATE VIEW billing_refund_issues AS
WITH drift AS (
    (TABLE billing_refund_expected EXCEPT ALL TABLE billing_refund_entries)
    UNION ALL (TABLE billing_refund_entries EXCEPT ALL TABLE billing_refund_expected)
)
SELECT refund_id,'entry' AS reason FROM drift
UNION SELECT refund_id,'overdue' FROM billing_refund_status WHERE overdue
UNION SELECT s.refund_id,'source' FROM billing_refund_status s
LEFT JOIN billing_refundable_credits c USING(account,credit_id,payment_id,currency)
WHERE c.credit_id IS NULL OR s.opened_at<c.at OR s.resolved_at<s.opened_at
   OR (s.resolved_at IS NOT NULL AND NOT EXISTS(
       SELECT FROM billing_refund_events WHERE refund_id=s.refund_id))
   OR c.amount<(SELECT sum(amount) FROM billing_refund_status t
       WHERE t.account=s.account AND t.credit_id=s.credit_id AND t.status<>'failed');

CREATE VIEW billing_wallet_journal AS
SELECT reference,reference_kind,account_kind,account_id,entry_key,direction,currency,amount,at,basis_id FROM entries
UNION ALL SELECT refund_id,'refund',account_kind,account_id,NULL,direction,currency,amount,at,NULL
FROM billing_refund_entries;
CREATE VIEW billing_refund_schema AS SELECT 1 AS version;
