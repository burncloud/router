CREATE TABLE IF NOT EXISTS relay_prepaid_admissions (
    account text NOT NULL,
    request text NOT NULL,
    hold_token text NOT NULL,
    hold_key text NOT NULL,
    admitted_at timestamptz NOT NULL,
    max_output bigint NOT NULL,
    account_policy jsonb NOT NULL,
    key_policy jsonb NOT NULL,
    PRIMARY KEY(account, request),
    FOREIGN KEY(account, request) REFERENCES holds(account, request)
);
CREATE INDEX IF NOT EXISTS relay_prepaid_window ON relay_prepaid_admissions(account, admitted_at);
CREATE OR REPLACE TRIGGER relay_keep_admission BEFORE UPDATE OR DELETE OR TRUNCATE ON relay_prepaid_admissions
    FOR EACH STATEMENT EXECUTE FUNCTION relay_preserve_attempt();

CREATE OR REPLACE FUNCTION relay_prepaid_admit() RETURNS trigger
    LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
DECLARE
    customer relay_prepaid_limits;
    api relay_prepaid_limits;
    stamp timestamptz;
    cutoff bigint;
    recent bigint;
    key_recent bigint;
    active bigint;
    key_active bigint;
    reserved numeric;
    key_reserved numeric;
    paid numeric;
    key_paid numeric;
BEGIN
    IF NEW.currency <> 'usd' OR NEW.state <> 'open' THEN RETURN NEW; END IF;
    SELECT * INTO customer FROM relay_prepaid_limits
        WHERE account=NEW.account AND scope_key='' FOR SHARE;
    IF NOT FOUND THEN RETURN NEW; END IF;
    SELECT * INTO api FROM relay_prepaid_limits
        WHERE account=NEW.account AND scope_key IN ('*', NEW.hold_key)
        ORDER BY (scope_key=NEW.hold_key) DESC LIMIT 1 FOR SHARE;
    IF NOT FOUND OR NEW.hold_key IN ('','*') THEN
        RAISE EXCEPTION USING ERRCODE='BC402', MESSAGE='missing prepaid key limit';
    END IF;
    stamp := clock_timestamp();
    cutoff := floor(extract(epoch FROM stamp - interval '24 hours') * 1000)::bigint;

    SELECT count(*),count(*) FILTER(WHERE hold_key=NEW.hold_key)
        INTO recent,key_recent FROM relay_prepaid_admissions
        WHERE account=NEW.account AND admitted_at>stamp-interval '60 seconds';
    SELECT count(*), count(*) FILTER(WHERE hold_key=NEW.hold_key),
           coalesce(sum(amount),0), coalesce(sum(amount) FILTER(WHERE hold_key=NEW.hold_key),0)
        INTO active,key_active,reserved,key_reserved FROM holds
        WHERE account=NEW.account AND currency=NEW.currency AND state='open';
    IF recent>=customer.rpm OR key_recent>=api.rpm
       OR active>customer.concurrency OR key_active>api.concurrency THEN
        RAISE EXCEPTION USING ERRCODE='BC429', MESSAGE='prepaid rate or concurrency limit';
    END IF;

    WITH amounts AS (
        SELECT entry_key, CASE WHEN account_kind='held' THEN amount ELSE -amount END AS net
        FROM entries WHERE account_id=NEW.account AND currency=NEW.currency
            AND reference_kind='request' AND at>=cutoff
            AND ((account_kind='held' AND direction='debit')
              OR (account_kind='available' AND direction='credit'))
    )
    SELECT coalesce(sum(net),0), coalesce(sum(net) FILTER(WHERE entry_key=NEW.hold_key),0)
        INTO paid,key_paid FROM amounts;
    IF paid<0 OR key_paid<0 OR paid+reserved>customer.budget_24h
       OR key_paid+key_reserved>api.budget_24h THEN
        RAISE EXCEPTION USING ERRCODE='BC402', MESSAGE='prepaid budget limit';
    END IF;
    INSERT INTO relay_prepaid_admissions VALUES(NEW.account,NEW.request,NEW.hold_token,
        NEW.hold_key,stamp,least(customer.max_output,api.max_output),to_jsonb(customer),to_jsonb(api));
    RETURN NEW;
END $$;
CREATE OR REPLACE TRIGGER relay_prepaid_check AFTER INSERT ON holds
    FOR EACH ROW EXECUTE FUNCTION relay_prepaid_admit();
