CREATE TABLE IF NOT EXISTS relay_local_review_events (
    account text NOT NULL,
    request text NOT NULL,
    trace uuid NOT NULL REFERENCES relay_attempts(trace),
    action text NOT NULL CHECK (action IN ('pending_review', 'verified', 'released', 'settled')),
    held_amount bigint NOT NULL CHECK (held_amount >= 0),
    currency text NOT NULL,
    deadline_ms bigint NOT NULL,
    verified_amount bigint CHECK (verified_amount > 0 AND verified_amount <= held_amount),
    CHECK ((action = 'verified') = (verified_amount IS NOT NULL)),
    actor text NOT NULL DEFAULT current_user,
    occurred_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (account, request, action),
    FOREIGN KEY (account, request) REFERENCES holds(account, request)
);
CREATE OR REPLACE TRIGGER relay_preserve_reviews
    BEFORE UPDATE OR DELETE OR TRUNCATE ON relay_local_review_events
    FOR EACH STATEMENT EXECUTE FUNCTION burncloud_reject_ledger_mutation();
ALTER TABLE relay_local_review_events ENABLE ALWAYS TRIGGER relay_preserve_reviews;
DROP TRIGGER IF EXISTS relay_lease_reviews ON relay_local_review_events;
CREATE CONSTRAINT TRIGGER relay_lease_reviews AFTER INSERT ON relay_local_review_events
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION relay_enforce_instance_lease();

CREATE OR REPLACE VIEW relay_open_local_reviews AS
    SELECT h.account, h.request, d.trace, 'pending_review' AS action, h.amount AS held_amount,
           h.currency, h.created_at + 86400000 AS deadline_ms
    FROM holds h JOIN relay_dispatches d USING (account, request, hold_token)
    JOIN relay_attempts a USING (account, request, trace)
    LEFT JOIN hold_settlement_contexts c USING (account, request)
    WHERE h.state = 'open' AND a.local_probe IS NOT NULL
      AND (d.unreadable OR c.basis_id IS NOT NULL) AND c.resolved_amount IS NULL;

CREATE OR REPLACE FUNCTION relay_audit_review() RETURNS trigger
    LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
BEGIN
    IF TG_TABLE_NAME = 'holds' THEN
        IF NEW.state = 'settled' AND EXISTS (
            SELECT FROM relay_local_review_events e
            WHERE e.account = OLD.account AND e.request = OLD.request AND e.action = 'pending_review'
              AND NOT EXISTS (
                  SELECT FROM relay_local_review_events v
                  JOIN hold_settlement_contexts c USING (account, request)
                  WHERE v.account = e.account AND v.request = e.request AND v.trace = e.trace
                    AND v.action = 'verified' AND c.resolved_amount = v.verified_amount
              )
        ) THEN
            RAISE EXCEPTION 'unverified local settlement';
        END IF;
        INSERT INTO relay_local_review_events(account, request, trace, action, held_amount, currency, deadline_ms)
            SELECT account, request, trace, NEW.state, held_amount, currency, deadline_ms
            FROM relay_local_review_events
            WHERE account = OLD.account AND request = OLD.request AND action = 'pending_review';
    ELSE
        INSERT INTO relay_local_review_events(account, request, trace, action, held_amount, currency, deadline_ms)
            SELECT * FROM relay_open_local_reviews
            WHERE account = NEW.account AND request = NEW.request
            ON CONFLICT DO NOTHING;
    END IF;
    RETURN NULL;
END; $$;

CREATE OR REPLACE TRIGGER relay_review_context
    AFTER INSERT ON hold_settlement_contexts FOR EACH ROW WHEN (NEW.resolved_amount IS NULL)
    EXECUTE FUNCTION relay_audit_review();
CREATE OR REPLACE TRIGGER relay_review_fallback
    AFTER UPDATE OF unreadable ON relay_dispatches FOR EACH ROW WHEN (NEW.unreadable)
    EXECUTE FUNCTION relay_audit_review();
CREATE OR REPLACE TRIGGER relay_review_final
    AFTER UPDATE OF state ON holds FOR EACH ROW WHEN (OLD.state = 'open' AND NEW.state <> 'open')
    EXECUTE FUNCTION relay_audit_review();

CREATE OR REPLACE FUNCTION relay_verify_review() RETURNS trigger
    LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
DECLARE
    review relay_local_review_events;
BEGIN
    SELECT * INTO review FROM relay_local_review_events
        WHERE account = OLD.account AND request = OLD.request AND action = 'pending_review';
    IF NOT FOUND THEN
        RETURN NULL;
    END IF;
    IF OLD.trace <> review.trace OR review.deadline_ms <= floor(extract(epoch FROM clock_timestamp())*1000) THEN
        RAISE EXCEPTION 'stale local review evidence';
    END IF;
    INSERT INTO relay_local_review_events(account, request, trace, action, held_amount, currency, deadline_ms, verified_amount)
        VALUES (review.account, review.request, review.trace, 'verified', review.held_amount,
                review.currency, review.deadline_ms, (OLD.payload::jsonb->>'amount')::bigint);
    RETURN NULL;
END; $$;
CREATE OR REPLACE TRIGGER relay_verified_meter
    AFTER DELETE ON relay_meter_receipts FOR EACH ROW EXECUTE FUNCTION relay_verify_review();

CREATE OR REPLACE FUNCTION relay_review_amount() RETURNS trigger
    LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
BEGIN
    IF EXISTS (
        SELECT FROM relay_local_review_events e
        WHERE e.account = NEW.account AND e.request = NEW.request AND e.action = 'pending_review'
          AND NOT EXISTS (
              SELECT FROM relay_local_review_events v JOIN relay_dispatches d USING (account, request, trace)
              WHERE v.account = e.account AND v.request = e.request AND v.trace = e.trace
                AND v.action = 'verified' AND NEW.resolved_amount = v.verified_amount
          )
    ) THEN
        RAISE EXCEPTION 'local review requires a matching meter receipt';
    END IF;
    RETURN NULL;
END; $$;
CREATE OR REPLACE TRIGGER relay_require_review_evidence
    AFTER INSERT OR UPDATE OF resolved_amount ON hold_settlement_contexts
    FOR EACH ROW WHEN (NEW.resolved_amount IS NOT NULL) EXECUTE FUNCTION relay_review_amount();
