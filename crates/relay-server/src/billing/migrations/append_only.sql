CREATE OR REPLACE FUNCTION burncloud_reject_ledger_mutation() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog AS $guard$
BEGIN
    RAISE EXCEPTION 'financial history is append only' USING ERRCODE = '55000';
END;
$guard$;

CREATE OR REPLACE TRIGGER burncloud_preserve_entries
    BEFORE UPDATE OR DELETE OR TRUNCATE ON entries
    FOR EACH STATEMENT EXECUTE FUNCTION burncloud_reject_ledger_mutation();
ALTER TABLE entries ENABLE ALWAYS TRIGGER burncloud_preserve_entries;

CREATE OR REPLACE TRIGGER burncloud_preserve_credits
    BEFORE UPDATE OR DELETE OR TRUNCATE ON credits
    FOR EACH STATEMENT EXECUTE FUNCTION burncloud_reject_ledger_mutation();
ALTER TABLE credits ENABLE ALWAYS TRIGGER burncloud_preserve_credits;

CREATE OR REPLACE TRIGGER burncloud_preserve_settlement_bases
    BEFORE UPDATE OR DELETE OR TRUNCATE ON settlement_bases
    FOR EACH STATEMENT EXECUTE FUNCTION burncloud_reject_ledger_mutation();
ALTER TABLE settlement_bases ENABLE ALWAYS TRIGGER burncloud_preserve_settlement_bases;
