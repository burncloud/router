ALTER TABLE relay_local_grants
  ADD COLUMN IF NOT EXISTS registered_hash bytea,
  ADD COLUMN IF NOT EXISTS registered_by text,
  ADD COLUMN IF NOT EXISTS probe_id uuid,
  ADD COLUMN IF NOT EXISTS heartbeat_at timestamptz;

CREATE TABLE IF NOT EXISTS relay_local_probes (
    probe_id uuid PRIMARY KEY CHECK(probe_id <> '00000000-0000-0000-0000-000000000000'),
    model text NOT NULL REFERENCES relay_local_grants(model),
    binding_hash bytea NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE IF NOT EXISTS relay_local_alerts (
    event_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    probe_id uuid NOT NULL REFERENCES relay_local_probes(probe_id),
    trace uuid UNIQUE,
    reason text NOT NULL CHECK(reason IN ('heartbeat','upstream_5xx','connection','rate_limit','metering')),
    isolated boolean NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
DO $upgrade$
BEGIN
    IF EXISTS (SELECT FROM pg_constraint WHERE conrelid='relay_local_alerts'::regclass
       AND conname='relay_local_alerts_reason_check'
       AND pg_get_constraintdef(oid) NOT LIKE '%metering%') THEN
        ALTER TABLE relay_local_alerts DROP CONSTRAINT relay_local_alerts_reason_check,
            ADD CONSTRAINT relay_local_alerts_reason_check
            CHECK(reason IN ('heartbeat','upstream_5xx','connection','rate_limit','metering'));
    END IF;
END
$upgrade$;
CREATE OR REPLACE FUNCTION relay_local_keep() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'local evidence is append-only';
END $$;
CREATE OR REPLACE TRIGGER relay_keep_probe BEFORE UPDATE OR DELETE OR TRUNCATE ON relay_local_probes
    FOR EACH STATEMENT EXECUTE FUNCTION relay_local_keep();
CREATE OR REPLACE TRIGGER relay_keep_alert BEFORE UPDATE OR DELETE OR TRUNCATE ON relay_local_alerts
    FOR EACH STATEMENT EXECUTE FUNCTION relay_local_keep();

CREATE OR REPLACE FUNCTION relay_local_guard() RETURNS trigger
    LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
DECLARE
    stamp timestamptz := clock_timestamp();
    stale boolean := OLD.probe_id IS NOT NULL AND OLD.heartbeat_at <= stamp - interval '30 seconds';
BEGIN
    IF stale THEN
        INSERT INTO relay_local_alerts(probe_id,reason,isolated) VALUES (OLD.probe_id,'heartbeat',true);
    END IF;
    IF NEW.probe_id IS DISTINCT FROM OLD.probe_id AND NEW.probe_id IS NOT NULL THEN
        IF NEW.revoked OR NEW.expires_at <= stamp OR NEW.heartbeat_at IS NULL
           OR NEW.heartbeat_at > stamp OR NOT isfinite(NEW.heartbeat_at)
           OR NEW.registered_hash IS DISTINCT FROM sha256(convert_to(NEW.binding::text,'UTF8'))
           OR NOT EXISTS (SELECT FROM relay_instance_lease WHERE app_name=NEW.registered_by
                          AND expires_at > stamp)
        THEN RAISE EXCEPTION 'unregistered local proof'; END IF;
        INSERT INTO relay_local_probes(probe_id,model,binding_hash)
            VALUES(NEW.probe_id,NEW.model,NEW.registered_hash);
    ELSIF stale OR NEW.revoked OR OLD.expires_at <= stamp OR NEW.probe_id IS NULL
          OR NEW.binding IS DISTINCT FROM OLD.binding OR NEW.registered_by IS DISTINCT FROM OLD.registered_by
          OR NEW.registered_hash IS DISTINCT FROM OLD.registered_hash THEN
        NEW.probe_id := NULL;
        NEW.heartbeat_at := NULL;
    ELSIF NEW.heartbeat_at IS NULL OR NEW.heartbeat_at < OLD.heartbeat_at OR NEW.heartbeat_at > stamp THEN
        RAISE EXCEPTION 'invalid local heartbeat';
    END IF;
    RETURN NEW;
END $$;
CREATE OR REPLACE TRIGGER relay_local_guard BEFORE INSERT OR UPDATE ON relay_local_grants
    FOR EACH ROW EXECUTE FUNCTION relay_local_guard();

CREATE OR REPLACE VIEW relay_local_ready AS
    SELECT g.model, g.binding, g.probe_id
    FROM relay_local_grants g
    JOIN relay_instance_lease i ON i.app_name=g.registered_by
    JOIN relay_local_probes p ON p.probe_id=g.probe_id AND p.model=g.model
    WHERE NOT g.revoked AND g.expires_at>clock_timestamp() AND i.expires_at>clock_timestamp()
      AND g.registered_hash=sha256(convert_to(g.binding::text,'UTF8')) AND p.binding_hash=g.registered_hash
      AND g.heartbeat_at > clock_timestamp()-interval '30 seconds' AND g.heartbeat_at<=clock_timestamp();
