-- One test follower for the fault runs (pulsesync-backend#141): a staff user
-- following every eval and evalb ward, with one FCM token, so each alert for
-- a simulated patient has exactly one recipient. The alert service runs in
-- dry run (no FCM key), so nothing is sent: it logs "push not sent (dry
-- run)" once per push, with the alert's ID, which fault.sh counts to find
-- duplicate pushes. Safe to re-run. Remove it with the test patients
-- (../README.md, Reproducing).
--
-- From pulsesync-backend, with the stack up:
--   docker compose -f infra/docker-compose.yml exec -T timescaledb-1 \
--     sh /etc/patroni/psql.sh -v ON_ERROR_STOP=1 -q < <this file>
BEGIN;
INSERT INTO staff (uid, email, role) VALUES ('bench-follower', 'bench-follower@invalid', 'viewer')
  ON CONFLICT (uid) DO NOTHING;
INSERT INTO follows (user_id, ward)
  SELECT 'bench-follower', w FROM (VALUES
    ('eval-ward-01'), ('eval-ward-02'), ('eval-ward-03'), ('eval-ward-04'),
    ('evalb-ward-01'), ('evalb-ward-02'), ('evalb-ward-03'), ('evalb-ward-04')) AS v(w)
  ON CONFLICT DO NOTHING;
INSERT INTO fcm_tokens (token, user_id, platform) VALUES ('bench-dry-run-token', 'bench-follower', 'ANDROID')
  ON CONFLICT (token) DO UPDATE SET last_seen_at = now();
COMMIT;
