\echo S1 server spelling counts per pair: pair|side|live md notes|other rows|chunk rows
WITH p(n,side,pre) AS (VALUES
 (1,'A','02_Projects/Passive Income Portfolio/TrendyBuys4u Etsy Automation/research/'),
 (1,'B','02_Projects/Passive Income Portfolio/TrendyBuys4u Etsy Automation/Research/'),
 (2,'A','02_Projects/Lattice/lattice-model-agency/Reviews/'),
 (2,'B','02_Projects/Lattice/lattice-model-agency/reviews/'),
 (3,'A','02_Projects/Lattice/Pitboss/Memory/_next_session_prompt.pitboss.md'),
 (3,'B','02_Projects/Lattice/Pitboss/Memory/_next_session_prompt.Pitboss.md'),
 (4,'A','02_Projects/Lattice/Pitboss/Memory/_session_summary.pitboss.md'),
 (4,'B','02_Projects/Lattice/Pitboss/Memory/_session_summary.Pitboss.md'),
 (5,'A','02_Projects/Protocols/reviews/'),
 (5,'B','02_Projects/Protocols/Reviews/'))
SELECT p.n, p.side,
 count(*) FILTER (WHERE v.path LIKE '%.md' AND v.path NOT LIKE '%#chunk\_%'),
 count(*) FILTER (WHERE v.path IS NOT NULL AND v.path NOT LIKE '%.md' AND v.path NOT LIKE '%#chunk\_%'),
 count(*) FILTER (WHERE v.path LIKE '%#chunk\_%')
FROM p LEFT JOIN public.vault_notes v ON starts_with(v.path, p.pre) GROUP BY 1,2 ORDER BY 1,2;
\echo S2 every folder on the server with more than one spelling (live md): spellings
WITH n AS (SELECT string_to_array(path,'/') a FROM public.vault_notes WHERE path LIKE '%.md' AND path NOT LIKE '%#chunk\_%'),
 d AS (SELECT DISTINCT array_to_string(a[1:i],'/') f FROM n, generate_series(1, cardinality(a)-1) i)
SELECT string_agg(f,' <> ' ORDER BY f COLLATE "C") FROM d GROUP BY lower(f) HAVING count(*)>1 ORDER BY lower(f) COLLATE "C" LIMIT 60;
\echo S3 notes that differ only in case (0 expected, the index forbids it)
SELECT count(*) FROM (SELECT 1 FROM public.vault_notes WHERE path LIKE '%.md' AND path NOT LIKE '%#chunk\_%' GROUP BY lower(path) HAVING count(*)>1) x;
\echo S4 open delete records: all|with a live note at another spelling|of those in pairs 1 to 5
WITH t AS (SELECT DISTINCT path FROM public.vault_deleted_notes WHERE restored_at IS NULL),
 l AS (SELECT path, lower(path) lp FROM public.vault_notes WHERE path LIKE '%.md' AND path NOT LIKE '%#chunk\_%'),
 h AS (SELECT t.path FROM t JOIN l ON l.lp=lower(t.path) AND l.path<>t.path
       WHERE NOT EXISTS (SELECT 1 FROM l l2 WHERE l2.path=t.path))
SELECT (SELECT count(*) FROM t), count(*),
 count(*) FILTER (WHERE lower(path) ~ '^02_projects/(passive income portfolio/trendybuys4u etsy automation/research/|lattice/lattice-model-agency/reviews/|lattice/pitboss/memory/_(next_session_prompt|session_summary)\.pitboss\.md$|protocols/reviews/)') FROM h;
\echo S6 other rows (not md, not canvas, not chunks): total|without change number|under _resources|under any _attachments
SELECT count(*), count(*) FILTER (WHERE change_seq IS NULL), count(*) FILTER (WHERE path LIKE '\_resources/%'), count(*) FILTER (WHERE path LIKE '%/\_attachments/%' OR path LIKE '\_attachments/%')
FROM public.vault_notes WHERE path NOT LIKE '%.md' AND path NOT LIKE '%.canvas' AND path NOT LIKE '%#chunk\_%';
\echo S7 blob lane tables: attachments|blobs|bytes
SELECT (SELECT count(*) FROM public.vault_attachments), count(*), coalesce(sum(size_bytes),0) FROM public.vault_blobs;
\echo S8 clients not revoked, no id and no host: position|mode|pull_attachments|fetch policy|version|seen in 24 h
SELECT row_number() OVER (ORDER BY materializer_mode, daemon_version, coalesce(last_event_at,'epoch'::timestamptz)), materializer_mode, pull_attachments, left(attachment_fetch_policy::text,160), coalesce(daemon_version,'none'), coalesce(last_event_at > now()-interval '24 hours', false)
FROM public.vault_subscribers WHERE revoked_at IS NULL ORDER BY 1;
\echo S5 mentions of the names that go, in live md notes: pair|top folders|notes|notes with a clickable link
SET statement_timeout=180000;
WITH v AS MATERIALIZED (SELECT path, body FROM public.vault_notes WHERE path LIKE '%.md' AND path NOT LIKE '%#chunk\_%'
   AND body ~ 'Etsy Automation/Research/|lattice-model-agency/reviews/|_next_session_prompt\.Pitboss|_session_summary\.Pitboss|Protocols/Reviews/'),
 k(n,s) AS (VALUES (1,'TrendyBuys4u Etsy Automation/Research/'),(2,'lattice-model-agency/reviews/'),(3,'_next_session_prompt.Pitboss'),(4,'_session_summary.Pitboss'),(5,'Protocols/Reviews/'))
SELECT k.n, split_part(v.path,'/',1)||'/'||split_part(v.path,'/',2)||'/'||CASE WHEN split_part(v.path,'/',4)<>'' THEN split_part(v.path,'/',3) ELSE '-' END, count(*),
 count(*) FILTER (WHERE v.body ~ ('\[\[[^]|]*'||replace(k.s,'.','\.')))
FROM v JOIN k ON strpos(v.body,k.s)>0 GROUP BY 1,2 ORDER BY 1,3 DESC,2;
\echo SQL-END
