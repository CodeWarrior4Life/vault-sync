CREATE TABLE vault_notes(path text primary key, title text, body text default '', change_seq bigint);
CREATE TABLE vault_deleted_notes(id serial, path text, restored_at timestamptz);
CREATE TABLE vault_blobs(sha256 text primary key, size_bytes bigint);
CREATE TABLE vault_attachments(path text primary key, sha256 text);
CREATE TABLE vault_subscribers(materializer_mode text, pull_attachments boolean, attachment_fetch_policy jsonb, daemon_version text, last_event_at timestamptz, revoked_at timestamptz);
INSERT INTO vault_notes(path,body,change_seq) VALUES
('02_Projects/Passive Income Portfolio/TrendyBuys4u Etsy Automation/research/a.md','x',1),
('02_Projects/Passive Income Portfolio/TrendyBuys4u Etsy Automation/research/b.md','x',2),
('02_Projects/Passive Income Portfolio/TrendyBuys4u Etsy Automation/research/b.md#chunk_0','x',null),
('02_Projects/Passive Income Portfolio/TrendyBuys4u Etsy Automation/research/p.png','',null),
('02_Projects/Passive Income Portfolio/TrendyBuys4u Etsy Automation/Research/c.md','x',3),
('02_Projects/Lattice/lattice-model-agency/Reviews/r.md','see [[02_Projects/Passive Income Portfolio/TrendyBuys4u Etsy Automation/Research/c]]',4),
('02_Projects/Lattice/lattice-model-agency/reviews/s/t.md','plain TrendyBuys4u Etsy Automation/Research/c.md',5),
('02_Projects/Lattice/Pitboss/Memory/_next_session_prompt.pitboss.md','x',6),
('_resources/z/q.png','',null),('x/_attachments/w.pdf','',7);
INSERT INTO vault_deleted_notes(path,restored_at) VALUES
('02_Projects/Passive Income Portfolio/TrendyBuys4u Etsy Automation/Research/a.md',null),('gone/n.md',null),('02_Projects/Protocols/reviews/k.md',now());
INSERT INTO vault_blobs VALUES('aa',10); INSERT INTO vault_attachments VALUES('f.png','aa');
INSERT INTO vault_subscribers VALUES('live',true,'{"version":1,"default":"auto"}','0.4.49',now(),null),('shadow',false,'{"version":1,"default":"auto"}',null,null,null),('live',true,'{}','0.1',now(),now());
