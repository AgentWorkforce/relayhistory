CREATE TABLE bayside_events (
     session TEXT NOT NULL, seq INTEGER NOT NULL, epoch INTEGER NOT NULL, at INTEGER NOT NULL,
     kind TEXT NOT NULL, body TEXT NOT NULL, PRIMARY KEY (session, seq)) WITHOUT ROWID;
CREATE TABLE bayside_sessions (
     session TEXT PRIMARY KEY, tree TEXT NOT NULL, last_seq INTEGER NOT NULL, open INTEGER NOT NULL) WITHOUT ROWID;
CREATE INDEX bayside_sessions_tree ON bayside_sessions (tree, open);
CREATE TABLE bayside_leases (tree TEXT PRIMARY KEY, epoch INTEGER NOT NULL) WITHOUT ROWID;
CREATE TABLE bayside_blobs (
     key TEXT NOT NULL, part INTEGER NOT NULL, data BLOB NOT NULL, PRIMARY KEY (key, part)) WITHOUT ROWID;
CREATE TABLE bayside_media_refs (
     key TEXT NOT NULL, session TEXT NOT NULL, seq INTEGER NOT NULL, PRIMARY KEY (key, session, seq)) WITHOUT ROWID;
CREATE INDEX bayside_media_refs_event ON bayside_media_refs (session, seq);
CREATE TABLE bayside_turns (
     session TEXT NOT NULL, turn_id TEXT NOT NULL, start_seq INTEGER NOT NULL, from_seq INTEGER NOT NULL,
     end_seq INTEGER, status TEXT, view TEXT, view_seq INTEGER, PRIMARY KEY (session, turn_id)) WITHOUT ROWID;
CREATE INDEX bayside_turns_start ON bayside_turns (session, start_seq);
CREATE TABLE bayside_indexed (session TEXT PRIMARY KEY) WITHOUT ROWID;

-- A live synthetic browser task: metadata, a skill system message, one user
-- prompt, a tool call and result, and a final answer with usage.
INSERT INTO bayside_sessions VALUES ('SynthAsideTask01','SynthAsideTask01',10,0);
INSERT INTO bayside_events VALUES ('SynthAsideTask01',1,1,1797000000000,'custom','{"kind":"custom","type":"aside.session","data":{"id":"SynthAsideTask01","title":"Synthetic Aside pricing check","trigger":"{\"type\":\"user\",\"source\":\"cli\"}","model":"synthetic-model","cwd":"/synthetic/aside/task","status":"idle","projectId":null,"createdAt":1797000000000}}');
INSERT INTO bayside_events VALUES ('SynthAsideTask01',2,1,1797000000100,'custom','{"kind":"custom","type":"aside.message","data":{"role":"user","content":"Synthetic site skill instructions","kind":"site_skill","metadata":{},"timestamp":1797000000100}}');
INSERT INTO bayside_events VALUES ('SynthAsideTask01',3,1,1797000001000,'input','{"kind":"input","requestId":"req-synth-1","mode":"prompt","message":{"role":"user","content":[{"type":"text","text":"Find the synthetic Aside needle"}],"timestamp":1797000001000}}');
INSERT INTO bayside_events VALUES ('SynthAsideTask01',4,1,1797000001010,'turnStart','{"kind":"turnStart","turnId":"turn-synth-1","requestId":"req-synth-1"}');
INSERT INTO bayside_events VALUES ('SynthAsideTask01',5,1,1797000002000,'message','{"kind":"message","turnId":"turn-synth-1","message":{"role":"assistant","content":[{"type":"thinking","thinking":"Open the synthetic page.","thinkingSignature":"sig-synth"},{"type":"toolCall","id":"call_asideSynth001","name":"repl","arguments":{"code":"await openTab(\"https://example.invalid/pricing\")"}}],"api":"openai-responses","provider":"synthetic","model":"synthetic-model","usage":{"input":120,"output":30,"cacheRead":10,"cacheWrite":0,"reasoning":5,"totalTokens":160,"cost":{"input":0.001,"output":0.002,"cacheRead":0,"cacheWrite":0,"total":0.003}},"stopReason":"toolUse","timestamp":1797000002000,"responseId":"resp-synth-1"}}');
INSERT INTO bayside_events VALUES ('SynthAsideTask01',6,1,1797000003000,'message','{"kind":"message","turnId":"turn-synth-1","message":{"role":"toolResult","toolCallId":"call_asideSynth001","toolName":"repl","content":[{"type":"text","text":"Synthetic pricing page opened"}],"details":{"elapsedMs":12.5},"isError":false,"timestamp":1797000003000}}');
INSERT INTO bayside_events VALUES ('SynthAsideTask01',7,1,1797000004000,'message','{"kind":"message","turnId":"turn-synth-1","message":{"role":"assistant","content":[{"type":"text","text":"Found the synthetic Aside needle.","textSignature":"sig-text"}],"api":"openai-responses","provider":"synthetic","model":"synthetic-model","usage":{"input":200,"output":12,"cacheRead":100,"cacheWrite":0,"reasoning":0,"totalTokens":312,"cost":{"input":0.002,"output":0.001,"cacheRead":0,"cacheWrite":0,"total":0.003}},"stopReason":"stop","timestamp":1797000004000,"responseId":"resp-synth-2"}}');
INSERT INTO bayside_events VALUES ('SynthAsideTask01',8,1,1797000004010,'turnEnd','{"kind":"turnEnd","turnId":"turn-synth-1","status":"done"}');
INSERT INTO bayside_events VALUES ('SynthAsideTask01',9,1,1797000004020,'custom','{"kind":"custom","type":"aside.message","data":{"role":"turn-lifecycle","event":"finished","turnId":"turn-synth-1","timestamp":1797000004020,"source":"session_turns"}}');
INSERT INTO bayside_events VALUES ('SynthAsideTask01',10,1,1797000004030,'profile','{"kind":"profile","id":"synthetic-profile"}');

-- A deleted task: its latest event is a tombstone, so it is never admitted.
INSERT INTO bayside_sessions VALUES ('SynthAsideGone01','SynthAsideGone01',3,0);
INSERT INTO bayside_events VALUES ('SynthAsideGone01',1,1,1797000010000,'input','{"kind":"input","requestId":"req-synth-2","mode":"prompt","message":{"role":"user","content":[{"type":"text","text":"Deleted synthetic prompt"}],"timestamp":1797000010000}}');
INSERT INTO bayside_events VALUES ('SynthAsideGone01',2,1,1797000011000,'message','{"kind":"message","turnId":"turn-synth-2","message":{"role":"assistant","content":[{"type":"text","text":"Deleted synthetic answer"}],"api":"openai-responses","provider":"synthetic","model":"synthetic-model","usage":{"input":1,"output":1,"cacheRead":0,"cacheWrite":0,"totalTokens":2,"cost":{"total":0}},"stopReason":"stop","timestamp":1797000011000,"responseId":"resp-synth-3"}}');
INSERT INTO bayside_events VALUES ('SynthAsideGone01',3,2,1797000012000,'delete','{"kind":"delete"}');

-- An internal child stream with no messages is not a task.
INSERT INTO bayside_sessions VALUES ('SynthAsideTask01/.memory1','SynthAsideTask01',1,0);
INSERT INTO bayside_events VALUES ('SynthAsideTask01/.memory1',1,1,1797000005000,'custom','{"kind":"custom","type":"aside.migrated","data":{"migrator":1}}');
