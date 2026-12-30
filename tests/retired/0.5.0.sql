PRAGMA foreign_keys=OFF;
BEGIN TRANSACTION;
CREATE TABLE log_meta (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    epoch     TEXT NOT NULL CHECK (epoch <> '')
);
INSERT INTO log_meta VALUES(1,'01MAEKWKGYPGB96G6ZAC5BJJK3');
CREATE TABLE committee_heads (
    committee TEXT PRIMARY KEY,
    last_seq  INTEGER NOT NULL CHECK (last_seq > 0)
);
INSERT INTO committee_heads VALUES('ios',24);
CREATE TABLE events (
    committee TEXT    NOT NULL,
    seq       INTEGER NOT NULL CHECK (seq > 0),
    id        TEXT    NOT NULL,
    ts        TEXT    NOT NULL,
    kind      TEXT    NOT NULL,
    from_addr TEXT    NOT NULL,
    thread    INTEGER,
    body      TEXT    NOT NULL,
    envelope  TEXT    NOT NULL,
    PRIMARY KEY (committee, seq),
    UNIQUE (committee, id)
);
INSERT INTO events VALUES('ios',1,'01MAEKWKGZP2DXAWMQXSGHWJM5','2026-12-22T10:13:55.872203Z','note','senator::lead',NULL,'ready','{"seq":1,"committee":"ios","id":"01MAEKWKGZP2DXAWMQXSGHWJM5","ts":"2026-12-22T10:13:55.872203Z","kind":"note","from":"senator::lead","body":"ready"}');
INSERT INTO events VALUES('ios',2,'01MAEKWKH0V1R71CCG0SH8KS6G','2026-12-22T10:13:55.872747Z','note','senator::worker',NULL,'ready','{"seq":2,"committee":"ios","id":"01MAEKWKH0V1R71CCG0SH8KS6G","ts":"2026-12-22T10:13:55.872747Z","kind":"note","from":"senator::worker","body":"ready"}');
INSERT INTO events VALUES('ios',3,'01MAEKWKH0M9JWQECP2EXR1YKF','2026-12-22T10:13:55.873128Z','note','senator::asker',NULL,'ready','{"seq":3,"committee":"ios","id":"01MAEKWKH0M9JWQECP2EXR1YKF","ts":"2026-12-22T10:13:55.873128Z","kind":"note","from":"senator::asker","body":"ready"}');
INSERT INTO events VALUES('ios',4,'01MAEKWKH160N02XG0WF9HPTNG','2026-12-22T10:13:55.873566Z','note','senator::desk',NULL,'ready','{"seq":4,"committee":"ios","id":"01MAEKWKH160N02XG0WF9HPTNG","ts":"2026-12-22T10:13:55.873566Z","kind":"note","from":"senator::desk","body":"ready"}');
INSERT INTO events VALUES('ios',5,'01MAEKWKH1NGXEK6PCS3KEJRJC','2026-12-22T10:13:55.874128Z','note','senator::codex-assistant',NULL,'ready','{"seq":5,"committee":"ios","id":"01MAEKWKH1NGXEK6PCS3KEJRJC","ts":"2026-12-22T10:13:55.874128Z","kind":"note","from":"senator::codex-assistant","body":"ready"}');
INSERT INTO events VALUES('ios',6,'01MAEKWKH2DPSHA2EH0Y9ZRZP7','2026-12-22T10:13:55.874452Z','note','committee',NULL,'','{"seq":6,"committee":"ios","id":"01MAEKWKH2DPSHA2EH0Y9ZRZP7","ts":"2026-12-22T10:13:55.874452Z","kind":"note","from":"committee","body":"","meta":{"chair":{"senator":"lead"}}}');
INSERT INTO events VALUES('ios',7,'01MAEKWKH2DKTCSAPRA6DSW1T7','2026-12-22T10:13:55.876182Z','request','senator::codex-assistant',NULL,'review','{"seq":7,"committee":"ios","id":"01MAEKWKH2DKTCSAPRA6DSW1T7","ts":"2026-12-22T10:13:55.876182Z","kind":"request","from":"senator::codex-assistant","to":["senator::lead"],"body":"review","meta":{"delegation_budget":{"expires_at":"2100-01-01T00:00:00Z","limit":2},"execution_auth":{"authorized_by":"alice","mode":{"grant_id":"01MAEKWKH2GQGQZY8ZP3MVGXCG","kind":"personal_secretary","secretary":"codex-assistant","slot":0}}}}');
INSERT INTO events VALUES('ios',8,'01MAEKWKH2R9J9B8HR5N690BWQ','2026-12-22T10:13:55.876872Z','request','senator::codex-assistant',NULL,'review','{"seq":8,"committee":"ios","id":"01MAEKWKH2R9J9B8HR5N690BWQ","ts":"2026-12-22T10:13:55.876872Z","kind":"request","from":"senator::codex-assistant","to":["senator::lead"],"body":"review","meta":{"delegation_budget":{"expires_at":"2100-01-01T00:00:00Z","limit":2},"execution_auth":{"authorized_by":"alice","mode":{"grant_id":"01MAEKWKH2X4RFG52FV2AEASV4","kind":"personal_secretary","secretary":"codex-assistant","slot":0}}}}');
INSERT INTO events VALUES('ios',9,'01MAEKWKH2EPMT0ZGJPVPSC866','2026-12-22T10:13:55.877473Z','request','senator::codex-assistant',NULL,'review','{"seq":9,"committee":"ios","id":"01MAEKWKH2EPMT0ZGJPVPSC866","ts":"2026-12-22T10:13:55.877473Z","kind":"request","from":"senator::codex-assistant","to":["senator::lead"],"body":"review","meta":{"delegation_budget":{"expires_at":"2100-01-01T00:00:00Z","limit":2},"execution_auth":{"authorized_by":"alice","mode":{"grant_id":"01MAEKWKH219MQMVWBBVHQ10AX","kind":"personal_secretary","secretary":"codex-assistant","slot":0}}}}');
INSERT INTO events VALUES('ios',10,'01MAEKWKH614DTN1ADQRRT9AR4','2026-12-22T10:13:55.878573Z','request','senator::lead',NULL,'check','{"seq":10,"committee":"ios","id":"01MAEKWKH614DTN1ADQRRT9AR4","ts":"2026-12-22T10:13:55.878573Z","kind":"request","from":"senator::lead","to":["senator::worker"],"body":"check","meta":{"delegation":{"expires_at":"2100-01-01T00:00:00Z","parent":7,"parent_id":"01MAEKWKH2DKTCSAPRA6DSW1T7","scope":"Local request for worker","slot":0},"execution_auth":{"authorized_by":"alice","mode":{"command_id":"01MAEKWKH5WK8XGGEYF33J7513","grant_id":"01MAEKWKH2DKTCSAPRA6DSW1T7","kind":"delegated","parent":7,"slot":0,"worker":"worker"}}}}');
INSERT INTO events VALUES('ios',11,'01MAEKWKH6N4S4WCR8A13SHP5A','2026-12-22T10:13:55.878690Z','note','committee',7,'Child #10 for worker (delegated). Delegation budget at submission: 1 used, 1 remaining.','{"seq":11,"committee":"ios","id":"01MAEKWKH6N4S4WCR8A13SHP5A","ts":"2026-12-22T10:13:55.878690Z","kind":"note","from":"committee","thread":7,"body":"Child #10 for worker (delegated). Delegation budget at submission: 1 used, 1 remaining.","meta":{"delegation_usage":{"child":10,"grant_id":"01MAEKWKH2DKTCSAPRA6DSW1T7","remaining":1,"slot":0,"used":1,"worker":"worker"}}}');
INSERT INTO events VALUES('ios',12,'01MAEKWKH7FKWWWK31P2K08XT2','2026-12-22T10:13:55.879364Z','request','senator::asker',NULL,'build','{"seq":12,"committee":"ios","id":"01MAEKWKH7FKWWWK31P2K08XT2","ts":"2026-12-22T10:13:55.879364Z","kind":"request","from":"senator::asker","to":["senator::lead"],"body":"build"}');
INSERT INTO events VALUES('ios',13,'100AZ7F13YZX2V0RRWZNGAVTKA','2026-12-22T10:13:55.879955Z','note','speaker',12,'Triage: needs the person (rule request): A change request goes to the person first','{"seq":13,"committee":"ios","id":"100AZ7F13YZX2V0RRWZNGAVTKA","ts":"2026-12-22T10:13:55.879955Z","kind":"note","from":"speaker","thread":12,"body":"Triage: needs the person (rule request): A change request goes to the person first","meta":{"triage":{"p_agent":0.0,"p_needs_human":0.0,"p_unsure":0.0,"reason":"A change request goes to the person first","rule":"request","verdict":"needs_human"}}}');
INSERT INTO events VALUES('ios',14,'6HYCNXE823DY24SVADYG5W92SV','2026-12-22T10:13:55.880115Z','status','speaker',12,'A change request goes to the person first (rule request)','{"seq":14,"committee":"ios","id":"6HYCNXE823DY24SVADYG5W92SV","ts":"2026-12-22T10:13:55.880115Z","kind":"status","from":"speaker","thread":12,"body":"A change request goes to the person first (rule request)","meta":{"status":{"escalated_to":"alice","reason":"A change request goes to the person first (rule request)","state":"suspended"}}}');
INSERT INTO events VALUES('ios',15,'01MAEKWKH8NCKT429BH425FNPH','2026-12-22T10:13:55.881087Z','note','senator::alice',12,'Execution authorized for this request.','{"seq":15,"committee":"ios","id":"01MAEKWKH8NCKT429BH425FNPH","ts":"2026-12-22T10:13:55.881087Z","kind":"note","from":"senator::alice","to":["senator::lead"],"thread":12,"body":"Execution authorized for this request.","meta":{"delegation_budget":{"expires_at":"2163-01-28T16:42:10.880612Z","limit":8},"execution_auth":{"authorized_by":"alice","mode":{"kind":"direct"},"target_event_id":"01MAEKWKH7FKWWWK31P2K08XT2"}}}');
INSERT INTO events VALUES('ios',16,'01MAEKWKH9C33Y09KM7409BJAP','2026-12-22T10:13:55.881878Z','request','senator::lead',NULL,'check','{"seq":16,"committee":"ios","id":"01MAEKWKH9C33Y09KM7409BJAP","ts":"2026-12-22T10:13:55.881878Z","kind":"request","from":"senator::lead","to":["senator::worker"],"body":"check","meta":{"delegation":{"expires_at":"2163-01-28T16:42:10.880612Z","parent":12,"parent_id":"01MAEKWKH7FKWWWK31P2K08XT2","scope":"Local request for worker","slot":0},"execution_auth":{"authorized_by":"alice","mode":{"command_id":"01MAEKWKH9TC83SJ84JY8QZ7NN","grant_id":"01MAEKWKH8NCKT429BH425FNPH","kind":"delegated","parent":12,"slot":0,"worker":"worker"}}}}');
INSERT INTO events VALUES('ios',17,'01MAEKWKH9TA3KX8QZ28T45J3E','2026-12-22T10:13:55.881967Z','note','committee',12,'Child #16 for worker (delegated). Delegation budget at submission: 1 used, 7 remaining.','{"seq":17,"committee":"ios","id":"01MAEKWKH9TA3KX8QZ28T45J3E","ts":"2026-12-22T10:13:55.881967Z","kind":"note","from":"committee","thread":12,"body":"Child #16 for worker (delegated). Delegation budget at submission: 1 used, 7 remaining.","meta":{"delegation_usage":{"child":16,"grant_id":"01MAEKWKH8NCKT429BH425FNPH","remaining":7,"slot":0,"used":1,"worker":"worker"}}}');
INSERT INTO events VALUES('ios',18,'01MAEKWKHA7NWNT9B454KC7RDF','2026-12-22T10:13:55.882359Z','request','senator::asker',NULL,'test','{"seq":18,"committee":"ios","id":"01MAEKWKHA7NWNT9B454KC7RDF","ts":"2026-12-22T10:13:55.882359Z","kind":"request","from":"senator::asker","to":["senator::worker"],"body":"test"}');
INSERT INTO events VALUES('ios',19,'5V1HZYYEM49ZMMDNF0VKAZ4JJP','2026-12-22T10:13:55.882734Z','note','speaker',18,'Triage: needs the person (rule request): A change request goes to the person first','{"seq":19,"committee":"ios","id":"5V1HZYYEM49ZMMDNF0VKAZ4JJP","ts":"2026-12-22T10:13:55.882734Z","kind":"note","from":"speaker","thread":18,"body":"Triage: needs the person (rule request): A change request goes to the person first","meta":{"triage":{"p_agent":0.0,"p_needs_human":0.0,"p_unsure":0.0,"reason":"A change request goes to the person first","rule":"request","verdict":"needs_human"}}}');
INSERT INTO events VALUES('ios',20,'5XKGD4DKY43V32MY7BAP3E60X7','2026-12-22T10:13:55.882849Z','status','speaker',18,'A change request goes to the person first (rule request)','{"seq":20,"committee":"ios","id":"5XKGD4DKY43V32MY7BAP3E60X7","ts":"2026-12-22T10:13:55.882849Z","kind":"status","from":"speaker","thread":18,"body":"A change request goes to the person first (rule request)","meta":{"status":{"escalated_to":"alice","reason":"A change request goes to the person first (rule request)","state":"suspended"}}}');
INSERT INTO events VALUES('ios',21,'01MAEKWKHB4AY9Y4FP8C0NSMH8','2026-12-22T10:13:55.883257Z','note','senator::desk',18,'Execution authorized for this request.','{"seq":21,"committee":"ios","id":"01MAEKWKHB4AY9Y4FP8C0NSMH8","ts":"2026-12-22T10:13:55.883257Z","kind":"note","from":"senator::desk","to":["senator::worker"],"thread":18,"body":"Execution authorized for this request.","meta":{"execution_auth":{"authorized_by":"alice","mode":{"kind":"secretary_proxy","secretary":"desk"},"target_event_id":"01MAEKWKHA7NWNT9B454KC7RDF"}}}');
INSERT INTO events VALUES('ios',22,'01MAEKWKHBGT6QRKZH79XEY4KG','2026-12-22T10:13:55.883498Z','request','senator::asker',NULL,'ship','{"seq":22,"committee":"ios","id":"01MAEKWKHBGT6QRKZH79XEY4KG","ts":"2026-12-22T10:13:55.883498Z","kind":"request","from":"senator::asker","to":["senator::worker"],"body":"ship"}');
INSERT INTO events VALUES('ios',23,'7R2W4JAC0PTT3KGPF830SC60HN','2026-12-22T10:13:55.883754Z','note','speaker',22,'Triage: needs the person (rule request): A change request goes to the person first','{"seq":23,"committee":"ios","id":"7R2W4JAC0PTT3KGPF830SC60HN","ts":"2026-12-22T10:13:55.883754Z","kind":"note","from":"speaker","thread":22,"body":"Triage: needs the person (rule request): A change request goes to the person first","meta":{"triage":{"p_agent":0.0,"p_needs_human":0.0,"p_unsure":0.0,"reason":"A change request goes to the person first","rule":"request","verdict":"needs_human"}}}');
INSERT INTO events VALUES('ios',24,'7YZQS5RRA5EMRWX797CRBZ5400','2026-12-22T10:13:55.883840Z','status','speaker',22,'A change request goes to the person first (rule request)','{"seq":24,"committee":"ios","id":"7YZQS5RRA5EMRWX797CRBZ5400","ts":"2026-12-22T10:13:55.883840Z","kind":"status","from":"speaker","thread":22,"body":"A change request goes to the person first (rule request)","meta":{"status":{"escalated_to":"alice","reason":"A change request goes to the person first (rule request)","state":"suspended"}}}');
CREATE TABLE cursors (
    committee TEXT    NOT NULL,
    owner     TEXT    NOT NULL,
    name      TEXT    NOT NULL,
    seq       INTEGER NOT NULL CHECK (seq >= 0),
    PRIMARY KEY (committee, owner, name)
);
CREATE TABLE mirrors (
    committee   TEXT    NOT NULL,
    seq         INTEGER NOT NULL,
    platform    TEXT    NOT NULL,
    target      TEXT    NOT NULL,
    message_ref TEXT    NOT NULL,
    thread_ref  TEXT,
    PRIMARY KEY (committee, seq, platform, target)
);
CREATE TABLE heartbeats (
    committee     TEXT    NOT NULL,
    agent         TEXT    NOT NULL,
    sessions      INTEGER NOT NULL CHECK (sessions >= 0),
    delivered_seq INTEGER NOT NULL CHECK (delivered_seq >= 0),
    seen_at       TEXT    NOT NULL,
    PRIMARY KEY (committee, agent)
);
INSERT INTO heartbeats VALUES('ios','lead',1,0,'2026-12-22T10:13:55.872525Z');
INSERT INTO heartbeats VALUES('ios','worker',1,0,'2026-12-22T10:13:55.872944Z');
INSERT INTO heartbeats VALUES('ios','asker',1,0,'2026-12-22T10:13:55.873314Z');
INSERT INTO heartbeats VALUES('ios','desk',1,0,'2026-12-22T10:13:55.873787Z');
INSERT INTO heartbeats VALUES('ios','codex-assistant',1,0,'2026-12-22T10:13:55.874335Z');
CREATE TABLE registry (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
INSERT INTO registry VALUES('sins:organization:v1','"a0f4b21e4fe875ec32ee3921fed562c4"');
INSERT INTO registry VALUES('append-receipt:ios:01MAEKWKGZP2DXAWMQXSGHWJM5','{"target":"ios","v1":"31c7bd5769302bc16325cd6d693c8f57df3f3c819f50c23f9f407ea88cd298f8"}');
INSERT INTO registry VALUES('append-receipt:ios:01MAEKWKH0V1R71CCG0SH8KS6G','{"target":"ios","v1":"70ce225a1570a4a346c91e7f425f7b0d2ae13d34a32d06456fcc8abf19974a46"}');
INSERT INTO registry VALUES('append-receipt:ios:01MAEKWKH0M9JWQECP2EXR1YKF','{"target":"ios","v1":"97c66dabb271299150b5ba9f0d5598ac9681a06b04259970c12182357c3ab458"}');
INSERT INTO registry VALUES('append-receipt:ios:01MAEKWKH160N02XG0WF9HPTNG','{"target":"ios","v1":"59dd5cdbd671babcf41467d52b6672568bb3a96ea15fc76e0f290c53940b6656"}');
INSERT INTO registry VALUES('append-receipt:ios:01MAEKWKH1NGXEK6PCS3KEJRJC','{"target":"ios","v1":"b0089ee98cd19ce8b884937263e76744c468ed668cfe8edd11542d59a115725d"}');
INSERT INTO registry VALUES('secretary-team:alice','["codex-assistant"]');
INSERT INTO registry VALUES('personal-id:01MAEKWKH2GQGQZY8ZP3MVGXCG','{"secretary":"codex-assistant","tenure":{"epoch":"01MAEKWKGYPGB96G6ZAC5BJJK3","head":6}}');
INSERT INTO registry VALUES('personal-grants:codex-assistant','[{"chair":"lead","committee":"ios","expires_at":"2100-01-01T00:00:00Z","id":"01MAEKWKH2GQGQZY8ZP3MVGXCG","max_children":2,"max_requests":4,"principal":"alice","secretary":"codex-assistant"},{"chair":"lead","committee":"ios","expires_at":"2100-01-01T00:00:00Z","id":"01MAEKWKH2X4RFG52FV2AEASV4","max_children":2,"max_requests":4,"principal":"alice","secretary":"codex-assistant"}]');
INSERT INTO registry VALUES('personal-id:01MAEKWKH2X4RFG52FV2AEASV4','"codex-assistant"');
INSERT INTO registry VALUES('personal-id:01MAEKWKH219MQMVWBBVHQ10AX','"codex-assistant"');
INSERT INTO registry VALUES('append-receipt:ios:01MAEKWKH5WK8XGGEYF33J7513','{"target":"ios","v1":"3075956ee5e265941fbea1e9f36ca54185be57bf7463d7242ca99fa451d46892"}');
INSERT INTO registry VALUES('append-receipt:ios:01MAEKWKH7FKWWWK31P2K08XT2','{"target":"ios","v1":"64caaa3e98d5f90a9573f346ac78a997e541e577474638e4c3f04db5d8e8db27"}');
INSERT INTO registry VALUES('append-receipt:ios:01MAEKWKH8984W7BGSFB9ZK7ZK','{"target":"ios","v1":"c57e8f7a258ec2938fdf45cf2937648008affa276d97b719a5976cdc08c779b4"}');
INSERT INTO registry VALUES('append-receipt:ios:01MAEKWKH9TC83SJ84JY8QZ7NN','{"target":"ios","v1":"1fc06f71e440858ed3ba05989e5fe59bf0dc600d2cdf7f5f487c1a06daee62c0"}');
INSERT INTO registry VALUES('execution-proxies:alice','[{"expires_at":"2100-01-01T00:00:00Z","secretary":"desk"}]');
INSERT INTO registry VALUES('secretaries:alice','["desk"]');
INSERT INTO registry VALUES('append-receipt:ios:01MAEKWKHA7NWNT9B454KC7RDF','{"target":"ios","v1":"b81251cce3ea8ea4127ae2d609cfd0ef1b7409075e7b8c586164117c7a5fc26a"}');
INSERT INTO registry VALUES('append-receipt:ios:01MAEKWKHA3AYRZTGCJEZNXJQN','{"target":"ios","v1":"21d5b1ea4a3abb87e223bf1f43d54ad59d4daacab584954f46c82dac5f53b5d8"}');
INSERT INTO registry VALUES('append-receipt:ios:01MAEKWKHBGT6QRKZH79XEY4KG','{"target":"ios","v1":"05e606d9a1eef92828b02e3375242bd865852afa1bdc18ab6a537c0fdd4f4d28"}');
INSERT INTO registry VALUES('intelligent-grant:worker','{"committees":["ios"],"kinds":["route_selection","brief_top"]}');
CREATE INDEX events_thread_idx ON events (committee, thread, seq) WHERE thread IS NOT NULL;
CREATE INDEX events_binding_idx ON events (committee, seq) WHERE kind = 'binding';
CREATE INDEX mirrors_message_idx ON mirrors (platform, message_ref);
CREATE INDEX events_trigger_time_idx ON events (committee, from_addr, ts)
    WHERE from_addr GLOB 'trigger::*';
COMMIT;
PRAGMA application_id=0;
PRAGMA user_version=4;
