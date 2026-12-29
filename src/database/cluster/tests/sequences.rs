use super::*;

const INSERT: &str = "insert into t default values";
const NEXT: &str = "select nextval('t_id_seq')";
const CUR: &str = "select currval('t_id_seq')";

#[test]
fn crash_at_reserve_issue_and_insert_commit() {
    enum Cut {
        Local,
        Reserved,
        Issued,
        Inserted,
        Committed,
    }
    use Cut::*;
    for step in [1, -1] {
        for cache in [1, 4] {
            for cut in [Local, Reserved, Issued, Inserted, Committed] {
                let mut sim = Sim::new();
                let leader = sim.elect();
                let mut a = Session::default();
                sim.sql(leader, &mut a, "select 1");
                sim.tick();
                sim.sql(leader,&mut a,&format!("create table t(id int generated always as identity (increment {step} cache {cache}))"));
                sim.sql(leader, &mut a, "begin");
                match cut {
                    Local | Reserved => {
                        sim.begin_query(leader, &mut a, INSERT);
                        while !matches!(
                            sim.members[leader].pending.as_ref().unwrap().stage,
                            Stage::Reservation(..)
                        ) {
                            assert!(sim.deliver().is_none());
                        }
                        assert!(sim.members[leader].cancel_barrier().is_none());
                        if matches!(cut, Reserved) {
                            // Wait for local apply of the range. The row image is still
                            // local-only, and the client has received no result.
                            while !matches!(
                                sim.members[leader].pending.as_ref().unwrap().stage,
                                Stage::Apply(_)
                            ) {
                                assert!(sim.deliver().is_none());
                            }
                        }
                    }
                    Issued => assert_eq!(sim.sql(leader, &mut a, NEXT), [step]),
                    Inserted | Committed => {
                        sim.sql(leader, &mut a, INSERT);
                        assert_eq!(sim.sql(leader, &mut a, CUR), [step]);
                        if matches!(cut, Committed) {
                            sim.sql(leader, &mut a, "commit");
                        }
                    }
                }
                sim.crash(leader);
                let next = sim.elect();
                let mut b = Session::default();
                assert_eq!(sim.try_sql(next, &mut b, CUR).unwrap_err().code, "55000");
                let rows = sim.sql(next, &mut b, "select * from t");
                if matches!(cut, Committed) {
                    assert_eq!(rows, [step]);
                } else {
                    assert!(rows.is_empty());
                }
                let first = if matches!(cut, Local) {
                    step
                } else {
                    step * (cache + 1)
                };
                for i in 0..8 {
                    assert_eq!(sim.sql(next, &mut b, NEXT), [first + step * i]);
                }
            }
        }
    }
}

#[test]
fn disconnected_primary_cannot_serve_a_cached_value() {
    let mut sim = Sim::new();
    let leader = sim.elect();
    let mut a = Session::default();
    sim.sql(leader, &mut a, "select 1");
    sim.tick();
    sim.sql(leader, &mut a, "create sequence s cache 3");
    let next = "select nextval('s')";
    assert_eq!(sim.sql(leader, &mut a, next), [1]);
    assert_eq!(
        sim.try_sql(1, &mut Session::replica(), next)
            .unwrap_err()
            .code,
        "25006"
    );
    sim.cut = Some(leader);
    sim.begin_query(leader, &mut a, next);
    let reply = (0..50).find_map(|_| sim.tick()).unwrap();
    assert!(matches!(reply, Err(Diagnostic { code: "08006", .. })));
    let successor = sim.elect();
    assert_eq!(sim.sql(successor, &mut Session::default(), next), [4]);
}

#[test]
fn sequence_capability_checks_first_append_and_rejects_legacy_readers() {
    capability("create sequence s", b"VEDD");
}

#[test]
fn schema_capability_checks_first_append_and_rejects_legacy_readers() {
    capability("create schema east", b"VEDF");
}

fn capability(create: &str, magic: &[u8; 4]) {
    let mut sim = Sim::new();
    let leader = sim.elect();
    let mut a = Session::default();
    sim.sql(leader, &mut a, "create table old(v int,b int)");
    sim.tick();
    let mut old = Message {
        from: 3,
        to: 1,
        term: sim.members[leader].node.voter.leader_term().unwrap(),
        ..Default::default()
    };
    old.set_msg_type(raft::eraftpb::MessageType::MsgAppendResponse);
    for field in [1001, 1002, 1003] {
        old.mut_unknown_fields().add_varint(field, 1);
    }
    sim.cut = Some(2);
    assert!(sim.members[leader].compatible(&old));
    assert_eq!(
        sim.try_sql(leader, &mut a, create).unwrap_err().code,
        "0A000"
    );
    sim.cut = None;
    sim.sql(leader, &mut a, "select 1");
    sim.tick();
    sim.begin_query(leader, &mut a, create);
    while !sim.messages.iter().any(|m| format::magic(m) == magic) {
        sim.deliver();
    }
    let first = sim
        .messages
        .iter()
        .find(|m| format::magic(m) == magic)
        .unwrap();
    let mut bytes = vec![];
    write_frame(&mut bytes, first, 19).unwrap();
    assert_eq!(read_frame(&bytes[..], 19).unwrap(), *first);
    assert!(!sim.members[leader].node.core.sequence_active);
    assert!(!sim.members[leader].node.core.schema_active);
    sim.tick().unwrap().unwrap().reply.unwrap();
    assert!(!sim.members[leader].compatible(&old));
}
