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
fn logical_key_and_identity_links_survive_promotion() {
    let mut sim = Sim::new();
    let leader = sim.elect();
    let mut session = Session::default();
    sim.sql(
        leader,
        &mut session,
        "create table keytest(id int generated always as identity primary key)",
    );
    sim.sql(
        leader,
        &mut session,
        "alter table keytest rename to renamed",
    );
    sim.tick();
    let links = [
        "select oid from pg_class where relname='renamed'",
        "select c.oid from pg_constraint c join pg_index i on i.indexrelid=c.conindid join pg_class a on a.oid=i.indrelid where a.relname='renamed'",
        "select i.indexrelid from pg_index i join pg_class c on c.oid=i.indexrelid where c.relname='keytest_pkey'",
        "select d.objid from pg_depend d join pg_class a on d.refobjid=a.oid join pg_sequence s on s.seqrelid=d.objid where a.relname='renamed' and d.deptype='i'",
    ];
    let before = links.map(|sql| sim.sql(leader, &mut session, sql));
    assert!(before.iter().all(|rows| rows.len() == 1));
    sim.crash(leader);
    let promoted = sim.elect();
    assert_eq!(
        before,
        links.map(|sql| sim.sql(promoted, &mut Session::default(), sql))
    );
}
