use super::*;

fn table(columns: &str) -> Core {
    let mut core = Core::default();
    let ddl = format!("create unlogged table stage({columns})");
    let decision = core.decide(&Session::default(), ddl.as_str(), 1);
    decision.reply.unwrap();
    core.apply_committed(1, &decision.proposal.unwrap())
        .unwrap();
    core
}

// Construct the restart format independently. Relation zero in the
// bootstrap database is the first table created above.
fn header(tables: u64, rows: u64) -> Vec<u8> {
    let mut data = b"VUL1".to_vec();
    for n in [2, 7, 1, tables, 0, 0, rows] {
        data.extend(n.to_le_bytes());
    }
    data
}

fn restore(core: &Core, mut data: Vec<u8>) -> io::Result<()> {
    data.extend(crc32fast::hash(&data).to_le_bytes());
    let pool = Arc::new(Semaphore::new(4 << 20));
    core.read_unlogged(data.as_slice(), 2, &pool)
}

#[test]
fn unlogged_restart_checks_row_and_slot_limits_before_reading_values() {
    for (columns, width, limit) in [
        ("v int", 1, 4096),
        (
            "a int,b int,c int,d int",
            4,
            262144 / size_of::<[sql::Scalar; 4]>(),
        ),
    ] {
        let core = table(columns);
        let mut valid = header(1, limit as u64);
        for _ in 0..limit * width {
            valid.extend(u32::MAX.to_le_bytes());
        }
        restore(&core, valid).unwrap();
        let heap = core.heap.lock().unwrap();
        let rows = &heap.local_rows.values().next().unwrap().rows;
        assert_eq!(rows.len(), limit);
        assert!(rows.iter().all(|row| row.len() == width));
        drop(heap);

        // A truncated image must fail at the header, before the decoder
        // tries to read or allocate any row, even with no image credits.
        let pool = Arc::new(Semaphore::new(262144));
        let bad = header(1, limit as u64 + 1);
        let error = core.read_unlogged(&bad[..], 2, &pool).unwrap_err();
        assert_eq!(error.to_string(), "invalid local image");
        assert_eq!(pool.available_permits(), 262144);
        assert_eq!(core.local_table_count(), 1);
    }
}

#[test]
fn unlogged_restart_refuses_duplicate_relation_with_valid_checksum() {
    let core = table("v int");
    let mut data = header(2, 0);
    data.extend_from_within(36..);
    assert!(restore(&core, data).is_err());
    assert_eq!(core.local_table_count(), 0);
}

#[test]
fn unlogged_restart_accounts_for_hex_expansion_of_binary_values() {
    let core = table("v bytea");
    let bytes = 262144 - size_of::<sql::Scalar>();
    let encoded = sql::Scalar::Bytea(vec![0xab; bytes]).text();
    let mut data = header(1, 1);
    data.extend((encoded.len() as u32).to_le_bytes());
    data.extend(encoded.as_bytes());
    restore(&core, data).unwrap();
    let heap = core.heap.lock().unwrap();
    let rows = &heap.local_rows.values().next().unwrap().rows;
    assert_eq!(rows[0][0], sql::Scalar::Bytea(vec![0xab; bytes]));
}
