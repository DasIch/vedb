//! VEC5 prefixes the ordered catalog versions to an earlier base.
//! VEC4 wraps VEC2 or VEC3 after capability epoch 2 activation.
//! VEC3 marks a closed UTC label. Otherwise it shares the VEC2 layout.
//! Each checkpoint stores one current image per page in allocation order.
//! Only legacy relations infer a binding from the original page header.
//! Slot owners and outcomes preserve visibility of append-only inserts.
use super::*;
use std::io::{self, Read};

fn word(input: &mut &[u8]) -> io::Result<u64> {
    let mut bytes = [0; 8];
    input.read_exact(&mut bytes)?;
    Ok(u64::from_le_bytes(bytes))
}

fn encoded_size(heap: &Heap) -> usize {
    let catalog = &heap.catalog.records;
    usize::from(!heap.sequences.is_empty()) * 12
        + heap.sequences.len() * 25
        + usize::from(!catalog.is_empty()) * 12
        + catalog.len()
        + 36
        + heap.pages.len() * (19 + SIZE)
        + usize::from(!heap.updates.batches.is_empty()) * 4
        + heap.updates.batches.len() * 8
        + heap.updates.slots * 10
        + heap.writers.len() * 24
        + heap.outcomes.len() * 16
}

impl Core {
    // At most one new page, slot owner and transaction per Raft entry.
    pub(crate) const MAX_CHECKPOINT_GROWTH: u64 =
        overflow::GROWTH + 5 + 4 + 27 + SIZE as u64 + 10 * update::MAX_ROWS as u64 + 16;

    // One new partition header or up to 64 updates to separate homes.
    // Charge a full overflow interval and slot mask for each changed home.
    pub(crate) const MAX_INDEX_GROWTH: u64 =
        (12 + update::MAX_ROWS * (16 + (SIZE - HEADER) / 3)) as u64;

    fn image_size(&self, heap: &Heap) -> usize {
        encoded_size(heap)
            + usize::from(self.logical_active) * 4
            + if self.overflow_active {
                heap.overflow.size()
            } else {
                0
            }
            + usize::from(self.purge_active) * 5
            + usize::from(self.activated) * 4
            + if self.index_active {
                heap.secondary.size()
            } else {
                0
            }
    }

    pub(crate) fn checkpoint_size(&self) -> u64 {
        self.image_size(&self.heap.lock().unwrap()) as u64
    }

    pub(crate) fn index_size(&self) -> u64 {
        self.heap.lock().unwrap().secondary.size() as u64
    }

    pub(crate) fn checkpoint(&self, budget: u64) -> io::Result<Vec<u8>> {
        let mut heap = self.heap.lock().unwrap();
        let size = self.image_size(&heap);
        if size as u64 > budget {
            return Err(io::Error::other("checkpoint exceeds staging budget"));
        }
        let mut bytes = Vec::with_capacity(size);
        if self.logical_active {
            bytes.extend(b"VEL1");
        }
        if self.index_active {
            heap.secondary.write(&mut bytes);
        }
        if self.overflow_active {
            heap.overflow.write(&mut bytes);
        }
        if self.purge_active {
            bytes.extend(b"VEP1");
            bytes.push(u8::from(self.delete_active));
        }
        if !heap.updates.batches.is_empty() {
            bytes.extend(b"VECU");
        }
        let catalog = &heap.catalog.records;
        if !heap.sequences.is_empty() {
            bytes.extend(b"VES1");
            bytes.extend((heap.sequences.len() as u64).to_le_bytes());
            for (Relation(db, id), seq) in &heap.sequences {
                bytes.extend(db.0.to_le_bytes());
                bytes.extend((*id as u64).to_le_bytes());
                bytes.push(u8::from(seq.last.is_some()));
                bytes.extend(seq.last.unwrap_or_default().to_le_bytes());
            }
        }
        if !catalog.is_empty() {
            bytes.extend(b"VEC5");
            bytes.extend((catalog.len() as u64).to_le_bytes());
            bytes.extend(catalog);
        }
        if self.activated {
            bytes.extend(b"VEC4");
        }
        bytes.extend(if self.fenced { b"VEC3" } else { b"VEC2" });
        bytes.extend(self.last_time.to_le_bytes());
        bytes.extend(self.applied.to_le_bytes());
        bytes.extend((heap.pages.len() as u64).to_le_bytes());
        bytes.extend((heap.outcomes.len() as u64).to_le_bytes());
        for id in 0..heap.pages.len() {
            let db = heap.pages.database(id);
            let page = heap.pages.pin(db, id, true).map_err(io::Error::other)?;
            if let Some(batch) = heap.updates.batches.get(&id) {
                bytes.extend(
                    Command::Update(
                        db,
                        redo::Destination::append(id),
                        &page,
                        batch.writer,
                        batch.homes.clone(),
                    )
                    .encode(),
                );
            } else {
                bytes.extend(Command::Image(db, id as u64, &*page, None).encode());
            }
        }
        for (&writer, status) in &heap.outcomes {
            bytes.extend(writer.to_le_bytes());
            bytes.extend(
                match status {
                    Outcome::Open => 0,
                    Outcome::Aborted => u64::MAX,
                    Outcome::Committed(lsn) => *lsn,
                }
                .to_le_bytes(),
            );
        }
        for (&(_, id, slot), &writer) in &heap.writers {
            for n in [id as u64, slot as u64, writer] {
                bytes.extend(n.to_le_bytes());
            }
        }
        debug_assert_eq!(size, bytes.len());
        Ok(bytes)
    }

    pub(crate) fn restore(position: u64, bytes: &[u8]) -> io::Result<Self> {
        Self::restore_into(position, bytes, buffer::Pages::default())
    }

    pub(crate) fn restore_into(
        position: u64,
        bytes: &[u8],
        frames: buffer::Pages,
    ) -> io::Result<Self> {
        let invalid = || io::Error::other("invalid checkpoint");
        let logical_active = bytes.starts_with(b"VEL1");
        let bytes = bytes.strip_prefix(b"VEL1").unwrap_or(bytes);
        let index_active = bytes.starts_with(b"VSI1");
        let mut bytes = bytes;
        let secondary = if let Some(rest) = bytes.strip_prefix(b"VSI1") {
            bytes = rest;
            secondary::Secondary::read(&mut bytes).map_err(io::Error::other)?
        } else {
            secondary::Secondary::default()
        };
        let overflow_active = bytes.starts_with(b"VEO1");
        let overflow = if let Some(rest) = bytes.strip_prefix(b"VEO1") {
            bytes = rest;
            overflow::Store::read(&mut bytes, position).map_err(io::Error::other)?
        } else {
            overflow::Store::default()
        };
        let purge_active = bytes.starts_with(b"VEP1");
        let (deleted, bytes) = if purge_active {
            match &bytes[4..] {
                [flag @ 0..=1, rest @ ..] => (*flag == 1, rest),
                _ => return Err(invalid()),
            }
        } else {
            (false, bytes)
        };
        let update_active = bytes.starts_with(b"VECU");
        let bytes = bytes.strip_prefix(b"VECU").unwrap_or(bytes);
        let (mut sequences, bytes) = if let Some(mut input) = bytes.strip_prefix(b"VES1") {
            let n = usize::try_from(word(&mut input)?).map_err(|_| invalid())?;
            if n == 0 {
                return Err(invalid());
            }
            input
                .split_at_checked(n.checked_mul(25).ok_or_else(invalid)?)
                .ok_or_else(invalid)?
        } else {
            (&[][..], bytes)
        };
        let (mut catalog, bytes) = if let Some(mut input) = bytes.strip_prefix(b"VEC5") {
            let len = usize::try_from(word(&mut input)?).map_err(|_| invalid())?;
            if len == 0 {
                return Err(invalid());
            }
            input.split_at_checked(len).ok_or_else(invalid)?
        } else {
            (&[][..], bytes)
        };
        let outer = bytes.strip_prefix(b"VEC4");
        let activated = outer.is_some();
        let bytes = outer.unwrap_or(bytes);
        let fenced = bytes.starts_with(b"VEC3");
        let (last_time, mut input) =
            if let Some(mut input) = bytes.strip_prefix(if fenced { b"VEC3" } else { b"VEC2" }) {
                (word(&mut input)?, input)
            } else if activated {
                return Err(invalid());
            } else {
                (0, bytes.strip_prefix(b"VEC1").ok_or_else(invalid)?)
            };
        if (fenced && matches!(last_time, 0 | u64::MAX)) || word(&mut input)? != position {
            return Err(invalid());
        }
        let pages = word(&mut input)?;
        let outcomes = word(&mut input)?;
        let mut heap = Heap {
            pages: frames,
            overflow,
            secondary,
            ..Heap::default()
        };
        let mut numeric_active = false;
        let mut temporal_active = false;
        let mut delete_active = deleted;
        let mut collation_active = false;
        let mut unlogged_active = false;
        let mut partition_active = false;
        let mut alter_active = false;
        let mut unique_active = false;
        let mut typed_active = false;
        let mut databases = Vec::new();
        for expected in 0..pages {
            let (image, rest) = input
                .split_at_checked(redo::checkpoint_record_size(input))
                .ok_or_else(invalid)?;
            input = rest;
            let command = redo::decode_inner(image).map_err(io::Error::other)?;
            let source = if index_active {
                secondary::Source::Checkpoint
            } else {
                secondary::Source::Derived
            };
            numeric_active |= command.numeric();
            temporal_active |= command.temporal();
            typed_active |= command.typed();
            delete_active |= command.delete();
            if let Command::Update(db, id, page, writer, homes) = command {
                let lsn = redo::word(page);
                if !update_active || !(1..=position).contains(&lsn) {
                    return Err(invalid());
                }
                heap.apply_update(
                    lsn,
                    db,
                    (id, page),
                    update::Batch { writer, homes },
                    source,
                    catalog::Apply::Restore,
                )
                .map_err(io::Error::other)?;
                databases.push(db);
                continue;
            }
            let Command::Image(db, id, mut page, None) = command else {
                return Err(invalid());
            };
            let lsn = word(&mut page)?;
            if id != expected || !(1..=position).contains(&lsn) {
                return Err(invalid());
            }
            heap.apply(lsn, command, false, source)
                .map_err(io::Error::other)?;
            databases.push(db);
        }
        if !heap.secondary.valid_homes(&heap) {
            return Err(invalid());
        }
        for _ in 0..outcomes {
            let writer = word(&mut input)?;
            let status = match word(&mut input)? {
                0 => {
                    heap.open.insert(writer);
                    Outcome::Open
                }
                u64::MAX => Outcome::Aborted,
                n if n > writer && n <= position => Outcome::Committed(n),
                _ => return Err(invalid()),
            };
            if !(1..=position).contains(&writer) || heap.outcomes.insert(writer, status).is_some() {
                return Err(invalid());
            }
        }
        let mut savepoint_active = false;
        // Each nonlegacy root must have exactly one CREATE, ordered by
        // physical allocation. This includes failed and dropped tables.
        let mut roots = heap.catalog.legacy_count();
        let mut schema_active = false;
        let mut namespace_active = false;
        let mut access_active = false;
        let mut last_root = None;
        let mut previous = 0;
        while !catalog.is_empty() {
            let version = word(&mut catalog)?;
            if version <= previous || version > position {
                return Err(invalid());
            }
            previous = version;
            let writer = word(&mut catalog)?;
            let (&len, rest) = catalog.split_first().ok_or_else(invalid)?;
            let (body, rest) = rest.split_at_checked(len as usize).ok_or_else(invalid)?;
            if writer == savepoint::MARKER {
                let mut input = body;
                if input.len() != 16 {
                    return Err(invalid());
                }
                heap.mark(version, word(&mut input)?, word(&mut input)?, true)
                    .map_err(io::Error::other)?;
                savepoint_active = true;
                catalog = rest;
                continue;
            }
            if writer == u64::MAX {
                let change = namespace::Change::decode(body).map_err(io::Error::other)?;
                heap.apply_namespace(version, change, false)
                    .map_err(io::Error::other)?;
                namespace_active = true;
                catalog = rest;
                continue;
            }
            let row = Change::decode(body).map_err(io::Error::other)?;
            unlogged_active |= row.descriptor.starts_with("!L");
            partition_active |= partition::descriptor(&row.descriptor);
            alter_active |= row.descriptor.starts_with("!A");
            collation_active |= row.descriptor.starts_with("!C");
            unique_active |= unique::constraint(&row.descriptor).is_some();
            schema_active |= row.qualified();
            access_active |= row.has_access();
            if row.before.is_empty() {
                if last_root.is_some_and(|id| id >= row.relation.1) {
                    return Err(invalid());
                }
                last_root = Some(row.relation.1);
                roots += 1;
            }
            heap.apply_catalog(
                version,
                row,
                (writer != 0).then_some(writer),
                catalog::Apply::Restore,
            )
            .map_err(io::Error::other)?;
            catalog = rest;
        }
        if purge_active && !update_active
            || update_active == heap.updates.batches.is_empty()
            || heap
                .updates
                .batches
                .values()
                .filter_map(|b| b.writer)
                .any(|w| !heap.markers.valid(w, &heap.outcomes))
        {
            return Err(invalid());
        }
        if sequences.len() != heap.sequences.len() * 25 {
            return Err(invalid());
        }
        for (Relation(db, id), seq) in &mut heap.sequences {
            if word(&mut sequences)? != db.0 || word(&mut sequences)? != *id as u64 {
                return Err(invalid());
            }
            let (&present, rest) = sequences.split_first().ok_or_else(invalid)?;
            sequences = rest;
            let last = word(&mut sequences)? as i64;
            match present {
                0 if last == 0 => (),
                1 => seq.restore(last).map_err(io::Error::other)?,
                _ => return Err(invalid()),
            }
        }
        if roots != heap.tables.len() {
            return Err(invalid());
        }
        while !input.is_empty() {
            let id = word(&mut input)? as usize;
            let slot = word(&mut input)? as usize;
            let writer = word(&mut input)?;
            *heap.purge.refs.entry(writer).or_default() += 1;
            let db = *databases.get(id).ok_or_else(invalid)?;
            let page = heap.pages.pin(db, id, true).map_err(io::Error::other)?;
            if heap.updates.batches.contains_key(&id)
                || slot >= count(&page)
                || !heap.markers.valid(writer, &heap.outcomes)
                || heap.writers.insert((db, id, slot), writer).is_some()
            {
                return Err(invalid());
            }
        }
        heap.restore_overflow(position, overflow_active)
            .map_err(io::Error::other)?;
        heap.pages
            .sync(position, buffer::SyncPoint::RestoredSeed, &heap.secondary)
            .map_err(io::Error::other)?;
        Ok(Self {
            applied: position,
            activated,
            logical_active,
            index_active,
            namespace_active,
            access_active,
            catalog_active: !heap.catalog.records.is_empty(),
            schema_active,
            sequence_active: !heap.sequences.is_empty(),
            numeric_active,
            update_active,
            delete_active,
            savepoint_active,
            collation_active,
            purge_active,
            purge_paused: false,
            unlogged_active,
            partition_active,
            alter_active,
            overflow_active,
            unique_active,
            temporal_active,
            typed_active,
            last_time,
            fenced,
            heap: Arc::new(Mutex::new(heap)),
        })
    }
}
