//! A single-use primary-local image. The locked journal determines the
//! directory. Archive and checkpoint writers never visit this file.
use super::*;

use std::io::{self, Read, Write};
use tokio::sync::Semaphore;

const MAGIC: &[u8; 4] = b"VUL1";

impl Core {
    pub(crate) fn local_table_count(&self) -> u64 {
        self.heap.lock().unwrap().local_rows.len() as u64
    }
    pub(crate) fn write_unlogged(
        &self,
        mut file: impl Write,
        member: u64,
        term: u64,
    ) -> io::Result<()> {
        let heap = self.heap.lock().unwrap();
        let mut hash = crc32fast::Hasher::new();
        {
            let mut out = io::BufWriter::new(&mut file);
            let mut write = |bytes: &[u8]| {
                hash.update(bytes);
                out.write_all(bytes)
            };
            write(MAGIC)?;
            for n in [member, term, self.applied, heap.local_rows.len() as u64] {
                write(&n.to_le_bytes())?;
            }
            for (Relation(db, id), table) in heap.local_rows.iter() {
                for n in [db.0, *id as u64, table.rows.len() as u64] {
                    write(&n.to_le_bytes())?;
                }
                for row in &table.rows {
                    for (value, field) in row.iter().zip(&table.fields) {
                        if *value == sql::Scalar::Null {
                            write(&u32::MAX.to_le_bytes())?;
                        } else {
                            // UTC conversion can move a valid local timestamp
                            // outside the years accepted by the SQL parser.
                            let bytes = match field.ty {
                                sql::Type::Timestamp | sql::Type::Timestamptz => {
                                    value.binary(field.ty)
                                }
                                _ => value.text().into_bytes(),
                            };
                            write(&(bytes.len() as u32).to_le_bytes())?;
                            write(&bytes)?;
                        }
                    }
                }
            }
            out.flush()?;
        }
        file.write_all(&hash.finalize().to_le_bytes())?;
        Ok(())
    }
    pub(crate) fn read_unlogged(
        &self,
        file: impl Read,
        member: u64,
        pool: &Arc<Semaphore>,
    ) -> io::Result<()> {
        // The listener charges 192 KiB plus eight times the request length.
        // Leave room for an 8 KiB SQL request, including DROP TABLE, even
        // after restarting with a smaller foreground budget.
        let _request = pool
            .try_acquire_many(256 * 1024)
            .map_err(io::Error::other)?;
        let mut input = io::BufReader::new(file);
        let mut hash = crc32fast::Hasher::new();
        let mut heap = self.heap.lock().unwrap();
        let mut images = BTreeMap::new();
        let invalid = || io::Error::other("invalid local image");
        let read = || -> io::Result<u64> {
            let mut take = |buf: &mut [u8]| -> io::Result<()> {
                input.read_exact(buf)?;
                hash.update(buf);
                Ok(())
            };
            let mut magic = [0; 4];
            take(&mut magic)?;
            let mut word = || -> io::Result<u64> {
                let mut buf = [0; 8];
                take(&mut buf)?;
                Ok(u64::from_le_bytes(buf))
            };
            if &magic != MAGIC || word()? != member {
                return Err(invalid());
            }
            let term = word()?;
            // A standalone open has already committed its campaign barrier.
            if word()?.checked_add(u64::from(member == 0)) != Some(self.applied) {
                return Err(invalid());
            }
            let count = word()?;
            for _ in 0..count {
                let mut header = [0; 24];
                take(&mut header)?;
                let id = Relation(
                    DatabaseId(redo::word(&header)),
                    redo::word(&header[8..]) as usize,
                );
                let rows = redo::word(&header[16..]);
                if rows > 4096 || images.contains_key(&id) || heap.namespaces.expired(id.0) {
                    return Err(invalid());
                }
                let binding = heap
                    .visible_bindings(id.0, None)
                    .find(|b| b.relation == id && b.descriptor.starts_with("!L"))
                    .ok_or_else(invalid)?;
                let fields = tuple::fields(&binding.descriptor).map_err(io::Error::other)?;
                // Only complete rows fit. Scalar size need not divide the
                // byte budget, so compare against the last admissible row.
                let row_bytes = fields.len() * size_of::<sql::Scalar>();
                let capacity = (256 * 1024usize)
                    .checked_div(row_bytes)
                    .ok_or_else(invalid)?;
                if rows as usize > capacity {
                    return Err(invalid());
                }
                let mut table = Table {
                    _credit: Arc::new(
                        pool.clone()
                            .try_acquire_many_owned(temp::IMAGE)
                            .map_err(io::Error::other)?,
                    ),
                    fields,
                    rows: Vec::new(),
                    constraint: unique::constraint(&binding.descriptor),
                    action: sql::OnCommit::Preserve,
                    generation: 1,
                    versions: Default::default(),
                };
                let mut budget = 512 * 1024usize;
                for _ in 0..rows {
                    let mut row = vec![];
                    for field in &table.fields {
                        let mut len = [0; 4];
                        take(&mut len)?;
                        let len = u32::from_le_bytes(len);
                        if len == u32::MAX {
                            row.push(sql::Scalar::Null);
                            continue;
                        }
                        budget = budget.checked_sub(len as usize).ok_or_else(invalid)?;
                        let mut value = vec![0; len as usize];
                        take(&mut value)?;
                        row.push(match field.ty {
                            sql::Type::Timestamp | sql::Type::Timestamptz => {
                                sql::Scalar::decode_timestamp(field.ty, &value)
                                    .ok_or_else(invalid)?
                            }
                            _ => sql::Scalar::Text(
                                String::from_utf8(value).map_err(io::Error::other)?,
                            )
                            .cast(field.ty, chrono_tz::UTC)
                            .map_err(|_| invalid())?,
                        });
                    }
                    table.versions.insert(1);
                    table.rows.push(row);
                }
                table.validate().map_err(|_| invalid())?;
                images.insert(id, Arc::new(table));
            }
            let mut crc = [0; 4];
            input.read_exact(&mut crc)?;
            if hash.finalize() != u32::from_le_bytes(crc) || input.read(&mut [0])? != 0 {
                return Err(invalid());
            }
            Ok(term)
        };
        heap.clean_term = Some(read()?);
        heap.local_rows = Arc::new(images);
        Ok(())
    }

    // A transfer can be accepted before the first SQL barrier after
    // restart. Its timeout may leave this member in the same term.
    pub(crate) fn fence_unlogged(&self) {
        let mut heap = self.heap.lock().unwrap();
        heap.clean_term = None;
        heap.local_rows = Default::default();
    }

    // In a cluster this runs behind the new leader's committed read
    // barrier. Only the immediately following term on this member can
    // establish that no intervening leader acquired authority.
    pub(crate) fn resume_unlogged(&self, term: u64) {
        let mut heap = self.heap.lock().unwrap();
        if !heap
            .clean_term
            .take()
            .is_some_and(|t| t.checked_add(1) == Some(term))
        {
            heap.local_rows = Default::default();
        }
    }
}

#[cfg(test)]
mod tests;
