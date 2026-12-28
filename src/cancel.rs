//! Protocol 3.0 BackendKeyData. Each active statement has its own signal.
use std::{collections::BTreeMap, io, sync::Mutex};
use tokio::sync::watch;

type Key = [u8; 8];
type Slot = (Key, Option<watch::Sender<bool>>);
static BACKENDS: Mutex<BTreeMap<u32, Slot>> = Mutex::new(BTreeMap::new());

pub struct Backend(u32);

impl Backend {
    pub fn pid(&self) -> u32 {
        self.0
    }

    pub fn register() -> io::Result<(Self, Key)> {
        loop {
            let mut key = [0; 8];
            getrandom::fill(&mut key).map_err(io::Error::other)?;
            key[0] &= 0x7f;
            let pid = u32::from_be_bytes(key[..4].try_into().unwrap());
            if pid != 0
                && let std::collections::btree_map::Entry::Vacant(slot) =
                    BACKENDS.lock().unwrap().entry(pid)
            {
                slot.insert((key, None));
                return Ok((Self(pid), key));
            }
        }
    }

    pub fn begin(&self) -> watch::Receiver<bool> {
        let (tx, rx) = watch::channel(false);
        BACKENDS.lock().unwrap().get_mut(&self.0).unwrap().1 = Some(tx);
        rx
    }

    pub fn finish(&self) {
        BACKENDS.lock().unwrap().get_mut(&self.0).unwrap().1 = None;
    }
}

impl Drop for Backend {
    fn drop(&mut self) {
        BACKENDS.lock().unwrap().remove(&self.0);
    }
}

pub fn request(key: Key) {
    let pid = u32::from_be_bytes(key[..4].try_into().unwrap());
    if let Some((expected, Some(tx))) = BACKENDS.lock().unwrap().get(&pid)
        && key == *expected
    {
        tx.send_replace(true);
    }
}

#[test]
fn cancel_is_scoped_to_the_current_statement() {
    let (backend, key) = Backend::register().unwrap();
    request(key);
    let first = backend.begin();
    let mut wrong = key;
    wrong[7] ^= 1;
    request(wrong);
    assert!(!*first.borrow());
    request(key);
    assert!(*first.borrow());
    backend.finish();
    request(key);
    let next = backend.begin();
    assert!(!*next.borrow());
    drop(backend);
    request(key);
    assert!(!*next.borrow());
}
