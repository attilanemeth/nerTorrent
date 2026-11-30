use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
    time::{Duration, Instant},
};

use crate::{
    Item, MutableItem, NodeId, item,
    krpc::{ItemResponse, MutableFields, MutablePut, Query},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StoreError {
    Full,
    CasMismatch,
    StaleSequence,
    Conflict,
}

#[derive(Debug)]
struct Entry {
    item: Item,
    last_put: Instant,
    order: u64,
    bytes: usize,
}

/// In-memory store indexed both by target and by age since the last put.
#[derive(Debug)]
pub(super) struct ItemStore {
    entries: BTreeMap<NodeId, Entry>,
    by_age: BTreeSet<(Instant, u64, NodeId)>,
    next_order: u64,
    bytes: usize,
    max_items: usize,
    max_bytes: usize,
    ttl: Duration,
}

impl ItemStore {
    pub(super) fn new(max_items: usize, max_bytes: usize, ttl: Duration) -> Self {
        Self {
            entries: BTreeMap::new(),
            by_age: BTreeSet::new(),
            next_order: 0,
            bytes: 0,
            max_items,
            max_bytes,
            ttl,
        }
    }

    pub(super) fn get(&self, target: NodeId, now: Instant) -> Option<&Item> {
        let entry = self.entries.get(&target)?;
        (now.saturating_duration_since(entry.last_put) < self.ttl).then_some(&entry.item)
    }

    pub(super) fn put(
        &mut self,
        target: NodeId,
        item: Item,
        cas: Option<i64>,
        now: Instant,
    ) -> Result<(), StoreError> {
        let bytes = size_of::<NodeId>()
            + item.value().len()
            + match &item {
                Item::Immutable(_) => 0,
                Item::Mutable(item) => {
                    item.key.len() + item.signature.len() + size_of::<i64>() + item.salt.len()
                }
            };
        self.expire(now);
        if let Some(entry) = self.entries.get_mut(&target) {
            match (&entry.item, &item) {
                (Item::Immutable(current), Item::Immutable(next)) if current == next => {}
                (Item::Mutable(current), Item::Mutable(next))
                    if current.key == next.key && current.salt == next.salt =>
                {
                    if cas.is_some_and(|cas| cas != current.seq) {
                        return Err(StoreError::CasMismatch);
                    }
                    if next.seq <= current.seq {
                        if next.seq == current.seq && next.value == current.value {
                            self.by_age.remove(&(entry.last_put, entry.order, target));
                            entry.last_put = now;
                            entry.order = self.next_order;
                            self.next_order = self.next_order.wrapping_add(1);
                            self.by_age.insert((now, entry.order, target));
                        }
                        return Err(StoreError::StaleSequence);
                    }
                }
                _ => return Err(StoreError::Conflict),
            }
        }
        if self.max_items == 0 || bytes > self.max_bytes {
            return Err(StoreError::Full);
        }
        self.remove(target);
        while let Some(&(_, _, oldest)) = self.by_age.first()
            && (self.entries.len() == self.max_items || self.bytes > self.max_bytes - bytes)
        {
            self.remove(oldest);
        }
        let order = self.next_order;
        self.next_order = self.next_order.wrapping_add(1);
        self.entries.insert(
            target,
            Entry {
                item,
                last_put: now,
                order,
                bytes,
            },
        );
        self.by_age.insert((now, order, target));
        self.bytes += bytes;
        Ok(())
    }

    pub(super) fn expire(&mut self, now: Instant) {
        while let Some(&(last_put, _, target)) = self.by_age.first() {
            if now.saturating_duration_since(last_put) < self.ttl {
                break;
            }
            self.remove(target);
        }
    }

    fn remove(&mut self, target: NodeId) {
        if let Some(entry) = self.entries.remove(&target) {
            self.by_age.remove(&(entry.last_put, entry.order, target));
            self.bytes -= entry.bytes;
        }
    }
}

pub(super) fn put_query<'a>(item: &'a Item, cas: Option<i64>, token: &'a [u8]) -> Query<'a> {
    Query::Put {
        value: Cow::Borrowed(item.value()),
        token,
        mutable: match item {
            Item::Immutable(_) => None,
            Item::Mutable(item) => Some(MutablePut {
                signed: signed_fields(item),
                salt: (!item.salt.is_empty()).then_some(item.salt.as_slice()),
                cas,
            }),
        },
    }
}

pub(super) fn wire_item(item: &Item, seq: Option<i64>) -> ItemResponse<'_> {
    match item {
        Item::Immutable(value) => ItemResponse::Immutable(Cow::Borrowed(value)),
        Item::Mutable(item) if seq.is_some_and(|seq| item.seq <= seq) => {
            ItemResponse::Sequence(item.seq)
        }
        Item::Mutable(item) => ItemResponse::Mutable {
            value: Cow::Borrowed(&item.value),
            signed: signed_fields(item),
        },
    }
}

fn signed_fields(item: &MutableItem) -> MutableFields<'_> {
    MutableFields {
        key: &item.key,
        seq: item.seq,
        signature: &item.signature,
    }
}

pub(super) fn verified_item(
    response: Option<&ItemResponse<'_>>,
    target: NodeId,
    salt: &[u8],
) -> Result<Option<Item>, ()> {
    let item = match response {
        Some(ItemResponse::Immutable(value)) => {
            if !salt.is_empty() || item::immutable_target(value) != target {
                return Err(());
            }
            item::validate_value(value).map_err(|_| ())?;
            Item::Immutable(value.to_vec())
        }
        Some(ItemResponse::Mutable { value, signed }) => {
            if item::mutable_target(signed.key, salt) != target {
                return Err(());
            }
            item::verify(signed.key, signed.signature, salt, signed.seq, value).map_err(|_| ())?;
            Item::Mutable(MutableItem {
                key: *signed.key,
                signature: *signed.signature,
                seq: signed.seq,
                salt: salt.to_vec(),
                value: value.to_vec(),
            })
        }
        Some(ItemResponse::Sequence(seq)) if *seq < 0 => return Err(()),
        Some(ItemResponse::Sequence(_)) | None => return Ok(None),
    };
    Ok(Some(item))
}

#[cfg(test)]
mod tests;
