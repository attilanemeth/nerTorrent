use super::*;
use crate::item::tests::signed_item;

#[test]
fn enforces_count_and_byte_limits_by_last_put() -> Result<(), StoreError> {
    let start = Instant::now();
    let ttl = Duration::from_secs(7200);
    let values = [b"i0e".to_vec(), b"i1e".to_vec(), b"5:large".to_vec()].map(Item::Immutable);
    let [a, b, c] = values.each_ref().map(Item::target);
    let mut store = ItemStore::new(2, 2 * 23 + 4, ttl);
    store.put(a, values[0].clone(), None, start)?;
    store.put(b, values[1].clone(), None, start + Duration::from_secs(1))?;
    store.put(a, values[0].clone(), None, start + Duration::from_secs(2))?;
    store.put(c, values[2].clone(), None, start + Duration::from_secs(3))?;
    assert_eq!(store.bytes, 50);
    assert!(store.get(b, start).is_none());
    assert_eq!(store.get(a, start), Some(&values[0]));
    assert_eq!(store.get(c, start), Some(&values[2]));
    store.expire(start + ttl + Duration::from_secs(2));
    assert_eq!(store.bytes, 27);
    assert!(store.get(a, start + ttl + Duration::from_secs(2)).is_none());

    let mut count_limited = ItemStore::new(1, 1000, ttl);
    count_limited.put(a, values[0].clone(), None, start)?;
    count_limited.put(b, values[1].clone(), None, start)?;
    assert!(count_limited.get(a, start).is_none());
    let mut byte_limited = ItemStore::new(100, 26, ttl);
    byte_limited.put(a, values[0].clone(), None, start)?;
    assert_eq!(
        byte_limited.put(c, values[2].clone(), None, start),
        Err(StoreError::Full)
    );
    assert_eq!(byte_limited.get(a, start), Some(&values[0]));
    byte_limited.put(b, values[1].clone(), None, start)?;
    assert!(byte_limited.get(a, start).is_none());
    Ok(())
}

#[test]
fn enforces_cas_and_sequence_and_refreshes_only_an_identical_value()
-> Result<(), Box<dyn std::error::Error>> {
    let start = Instant::now();
    let ttl = Duration::from_secs(7200);
    let mut store = ItemStore::new(10, 4096, ttl);
    let first = signed_item(3, b"test", b"i1e")?;
    let target = first.target();
    assert_eq!(store.put(target, first.clone(), Some(99), start), Ok(()));
    let next = signed_item(4, b"test", b"i2e")?;
    assert_eq!(
        store.put(target, next.clone(), Some(2), start),
        Err(StoreError::CasMismatch)
    );
    assert_eq!(store.put(target, next.clone(), Some(3), start), Ok(()));
    assert_eq!(
        store.put(target, first.clone(), None, start),
        Err(StoreError::StaleSequence)
    );
    let update = start + Duration::from_secs(5);
    let conflict = signed_item(4, b"test", b"i3e")?;
    assert_eq!(
        store.put(target, conflict, None, update),
        Err(StoreError::StaleSequence)
    );
    assert_eq!(store.get(target, start + ttl), None);
    assert_eq!(
        store.put(target, next.clone(), Some(4), update),
        Err(StoreError::StaleSequence)
    );
    assert_eq!(store.get(target, start + ttl), Some(&next));
    assert_eq!(store.get(target, update + ttl), None);
    assert_eq!(
        store.put(target, first.clone(), Some(4), update + ttl),
        Ok(())
    );
    assert_eq!(store.get(target, update + ttl), Some(&first));
    Ok(())
}
