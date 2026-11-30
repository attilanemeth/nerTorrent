use std::collections::hash_map::Entry;
use std::ptr;

use proptest::prelude::*;

use super::*;

proptest! {
    #[test]
    fn cache_stays_within_capacity_and_retains_borrowed_handles(
        capacity in 0..6usize,
        operations in prop::collection::vec((0..4u64, 0..4usize, any::<bool>()), 0..64),
    ) {
        let source = tempfile::tempfile().unwrap();
        let pool = BoundFilePool::new(capacity, Arc::default());
        let mut held = HashMap::new();
        for (storage, index, release) in operations {
            let key = (storage, index);
            if release {
                held.remove(&key);
            } else if let Entry::Vacant(slot) = held.entry(key) {
                let handle = pool.get(key, false).unwrap_or_else(|| {
                    pool.insert(key, Handle {
                        file: source.try_clone().unwrap(),
                        writable: false,
                        dirty: false.into(),
                        #[cfg(target_os = "linux")]
                        read_advice: Default::default(),
                    })
                });
                if handle.is_cached() {
                    slot.insert(handle);
                }
            }

            let state = pool.lock();
            prop_assert!(state.cached <= capacity);
            let entries = state.storages.values().map(|storage| storage.entries.len()).sum::<usize>();
            prop_assert_eq!(entries, state.cached);
            prop_assert_eq!(state.idle.len() + held.len(), entries);
            for (&key, handle) in &held {
                let cached = state.entry(key).map(|entry| entry.handle.as_ref());
                prop_assert!(cached.is_some_and(|cached| ptr::eq(cached, &**handle)));
            }
        }
        drop(held);
        for storage in 0..4 {
            pool.close_storage(storage);
        }
        let state = pool.lock();
        prop_assert_eq!(state.cached, 0);
        prop_assert!(state.idle.is_empty());
    }
}
