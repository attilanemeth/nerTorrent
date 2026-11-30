use std::collections::VecDeque;
use std::fmt;

use url::Url;

pub(super) struct RedirectCache<T, const CAPACITY: usize> {
    entries: VecDeque<(Url, T)>,
}

impl<T, const CAPACITY: usize> RedirectCache<T, CAPACITY> {
    pub(super) const fn new() -> Self {
        Self {
            entries: VecDeque::new(),
        }
    }

    pub(super) fn len(&self) -> usize {
        self.entries.len()
    }

    pub(super) fn get_mut(&mut self, url: &Url) -> Option<&mut T> {
        let index = self.entries.iter().position(|(key, _)| key == url)?;
        let entry = self.entries.remove(index)?;
        self.entries.push_back(entry);
        self.entries.back_mut().map(|(_, value)| value)
    }

    pub(super) fn remove_if(&mut self, url: &Url, matches: impl FnOnce(&T) -> bool) {
        if let Some(index) = self.entries.iter().position(|(key, _)| key == url)
            && matches(&self.entries[index].1)
        {
            self.entries.remove(index);
        }
    }

    pub(super) fn insert(&mut self, url: Url, value: T) {
        self.remove_if(&url, |_| true);
        if self.entries.len() == CAPACITY {
            self.entries.pop_front();
        }
        self.entries.push_back((url, value));
    }
}

impl<T, const CAPACITY: usize> fmt::Debug for RedirectCache<T, CAPACITY> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RedirectCache")
            .field("len", &self.len())
            .finish()
    }
}
