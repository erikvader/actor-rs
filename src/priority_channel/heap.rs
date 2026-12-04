use std::{collections::BinaryHeap, num::NonZeroUsize};

use super::Prio;

pub(super) struct Heap<T> {
    heap: BinaryHeap<Element<T>>,
    counter: u64,
    capacity: Option<NonZeroUsize>,
}

impl<T> Heap<T> {
    pub(super) fn unbounded() -> Self {
        Self {
            heap: BinaryHeap::new(),
            counter: 0,
            capacity: None,
        }
    }

    pub(super) fn bounded(capacity: NonZeroUsize) -> Self {
        let mut heap = BinaryHeap::new();
        heap.reserve_exact(capacity.get());
        Self {
            heap,
            counter: 0,
            capacity: Some(capacity),
        }
    }

    pub(super) fn capacity(&self) -> Option<NonZeroUsize> {
        self.capacity
    }

    pub(super) fn len(&self) -> usize {
        self.heap.len()
    }
}

impl<T> Heap<T> {
    pub(super) fn push(&mut self, prio: Prio, item: T) -> Result<(), T> {
        if let Some(capacity) = self.capacity.map(NonZeroUsize::get)
            && self.heap.len() >= capacity
        {
            debug_assert!(
                capacity == self.heap.len(),
                "the heap should never have more elements than the capacity"
            );
            return Err(item);
        }

        self.heap.push(Element {
            item,
            prio,
            counter: {
                let c = self.counter;
                self.counter += 1; // NOTE: this will never get so big that it overflows
                c
            },
        });
        Ok(())
    }

    pub(super) fn pop(&mut self) -> Option<T> {
        self.heap.pop().map(|Element { item, .. }| item)
    }
}

struct Element<T> {
    prio: Prio,
    counter: u64,
    item: T,
}

// RANT: there is no PartialOrd derive yet... https://github.com/JelteF/derive_more/issues/163
impl<T> PartialOrd for Element<T> {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl<T> Ord for Element<T> {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.prio
            .cmp(&other.prio)
            .then_with(|| self.counter.cmp(&other.counter).reverse())
    }
}

impl<T> PartialEq for Element<T> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl<T> Eq for Element<T> {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn single_prio_pops_in_insertion_order() {
        let mut h = Heap::unbounded();
        h.push(Default::default(), 1).unwrap();
        h.push(Default::default(), 5).unwrap();
        h.push(Default::default(), 3).unwrap();

        assert_eq!(Some(1), h.pop());
        assert_eq!(Some(5), h.pop());
        assert_eq!(Some(3), h.pop());
        assert_eq!(None, h.pop());
    }

    #[test]
    fn higher_prio_is_popped_first_in_insertion_order() {
        let mut h = Heap::unbounded();
        h.push(Prio::MIN, 1).unwrap();
        h.push(Prio::MAX, 7).unwrap();
        h.push(Prio::MIN, 5).unwrap();
        h.push(Prio::MIN, 3).unwrap();
        h.push(Prio::MAX, 8).unwrap();
        h.push(Prio::MAX, 6).unwrap();

        assert_eq!(Some(7), h.pop());
        assert_eq!(Some(8), h.pop());
        assert_eq!(Some(6), h.pop());
        assert_eq!(Some(1), h.pop());
        assert_eq!(Some(5), h.pop());
        assert_eq!(Some(3), h.pop());
        assert_eq!(None, h.pop());
    }

    #[test]
    fn bounded_heap_rejects() {
        let mut h = Heap::bounded(const { NonZeroUsize::new(2).unwrap() });
        assert_eq!(h.push(Default::default(), 1), Ok(()));
        assert_eq!(h.push(Default::default(), 2), Ok(()));
        assert_eq!(h.push(Default::default(), 3), Err(3));
        assert_eq!(Some(1), h.pop());
        assert_eq!(Some(2), h.pop());
        assert_eq!(None, h.pop());
    }
}
