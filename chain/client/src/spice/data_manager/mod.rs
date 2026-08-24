//! Core state for SPICE data distribution.

// Nothing is wired up to the actors yet; the cutover PRs consume this.
#![allow(dead_code, unused_imports)]

mod fetchable;
mod item;
mod scheduler;

pub(crate) use fetchable::{DataKind, FetchContext, Interest};
pub(crate) use item::{
    AssembledData, Assembly, AssemblyError, CodedTracker, CompletedCodedData, DataAttribution,
    DataId, FetchItem, FetchState, InFlightRequest, Item, Lane, PartInsertResult, ProduceItem,
    ProduceState, SpiceData, TransferUnit,
};
use near_async::time::Instant;
use near_primitives::types::{BlockHeight, SpiceChunkId};
use rand::Rng;
pub(crate) use scheduler::{Backoff, DeadlineScheduler, TimingConfig};
use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::mem::take;
use std::ops::Bound::{Excluded, Included};

/// Owns the lifecycle state and height index for every SPICE data item.
pub(crate) struct SpiceDataManager {
    items: HashMap<DataId, Item>,
    items_by_height: BTreeMap<BlockHeight, Vec<DataId>>,
    scheduler: DeadlineScheduler,
    timing: TimingConfig,
}

impl Default for SpiceDataManager {
    fn default() -> Self {
        Self {
            items: HashMap::new(),
            items_by_height: BTreeMap::new(),
            scheduler: DeadlineScheduler::default(),
            timing: TimingConfig::default(),
        }
    }
}

impl SpiceDataManager {
    /// Seeds an item. An existing item is kept, except that a produce role takes over a
    /// fetch role for the same id — a node that authors the data never fetches it.
    pub(crate) fn insert(&mut self, id: DataId, item: Item) {
        let height = item.height();
        match self.items.entry(id.clone()) {
            Entry::Vacant(entry) => {
                entry.insert(item);
                self.items_by_height.entry(height).or_default().push(id);
            }
            Entry::Occupied(mut entry) => {
                if matches!(entry.get(), Item::Fetch(_)) && matches!(item, Item::Produce(_)) {
                    let old_height = entry.get().height();
                    entry.insert(item);
                    if old_height != height {
                        self.items_by_height.entry(height).or_default().push(id);
                    }
                }
            }
        }
    }

    pub(crate) fn get(&self, id: &DataId) -> Option<&Item> {
        self.items.get(id)
    }

    pub(crate) fn get_mut(&mut self, id: &DataId) -> Option<&mut Item> {
        self.items.get_mut(id)
    }

    /// Re-aims a contract-code item at another chunk. The height may go down; the index
    /// entry it leaves behind is dropped when a range pass reaches it. Whether an anchor
    /// may be overwritten at all is the caller's call.
    pub(crate) fn update_anchor(
        &mut self,
        id: &DataId,
        anchor: SpiceChunkId,
        height: BlockHeight,
    ) -> bool {
        if !matches!(id, DataId::ContractCode { .. }) {
            return false;
        }
        let Some(Item::Fetch(item)) = self.items.get_mut(id) else {
            return false;
        };
        let old_height = item.height;
        item.anchor = Some(anchor);
        item.height = height;
        if old_height != height {
            self.items_by_height.entry(height).or_default().push(id.clone());
        }
        true
    }

    /// Returns live items in `(start, end]` without changing the expiry index.
    /// `start` is not included. Starting a cursor at genesis height is safe: the genesis
    /// block has no chunks, so no item ever has that height.
    pub(crate) fn items_in_height_range(
        &self,
        start: BlockHeight,
        end: BlockHeight,
    ) -> Vec<DataId> {
        if start >= end {
            return Vec::new();
        }
        let mut seen = HashSet::new();
        self.items_by_height
            .range((Excluded(start), Included(end)))
            .flat_map(|(height, ids)| {
                ids.iter().filter(move |id| {
                    self.items.get(*id).is_some_and(|item| item.height() == *height)
                })
            })
            .filter(|&id| seen.insert(id))
            .cloned()
            .collect()
    }

    /// Removes live items at or below `height` and drains their index entries.
    pub(crate) fn expire_through(&mut self, height: BlockHeight) -> Vec<(DataId, Item)> {
        let mut expiring = take(&mut self.items_by_height);
        if let Some(next) = height.checked_add(1) {
            self.items_by_height = expiring.split_off(&next);
        }
        let mut expired = Vec::new();
        for (indexed_height, ids) in expiring {
            for id in ids {
                let Entry::Occupied(entry) = self.items.entry(id) else {
                    continue;
                };
                if entry.get().height() == indexed_height {
                    expired.push(entry.remove_entry());
                }
            }
        }
        expired
    }

    /// Arms the next retry at the earlier of the backoff and oldest request timeout.
    /// Timeout-triggered retries pass `advance_backoff = false`.
    pub(crate) fn rearm<R: Rng + ?Sized>(
        &mut self,
        id: &DataId,
        now: Instant,
        rng: &mut R,
        advance_backoff: bool,
    ) -> bool {
        let Some(Item::Fetch(item)) = self.items.get_mut(id) else {
            return false;
        };
        if !matches!(item.state, FetchState::Collecting(_)) {
            return false;
        }

        let backoff = if advance_backoff {
            item.backoff.next_interval(&self.timing, rng)
        } else {
            item.backoff.interval(&self.timing, rng)
        };
        let backoff_at = scheduler::add_duration(now, backoff);
        let timeout_at = item
            .in_flight
            .iter()
            .map(|request| scheduler::add_duration(request.sent_at, self.timing.request_timeout))
            .min();
        let at = timeout_at.map_or(backoff_at, |timeout| timeout.min(backoff_at));
        item.next_deadline = Some(at);
        let lane = item.lane;
        self.scheduler.arm(id.clone(), at, lane);
        true
    }

    /// Returns due entries that still match a collecting item's live deadline.
    pub(crate) fn due_items(&mut self, now: Instant) -> Vec<DataId> {
        self.scheduler
            .pop_due(now)
            .into_iter()
            .filter_map(|(id, at)| {
                let Item::Fetch(item) = self.items.get(&id)? else {
                    return None;
                };
                (matches!(item.state, FetchState::Collecting(_)) && item.next_deadline == Some(at))
                    .then_some(id)
            })
            .collect()
    }
}

#[cfg(test)]
mod tests;
