use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use costs::Cost;

use super::errors::InterpreterError;

pub mod cost_accounting;
pub mod costs;
pub mod has_cost;
pub mod noop;

// See rholang/src/main/scala/coop/rchain/rholang/interpreter/accounting/package.scala
#[allow(non_camel_case_types)]
pub type _cost = CostManager;

#[derive(Clone)]
pub struct CostManager {
    state: Arc<Mutex<Cost>>,
    credits: Arc<Mutex<i64>>,
    defer_refunds: Arc<AtomicBool>,
    log: Arc<Mutex<VecDeque<Cost>>>,
    max_log_entries: usize,
}

impl CostManager {
    fn resolve_max_log_entries() -> usize { 1024 }

    pub fn new(initial_value: Cost) -> Self {
        let max_log_entries = Self::resolve_max_log_entries();
        let initial_capacity = if max_log_entries == 0 {
            0
        } else if max_log_entries == usize::MAX {
            1024
        } else {
            max_log_entries.min(1024)
        };

        Self {
            state: Arc::new(Mutex::new(initial_value)),
            credits: Arc::new(Mutex::new(0)),
            defer_refunds: Arc::new(AtomicBool::new(true)),
            log: Arc::new(Mutex::new(VecDeque::with_capacity(initial_capacity))),
            max_log_entries,
        }
    }

    pub(crate) fn select_block_rules(&self, activation: Option<i64>, height: i64) {
        self.defer_refunds.store(
            activation.is_some_and(|start| height >= start),
            Ordering::Relaxed,
        );
    }

    pub fn defers_refunds(&self) -> bool { self.defer_refunds.load(Ordering::Relaxed) }

    pub fn charge(&self, amount: Cost) -> Result<(), InterpreterError> {
        let mut current_cost = self
            .state
            .lock()
            .map_err(|_| InterpreterError::SetupError("Failed to lock cost state".to_string()))?;

        if current_cost.value < 0 {
            return Err(InterpreterError::OutOfPhlogistonsError);
        }

        if amount.value < 0 && self.defers_refunds() {
            let mut credits = self.credits.lock().map_err(|_| {
                InterpreterError::SetupError("Failed to lock cost credits".to_string())
            })?;
            *credits = credits.saturating_sub(amount.value);
        } else {
            current_cost.value = current_cost.value.saturating_sub(amount.value);
        }
        if self.max_log_entries > 0 {
            let mut log = self.log.lock().unwrap();
            if log.len() >= self.max_log_entries {
                let _ = log.pop_front();
            }
            log.push_back(amount);
        }

        if current_cost.value < 0 {
            return Err(InterpreterError::OutOfPhlogistonsError);
        }

        Ok(())
    }

    pub fn get(&self) -> Cost {
        let current_cost = self.state.lock().expect("cost state lock");
        current_cost.clone()
    }

    pub fn set(&self, new_value: Cost) {
        let mut current_cost = self.state.lock().expect("cost state lock");
        *current_cost = new_value;
        *self.credits.lock().expect("cost credits lock") = 0;
    }

    /// The refunds held since the last `set`, settled after the evaluation.
    pub fn credits(&self) -> i64 { *self.credits.lock().expect("cost credits lock") }

    pub fn get_log(&self) -> Vec<Cost> { self.log.lock().unwrap().iter().cloned().collect() }

    pub fn clear_log(&self) { self.log.lock().unwrap().clear(); }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn block_height_selects_refund_rules_for_all_cost_handles() {
        let cost = CostManager::new(Cost::create(100, "limit"));
        let worker = cost.clone();
        for (start, height, deferred) in [
            (None, i64::MAX, false),
            (Some(42), 41, false),
            (Some(42), 42, true),
            (Some(42), 43, true),
            (Some(42), 1, false),
        ] {
            cost.select_block_rules(start, height);
            worker.set(Cost::create(100, "limit"));
            assert_eq!(worker.defers_refunds(), deferred);
            worker.charge(Cost::create(70, "send")).unwrap();
            worker.charge(Cost::create(-40, "refund")).unwrap();
            assert_eq!(cost.credits(), if deferred { 40 } else { 0 });
            assert_eq!(cost.charge(Cost::create(60, "receive")).is_err(), deferred);
        }
    }

    fn run(limit: i64, amounts: &[i64]) -> (bool, i64) {
        let manager = CostManager::new(Cost::create(limit, "limit"));
        let out_of_phlo = amounts
            .iter()
            .any(|amount| manager.charge(Cost::create(*amount, "op")).is_err());
        (out_of_phlo, manager.credits())
    }

    #[test]
    fn whether_a_run_is_out_of_phlo_does_not_depend_on_when_refunds_arrive() {
        let refund_first = run(100, &[70, -40, 60]);
        let refund_last = run(100, &[70, 60, -40]);
        assert_eq!(refund_first.0, refund_last.0);
        assert!(refund_first.0, "charges of 130 exceed a limit of 100");
    }

    #[test]
    fn refunds_are_held_as_credits_and_do_not_extend_the_limit() {
        assert_eq!(run(130, &[70, -40, 60]), (false, 40));
        assert!(run(129, &[70, -40, 60]).0);
    }
}
