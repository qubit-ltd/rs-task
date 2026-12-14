// =============================================================================
//    Copyright (c) 2025 - 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================
//! Monotonic ID generation for the in-memory service builder.

use qubit_atomic::Atomic;
use qubit_id::Id;
use qubit_id::IdGenerationError;
use qubit_id::IdGenerator;

/// Generates monotonically increasing IDs for an in-memory builder.
pub(in crate::service::task_execution_service_builder) struct InMemoryIdGenerator {
    /// Next sequence position retained across concurrent generation calls.
    sequence: Atomic<u64>,
}

impl InMemoryIdGenerator {
    /// Creates a generator whose first issued ID has value one.
    pub(in crate::service::task_execution_service_builder) fn new() -> Self {
        Self {
            sequence: Atomic::<u64>::new(0),
        }
    }
}

impl IdGenerator<Id, IdGenerationError> for InMemoryIdGenerator {
    /// Advances the sequence once, returning an overflow error without
    /// wrapping.
    fn generate(&self) -> Result<Id, IdGenerationError> {
        self.sequence
            .relaxed()
            .try_fetch_inc()
            .map(|previous| Id::new(previous + 1))
            .map_err(|sequence| IdGenerationError::SequenceOverflow {
                sequence,
                max: u64::MAX - 1,
            })
    }
}

#[cfg(test)]
mod tests {
    use qubit_atomic::Atomic;
    use qubit_id::IdGenerationError;
    use qubit_id::IdGenerator;

    use super::InMemoryIdGenerator;

    #[test]
    fn test_sequence_never_wraps_or_repeats_after_overflow() {
        let generator = InMemoryIdGenerator {
            sequence: Atomic::<u64>::new(u64::MAX - 1),
        };
        assert_eq!(generator.generate().unwrap().value(), u64::MAX);
        assert!(matches!(
            generator.generate(),
            Err(IdGenerationError::SequenceOverflow {
                sequence: u64::MAX,
                max,
            }) if max == u64::MAX - 1
        ));
        assert!(matches!(
            generator.generate(),
            Err(IdGenerationError::SequenceOverflow {
                sequence: u64::MAX,
                max,
            }) if max == u64::MAX - 1
        ));
        assert_eq!(generator.sequence.load_relaxed(), u64::MAX);
    }
}
