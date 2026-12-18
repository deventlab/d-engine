use rand::Rng;
use rand_chacha::ChaCha8Rng;
use tokio::time::Duration;
use tokio::time::Instant;

#[derive(Clone, Debug)]
pub struct ElectionTimer {
    pub next_deadline: Instant,
    pub timeout_range: (u64, u64),
}

impl ElectionTimer {
    /// @param: timeout_range: (ELECTION_TIMEOUT_MIN, ELECTION_TIMEOUT_MAX)
    pub fn new(
        timeout_range: (u64, u64),
        rng: &mut ChaCha8Rng,
    ) -> Self {
        let (min, max) = timeout_range;
        Self {
            next_deadline: Instant::now() + Self::random_duration(min, max, rng),
            timeout_range,
        }
    }

    /// A timer that is already due. For a node that must act at once, e.g. a Follower whose
    /// election timeout just fired and which becomes a Candidate: its first election round must
    /// not wait for a second timeout.
    pub fn expired(timeout_range: (u64, u64)) -> Self {
        Self {
            next_deadline: Instant::now(),
            timeout_range,
        }
    }

    pub fn reset(
        &mut self,
        rng: &mut ChaCha8Rng,
    ) {
        let (min, max) = self.timeout_range;
        self.next_deadline = Instant::now() + Self::random_duration(min, max, rng);
    }

    pub fn random_duration(
        min: u64,
        max: u64,
        rng: &mut ChaCha8Rng,
    ) -> Duration {
        Duration::from_millis(rng.random_range(min..max))
    }

    pub fn next_deadline(&self) -> Instant {
        self.next_deadline
    }

    pub fn is_expired(&self) -> bool {
        self.next_deadline <= Instant::now()
    }
}
