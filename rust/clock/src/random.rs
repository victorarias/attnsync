use std::fmt;
use std::sync::Arc;

/// The engine's only source of random numbers, so the simulation can draw them
/// from its seed.
#[derive(Clone)]
pub struct Random(Arc<dyn Fn() -> u128 + Send + Sync>);

impl Random {
    pub fn new(next: impl Fn() -> u128 + Send + Sync + 'static) -> Self {
        Self(Arc::new(next))
    }

    /// The system's own.
    pub fn system() -> Self {
        Self::new(|| {
            let mut bytes = [0; 16];
            #[expect(clippy::disallowed_methods, reason = "the real source")]
            getrandom::fill(&mut bytes).expect("the system gives random numbers");
            u128::from_ne_bytes(bytes)
        })
    }

    pub fn next(&self) -> u128 {
        (self.0)()
    }
}

impl fmt::Debug for Random {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Random")
    }
}
