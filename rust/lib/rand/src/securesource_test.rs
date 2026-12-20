use crate::securesource::SecureSource;

#[test]
fn test_secure_source() {
    // This is not a test to verify that the random numbers are secure,
    // merely that the numbers look random at all and that we've haven't
    // broken the implementation by masking off half the bits or always
    // returning "4" (chosen by fair dice roll),

    const NSAMPLES: usize = 10000;

    // Create a new source and sample values from it.
    let s = SecureSource::new();
    let res0: Vec<i64> = (0..NSAMPLES).map(|_| s.int63()).collect();

    // Do it again
    let s = SecureSource::new();
    let res1: Vec<i64> = (0..NSAMPLES).map(|_| s.int63()).collect();

    // There should (statistically speaking) be no repetition of the values,
    // neither within the samples from a source nor between sources.
    for v0 in &res0 {
        for v1 in &res1 {
            assert_ne!(
                v0, v1,
                "Suspicious coincidence, {v0} repeated between res0/res1"
            );
        }
    }
    for (i, v0) in res0.iter().enumerate() {
        for v1 in &res0[i + 1..] {
            assert_ne!(v0, v1, "Suspicious coincidence, {v0} repeated within res0");
        }
    }
    for (i, v0) in res1.iter().enumerate() {
        for v1 in &res1[i + 1..] {
            assert_ne!(v0, v1, "Suspicious coincidence, {v0} repeated within res1");
        }
    }

    // Count how many times each bit was set. On average each bit ought to
    // be set in half of the samples, except the topmost bit which must
    // never be set (int63). We raise an alarm if a single bit is set in
    // fewer than 1/3 of the samples or more often than 2/3 of the samples.
    let mut bits = [0usize; 64];
    for &v in &res0 {
        let mut v = v;
        for b in bits.iter_mut() {
            if v & 1 == 1 {
                *b += 1;
            }
            v >>= 1;
        }
    }
    for (bit, &count) in bits.iter().enumerate() {
        match bit {
            63 => {
                // The topmost bit is never set
                assert_eq!(
                    count, 0,
                    "The topmost bit was set {count} times in {NSAMPLES} samples (should be 0)"
                );
            }
            _ => {
                assert!(
                    count >= NSAMPLES / 3,
                    "Bit {bit} was set only {count} times out of {NSAMPLES}"
                );
                assert!(
                    count <= NSAMPLES / 3 * 2,
                    "Bit {bit} was set fully {count} times out of {NSAMPLES}"
                );
            }
        }
    }
}
