use crate::random::{string, uint64};

#[test]
fn test_random_string() {
    for l in [0, 1, 2, 3, 4, 8, 42] {
        let s = string(l);
        assert_eq!(s.len(), l, "Incorrect length {} != {}", s.len(), l);
    }

    let mut strings = vec![String::new(); 1000];
    for i in 0..strings.len() {
        strings[i] = string(8);
        for j in 0..strings.len() {
            if i == j {
                continue;
            }
            assert_ne!(
                strings[i], strings[j],
                "Repeated random string {:?}",
                strings[i]
            );
        }
    }
}

#[test]
fn test_random_uint64() {
    let mut ints = vec![0u64; 1000];
    for i in 0..ints.len() {
        ints[i] = uint64();
        for j in 0..ints.len() {
            if i == j {
                continue;
            }
            assert_ne!(ints[i], ints[j], "Repeated random int64 {}", ints[i]);
        }
    }
}
