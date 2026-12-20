// Conversion of lib/model/queue_test.go.
//
// BenchmarkJobQueueBump and BenchmarkJobQueuePushPopDone10k are benchmarks
// and are not converted.

use go::time::Time;

use crate::new_job_queue;

#[test]
fn test_job_queue() {
    // Some random actions
    let q = new_job_queue();
    q.push("f1", 0, Time::default());
    q.push("f2", 0, Time::default());
    q.push("f3", 0, Time::default());
    q.push("f4", 0, Time::default());

    let (progress, queued, _) = q.jobs(1, 100);
    assert!(
        progress.is_empty() && queued.len() == 4,
        "Wrong length {} {}",
        progress.len(),
        queued.len()
    );

    for i in 1..5 {
        let n = q.pop();
        assert_eq!(
            n.as_deref(),
            Some(format!("f{i}").as_str()),
            "Wrong element"
        );
        let n = n.unwrap();
        let (progress, queued, _) = q.jobs(1, 100);
        assert!(
            progress.len() == 1 && queued.len() == 3,
            "Wrong length {progress:?} {queued:?}"
        );

        q.done(&n);
        let (progress, queued, _) = q.jobs(1, 100);
        assert!(
            progress.is_empty() && queued.len() == 3,
            "Wrong length {} {}",
            progress.len(),
            queued.len()
        );

        q.push(&n, 0, Time::default());
        let (progress, queued, _) = q.jobs(1, 100);
        assert!(progress.is_empty() && queued.len() == 4, "Wrong length");

        q.done("f5"); // Does not exist
        let (progress, queued, _) = q.jobs(1, 100);
        assert!(progress.is_empty() && queued.len() == 4, "Wrong length");
    }

    {
        let st = q.mut_.lock();
        assert!(
            st.progress.is_empty() && st.queued.len() == 4,
            "Wrong length"
        );
    }

    for i in (1..=4usize).rev() {
        let (progress, queued, _) = q.jobs(1, 100);
        assert!(progress.len() == 4 - i && queued.len() == i, "Wrong length");

        let s = format!("f{i}");

        q.bring_to_front(&s);
        let (progress, queued, _) = q.jobs(1, 100);
        assert!(progress.len() == 4 - i && queued.len() == i, "Wrong length");

        let n = q.pop();
        assert_eq!(n.as_deref(), Some(s.as_str()), "Wrong element");
        let (progress, queued, _) = q.jobs(1, 100);
        assert!(
            progress.len() == 5 - i && queued.len() == i - 1,
            "Wrong length"
        );

        q.done("f5"); // Does not exist
        let (progress, queued, _) = q.jobs(1, 100);
        assert!(
            progress.len() == 5 - i && queued.len() == i - 1,
            "Wrong length"
        );
    }

    let ok = q.pop().is_some();
    assert!(q.mut_.lock().progress.len() == 4 && !ok, "Wrong length");

    q.done("f1");
    q.done("f2");
    q.done("f3");
    q.done("f4");
    q.done("f5"); // Does not exist

    let ok = q.pop().is_some();
    assert!(q.mut_.lock().progress.is_empty() && !ok, "Wrong length");

    let (progress, queued, _) = q.jobs(1, 100);
    assert!(progress.is_empty() && queued.is_empty(), "Wrong length");
    q.bring_to_front("");
    q.done("f5"); // Does not exist
    let (progress, queued, _) = q.jobs(1, 100);
    assert!(progress.is_empty() && queued.is_empty(), "Wrong length");
}

#[test]
fn test_bring_to_front() {
    let q = new_job_queue();
    q.push("f1", 0, Time::default());
    q.push("f2", 0, Time::default());
    q.push("f3", 0, Time::default());
    q.push("f4", 0, Time::default());

    let (_, queued, _) = q.jobs(1, 100);
    assert_eq!(queued, ["f1", "f2", "f3", "f4"], "Order does not match");

    q.bring_to_front("f1"); // corner case: does nothing

    let (_, queued, _) = q.jobs(1, 100);
    assert_eq!(queued, ["f1", "f2", "f3", "f4"], "Order does not match");

    q.bring_to_front("f3");

    let (_, queued, _) = q.jobs(1, 100);
    assert_eq!(queued, ["f3", "f1", "f2", "f4"], "Order does not match");

    q.bring_to_front("f2");

    let (_, queued, _) = q.jobs(1, 100);
    assert_eq!(queued, ["f2", "f3", "f1", "f4"], "Order does not match");

    q.bring_to_front("f4"); // corner case: last element

    let (_, queued, _) = q.jobs(1, 100);
    assert_eq!(queued, ["f4", "f2", "f3", "f1"], "Order does not match");
}

#[test]
fn test_queue_pagination() {
    let q = new_job_queue();
    // Ten random actions
    let names: Vec<String> = (0..10).map(|i| format!("f{i}")).collect();
    for name in &names {
        q.push(name, 0, Time::default());
    }

    let check = |page: i64,
                 perpage: i64,
                 want_progress: &[String],
                 want_queued: &[String],
                 want_skip: i64| {
        let (progress, queued, skip) = q.jobs(page, perpage);
        assert!(
            progress.len() == want_progress.len()
                && queued.len() == want_queued.len()
                && skip == want_skip,
            "Jobs({page}, {perpage}): wrong length {} {} {skip}",
            progress.len(),
            queued.len()
        );
        assert_eq!(
            progress, want_progress,
            "Jobs({page}, {perpage}): wrong elements in progress"
        );
        assert_eq!(
            queued, want_queued,
            "Jobs({page}, {perpage}): wrong elements in queued"
        );
    };

    check(1, 100, &[], &names, 0);
    check(1, 5, &[], &names[..5], 0);
    check(2, 5, &[], &names[5..], 5);
    check(2, 7, &[], &names[7..], 7);
    check(3, 5, &[], &[], 10);

    let n = q.pop();
    assert_eq!(n.as_ref(), Some(&names[0]), "Wrong element");

    check(1, 100, &names[..1], &names[1..], 0);
    check(1, 5, &names[..1], &names[1..5], 0);
    check(2, 5, &[], &names[5..], 5);
    check(2, 7, &[], &names[7..], 7);
    check(3, 5, &[], &[], 10);

    for name in &names[1..8] {
        let n = q.pop();
        assert_eq!(n.as_ref(), Some(name), "Wrong element");
    }

    check(1, 100, &names[..8], &names[8..], 0);
    check(1, 5, &names[..5], &[], 0);
    check(2, 5, &names[5..8], &names[8..], 5);
    check(2, 7, &names[7..8], &names[8..], 7);
    check(3, 5, &[], &[], 10);
}
