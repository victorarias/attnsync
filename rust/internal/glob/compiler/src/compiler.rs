// TODO use constructor with all matchers, and to their structs private
// TODO glue multiple Text nodes (like after QuoteMeta)

use ast::{Kind, Node, Value};
use go::errors::{self, Error};
use r#match::Matcher;

fn optimize_matcher(matcher: Matcher) -> Matcher {
    match matcher {
        Matcher::Any(m) => {
            if m.separators.is_empty() {
                return r#match::new_super().into();
            }
            Matcher::Any(m)
        }

        Matcher::AnyOf(mut m) => {
            if m.matchers.len() == 1 {
                return m.matchers.remove(0);
            }

            Matcher::AnyOf(m)
        }

        Matcher::List(m) => {
            if !m.not && m.list.len() == 1 {
                return r#match::new_text(&String::from_iter(&m.list)).into();
            }

            Matcher::List(m)
        }

        Matcher::BTree(mut m) => {
            m.left = m.left.map(|left| Box::new(optimize_matcher(*left)));
            m.right = m.right.map(|right| Box::new(optimize_matcher(*right)));

            let Matcher::Text(r) = &*m.value else {
                return Matcher::BTree(m);
            };

            let left_nil = m.left.is_none();
            let right_nil = m.right.is_none();
            if left_nil && right_nil {
                return r#match::new_text(&r.str).into();
            }

            let left_super = matches!(m.left.as_deref(), Some(Matcher::Super(_)));
            let left_prefix = match m.left.as_deref() {
                Some(Matcher::Prefix(lp)) => Some(lp),
                _ => None,
            };
            let left_any = match m.left.as_deref() {
                Some(Matcher::Any(la)) => Some(la),
                _ => None,
            };

            let right_super = matches!(m.right.as_deref(), Some(Matcher::Super(_)));
            let right_suffix = match m.right.as_deref() {
                Some(Matcher::Suffix(rs)) => Some(rs),
                _ => None,
            };
            let right_any = match m.right.as_deref() {
                Some(Matcher::Any(ra)) => Some(ra),
                _ => None,
            };

            if left_super && right_super {
                return r#match::new_contains(&r.str, false).into();
            }

            if left_super && right_nil {
                return r#match::new_suffix(&r.str).into();
            }

            if right_super && left_nil {
                return r#match::new_prefix(&r.str).into();
            }

            if let (true, Some(rs)) = (left_nil, right_suffix) {
                return r#match::new_prefix_suffix(&r.str, &rs.suffix).into();
            }

            if let (true, Some(lp)) = (right_nil, left_prefix) {
                return r#match::new_prefix_suffix(&lp.prefix, &r.str).into();
            }

            if let (true, Some(la)) = (right_nil, left_any) {
                return r#match::new_suffix_any(&r.str, la.separators.clone()).into();
            }

            if let (true, Some(ra)) = (left_nil, right_any) {
                return r#match::new_prefix_any(&r.str, ra.separators.clone()).into();
            }

            Matcher::BTree(m)
        }

        matcher => matcher,
    }
}

pub(crate) fn compile_matchers(matchers: &[Matcher]) -> Result<Matcher, Error> {
    if matchers.is_empty() {
        return Err(errors::new("compile error: need at least one matcher"));
    }
    if matchers.len() == 1 {
        return Ok(matchers[0].clone());
    }
    if let Some(m) = glue_matchers(matchers) {
        return Ok(m);
    }

    let mut idx = 0;
    let mut max_len = -1;
    let mut val: Option<&Matcher> = None;
    for (i, matcher) in matchers.iter().enumerate() {
        let l = matcher.len();
        if l != -1 && l >= max_len {
            max_len = l;
            idx = i;
            val = Some(matcher);
        }
    }

    let Some(val) = val else {
        // not found matcher with static length
        let r = compile_matchers(&matchers[1..])?;
        return Ok(r#match::new_btree(matchers[0].clone(), None, Some(r)).into());
    };

    let left = &matchers[..idx];
    let right: &[Matcher] = if matchers.len() > idx + 1 {
        &matchers[idx + 1..]
    } else {
        &[]
    };

    let mut l = None;
    let mut r = None;
    if !left.is_empty() {
        l = Some(compile_matchers(left)?);
    }

    if !right.is_empty() {
        r = Some(compile_matchers(right)?);
    }

    Ok(r#match::new_btree(val.clone(), l, r).into())
}

fn glue_matchers(matchers: &[Matcher]) -> Option<Matcher> {
    if let Some(m) = glue_matchers_as_every(matchers) {
        return Some(m);
    }
    if let Some(m) = glue_matchers_as_row(matchers) {
        return Some(m);
    }
    None
}

fn glue_matchers_as_row(matchers: &[Matcher]) -> Option<Matcher> {
    if matchers.len() <= 1 {
        return None;
    }

    let mut c = Vec::new();
    let mut l = 0;
    for matcher in matchers {
        let ml = matcher.len();
        if ml == -1 {
            return None;
        } else {
            c.push(matcher.clone());
            l += ml;
        }
    }
    Some(r#match::new_row(l, c).into())
}

fn glue_matchers_as_every(matchers: &[Matcher]) -> Option<Matcher> {
    if matchers.len() <= 1 {
        return None;
    }

    let mut has_any = false;
    let mut has_super = false;
    let mut has_single = false;
    let mut min = 0;
    let mut separator: &[char] = &[];

    for (i, matcher) in matchers.iter().enumerate() {
        let sep: &[char] = match matcher {
            Matcher::Super(_) => {
                has_super = true;
                &[]
            }

            Matcher::Any(m) => {
                has_any = true;
                &m.separators
            }

            Matcher::Single(m) => {
                has_single = true;
                min += 1;
                &m.separators
            }

            Matcher::List(m) => {
                if !m.not {
                    return None;
                }
                has_single = true;
                min += 1;
                &m.list
            }

            _ => return None,
        };

        // initialize
        if i == 0 {
            separator = sep;
        }

        if runes::equal(sep, separator) {
            continue;
        }

        return None;
    }

    if has_super && !has_any && !has_single {
        return Some(r#match::new_super().into());
    }

    if has_any && !has_super && !has_single {
        return Some(r#match::new_any(separator.to_vec()).into());
    }

    if (has_any || has_super) && min > 0 && separator.is_empty() {
        return Some(r#match::new_min(min).into());
    }

    let mut every = r#match::new_every_of(vec![]);

    if min > 0 {
        every.add(r#match::new_min(min).into());

        if !has_any && !has_super {
            every.add(r#match::new_max(min).into());
        }
    }

    if !separator.is_empty() {
        every.add(r#match::new_contains(&String::from_iter(separator), true).into());
    }

    Some(every.into())
}

pub(crate) fn minimize_matchers(matchers: Vec<Matcher>) -> Vec<Matcher> {
    let mut done: Option<Matcher> = None;
    let (mut left, mut right, mut count) = (0, 0, 0);

    for l in 0..matchers.len() {
        for r in (l + 1..=matchers.len()).rev() {
            if let Some(glued) = glue_matchers(&matchers[l..r]) {
                let swap = match &done {
                    None => true,
                    Some(done) => {
                        let (cl, gl) = (done.len(), glued.len());
                        let swap = cl > -1 && gl > -1 && gl > cl;
                        swap || count < r - l
                    }
                };

                if swap {
                    done = Some(glued);
                    left = l;
                    right = r;
                    count = r - l;
                }
            }
        }
    }

    let Some(done) = done else {
        return matchers;
    };

    let mut next = matchers[..left].to_vec();
    next.push(done);
    if right < matchers.len() {
        next.extend_from_slice(&matchers[right..]);
    }

    if next.len() == matchers.len() {
        return next;
    }

    minimize_matchers(next)
}

// minimizeAnyOf tries to apply some heuristics to minimize number of nodes in given tree
fn minimize_tree(tree: &Node) -> Option<Node> {
    match tree.kind {
        Kind::AnyOf => minimize_tree_any_of(tree),
        _ => None,
    }
}

// minimizeAnyOf tries to find common children of given node of AnyOf pattern
// it searches for common children from left and from right
// if any common children are found – then it returns new optimized ast tree
// else it returns nil
fn minimize_tree_any_of(tree: &Node) -> Option<Node> {
    if !are_of_same_kind(&tree.children, Kind::Pattern) {
        return None;
    }

    let (common_left, common_right) = common_children(&tree.children);
    let (common_left_count, common_right_count) = (common_left.len(), common_right.len());
    if common_left_count == 0 && common_right_count == 0 {
        // there are no common parts
        return None;
    }

    let mut result = Vec::new();
    if common_left_count > 0 {
        result.push(ast::new_node(Kind::Pattern, None, common_left));
    }

    let mut any_of = Vec::new();
    for child in &tree.children {
        let reuse = &child.children[common_left_count..child.children.len() - common_right_count];
        let node = if reuse.is_empty() {
            // this pattern is completely reduced by commonLeft and commonRight patterns
            // so it become nothing
            ast::new_node(Kind::Nothing, None, vec![])
        } else {
            ast::new_node(Kind::Pattern, None, reuse.to_vec())
        };
        any_of = append_if_unique(any_of, node);
    }
    if any_of.len() == 1 && any_of[0].kind != Kind::Nothing {
        result.push(any_of.remove(0));
    } else if any_of.len() > 1 {
        result.push(ast::new_node(Kind::AnyOf, None, any_of));
    }

    if common_right_count > 0 {
        result.push(ast::new_node(Kind::Pattern, None, common_right));
    }

    Some(ast::new_node(Kind::Pattern, None, result))
}

pub(crate) fn common_children(nodes: &[Node]) -> (Vec<Node>, Vec<Node>) {
    let mut common_left = Vec::new();
    if nodes.len() <= 1 {
        return (common_left, Vec::new());
    }

    // find node that has least number of children
    let Some(idx) = least_children(nodes) else {
        return (common_left, Vec::new());
    };
    let tree = &nodes[idx];
    let tree_length = tree.children.len();

    // allocate max able size for rightCommon slice
    // to get ability insert elements in reverse order (from end to start)
    // without sorting
    let mut common_right: Vec<Option<&Node>> = vec![None; tree_length];
    let mut last_right = tree_length; // will use this to get results as commonRight[lastRight:]

    let mut break_left = false;
    let mut break_right = false;
    let mut common_total = 0;
    // Go: for i, j := 0, treeLength-1; commonTotal < treeLength && j >= 0 && !(breakLeft && breakRight); i, j = i+1, j-1
    for i in 0..tree_length {
        let j = tree_length - 1 - i;
        if !(common_total < tree_length && !(break_left && break_right)) {
            break;
        }

        let tree_left = &tree.children[i];
        let tree_right = &tree.children[j];

        for (k, node) in nodes.iter().enumerate() {
            if break_left && break_right {
                break;
            }

            // skip least children node
            if k == idx {
                continue;
            }

            let rest_left = &node.children[i];
            let rest_right = &node.children[j + node.children.len() - tree_length];

            break_left = break_left || !tree_left.equal(rest_left);

            // disable searching for right common parts, if left part is already overlapping
            break_right = break_right || (!break_left && j <= i);
            break_right = break_right || !tree_right.equal(rest_right);
        }

        if !break_left {
            common_total += 1;
            common_left.push(tree_left.clone());
        }
        if !break_right {
            common_total += 1;
            last_right = j;
            common_right[j] = Some(tree_right);
        }
    }

    let common_right = common_right[last_right..]
        .iter()
        .map(|n| n.expect("common right children are contiguous").clone())
        .collect();

    (common_left, common_right)
}

fn append_if_unique(mut target: Vec<Node>, val: Node) -> Vec<Node> {
    for n in &target {
        if *n == val {
            return target;
        }
    }
    target.push(val);
    target
}

fn are_of_same_kind(nodes: &[Node], kind: Kind) -> bool {
    for n in nodes {
        if n.kind != kind {
            return false;
        }
    }
    true
}

fn least_children(nodes: &[Node]) -> Option<usize> {
    let mut min = 0;
    let mut idx = None;
    for (i, n) in nodes.iter().enumerate() {
        if idx.is_none() || n.children.len() < min {
            min = n.children.len();
            idx = Some(i);
        }
    }
    idx
}

fn compile_tree_children(tree: &Node, sep: &[char]) -> Result<Vec<Matcher>, Error> {
    let mut matchers = Vec::new();
    for desc in &tree.children {
        let m = compile(desc, sep)?;
        matchers.push(optimize_matcher(m));
    }
    Ok(matchers)
}

/// Go's `Compile` and the `compile` it forwards to, as one function.
pub fn compile(tree: &Node, sep: &[char]) -> Result<Matcher, Error> {
    let m: Matcher = match tree.kind {
        Kind::AnyOf => {
            // todo this could be faster on pattern_alternatives_combine_lite (see glob_test.go)
            if let Some(n) = minimize_tree(tree) {
                return compile(&n, sep);
            }
            let matchers = compile_tree_children(tree, sep)?;
            return Ok(r#match::new_any_of(matchers).into());
        }

        Kind::Pattern => {
            if tree.children.is_empty() {
                return Ok(r#match::new_nothing().into());
            }
            let matchers = compile_tree_children(tree, sep)?;
            compile_matchers(&minimize_matchers(matchers))?
        }

        Kind::Any => r#match::new_any(sep.to_vec()).into(),

        Kind::Super => r#match::new_super().into(),

        Kind::Single => r#match::new_single(sep.to_vec()).into(),

        Kind::Nothing => r#match::new_nothing().into(),

        Kind::List => {
            let Some(Value::List(l)) = &tree.value else {
                panic!("compile: a List node holds {:?}", tree.value);
            };
            r#match::new_list(l.chars.chars().collect(), l.not).into()
        }

        Kind::Range => {
            let Some(Value::Range(r)) = &tree.value else {
                panic!("compile: a Range node holds {:?}", tree.value);
            };
            r#match::new_range(r.lo, r.hi, r.not).into()
        }

        Kind::Text => {
            let Some(Value::Text(t)) = &tree.value else {
                panic!("compile: a Text node holds {:?}", tree.value);
            };
            r#match::new_text(&t.text).into()
        }
    };

    Ok(optimize_matcher(m))
}
