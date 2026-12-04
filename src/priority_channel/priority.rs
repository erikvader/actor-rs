// NOTE: This is meant to be something more easy to understand than raw numbers.
// NOTE: It doesn't matter if the exact same priority can be created in different ways, the
// important thing is that priorities belonging to the same domain has a certain order, and how
// those relate to priorities in a different domain doesn't matter.

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Clone, Copy)]
#[repr(transparent)]
pub struct Prio(i32);

impl Default for Prio {
    fn default() -> Self {
        Self::DEFAULT
    }
}

impl Prio {
    pub const DEFAULT: Self = Self(0);
    pub const MAX: Self = Self(i32::MAX);
    pub const MIN: Self = Self(i32::MIN);

    #[cfg(test)]
    const LIB_MAX: Self = Self::DEFAULT.midpoint(Self::MAX).unwrap();
    #[cfg(test)]
    const LIB_MIN: Self = Self::MIN.midpoint(Self::DEFAULT).unwrap();

    pub const fn midpoint(self, other: Self) -> Option<Self> {
        let Self(l) = self;
        let Self(r) = other;
        let m = l.midpoint(r);
        if m == l || m == r {
            None
        } else {
            Some(Self(m))
        }
    }

    pub const fn range<const N: usize>(lower: Self, upper: Self) -> [Prio; N] {
        const fn divide(lp: Prio, rp: Prio, l: usize, r: usize, res: &mut [Prio]) {
            assert!(l <= r);
            let m = l.midpoint(r);
            let mp = lp.midpoint(rp).expect("range not big enough");
            res[m] = mp;
            if m > l {
                divide(lp, mp, l, m - 1, res);
            }
            if m < r {
                divide(mp, rp, m + 1, r, res);
            }
        }
        assert!(N > 0);
        let mut res = [Prio::DEFAULT; N];
        divide(lower, upper, 0, N - 1, &mut res);

        assert!(lower.0 < res[0].0);
        assert!(res[N - 1].0 < upper.0);
        let mut i = 0;
        while i < N - 1 {
            assert!(res[i].0 < res[i + 1].0);
            i += 1;
        }
        res
    }
}

#[macro_export]
macro_rules! prio_range {
    (@replace $var:ident) => {()};
    (@count $($var:ident),+) => {
        [$($crate::prio_range!(@replace $var)),+].len()
    };
    (@assign $vis:vis $prios:ident; $idx:expr;) => {};
    (@assign $vis:vis $prios:ident; $idx:expr; $var:ident $(, $rest:ident)*) => {
        $vis const $var: $crate::Prio = $prios[$idx];
        $crate::prio_range!(@assign $vis $prios; $idx + 1usize; $($rest),*);
    };
    ([$lower:expr, $upper:expr], $vis:vis $($var:ident),+) => {
        #[doc(hidden)]
        const __PRIORITIES: [$crate::Prio; { $crate::prio_range!(@count $($var),+) }] = $crate::Prio::range($lower, $upper);
        $crate::prio_range!(@assign $vis __PRIORITIES; 0usize; $($var),+);
    };
    ($vis:vis $($var:ident),+) => {
        $crate::prio_range!([$crate::Prio::MIN, $crate::Prio::MAX], $vis $($var),+);
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn range_macro_three_items() {
        prio_range!([Prio::MIN, Prio::MAX], A, B, C);
        assert_eq!(B, Prio::DEFAULT);
        assert_eq!(A, Prio::MIN.midpoint(B).unwrap());
        assert_eq!(C, Prio::MAX.midpoint(B).unwrap());
    }

    #[test]
    fn range_macro_single_item() {
        prio_range!(A);
        assert_eq!(A, Prio::DEFAULT);
    }

    #[test]
    fn create_range_of_one_element() {
        const PRIOS: [Prio; 1] = Prio::range(Prio::MIN, Prio::MAX);
        assert_eq!(PRIOS[0], Prio::DEFAULT);
    }

    #[test]
    fn create_range_of_three_elements() {
        const PRIOS: [Prio; 3] = Prio::range(Prio::MIN, Prio::MAX);
        assert_eq!(PRIOS[1], Prio::DEFAULT);
        assert_eq!(PRIOS[0], Prio::MIN.midpoint(PRIOS[1]).unwrap());
        assert_eq!(PRIOS[2], Prio::MAX.midpoint(PRIOS[1]).unwrap());
    }

    #[test]
    fn min_and_max_gives_default() {
        assert_eq!(Prio::DEFAULT, Prio::MIN.midpoint(Prio::MAX).unwrap());
    }

    #[test]
    fn order_doesnt_matter() {
        let a = Prio::MIN;
        let b = Prio::MAX;
        assert_eq!(a.midpoint(b), b.midpoint(a));
    }

    #[test]
    fn midpoint_self_fails() {
        assert_eq!(None, Prio::DEFAULT.midpoint(Prio::DEFAULT));
    }

    #[test]
    fn ordering_of_standard() {
        assert!(Prio::MIN < Prio::LIB_MIN);
        assert!(Prio::MIN < Prio::DEFAULT);
        assert!(Prio::MIN < Prio::MAX);
    }

    #[test]
    fn arg_order_makes_no_difference() {
        let a = Prio::DEFAULT;
        let b = Prio::LIB_MAX;
        assert_eq!(a.midpoint(b), b.midpoint(a));

        let a = Prio::LIB_MAX;
        let b = Prio::LIB_MIN;
        assert_eq!(a.midpoint(b), b.midpoint(a));
    }
}
