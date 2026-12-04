use async_channel as channel;

#[derive(Debug, derive_more::Display, derive_more::Error)]
#[display("{count} runes panicked when they were dropped")]
pub(crate) struct PanicError {
    count: u32,
}

impl PanicError {
    pub fn count(&self) -> u32 {
        self.count
    }
}

#[derive(Clone)]
pub struct Rune {
    inner: channel::Sender<()>,
}

impl Drop for Rune {
    fn drop(&mut self) {
        if std::thread::panicking() {
            tracing::debug!("Rune dropped while panicking");
            let _: Result<_, _> = self.inner.try_send(());
        }
    }
}

/// insipiration: https://dishonored.fandom.com/wiki/The_Heart
// NOTE: this is not supposed to be Clone, it can't track panics reliably if it did.
pub struct Heart {
    // RANT: this channel is !Unpin even though it doesn't have to be
    inner: channel::Receiver<()>,
}

impl Heart {
    pub fn rune_count(&self) -> usize {
        self.inner.sender_count()
    }

    pub async fn wait(&self) -> Result<(), PanicError> {
        let mut panicked = 0u32;
        while let Ok(()) = self.inner.recv().await {
            panicked += 1;
        }

        if panicked > 0 {
            Err(PanicError { count: panicked })
        } else {
            Ok(())
        }
    }
}

pub fn create() -> (Heart, Rune) {
    // NOTE: this is unbounded so the drop of a rune doesn't ever block
    let (snd, rcv) = channel::unbounded();
    (Heart { inner: rcv }, Rune { inner: snd })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn future_can_be_waited_multiple_times() {
        let (heart, rune) = create();
        assert_eq!(heart.rune_count(), 1);
        assert_future_pending!(pin heart.wait());
        assert_future_pending!(pin heart.wait());

        drop(rune);
        assert_eq!(heart.rune_count(), 0);
        assert_future_ready!(pin heart.wait(), res => res.is_ok());
        assert_future_ready!(pin heart.wait(), res => res.is_ok());
    }

    #[test]
    fn counting_one_panic() {
        let (heart, rune) = create();
        let _res = std::panic::catch_unwind(move || {
            let _rune = rune;
            panic!("omg!");
        });
        assert_future_ready!(pin heart.wait(), err => err.is_err());
    }

    #[test]
    fn not_done_until_all_runes_are_gone_even_while_panicking() {
        let (heart, rune) = create();
        let _res = std::panic::catch_unwind({
            let rune = rune.clone();
            move || {
                let _rune = rune;
                panic!("omg!");
            }
        });

        assert_future_pending!(pin heart.wait());

        let _res = std::panic::catch_unwind(move || {
            let _rune = rune;
            panic!("omg!");
        });

        assert_future_ready!(pin heart.wait(), err => err.is_err());
    }
}
