use std::pin::pin;

use blocking::Unblock;
use futures_util::{AsyncBufRead, AsyncBufReadExt, StreamExt, io::BufReader};
use rootcause_tracing::SpanExt;

use crate::{
    actor::{
        Actor, HatchControl, Hatchable, OneReport, Receive, ReceiveControl, SecretAddress,
        bg_job::Job,
    },
    actor_error, deferred_info_span,
    kill_switch::{Bomb, Tick},
    signals::Interrupt,
};

#[derive(Debug, Clone, derive_more::Display, derive_more::Error)]
pub enum StdinError {
    #[display("Failed while reading the next line")]
    Reader,
    #[display("The receiver closed")]
    Closed,
}

#[derive(Debug)]
pub struct Line(String);

impl From<Line> for String {
    fn from(value: Line) -> Self {
        value.into_string()
    }
}

impl Line {
    pub fn into_string(self) -> String {
        self.0
    }
}

pub struct StdinEgg {
    send_to: SecretAddress<Line>,
}

impl StdinEgg {
    pub fn new(send_to: SecretAddress<Line>) -> Self {
        Self { send_to }
    }
}

impl Hatchable for StdinEgg {
    type Actor = Stdin;

    crate::default_span!("stdin");

    async fn hatch(
        self,
        ctl: &mut HatchControl<'_, Self::Actor>,
    ) -> Result<Self::Actor, actor_error!(Self::Actor)> {
        // NOTE: this can't be sent to another thread, it's unblock that will send it to
        // a worker thread. It would be really nice if this could lock stdin for performance
        // reasons.
        // TODO: The way to read from a locked stdin is to create a custom Unblock that creates a
        // thread and locks it there.
        // NOTE: Sending stdin to another thread to block read it is the easiest solution, it is
        // also possible to make it nonblocking and wrap it in some kind of AsyncFd, but care should
        // be taken to make sure the settings on the fd are restored since the terminal session
        // itself gets affected. I guess it could also be possible to use the fd directly and adding
        // support to Heart to interrupt a blocking fd using eventfd and select, but that is a lot
        // more work to implement.
        // let locked = stdin.lock();
        // NOTE: Unblock is moving the stdin to another thread and reads up to and buffers 8 MB of
        // data at a time, so this actor should not be killed and respawned without expecting data
        // loss.
        let stdin = BufReader::new(Unblock::new(std::io::stdin()));
        Ok(Stdin::new(ctl, self.send_to, stdin))
    }
}

pub struct Stdin {
    bomb: Bomb,
}

impl Stdin {
    fn new(
        ctl: &mut HatchControl<'_, Stdin>,
        send_to: SecretAddress<Line>,
        source: impl AsyncBufRead + 'static,
    ) -> Self {
        let bomb = Bomb::new();

        Job::new({
            let bomb = bomb.clone();
            let send_to = send_to.downgrade();
            // TODO: is it too much to make an attach_future on SecretSend as well? It will
            // interrupt the future if the destionation is closed. It feels much to create a job
            // just for this, but i don't know if an attach will make the code easier
            async move { bomb.attach_future(send_to.wait_until_closed()).await }
        })
        .then(async |me: &mut Self, ctl, _| {
            ctl.close_and_clear_mailbox();
            me.bomb.detonate();
        })
        .instrument(deferred_info_span!("dest"))
        .start(ctl);

        Job::new({
            let bomb = bomb.clone();
            async move {
                let mut res = Ok(());
                let mut lines = pin!(bomb.attach_stream(source.lines()));
                while let Some(watch) = lines.next().await {
                    match watch {
                        Tick::Tock(Ok(line)) => {
                            if send_to.send(Line(line)).await.is_err() {
                                res = Err(rootcause::report!(StdinError::Closed).attach_span());
                                break;
                            }
                        }
                        Tick::Tock(Err(error)) => {
                            // NOTE: there are a lot of different recovery strategies, like continuing
                            // with the next line if an utf-8 error occurred, sending a lossy converted
                            // string or the raw bytes, etc. But the simplest and safest option that
                            // never causes silent data loss is to return early on any kind of error.
                            // What to do on certain errors depends on the context and what the Reader
                            // actually is, so i leave that for the future.
                            let error = rootcause::report!(error);
                            res = Err(error.context(StdinError::Reader).attach_span());
                            break;
                        }
                        Tick::Boom => {
                            tracing::debug!("Interrupted early");
                            break;
                        }
                    }
                }

                tracing::debug!("Exited");
                res
            }
        })
        .then(async |me: &mut Self, ctl: &mut _, res: Result<(), _>| {
            ctl.close_and_clear_mailbox();
            me.bomb.detonate();
            if let Err(err) = res {
                let prev = ctl.corpse_mut().replace(err);
                assert!(prev.is_none());
            }
        })
        .instrument(deferred_info_span!("bg_job"))
        .start(ctl);

        Self { bomb }
    }
}

impl Actor for Stdin {
    type Corpse = OneReport<StdinError>;
    type Aux = ();
}

impl Receive<Interrupt> for Stdin {
    type Retval = ();
    const PRIORITY: crate::Prio = crate::Prio::MAX;

    async fn receive(
        &mut self,
        _msg: Interrupt,
        ctl: &mut ReceiveControl<'_, Self>,
    ) -> Self::Retval {
        tracing::debug!("Interrupt message received");
        ctl.close_and_clear_mailbox();
        self.bomb.detonate();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::actor::Stage;
    use futures_util::FutureExt;

    struct TestEgg {
        send_to: SecretAddress<Line>,
        data: &'static [u8],
    }

    impl Hatchable for TestEgg {
        type Actor = Stdin;

        crate::default_span!("test_stdin");

        async fn hatch(
            self,
            ctl: &mut HatchControl<'_, Self::Actor>,
        ) -> Result<Self::Actor, actor_error!(Self::Actor)> {
            let input = BufReader::new(self.data);
            Ok(Stdin::new(ctl, self.send_to, input))
        }
    }

    fn test_template(input: &'static str) -> Vec<String> {
        let input = input.as_bytes();
        let (adr, output) = SecretAddress::new_channel();
        let stage = Stage::new();
        stage.summon(TestEgg {
            data: input,
            send_to: adr,
        });
        stage.assert_plays_within(10);
        let lines: Vec<String> = output
            .map(Into::into)
            .collect::<Vec<_>>()
            .now_or_never()
            .unwrap();
        lines
    }

    #[test]
    fn no_lines() {
        assert_eq!(test_template(""), Vec::<String>::new());
    }

    #[test]
    fn one_empty_line() {
        assert_eq!(test_template("\n"), vec![""]);
    }

    #[test]
    fn missing_last_terminator() {
        assert_eq!(test_template("line 1\nline 2"), vec!["line 1", "line 2"]);
    }

    #[test]
    fn one_line() {
        assert_eq!(test_template("line 1\n"), vec!["line 1"]);
    }
}
