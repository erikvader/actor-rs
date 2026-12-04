use crate::actor::{Actor, HatchControl, Hatchable, MultiReport};

pub struct AdHoc;

impl Actor for AdHoc {
    type Corpse = MultiReport;
    type Aux = ();
}

pub struct AdHocEgg<F> {
    func: F,
}

impl<F> AdHocEgg<F>
where
    // NOTE: this is not strictly necessary, but it helps the compiler give better error messages
    F: AsyncFnOnce(&mut HatchControl<AdHoc>) -> Result<(), crate::actor_error!(AdHoc)> + 'static,
{
    pub fn new(func: F) -> Self {
        Self { func }
    }
}

impl<F> Hatchable for AdHocEgg<F>
where
    F: AsyncFnOnce(&mut HatchControl<AdHoc>) -> Result<(), crate::actor_error!(AdHoc)> + 'static,
{
    type Actor = AdHoc;

    crate::default_span!("adhoc");

    async fn hatch(
        self,
        ctl: &mut crate::actor::HatchControl<'_, Self::Actor>,
    ) -> Result<Self::Actor, crate::actor_collect!(Self::Actor)> {
        tracing::debug!(closure.type = std::any::type_name::<F>());
        (self.func)(ctl).await?;
        Ok(AdHoc)
    }
}
