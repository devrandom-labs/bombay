use bombay::behavior::{
    Actions, BehaviorActed, EstablishedDelivery, EstablishedRecipient, MessageProtocol,
};
use bombay::prelude::MailAddr;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum WorkerRole {
    Primary,
}

pub(super) type Quotes = MessageProtocol<MailAddr, u64>;

pub(super) enum WorkerCommand {
    Quote(EstablishedRecipient<Quotes>),
    Fail,
}

#[derive(Debug)]
pub(super) struct PricingUnavailable;

pub(super) struct Worker {
    pub(super) price: u64,
}

#[bombay::actor(
    error = PricingUnavailable,
    sends = pub(super) { quotes: Vec<EstablishedDelivery<Quotes>> },
)]
impl Worker {
    fn receive(&mut self, message: WorkerCommand) -> BehaviorActed<Self> {
        match message {
            WorkerCommand::Quote(customer) => {
                Ok(Actions::cont().send_quotes(EstablishedDelivery::new(customer, self.price)))
            }
            WorkerCommand::Fail => Err(PricingUnavailable),
        }
    }
}
