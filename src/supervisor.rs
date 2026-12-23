use anyhow::{Error, Result, anyhow};
use std::{cell::RefCell, pin::Pin, time::Duration};
use tokio::{select, sync::mpsc, task::JoinSet, time::timeout};
use tokio_util::sync::CancellationToken;

#[derive(Debug, Default)]
struct ErrorRecorder(RefCell<Option<Result<()>>>);
impl From<ErrorRecorder> for Result<()> {
    fn from(value: ErrorRecorder) -> Self {
        value.0.into_inner().unwrap_or(Ok(()))
    }
}
impl ErrorRecorder {
    fn update_err(&self, error: Error) {
        log::error!("Supervisor recorded error: {error}");
        let mut cell = self.0.borrow_mut();
        match &*cell {
            Some(Err(_)) => {}
            _ => *cell = Some(Err(error)),
        }
    }
    fn update_ok(&self) {
        let mut cell = self.0.borrow_mut();
        if cell.is_none() {
            *cell = Some(Ok(()))
        }
    }
    fn is_empty(&self) -> bool {
        self.0.borrow().is_none()
    }
}

#[derive(Debug)]
pub struct Supervisor {
    tasks: JoinSet<Result<()>>,
    token: CancellationToken,
    sender: mpsc::UnboundedSender<Task>,
    receiver: mpsc::UnboundedReceiver<Task>,
}
impl Supervisor {
    pub async fn run(mut self) -> Result<()> {
        let result = ErrorRecorder::default();

        let mut receiver_closed = false;

        let ctrl_c = tokio::signal::ctrl_c();
        tokio::pin!(ctrl_c);

        while result.is_empty() {
            select! {
                biased;
                _ = self.token.cancelled() => result.update_ok(),
                _ = &mut ctrl_c => result.update_ok(),
                x = self.receiver.recv(), if !receiver_closed => self.spawn_task(&mut receiver_closed, x),
                _ = Self::join_next(&result, &mut self.tasks) => {},
            }
        }
        // A concurrent registration must see cancellation if it sees a closed queue.
        self.token.cancel();
        self.receiver.close();
        let graceful = async { while Self::join_next(&result, &mut self.tasks).await.is_some() {} };
        if timeout(Duration::from_secs(5), graceful).await.is_err() {
            log::warn!("Stopping the supervisor took too long");

            self.tasks.abort_all();
            while Self::join_next(&result, &mut self.tasks).await.is_some() {}
        }
        result.into()
    }
    async fn join_next(
        result: &ErrorRecorder,
        tasks: &mut JoinSet<Result<()>>,
    ) -> Option<Result<()>> {
        match tasks.join_next().await {
            Some(Err(panic)) => {
                result.update_err(anyhow!("Supervised thread paniced: {panic}"));
                Some(Err(panic.into()))
            }
            Some(Ok(Err(error))) => {
                result.update_err(anyhow!("Supervised thread exited non-clean: {error}"));
                Some(Err(error))
            }
            Some(Ok(Ok(()))) => Some(Ok(())),
            None => {
                result.update_ok();
                None
            }
        }
    }
    fn spawn_task(&mut self, receiver_closed: &mut bool, task: Option<Task>) {
        match task {
            Some(task) => {
                let _ = self.tasks.spawn(task.run());
            }
            None => *receiver_closed = true,
        }
    }
    pub fn handle(&self) -> SupervisorHandle {
        let sender = self.sender.clone();
        let cancel = self.token.clone();
        SupervisorHandle { sender, cancel }
    }
}

impl Default for Supervisor {
    fn default() -> Self {
        let tasks = JoinSet::default();
        let cancel = CancellationToken::default();
        let (sender, receiver) = mpsc::unbounded_channel();
        Self {
            tasks,
            token: cancel,
            sender,
            receiver,
        }
    }
}

pub struct Task(Pin<Box<dyn Future<Output = Result<()>> + Send>>);
impl Task {
    pub async fn run(self) -> Result<()> {
        self.0.await
    }
}

#[derive(Clone, Debug)]
pub struct SupervisorHandle {
    sender: mpsc::UnboundedSender<Task>,
    cancel: CancellationToken,
}
impl SupervisorHandle {
    pub fn spawn(&self, task: impl Future<Output = Result<()>> + Send + 'static) -> Result<()> {
        if let Err(error) = self.sender.send(Task(Box::pin(task)))
            && !self.cancel.is_cancelled()
        {
            return Err(anyhow!("Failed to spawn task: {error}"));
        }
        Ok(())
    }
    pub fn token(&self) -> &CancellationToken {
        &self.cancel
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn late_registration_only_succeeds_during_shutdown() -> Result<()> {
        let supervisor = Supervisor::default();
        let startup = supervisor.handle();
        supervisor.handle().spawn(async move {
            startup.token().cancel();
            startup.sender.closed().await;
            startup.spawn(async { Ok(()) })
        })?;
        supervisor.run().await?;

        let disconnected = Supervisor::default().handle();
        assert!(disconnected.spawn(async { Ok(()) }).is_err());
        Ok(())
    }
}
