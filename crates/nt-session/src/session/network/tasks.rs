use std::sync::{Arc, Mutex, PoisonError};

use tokio_util::task::{TaskTracker, task_tracker::TaskTrackerToken};

/// Admission and drain for tasks that can own restricted HTTP work.
#[derive(Default)]
pub(crate) struct GenerationTasks {
    closed: Mutex<bool>,
    tracker: TaskTracker,
    #[cfg(test)]
    pub(super) cleanup: Mutex<Option<super::tests::CleanupHook>>,
}

impl GenerationTasks {
    pub(crate) fn admit(tasks: Option<&Arc<Self>>) -> Result<TaskGuard, ()> {
        let Some(tasks) = tasks else {
            return Ok(TaskGuard {
                token: None,
                #[cfg(test)]
                tasks: None,
            });
        };
        // TaskTracker still accepts tokens after close. Serialize each registration
        // with retirement, so a holder of an old network cannot reopen the drain.
        let closed = tasks.closed.lock().unwrap_or_else(PoisonError::into_inner);
        if *closed {
            return Err(());
        }
        Ok(TaskGuard {
            token: Some(tasks.tracker.token()),
            #[cfg(test)]
            tasks: Some(Arc::clone(tasks)),
        })
    }

    pub(super) fn close(&self) {
        let mut closed = self.closed.lock().unwrap_or_else(PoisonError::into_inner);
        *closed = true;
        self.tracker.close();
    }

    pub(super) async fn wait(&self) {
        self.tracker.wait().await;
    }
}

pub(crate) struct TaskGuard {
    token: Option<TaskTrackerToken>,
    #[cfg(test)]
    tasks: Option<Arc<GenerationTasks>>,
}

impl TaskGuard {
    pub(crate) async fn run<T>(self, work: impl Future<Output = T>) -> T {
        // Keep the token until the owned future and its resources have been dropped.
        let _token = self.token;
        let result = work.await;
        #[cfg(test)]
        if let Some(tasks) = self.tasks {
            let hook = tasks
                .cleanup
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            if let Some(hook) = hook {
                hook.wait().await;
            }
        }
        result
    }
}
