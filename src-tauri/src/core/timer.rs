use crate::{
    config::{Config, IProfiles, PrfItem},
    feat,
    process::AsyncHandler,
    singleton,
    utils::resolve::is_resolve_done,
};
use anyhow::{Context as _, Result};
use clash_verge_draft::Draft;
use clash_verge_logging::{Type, logging};
use clash_verge_profile::SubscriptionSchedule as TaskSchedule;
use futures::{FutureExt as _, StreamExt as _};
use std::{collections::HashMap, panic::AssertUnwindSafe, time::Duration};
use tokio::{
    sync::{mpsc, oneshot},
    time::{sleep, timeout},
};
use tokio_util::time::{DelayQueue, delay_queue::Key};
use tristr::alias::String;

enum TimerCommand {
    Initialize(oneshot::Sender<()>),
    Refresh(oneshot::Sender<()>),
    NextUpdateTime(String, oneshot::Sender<Option<i64>>),
    TaskFinished(String),
}

struct TaskState {
    key: Option<Key>,
    interval_seconds: u64,
    running: bool,
    /// Disabled mid-update. Entry outlives removal so re-enabling reuses the `running` guard
    /// instead of building a fresh state that would fire a second update at zero delay.
    retired: bool,
}

impl TaskState {
    const fn new(key: Option<Key>, interval_seconds: u64) -> Self {
        Self {
            key,
            interval_seconds,
            running: false,
            retired: false,
        }
    }
}

pub struct Timer {
    command_tx: mpsc::UnboundedSender<TimerCommand>,
}

singleton!(Timer, TIMER_INSTANCE);

impl Timer {
    fn new() -> Self {
        let (command_tx, command_rx) = mpsc::unbounded_channel();
        let scheduler_tx = command_tx.clone();
        AsyncHandler::spawn(move || async move {
            let profiles = Config::profiles().await;
            Self::run_scheduler(command_rx, scheduler_tx, profiles).await;
        });
        Self { command_tx }
    }

    pub async fn init(&self) -> Result<()> {
        self.update_schedule(TimerCommand::Initialize).await
    }

    pub async fn refresh(&self) -> Result<()> {
        self.update_schedule(TimerCommand::Refresh).await
    }

    async fn update_schedule(&self, command: fn(oneshot::Sender<()>) -> TimerCommand) -> Result<()> {
        let (reply, done) = oneshot::channel();
        self.command_tx
            .send(command(reply))
            .context("profile timer scheduler stopped")?;
        done.await.context("profile timer scheduler stopped")
    }

    fn gen_map_from_items(items: &[PrfItem], initializing: bool) -> HashMap<String, TaskSchedule> {
        let now = chrono::Local::now().timestamp();
        let mut new_map = HashMap::new();

        for item in items {
            if let Some(uid) = &item.uid
                && let Some(schedule) = TaskSchedule::for_profile(item, initializing, now)
            {
                new_map.insert(uid.clone(), schedule);
            }
        }

        new_map
    }

    async fn run_scheduler(
        mut command_rx: mpsc::UnboundedReceiver<TimerCommand>,
        command_tx: mpsc::UnboundedSender<TimerCommand>,
        profiles: Draft<IProfiles>,
    ) {
        let mut queue = DelayQueue::new();
        let mut tasks = HashMap::new();
        let mut initialized = false;

        loop {
            tokio::select! {
                Some(expired) = queue.next(), if initialized => {
                    let uid = expired.into_inner();
                    Self::run_expired_task(&mut tasks, uid, command_tx.clone());
                }

                command = command_rx.recv() => {
                    match command {
                        Some(TimerCommand::Initialize(reply)) => {
                            if !initialized {
                                // Pre-init refreshes are queryable. Start from the current
                                // timestamps when the queue first becomes eligible to fire.
                                let profiles = profiles.data_arc();
                                let schedule = Self::gen_map_from_items(profiles.items.as_deref().unwrap_or_default(), true);
                                tasks.clear();
                                Self::apply_timer_map(&mut queue, &mut tasks, schedule);
                                initialized = true;
                                logging!(info, Type::Timer, "Timer initialization completed");
                            }
                            let _ = reply.send(());
                        }
                        Some(TimerCommand::Refresh(reply)) => {
                            let profiles = profiles.data_arc();
                            let schedule = Self::gen_map_from_items(profiles.items.as_deref().unwrap_or_default(), false);
                            if initialized {
                                Self::apply_timer_map(&mut queue, &mut tasks, schedule);
                            } else {
                                tasks = schedule
                                    .into_iter()
                                    .map(|(uid, schedule)| (uid, TaskState::new(None, schedule.interval_seconds)))
                                    .collect();
                            }
                            let _ = reply.send(());
                        }
                        Some(TimerCommand::NextUpdateTime(uid, reply)) => {
                            let next = Self::next_update_time(&queue, &tasks, &uid);
                            let _ = reply.send(next);
                        }
                        Some(TimerCommand::TaskFinished(uid)) => {
                            Self::finish_task(&mut queue, &mut tasks, uid);
                        }
                        None => break,
                    }
                }
            }
        }
    }

    fn apply_timer_map(
        queue: &mut DelayQueue<String>,
        tasks: &mut HashMap<String, TaskState>,
        new_map: HashMap<String, TaskSchedule>,
    ) {
        tasks.retain(|uid, state| {
            if new_map.contains_key(uid) {
                return true;
            }

            if let Some(key) = state.key.take() {
                queue.remove(&key);
            }

            if state.running {
                state.retired = true;
                logging!(
                    debug,
                    Type::Timer,
                    "Retiring timer task once its in-flight update reports back: uid={}",
                    uid
                );
                return true;
            }

            logging!(debug, Type::Timer, "Removed timer task for uid={}", uid);
            false
        });

        for (uid, schedule) in new_map {
            let Some(state) = tasks.get_mut(&uid) else {
                Self::insert_task(queue, tasks, uid, &schedule);
                continue;
            };

            // Re-enabled before retirement took effect; finish_task re-arms it.
            state.retired = false;

            if state.interval_seconds == schedule.interval_seconds {
                continue;
            }

            Self::update_task_interval(queue, &uid, state, &schedule);
        }
    }

    fn insert_task(
        queue: &mut DelayQueue<String>,
        tasks: &mut HashMap<String, TaskState>,
        uid: String,
        schedule: &TaskSchedule,
    ) {
        let key = Self::schedule_task(queue, &uid, schedule.first_delay);
        logging!(
            debug,
            Type::Timer,
            "Added timer task: uid={}, interval={}s, first fire in {}s",
            uid,
            schedule.interval_seconds,
            schedule.first_delay.as_secs()
        );
        tasks.insert(uid, TaskState::new(Some(key), schedule.interval_seconds));
    }

    fn update_task_interval(queue: &mut DelayQueue<String>, uid: &str, state: &mut TaskState, schedule: &TaskSchedule) {
        state.interval_seconds = schedule.interval_seconds;

        if let Some(key) = state.key.as_ref() {
            queue.reset(key, schedule.first_delay);
        } else if !state.running {
            state.key = Some(Self::schedule_task(queue, uid, schedule.first_delay));
        }

        logging!(
            debug,
            Type::Timer,
            "Updated timer task interval: uid={}, interval={}s, next fire in {}s",
            uid,
            schedule.interval_seconds,
            schedule.first_delay.as_secs()
        );
    }

    fn run_expired_task(
        tasks: &mut HashMap<String, TaskState>,
        uid: String,
        command_tx: mpsc::UnboundedSender<TimerCommand>,
    ) {
        let Some(state) = tasks.get_mut(&uid) else {
            return;
        };

        state.key = None;
        if state.running {
            return;
        }
        state.running = true;
        Self::spawn_update_task(uid, command_tx);
    }

    fn finish_task(queue: &mut DelayQueue<String>, tasks: &mut HashMap<String, TaskState>, uid: String) {
        let Some(state) = tasks.get_mut(&uid) else {
            return;
        };

        state.running = false;

        if state.retired {
            tasks.remove(&uid);
            logging!(
                debug,
                Type::Timer,
                "Dropped retired timer task now that its update finished: uid={}",
                uid
            );
            return;
        }

        // Full interval, not from `updated`: a failed run leaves `updated` in the past, so
        // counting from it would retry at zero delay and spin.
        let key = Self::schedule_task(queue, &uid, TaskSchedule::interval_duration(state.interval_seconds));
        state.key = Some(key);
    }

    fn spawn_update_task(uid: String, command_tx: mpsc::UnboundedSender<TimerCommand>) {
        logging!(debug, Type::Timer, "Starting timer task: uid={}", uid);
        AsyncHandler::spawn(move || async move {
            Self::wait_until_resolve_done(Duration::from_millis(5000)).await;
            Self::async_task(&uid).await;
            let _ = command_tx.send(TimerCommand::TaskFinished(uid));
        });
    }

    fn schedule_task(queue: &mut DelayQueue<String>, uid: &str, delay: Duration) -> Key {
        queue.insert(String::from(uid), delay)
    }

    pub async fn get_next_update_time(&self, uid: &str) -> Option<i64> {
        let (reply, result) = oneshot::channel();
        self.command_tx
            .send(TimerCommand::NextUpdateTime(uid.into(), reply))
            .ok()?;
        result.await.ok().flatten()
    }

    fn next_update_time(queue: &DelayQueue<String>, tasks: &HashMap<String, TaskState>, uid: &str) -> Option<i64> {
        let task = tasks.get(uid).filter(|task| !task.retired)?;
        let key = task.key.as_ref()?;
        let remaining = queue
            .deadline(key)
            .saturating_duration_since(tokio::time::Instant::now());
        chrono::Local::now()
            .timestamp()
            .checked_add(i64::try_from(remaining.as_secs()).ok()?)
    }

    #[tracing::instrument(skip_all, level = "debug", fields(uid = %uid))]
    async fn async_task(uid: &String) {
        match AssertUnwindSafe(feat::check_profile_version(uid)).catch_unwind().await {
            Ok(Ok(())) => {}
            Ok(Err(_)) => logging!(debug, Type::Timer, "Background version check failed for uid: {}", uid),
            Err(_) => logging!(
                debug,
                Type::Timer,
                "Background version worker panicked for uid: {}",
                uid
            ),
        }
    }

    async fn wait_until_resolve_done(max_wait: Duration) {
        let _ = timeout(max_wait, async {
            while !is_resolve_done() {
                logging!(debug, Type::Timer, "Waiting for resolve to be done...");
                sleep(Duration::from_millis(200)).await;
            }
        })
        .await;
    }
}

#[cfg(test)]
mod tests {
    use super::{TaskSchedule, Timer};
    use crate::config::{PrfItem, PrfOption};
    use futures::StreamExt as _;
    use std::collections::HashMap;
    use std::{task::Poll, time::Duration};
    use tokio_util::time::DelayQueue;
    use tristr::alias::String;

    fn remote_profile(uid: &str, allow_auto_update: Option<bool>, update_interval: Option<u64>) -> PrfItem {
        PrfItem {
            uid: Some(uid.into()),
            itype: Some("remote".into()),
            option: Some(PrfOption {
                allow_auto_update,
                update_interval_seconds: update_interval,
                version_url: Some("https://example.org/version".into()),
                ..PrfOption::default()
            }),
            ..PrfItem::default()
        }
    }

    #[test]
    fn timer_map_only_contains_enabled_profiles_with_positive_intervals() {
        let items = vec![
            remote_profile("enabled", Some(true), Some(30)),
            remote_profile("disabled", Some(false), Some(30)),
            remote_profile("missing-flag", None, Some(30)),
            remote_profile("zero-interval", Some(true), Some(0)),
            remote_profile("missing-interval", Some(true), None),
        ];

        let map = Timer::gen_map_from_items(&items, false);

        assert_eq!(map.len(), 4);
        assert_eq!(map.get("zero-interval").map(|s| s.interval_seconds), Some(20));
        assert_eq!(map.get("missing-interval").map(|s| s.interval_seconds), Some(60));
        assert_eq!(map.get("enabled").map(|s| s.interval_seconds), Some(30));
        assert_eq!(map.get("missing-flag").map(|s| s.interval_seconds), Some(30));
    }

    #[test]
    fn first_fire_counts_from_the_last_update_not_from_now() {
        const NOW: i64 = 1_700_000_000;
        const HOUR: u64 = 3600;

        let fresh = TaskSchedule::new(HOUR, Some(NOW as usize), NOW);
        assert_eq!(
            fresh.first_delay,
            Duration::from_secs(3600),
            "a profile updated this instant waits the whole interval"
        );

        let half_elapsed = TaskSchedule::new(HOUR, Some((NOW - 1800) as usize), NOW);
        assert_eq!(
            half_elapsed.first_delay,
            Duration::from_secs(1800),
            "half the interval already spent leaves half of it, not a fresh hour"
        );

        let raised = TaskSchedule::new(86_400, Some((NOW - 1439 * 60) as usize), NOW);
        assert_eq!(raised.first_delay, Duration::from_secs(60));

        let overdue = TaskSchedule::new(HOUR, Some((NOW - 7200) as usize), NOW);
        assert_eq!(
            overdue.first_delay,
            Duration::ZERO,
            "a deadline already past fires as soon as the queue is drained"
        );

        for unknown in [None, Some(0)] {
            assert_eq!(
                TaskSchedule::new(HOUR, unknown, NOW).first_delay,
                Duration::from_secs(3600),
                "with no recorded update there is no deadline to count from"
            );
        }

        let skewed = TaskSchedule::new(HOUR, Some((NOW + 9999) as usize), NOW);
        assert_eq!(
            skewed.first_delay,
            Duration::from_secs(3600),
            "a timestamp in the future must not extend the delay past one interval"
        );
    }

    /// Polled, not awaited: a not-yet-due entry would park the test on the paused clock.
    async fn take_expired(queue: &mut DelayQueue<String>) -> Option<String> {
        match futures::poll!(Box::pin(queue.next())) {
            Poll::Ready(Some(expired)) => Some(expired.into_inner()),
            _ => None,
        }
    }

    fn mark_running(tasks: &mut HashMap<String, super::TaskState>, uid: &str) {
        assert!(tasks.contains_key(uid), "task {uid} must exist before it can run");

        if let Some(state) = tasks.get_mut(uid) {
            state.key = None;
            state.running = true;
        }
    }

    /// Empty queue reports `Ready(None)`, not `Pending`, so both count as "nothing due".
    async fn nothing_due(queue: &mut DelayQueue<String>) -> bool {
        matches!(
            futures::poll!(Box::pin(queue.next())),
            Poll::Pending | Poll::Ready(None)
        )
    }

    #[tokio::test(start_paused = true)]
    async fn queue_fires_at_the_remaining_time_then_waits_a_whole_interval() {
        const NOW: i64 = 1_700_000_000;

        let mut queue = DelayQueue::new();
        let mut tasks = HashMap::new();

        let mut map = HashMap::new();
        map.insert(
            String::from("uid"),
            TaskSchedule::new(86_400, Some((NOW - 1439 * 60) as usize), NOW),
        );
        Timer::apply_timer_map(&mut queue, &mut tasks, map);

        tokio::time::advance(Duration::from_secs(61)).await;
        assert_eq!(
            take_expired(&mut queue).await.as_deref(),
            Some("uid"),
            "the raised interval must fire one minute in, not a full day in"
        );

        mark_running(&mut tasks, "uid");
        Timer::finish_task(&mut queue, &mut tasks, String::from("uid"));

        tokio::time::advance(Duration::from_secs(1439 * 60)).await;
        assert!(
            nothing_due(&mut queue).await,
            "a finished task waits the whole interval, not the remainder of the old one"
        );

        tokio::time::advance(Duration::from_secs(120)).await;
        assert_eq!(take_expired(&mut queue).await.as_deref(), Some("uid"));
    }

    #[tokio::test(start_paused = true)]
    async fn disabling_a_profile_mid_update_cannot_start_a_second_one() {
        const NOW: i64 = 1_700_000_000;

        let mut queue = DelayQueue::new();
        let mut tasks = HashMap::new();
        let schedule = || TaskSchedule::new(3600, Some((NOW - 7200) as usize), NOW);

        let mut map = HashMap::new();
        map.insert(String::from("uid"), schedule());
        Timer::apply_timer_map(&mut queue, &mut tasks, map);
        assert_eq!(take_expired(&mut queue).await.as_deref(), Some("uid"));
        mark_running(&mut tasks, "uid");

        Timer::apply_timer_map(&mut queue, &mut tasks, HashMap::new());
        let mut back_on = HashMap::new();
        back_on.insert(String::from("uid"), schedule());
        Timer::apply_timer_map(&mut queue, &mut tasks, back_on);

        assert!(
            tasks.get("uid").is_some_and(|state| state.running),
            "the entry must survive the toggle so the in-flight run is still accounted for"
        );
        assert!(
            nothing_due(&mut queue).await,
            "re-enabling must not queue a second run alongside the one already going"
        );

        Timer::finish_task(&mut queue, &mut tasks, String::from("uid"));
        tokio::time::advance(Duration::from_secs(3601)).await;
        assert_eq!(take_expired(&mut queue).await.as_deref(), Some("uid"));
        assert!(nothing_due(&mut queue).await, "exactly one key, no orphan");
    }

    #[tokio::test(start_paused = true)]
    async fn a_profile_disabled_mid_update_is_dropped_when_it_reports_back() {
        const NOW: i64 = 1_700_000_000;

        let mut queue = DelayQueue::new();
        let mut tasks = HashMap::new();

        let mut map = HashMap::new();
        map.insert(
            String::from("uid"),
            TaskSchedule::new(3600, Some((NOW - 7200) as usize), NOW),
        );
        Timer::apply_timer_map(&mut queue, &mut tasks, map);
        assert_eq!(take_expired(&mut queue).await.as_deref(), Some("uid"));
        mark_running(&mut tasks, "uid");

        Timer::apply_timer_map(&mut queue, &mut tasks, HashMap::new());
        Timer::finish_task(&mut queue, &mut tasks, String::from("uid"));

        assert!(
            tasks.is_empty(),
            "a task retired mid-update must not outlive the update"
        );
        tokio::time::advance(Duration::from_secs(7200)).await;
        assert!(nothing_due(&mut queue).await, "and must never be scheduled again");
    }
}
